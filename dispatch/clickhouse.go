package dispatch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"sort"
	"strings"

	"time"

	"github.com/viant/afs/file"
	"github.com/viant/afs/option"
	"github.com/viant/afs/storage"
	"github.com/viant/afs/url"
	"github.com/viant/bqtail/base"
	"github.com/viant/bqtail/shared"
	"golang.org/x/sync/errgroup"
)

type release struct {
	slots        []string
	changes      shared.ChunkGrant
	active, held bool
	err          error
	obj          storage.Object
	state        string
	descriptors  []storage.Object
	trigger      string
	generation   *option.Generation
	pending      bool
	max          int
	ready        []string
	grant        shared.ChunkGrant
}

func (s *service) interval(pending bool) time.Duration {
	if !pending {
		return 30 * time.Minute
	}
	if s.config.ClickHouseRepublishInSec > 0 {
		return time.Duration(s.config.ClickHouseRepublishInSec) * time.Second
	}
	return time.Minute
}

// The reservation key is the future submission object itself. After a crash
// we can reissue that exact grant without trusting trigger delivery or a TTL.
func (s *service) budget(ctx context.Context, location string) (shared.ChunkGrant, *option.Generation, error) {
	gen := option.NewGeneration(true, 0)
	reserved := shared.ChunkGrant{}
	_, err := s.fs.Object(ctx, location, option.NewObjectKind(true), gen)
	if base.IsNotFoundError(err) {
		return reserved, gen, nil
	}
	if err != nil {
		return nil, nil, err
	}
	if gen.Generation <= 0 {
		return nil, nil, fmt.Errorf("missing budget generation")
	}
	data, err := s.fs.DownloadWithURL(ctx, location)
	if err != nil {
		return nil, nil, err
	}
	if err = json.Unmarshal(data, &reserved); err != nil || reserved == nil {
		return nil, nil, fmt.Errorf("invalid ClickHouse budget")
	}
	return reserved, gen, nil
}

func (s *service) describeWindow(ctx context.Context, r *release) error {
	loads, err := s.fs.List(ctx, r.state+"/background")
	if base.IsNotFoundError(err) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, o := range loads {
		if !o.IsDir() && strings.HasSuffix(o.Name(), ".json") {
			r.descriptors = append(r.descriptors, o)
		}
	}
	return nil
}

func (s *service) inventory(ctx context.Context, r *release, reserved shared.ChunkGrant) error {
	for _, object := range r.descriptors {
		data, err := s.fs.DownloadWithURL(ctx, object.URL())
		if err != nil {
			return err
		}
		var load shared.BackgroundLoad
		if err = json.Unmarshal(data, &load); err != nil {
			return err
		}
		limit := load.MaxChunksPerPass
		if limit <= 0 {
			limit = 8
		}
		if r.max == 0 || r.max > limit {
			r.max = limit
		}
		for i, count := range load.Counts {
			dir := fmt.Sprintf("%s/%s/%d", r.state, strings.TrimSuffix(object.Name(), ".json"), i)
			list, e := s.fs.List(ctx, dir)
			if e != nil && !base.IsNotFoundError(e) {
				return e
			}
			markers := map[string]bool{}
			for _, o := range list {
				markers[o.URL()] = true
			}
			for j := 0; j < count; j++ {
				key := fmt.Sprintf("%s/%06d", dir, j)
				n := 0
				for markers[shared.Submission(key, n+1)] {
					n++
				}
				current := shared.Submission(key, max(1, n))
				next := shared.Submission(key, n+1)
				if markers[key+".verified"] || markers[key+".failed"] {
					r.held = r.held || markers[key+".failed"]
					reserved[current] = false
					reserved[next] = false
					continue
				}
				r.pending = true
				if n == 0 && !markers[key+".written"] {
					r.ready = append(r.ready, next)
					continue
				}
				// An operator can clear a held attempt after reconciling its rows.
				retry := n > 0 && markers[shared.Recovered(key, n)]
				if outcome := fmt.Sprintf("%s.attempt-%d.json", key, n); markers[outcome] && !retry {
					raw, e := s.fs.DownloadWithURL(ctx, outcome)
					if e != nil {
						return e
					}
					var a struct{ Outcome string }
					if e = json.Unmarshal(raw, &a); e != nil {
						return e
					}
					retry = a.Outcome == "retry"
				}
				if retry {
					reserved[current] = false
					r.ready = append(r.ready, next)
				} else {
					r.active = true
					reserved[current] = true
				}
			}
		}
	}
	return nil
}

// Inspect only owners of outstanding grants and the oldest candidates needed
// for new grants. A missing claim never invalidates an issued grant.
func (s *service) inspectFlow(ctx context.Context, r *release) error {
	r.changes = shared.ChunkGrant{}
	if len(r.slots) > 0 {
		done, err := s.fs.Exists(ctx, r.state+"/done", option.NewObjectKind(true))
		if err != nil {
			return err
		}
		for _, marker := range r.slots {
			if done {
				r.changes[marker] = false
				continue
			}
			key, _, _ := strings.Cut(marker, ".submitted")
			for _, suffix := range []string{".verified", ".failed"} {
				ok, err := s.fs.Exists(ctx, key+suffix, option.NewObjectKind(true))
				if err != nil {
					return err
				}
				if ok {
					r.changes[marker] = false
					break
				}
			}
		}
		if done || r.obj == nil {
			return nil
		}
		// A young trigger can still release terminal slots above. Defer the
		// heavier retry and unconsumed grant checks until we can notify BqTail.
		r.pending = true
		eligible, err := s.prepareClickHouseWindow(ctx, r)
		r.pending = false
		if err != nil || !eligible {
			return err
		}
	}
	if err := s.describeWindow(ctx, r); err != nil {
		return err
	}
	if len(r.descriptors) == 0 {
		if len(r.slots) > 0 {
			return fmt.Errorf("missing background descriptor for %s", r.state)
		}
		return s.publishClickHouseWindow(ctx, r.obj)
	}
	if err := s.inventory(ctx, r, r.changes); err != nil {
		return err
	}
	if !r.pending {
		// A completed load may still have follow-up actions to finish.
		if !r.held {
			return s.publishClickHouseWindow(ctx, r.obj)
		}
		return nil
	}
	if len(r.slots) == 0 {
		ok, err := s.prepareClickHouseWindow(ctx, r)
		if err != nil || !ok {
			r.pending = false
			return err
		}
	}
	return nil
}

func (r *release) apply(reserved shared.ChunkGrant) {
	for key, active := range r.changes {
		if active {
			reserved[key] = true
		} else {
			delete(reserved, key)
		}
	}
}

func flowName(obj storage.Object) string {
	name := strings.TrimPrefix(obj.Name(), shared.ClickHouseWindowPrefix)
	if !strings.HasPrefix(name, "flow-") || !strings.HasSuffix(name, "_0.win") {
		return ""
	}
	return strings.TrimSuffix(name, "_0.win")
}

func (s *service) dispatchClickHouse(ctx context.Context, items []storage.Object) error {
	var queue []storage.Object
	failures := make([]error, len(items))
	var intake errgroup.Group
	intake.SetLimit(12)
	for i, obj := range items {
		due, err := dueWindow(obj, time.Now())
		if err != nil {
			failures[i] = fmt.Errorf("%s: %w", obj.Name(), err)
			continue
		}
		if due == nil {
			continue
		}
		if flowName(obj) != "" {
			queue = append(queue, obj)
			continue
		}
		// Intake windows run before a frozen flow or descriptor exists.
		intake.Go(func() error {
			if err := s.publishClickHouseWindow(ctx, obj); err != nil {
				failures[i] = fmt.Errorf("%s: %w", obj.Name(), err)
			}
			return nil
		})
	}
	intake.Wait()
	if len(queue) > 0 {
		failures = append(failures, s.dispatchBackground(ctx, queue))
	}
	return errors.Join(failures...)
}

func (s *service) dispatchBackground(ctx context.Context, queue []storage.Object) (result error) {
	var failures []error
	defer func() { result = errors.Join(append(failures, result)...) }()
	root := url.Join(s.config.AsyncTaskURL, "clickhouse-state")
	location := url.Join(root, "budget.json")
	reserved, gen, err := s.budget(ctx, location)
	if err != nil {
		return err
	}
	before := maps.Clone(reserved)
	owners := map[string]*release{}
	for marker := range reserved {
		flow, _, _ := strings.Cut(strings.TrimPrefix(marker, root+"/"), "/")
		if owners[flow] == nil {
			owners[flow] = &release{state: url.Join(root, flow)}
		}
		owners[flow].slots = append(owners[flow].slots, marker)
	}

	// Without a budget, account for legacy submissions before granting any work.
	// Restarts with a saved budget inspect only the flows that own its slots.
	bootstrap := gen.Generation == 0
	for _, obj := range queue {
		flow := flowName(obj)
		if bootstrap {
			owners[flow] = &release{state: url.Join(root, flow)}
		}
		if r := owners[flow]; r != nil {
			r.obj = obj
		}
	}
	var group errgroup.Group
	group.SetLimit(12)
	for _, r := range owners {
		group.Go(func() error { r.err = s.inspectFlow(ctx, r); return nil })
	}
	group.Wait()
	for _, r := range owners {
		if r.err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", r.state, r.err))
			continue
		}
		r.apply(reserved)
	}
	// A partial first inventory could hide an unresolved legacy submission.
	// Once initialized, the saved budget fences even an unreadable owner.
	if bootstrap && len(failures) > 0 {
		return nil // the deferred join reports all inventory errors
	}
	limit := s.config.MaxConcurrentClickHouse
	// With a full budget we only reissue existing grants and verification triggers.
	if len(reserved) < limit {
		sort.SliceStable(queue, func(i, j int) bool { return queue[i].ModTime().Before(queue[j].ModTime()) })
	}
	var windows, waiting []*release
	held := 0
	for i, obj := range queue {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		r := owners[flowName(obj)]
		if r == nil && len(waiting) == 0 && len(reserved) < limit {
			// Avoid speculative reads on ordinary refills. After two held
			// flows, use full batches even if only one slot is free.
			const maxBatch = 12
			size := min(maxBatch, limit-len(reserved))
			if held >= 2 {
				size = maxBatch
			}
			var batch errgroup.Group
			batch.SetLimit(maxBatch)
			for _, candidate := range queue[i:] {
				flow := flowName(candidate)
				if owners[flow] != nil {
					continue
				}
				next := &release{state: url.Join(root, flow), obj: candidate}
				waiting = append(waiting, next)
				batch.Go(func() error { next.err = s.inspectFlow(ctx, next); return nil })
				if len(waiting) == size {
					break
				}
			}
			batch.Wait()
		}
		if r == nil {
			if len(waiting) == 0 {
				continue
			}
			// Consume in queue order, interleaved with existing owners.
			r, waiting = waiting[0], waiting[1:]
			if r.err != nil {
				failures = append(failures, fmt.Errorf("%s: %w", r.state, r.err))
				continue
			}
			if len(reserved) >= limit {
				continue
			}
			if r.held && !r.pending {
				held++
			} else {
				held = 0
			}
			r.apply(reserved)
		}
		if r.err != nil || !r.pending {
			continue
		}
		r.grant = shared.ChunkGrant{}
		for _, key := range r.ready {
			if reserved[key] {
				r.grant[key] = true
			}
		}
		for _, key := range r.ready {
			if len(r.grant) >= r.max || len(reserved) >= limit {
				break
			}
			reserved[key] = true
			r.grant[key] = true
		}
		if len(r.grant) > 0 || r.active {
			windows = append(windows, r)
		}
	}
	if len(windows) == 0 && maps.Equal(before, reserved) && !bootstrap {
		return nil
	}
	body, e := json.Marshal(reserved)
	if e != nil {
		return e
	}
	// Write the complete allocation before publishing any trigger. On
	// conflict let the winning cycle publish, never use a stale snapshot.
	e = s.fs.Upload(ctx, location, file.DefaultFileOsMode, bytes.NewReader(body), gen)
	if base.IsPreconditionFailed(e) {
		return nil
	}
	if e != nil {
		return e
	}
	for _, r := range windows {
		if err = s.publishBackgroundWindow(ctx, r); err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", r.obj.Name(), err))
		}
	}
	return nil
}
