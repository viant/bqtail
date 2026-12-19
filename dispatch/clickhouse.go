package dispatch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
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
	obj         storage.Object
	state       string
	descriptors []storage.Object
	trigger     string
	generation  *option.Generation
	pending     bool
	max         int
	ready       []string
	grant       shared.ChunkGrant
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

// Descriptor discovery is independent of the budget. Ordinary windows
// publish even when the background inventory or its conditional write fails.
func (s *service) describeWindow(ctx context.Context, r *release) error {
	name := strings.TrimPrefix(r.obj.Name(), shared.ClickHouseWindowPrefix)
	if !strings.HasPrefix(name, "flow-") || !strings.HasSuffix(name, "_0.win") {
		return nil
	}
	r.state = url.Join(s.config.AsyncTaskURL, "clickhouse-state", strings.TrimSuffix(name, "_0.win"))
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
					reserved[current] = true
				}
			}
		}
	}
	return nil
}

func allocate(windows []*release, reserved shared.ChunkGrant, limit int) {
	sort.SliceStable(windows, func(i, j int) bool { return windows[i].obj.ModTime().Before(windows[j].obj.ModTime()) })
	for _, r := range windows {
		if !r.pending {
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
	}
}

func (s *service) dispatchClickHouse(ctx context.Context, items []storage.Object) error {
	var pending []*release
	var mu sync.Mutex
	var failures []error
	var discovery errgroup.Group
	discovery.SetLimit(12)
	for _, obj := range items {
		discovery.Go(func() error {
			due, err := dueWindow(obj, time.Now())
			if err == nil && due == nil {
				return nil
			}
			r := &release{obj: obj}
			if err == nil {
				err = s.describeWindow(ctx, r)
			}
			if err == nil && len(r.descriptors) == 0 {
				err = s.publishClickHouseWindow(ctx, obj)
				if err == nil {
					return nil
				}
			}
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				failures = append(failures, fmt.Errorf("%s: %w", obj.Name(), err))
			} else {
				pending = append(pending, r)
			}
			return nil
		})
	}
	discovery.Wait()
	if len(pending) > 0 {
		failures = append(failures, s.dispatchBackground(ctx, items, pending))
	}
	return errors.Join(failures...)
}

func (s *service) dispatchBackground(ctx context.Context, items []storage.Object, pending []*release) (result error) {
	var failures []error
	defer func() { result = errors.Join(append(failures, result)...) }()
	location := url.Join(s.config.AsyncTaskURL, "clickhouse-state", "budget.json")
	reserved, gen, err := s.budget(ctx, location)
	if err != nil {
		return err
	}
	// A completed flow removes its .win before the next cycle. Retire its
	// reservations only with positive evidence, never from a missing listing.
	flows := map[string]bool{}
	for _, item := range items {
		flows[strings.TrimSuffix(strings.TrimPrefix(item.Name(), shared.ClickHouseWindowPrefix), "_0.win")] = true
	}
	done := map[string]bool{}
	for marker := range reserved {
		rel := strings.TrimPrefix(marker, strings.TrimSuffix(s.config.AsyncTaskURL, "/")+"/clickhouse-state/")
		flow, _, _ := strings.Cut(rel, "/")
		if flows[flow] {
			continue
		}
		// Validation can end a flow before it consumes any grants.
		if _, checked := done[flow]; !checked {
			ok, e := s.fs.Exists(ctx, url.Join(s.config.AsyncTaskURL, "clickhouse-state", flow, "done"), option.NewObjectKind(true))
			if e != nil {
				failures = append(failures, fmt.Errorf("%s: %w", flow, e))
			}
			done[flow] = ok && e == nil
		}
		if done[flow] {
			delete(reserved, marker)
			continue
		}
		key, _, _ := strings.Cut(marker, ".submitted")
		for _, suffix := range []string{".verified", ".failed"} {
			ok, e := s.fs.Exists(ctx, key+suffix, option.NewObjectKind(true))
			if e != nil {
				failures = append(failures, fmt.Errorf("%s: %w", marker, e))
				break
			}
			if ok {
				delete(reserved, marker)
				break
			}
		}
	}
	var windows []*release
	var mu sync.Mutex
	var group errgroup.Group
	group.SetLimit(12)
	for _, r := range pending {
		group.Go(func() error {
			changes := shared.ChunkGrant{}
			e := s.inventory(ctx, r, changes)
			eligible := false
			if e == nil {
				eligible, e = s.prepareClickHouseWindow(ctx, r)
			}
			mu.Lock()
			defer mu.Unlock()
			if e != nil {
				failures = append(failures, fmt.Errorf("%s: %w", r.obj.Name(), e))
				return nil
			}
			for key, active := range changes {
				if active {
					reserved[key] = true
				} else {
					delete(reserved, key)
				}
			}
			if eligible {
				windows = append(windows, r)
			}
			return nil
		})
	}
	group.Wait()
	if len(windows) == 0 {
		return nil
	}
	allocate(windows, reserved, s.config.MaxConcurrentClickHouse)
	if len(reserved) > 0 || gen.Generation != 0 {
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
	}
	for _, r := range windows {
		if err = s.publishBackgroundWindow(ctx, r); err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", r.obj.Name(), err))
		}
	}
	return nil
}
