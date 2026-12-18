package tail

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strings"

	"github.com/viant/afs"
	"github.com/viant/afs/file"
	"github.com/viant/afs/option"
	"github.com/viant/afs/url"
	"github.com/viant/bqtail/base"
	"github.com/viant/bqtail/shared"
	"github.com/viant/bqtail/tail/batch"
	"github.com/viant/bqtail/tail/config"
	"github.com/viant/bqtail/task"
	"golang.org/x/sync/errgroup"
	"google.golang.org/api/googleapi"
)

const maxConcurrentWorkflowClaims = 8

func validWorkflowSourceURL(raw string) bool {
	rest, ok := strings.CutPrefix(raw, "gs://")
	bucket, key, found := strings.Cut(rest, "/")
	return ok && found && bucket != "" && key != "" && key != "." && key != ".." && !strings.HasPrefix(key, "/") && !strings.HasPrefix(key, "../") && path.Clean(key) == key && !strings.ContainsRune(raw, '\x00')
}

func captureWorkflowSources(ctx context.Context, fs afs.Service, urls []string, listed []*batch.Resource) ([]workflowSource, error) {
	listedByURL := make(map[string]workflowSource, len(listed))
	for _, resource := range listed {
		if resource == nil || resource.Generation <= 0 || resource.Bytes < 0 {
			continue
		}
		source := workflowSource{URL: resource.URL, Bytes: resource.Bytes, Generation: resource.Generation}
		if previous, ok := listedByURL[source.URL]; ok && previous != source {
			return nil, fmt.Errorf("conflicting GCS metadata for %s", source.URL)
		}
		listedByURL[source.URL] = source
	}
	ordered := slices.Clone(urls)
	slices.Sort(ordered)
	var result []workflowSource
	for _, raw := range slices.Compact(ordered) {
		if !validWorkflowSourceURL(raw) {
			return nil, fmt.Errorf("invalid GCS workflow source %q", raw)
		}
		if source, ok := listedByURL[raw]; ok {
			result = append(result, source)
			continue
		}
		gen := &option.Generation{}
		obj, err := fs.Object(ctx, raw, gen, option.NewObjectKind(true))
		if err != nil {
			return nil, fmt.Errorf("capture %s: %w", raw, err)
		}
		if obj == nil || obj.IsDir() || obj.Size() < 0 || gen.Generation <= 0 {
			return nil, fmt.Errorf("missing GCS file metadata or positive generation for %s", raw)
		}
		result = append(result, workflowSource{URL: raw, Bytes: obj.Size(), Generation: gen.Generation})
	}
	return result, nil
}

func sourceOwnerKey(rule *config.Rule, raw string, generation int64) (string, error) {
	if rule == nil || !validWorkflowSourceURL(raw) || generation <= 0 {
		return "", fmt.Errorf("invalid workflow source ownership key for %q generation %d", raw, generation)
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%d", rule.Identity(), raw, generation)))), nil
}

func workflowSourceMissing(err error) bool {
	var apiErr *googleapi.Error
	return errors.Is(err, fs.ErrNotExist) || (errors.As(err, &apiErr) && apiErr.Code == 404)
}

func (s *service) workflowSourceOwner(ctx context.Context, rule *config.Rule, sourceURL string, generation int64) (string, error) {
	key, err := sourceOwnerKey(rule, sourceURL, generation)
	if err != nil {
		return "", err
	}
	location := url.Join(s.config.AsyncTaskURL, "clickhouse-owners", key+".json")
	raw, err := s.fs.DownloadWithURL(ctx, location, option.NewObjectKind(true))
	if workflowSourceMissing(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	var owner string
	if err := json.Unmarshal(raw, &owner); err != nil || owner == "" {
		return "", fmt.Errorf("invalid workflow owner record at %s", location)
	}
	return owner, nil
}

// A delayed event can arrive after discovery but before its individual claim.
// Only acknowledge a frozen member with a durable path to completion. Never
// reopen an intake, add a file to the manifest, or issue a second load here.
func (s *service) checkSealedSource(ctx context.Context, rule *config.Rule, target, windowURL string, source workflowSource) error {
	id, state, continuation := s.workflowLocation(rule, windowURL)
	var f clickHouseWorkflow
	if err := s.workflowRead(ctx, state+"/flow.json", &f); err != nil {
		return fmt.Errorf("check sealed workflow %s: %w", state, err)
	}
	if f.WorkflowVersion != 1 || f.ID != id || f.StateURL != state || f.WindowURL != continuation ||
		f.Rule == nil || f.Rule.Identity() != rule.Identity() || f.Process == nil || f.Process.DestTable != target {
		return fmt.Errorf("invalid frozen workflow for %s", windowURL)
	}
	if source.Generation <= 0 || source.Bytes < 0 || !slices.Contains(f.Sources, source) {
		return fmt.Errorf("reconcile late source %s generation %d outside frozen workflow %s", source.URL, source.Generation, state)
	}
	// Handoff publishes the continuation before deleting the intake. Check in
	// that order so a concurrent transition cannot look like an orphan.
	for _, marker := range []string{windowURL, f.WindowURL, state + "/done"} {
		exists, err := s.workflowExists(ctx, marker)
		if err != nil {
			return fmt.Errorf("check dispatch marker %s: %w", marker, err)
		}
		if exists {
			return nil
		}
	}
	return fmt.Errorf("frozen workflow %s has no dispatch window or completion marker; reconcile before replay", state)
}

func (s *service) claimWorkflowSources(ctx context.Context, f *clickHouseWorkflow) error {
	if f == nil || f.StateURL == "" {
		return fmt.Errorf("missing workflow state URL")
	}
	body, err := json.Marshal(f.StateURL)
	if err != nil {
		return err
	}
	group, claimCtx := errgroup.WithContext(ctx)
	group.SetLimit(maxConcurrentWorkflowClaims)
	for _, source := range f.Sources {
		if claimCtx.Err() != nil {
			break
		}
		group.Go(func() error {
			return s.claimWorkflowSource(claimCtx, f, source, body)
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}

func (s *service) claimWorkflowSource(ctx context.Context, f *clickHouseWorkflow, source workflowSource, body []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	key, err := sourceOwnerKey(f.Rule, source.URL, source.Generation)
	if err != nil {
		return err
	}
	location := url.Join(s.config.AsyncTaskURL, "clickhouse-owners", key+".json")
	err = s.fs.Upload(ctx, location, file.DefaultFileOsMode, bytes.NewReader(body), option.NewGeneration(true, 0))
	if err == nil || !base.IsPreconditionFailed(err) {
		return err
	}
	owner, err := s.workflowSourceOwner(ctx, f.Rule, source.URL, source.Generation)
	if err != nil {
		return err
	}
	if owner != f.StateURL {
		return fmt.Errorf("workflow on hold: %s generation %d already claimed by %q", source.URL, source.Generation, owner)
	}
	return nil
}

func workflowDeleteSelection(a *task.Action, sources []workflowSource) (map[string]bool, error) {
	if a == nil || a.Action != shared.ActionDelete {
		return nil, fmt.Errorf("only delete is supported for shared workflow sources")
	}
	all := len(a.Request) == 0
	selected := map[string]bool{}
	for k, v := range a.Request {
		switch strings.ToLower(k) {
		case "url", "urls", "sourceurl", "sourceurls":
		default:
			return nil, fmt.Errorf("unsupported workflow delete field %q", k)
		}
		var values []string
		switch t := v.(type) {
		case string:
			values = []string{t}
		case []string:
			values = t
		case []interface{}:
			for _, item := range t {
				raw, ok := item.(string)
				if !ok {
					return nil, fmt.Errorf("invalid workflow delete URL")
				}
				values = append(values, raw)
			}
		default:
			return nil, fmt.Errorf("invalid workflow delete selection")
		}
		for _, raw := range values {
			if raw == shared.LoadURIsVar {
				all = true
			} else {
				selected[raw] = true
			}
		}
	}
	available := map[string]bool{}
	for _, src := range sources {
		if !validWorkflowSourceURL(src.URL) || src.Generation <= 0 || available[src.URL] {
			return nil, fmt.Errorf("invalid frozen workflow source %q", src.URL)
		}
		available[src.URL] = true
	}
	for raw := range selected {
		if !available[raw] {
			return nil, fmt.Errorf("delete URL %q is outside the frozen workflow", raw)
		}
	}
	if all {
		return available, nil
	}
	return selected, nil
}

func (s *service) deleteWorkflowSources(ctx context.Context, f *clickHouseWorkflow, a *task.Action) error {
	if f == nil || f.StateURL == "" {
		return fmt.Errorf("missing workflow state URL")
	}
	selected, err := workflowDeleteSelection(a, f.Sources)
	if err != nil {
		return err
	}
	for _, src := range f.Sources {
		if !selected[src.URL] {
			continue
		}
		key := fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%s\x00%d", src.URL, src.Generation))))
		marker := url.Join(f.StateURL, "cleanup", key)
		done, err := s.fs.Exists(ctx, marker+".deleted", option.NewObjectKind(true))
		if err != nil {
			return err
		}
		if done {
			continue
		}
		if err = s.writeCleanupMarker(ctx, marker+".submitted"); err != nil {
			return err
		}
		// File kind prevents the GCS adapter from recursively deleting a missing object's prefix.
		err = s.fs.Delete(ctx, src.URL, option.NewGeneration(true, src.Generation), option.NewObjectKind(true))
		if err != nil && !workflowSourceMissing(err) {
			return fmt.Errorf("delete %s generation %d: %w", src.URL, src.Generation, err)
		}
		if err = s.writeCleanupMarker(ctx, marker+".deleted"); err != nil {
			return err
		}
	}
	return nil
}

func (s *service) writeCleanupMarker(ctx context.Context, location string) error {
	err := s.fs.Upload(ctx, location, file.DefaultFileOsMode, strings.NewReader("."), option.NewGeneration(true, 0))
	if base.IsPreconditionFailed(err) {
		return nil
	}
	return err
}
