package tail

import (
	"context"
	"fmt"
	"path"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/viant/afs"
	"github.com/viant/afs/file"
	"github.com/viant/afs/matcher"
	"github.com/viant/afs/object"
	"github.com/viant/afs/storage"
	"github.com/viant/bqtail/base"
	"github.com/viant/bqtail/service/clickhouse"
	"github.com/viant/bqtail/tail/batch"
	"github.com/viant/bqtail/tail/config"
	"github.com/viant/bqtail/tail/contract"
	"google.golang.org/api/googleapi"
	gstorage "google.golang.org/api/storage/v1"
)

// Keep the real GCS routing and generation checks, but run all I/O in memory.
type intakeFS struct {
	clickHouseTargetFS
	beforeList func()
}

func (f *intakeFS) DownloadWithURL(ctx context.Context, raw string, opts ...storage.Option) ([]byte, error) {
	if ok, err := f.Exists(ctx, raw); err != nil {
		return nil, err
	} else if !ok {
		return nil, &googleapi.Error{Code: 404}
	}
	return f.Service.DownloadWithURL(ctx, raw, opts...)
}

func (f *intakeFS) List(ctx context.Context, raw string, opts ...storage.Option) ([]storage.Object, error) {
	if f.beforeList != nil {
		f.beforeList()
	}
	return f.sources, nil
}

func intakeFile(n int, generation int64) storage.Object {
	created := time.Date(2026, 1, 1, 12, 0, 24, 0, time.UTC)
	raw := fmt.Sprintf("gs://source-bucket/ready/batch/part-%06d.parquet", n)
	info := file.NewInfo(path.Base(raw), 100, file.DefaultFileOsMode, created, false,
		&gstorage.Object{Generation: generation, TimeCreated: created.Format(time.RFC3339Nano)})
	return object.New(raw, info, nil)
}

func newIntake(t *testing.T, count int) (*service, *intakeFS, *config.Rule) {
	t.Helper()
	reject := true
	fs := &intakeFS{clickHouseTargetFS: clickHouseTargetFS{Service: afs.NewFaker(), rejectClaims: &reject}}
	for i := range count {
		fs.sources = append(fs.sources, intakeFile(i, int64(i+1)))
	}
	rule := &config.Rule{
		Async: true, When: matcher.Basic{Prefix: "/ready/", Suffix: ".parquet"},
		Batch: config.NewBatch(30),
		Dest:  &config.Destination{ClickHouse: &clickhouse.Destination{Target: "ingest.bitsy", SourceBucket: "source-bucket"}},
	}
	cfg := &Config{Config: base.Config{
		AsyncTaskURL:  "gs://task-bucket/" + t.Name() + fmt.Sprint(time.Now().UnixNano()),
		TriggerBucket: "trigger-bucket", BatchPrefix: "/_batch_/",
		PostJobPrefix: "/_job_/", LoadProcessPrefix: "/_process_/",
	}}
	cfg.Loader = &base.Loader{}
	cfg.Rules = []*config.Rule{rule}
	return &service{fs: fs, config: cfg, batch: batch.New(cfg.TaskURL, fs)}, fs, rule
}

func TestSealedWindowDelivery(t *testing.T) {
	ctx := context.Background()
	t.Setenv("FUNCTION_TIMEOUT_SEC", "60")
	s, fs, rule := newIntake(t, 3)
	deliver := func(i int) *contract.Response {
		return s.Tail(ctx, contract.NewRequest("event", fs.sources[i].URL(), time.Now()))
	}
	first := deliver(0)
	require.Empty(t, first.Error)
	require.NotNil(t, first.Window)
	window := first.Window.URL
	trigger := "gs://trigger-bucket/_batch_/" + path.Base(window)
	_, state, _ := s.workflowLocation(rule, window)

	// A delayed notification during listing belongs to the existing intake.
	fs.beforeList = func() {
		require.Empty(t, deliver(1).Error)
	}
	require.ErrorContains(t, s.runClickHouseBatch(ctx, trigger), "claim write interrupted")
	fs.beforeList = nil
	saved, err := fs.DownloadWithURL(ctx, state+"/flow.json")
	require.NoError(t, err)
	for range 3 {
		duplicate := deliver(2)
		require.Empty(t, duplicate.Error)
		require.Equal(t, window, duplicate.WindowURL)
		require.Nil(t, duplicate.Window)
	}

	// An overwritten object or an unlisted object must never be silently lost.
	original := fs.sources[2]
	fs.sources[2] = intakeFile(2, 77)
	require.Contains(t, deliver(2).Error, "generation 77")
	require.ErrorContains(t, s.runClickHouseBatch(ctx, trigger), "workflow source changed")
	fs.sources[2] = intakeFile(4, 3)
	missing := deliver(2)
	require.Contains(t, missing.Error, "outside frozen workflow")
	require.True(t, missing.Retriable)
	fs.sources[2] = original
	after, err := fs.DownloadWithURL(ctx, state+"/flow.json")
	require.NoError(t, err)
	require.Equal(t, saved, after)

	// Hand off once and accept retries both during handoff and after claims.
	*fs.rejectClaims = false
	require.NoError(t, s.runClickHouseBatch(ctx, trigger))
	require.Empty(t, deliver(2).Error)
	require.NoError(t, s.runClickHouseBatch(ctx, trigger))
	var frozen clickHouseWorkflow
	require.NoError(t, s.workflowRead(ctx, state+"/flow.json", &frozen))
	for _, marker := range []string{state + "/ready", frozen.WindowURL} {
		found, err := fs.Exists(ctx, marker)
		require.NoError(t, err)
		require.True(t, found)
	}
	found, err := fs.Exists(ctx, window)
	require.NoError(t, err)
	require.False(t, found)
}

func TestSealedWindowNeedsDurableMembership(t *testing.T) {
	ctx := context.Background()
	s, fs, rule := newIntake(t, 1)
	request := contract.NewRequest("event", fs.sources[0].URL(), time.Now())
	window := s.Tail(ctx, request).Window
	require.NotNil(t, window)
	require.NoError(t, s.sealWorkflowWindow(ctx, window.URL))
	require.Contains(t, s.Tail(ctx, request).Error, "check sealed workflow")
	require.NoError(t, s.batch.MatchWindowDataURLs(ctx, rule, window))
	require.ErrorContains(t, s.startWorkflow(ctx, rule, window.Process, window), "claim write interrupted")
	require.NoError(t, fs.Delete(ctx, window.URL))
	orphan := s.Tail(ctx, request)
	require.Contains(t, orphan.Error, "no dispatch window")
	require.True(t, orphan.Retriable)
	exists, err := fs.Exists(ctx, window.URL)
	require.NoError(t, err)
	require.False(t, exists)
}

func TestSealedWindowLargeBatch(t *testing.T) {
	if testing.Short() {
		t.Skip("large sealed-window regression")
	}
	ctx := context.Background()
	t.Setenv("FUNCTION_TIMEOUT_SEC", "60")
	const files, delayed = 8408, 49
	s, fs, rule := newIntake(t, files)
	deliver := func(i int) *contract.Response {
		return s.Tail(ctx, contract.NewRequest(fmt.Sprint(i), fs.sources[i].URL(), time.Now()))
	}
	first := deliver(0)
	require.Empty(t, first.Error)
	require.NotNil(t, first.Window)
	trigger := "gs://trigger-bucket/_batch_/" + path.Base(first.Window.URL)
	require.ErrorContains(t, s.runClickHouseBatch(ctx, trigger), "claim write interrupted")
	for i := range delayed {
		dup := deliver(files - i - 1)
		require.Empty(t, dup.Error)
		require.Nil(t, dup.Window)
		require.Equal(t, first.Window.URL, dup.WindowURL)
	}
	*fs.rejectClaims = false
	require.NoError(t, s.runClickHouseBatch(ctx, trigger))
	_, state, _ := s.workflowLocation(rule, first.Window.URL)
	var frozen clickHouseWorkflow
	require.NoError(t, s.workflowRead(ctx, state+"/flow.json", &frozen))
	require.Len(t, frozen.Sources, files)
	for _, marker := range []string{state + "/ready", frozen.WindowURL} {
		found, err := fs.Exists(ctx, marker)
		require.NoError(t, err)
		require.True(t, found)
	}
	for i := range delayed {
		dup := deliver(files - i - 1)
		require.Empty(t, dup.Error)
		require.Nil(t, dup.Window)
	}
}

func TestMultiPathSealsBeforeDirectoryDiscovery(t *testing.T) {
	ctx := context.Background()
	t.Setenv("FUNCTION_TIMEOUT_SEC", "60")
	s, fs, rule := newIntake(t, 1)
	rule.Batch.MultiPath = true
	request := contract.NewRequest("event", fs.sources[0].URL(), time.Now())
	first := s.Tail(ctx, request)
	require.Empty(t, first.Error)
	require.NotNil(t, first.Window)
	listed := false
	fs.beforeList = func() {
		listed = true
		sealed, err := fs.Exists(ctx, batch.WorkflowSealURL(first.Window.URL))
		require.NoError(t, err)
		require.True(t, sealed)
	}
	trigger := "gs://trigger-bucket/_batch_/" + path.Base(first.Window.URL)
	require.ErrorContains(t, s.runClickHouseBatch(ctx, trigger), "claim write interrupted")
	require.True(t, listed)
	require.Empty(t, s.Tail(ctx, request).Error)
}

func TestBigQueryBatchDoesNotConsultClickHouseSeal(t *testing.T) {
	ctx := context.Background()
	s, fs, rule := newIntake(t, 1)
	rule.Dest = &config.Destination{}
	rule.Dest.Table = "sample.events"
	request := contract.NewRequest("event", fs.sources[0].URL(), time.Now())
	first := s.Tail(ctx, request)
	require.Empty(t, first.Error)
	require.NotNil(t, first.Window)
	require.Nil(t, first.Window.WorkflowRule)
	require.NotContains(t, first.Window.URL, "clickhouse@")
	require.NoError(t, s.sealWorkflowWindow(ctx, first.Window.URL))
	duplicate := s.Tail(ctx, request)
	require.Empty(t, duplicate.Error)
	require.Equal(t, first.Window.URL, duplicate.WindowURL)
	require.Nil(t, duplicate.Window)
}
