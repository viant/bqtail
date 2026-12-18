package tail

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/viant/afs"
	"github.com/viant/afs/file"
	"github.com/viant/afs/matcher"
	"github.com/viant/afs/object"
	"github.com/viant/afs/option"
	"github.com/viant/afs/storage"
	"github.com/viant/bqtail/base"
	"github.com/viant/bqtail/service/clickhouse"
	"github.com/viant/bqtail/tail/batch"
	"github.com/viant/bqtail/tail/config"
	"github.com/viant/bqtail/tail/config/pattern"
	"github.com/viant/bqtail/tail/contract"
	"google.golang.org/api/googleapi"
	gstorage "google.golang.org/api/storage/v1"
)

type clickHouseTargetFS struct {
	afs.Service
	sources      []storage.Object
	rejectClaims *bool
}

func (f clickHouseTargetFS) Object(ctx context.Context, url string, options ...storage.Option) (storage.Object, error) {
	for _, source := range f.sources {
		if source.URL() != url {
			continue
		}
		for _, opt := range options {
			if generation, ok := opt.(*option.Generation); ok {
				generation.Generation = source.Sys().(*gstorage.Object).Generation
			}
		}
		return source, nil
	}
	return f.Service.Object(ctx, url, options...)
}

func (f clickHouseTargetFS) List(context.Context, string, ...storage.Option) ([]storage.Object, error) {
	return f.sources, nil
}

func (f clickHouseTargetFS) Upload(ctx context.Context, url string, mode os.FileMode, content io.Reader, options ...storage.Option) error {
	if f.rejectClaims != nil && *f.rejectClaims && strings.Contains(url, "/clickhouse-owners/") {
		return errors.New("claim write interrupted")
	}
	err := f.Service.Upload(ctx, url, mode, content, options...)
	if err != nil && strings.Contains(err.Error(), "precondition failed: 412") {
		return &googleapi.Error{Code: 412, Message: err.Error()}
	}
	return err
}

func (f clickHouseTargetFS) Delete(ctx context.Context, url string, options ...storage.Option) error {
	err := f.Service.Delete(ctx, url, options...)
	if err != nil && strings.Contains(err.Error(), "no such file or directory") {
		return &googleapi.Error{Code: 404, Message: err.Error()}
	}
	return err
}

func TestClickHouseTargetBatchAndWorkflow(t *testing.T) {
	ctx := context.Background()
	created := time.Now().UTC().Truncate(time.Second)
	source := func(name string) storage.Object {
		url := "gs://source-bucket/ready/int/" + name + "/batch/part.parquet"
		info := file.NewInfo(path.Base(url), 100, file.DefaultFileOsMode, created, false,
			&gstorage.Object{Generation: 7, TimeCreated: created.Format(time.RFC3339Nano)})
		return object.New(url, info, nil)
	}
	foo, bar := source("bitsy_foo"), source("bitsy_bar")
	rejectClaims := true
	fs := clickHouseTargetFS{Service: afs.New(), sources: []storage.Object{foo, bar}, rejectClaims: &rejectClaims}
	rule := &config.Rule{
		Async: true,
		When:  matcher.Basic{Prefix: "/ready/int/", Suffix: ".parquet"},
		Batch: &config.Batch{Window: &config.Window{DurationInSec: 30}},
		Dest: &config.Destination{
			Pattern:                  `^/ready/int/(bitsy_[a-z_]+)/[^/]+/[^/]+\.parquet$`,
			Parameters:               []*pattern.Param{{Name: "tableName", Expression: "$1"}},
			AllowedClickHouseTargets: []string{"ingest.bitsy_foo", "ingest.bitsy_bar"},
			ClickHouse: &clickhouse.Destination{
				Target:       "ingest.${tableName}",
				SourceBucket: "source-bucket",
			},
		},
	}
	rule.Batch.Init()
	tail := &service{
		fs:     fs,
		config: &Config{Config: base.Config{AsyncTaskURL: "mem://localhost/" + t.Name() + fmt.Sprint(time.Now().UnixNano())}},
	}
	tail.batch = batch.New(tail.config.TaskURL, fs)

	fooProcess, err := tail.newProcess(ctx, foo, rule, &contract.Request{EventID: "foo"}, nil)
	require.NoError(t, err)
	require.Equal(t, "ingest.bitsy_foo", fooProcess.DestTable)
	require.Equal(t, "bitsy_foo", fooProcess.Params["tableName"])
	fooWindow, err := tail.batch.TryAcquireWindow(ctx, fooProcess, rule)
	require.NoError(t, err)
	require.NotNil(t, fooWindow.Window)
	barProcess, err := tail.newProcess(ctx, bar, rule, &contract.Request{EventID: "bar"}, nil)
	require.NoError(t, err)
	barWindow, err := tail.batch.TryAcquireWindow(ctx, barProcess, rule)
	require.NoError(t, err)
	require.NotNil(t, barWindow.Window)
	require.NotEqual(t, fooWindow.URL, barWindow.URL)

	window, err := batch.GetWindow(ctx, fooWindow.URL, fs)
	require.NoError(t, err)
	require.Equal(t, "ingest.bitsy_foo", window.DestTable)
	frozenRule := window.WorkflowRule
	frozenRule.Batch.Init()
	require.NoError(t, tail.batch.MatchWindowDataURLs(ctx, frozenRule, window))
	require.Equal(t, []string{foo.URL()}, window.URIs)

	require.ErrorContains(t, tail.startWorkflow(ctx, frozenRule, window.Process, window), "claim write interrupted")
	var workflow clickHouseWorkflow
	require.NoError(t, tail.workflowRead(ctx, window.Process.WorkflowURL+"/flow.json", &workflow))
	require.Len(t, workflow.Sources, 1)
	require.EqualValues(t, 7, workflow.Sources[0].Generation)
	published, err := tail.workflowExists(ctx, workflow.WindowURL)
	require.NoError(t, err)
	require.False(t, published, "publish a continuation only after claims complete")
	intake, err := tail.workflowExists(ctx, window.URL)
	require.NoError(t, err)
	require.True(t, intake, "keep the intake window for a retry")

	rejectClaims = false
	require.NoError(t, tail.startWorkflow(ctx, frozenRule, window.Process, window))
	ready, err := tail.workflowExists(ctx, workflow.StateURL+"/ready")
	require.NoError(t, err)
	require.True(t, ready)
	published, err = tail.workflowExists(ctx, workflow.WindowURL)
	require.NoError(t, err)
	require.True(t, published)
	require.Equal(t, "ingest.bitsy_foo", workflow.Rule.ClickHouseDestination().Target)
	require.False(t, workflow.Rule.HasBigQuery())
	require.Equal(t, frozenRule.Identity(), workflow.Rule.Identity())
	require.Equal(t, "ingest.${tableName}", frozenRule.ClickHouseDestination().Target)

	frozenRule.Dest.AllowedClickHouseTargets = []string{"ingest.bitsy_bar"}
	require.NoError(t, tail.startWorkflow(ctx, frozenRule, window.Process, window))
	require.NoError(t, tail.workflowRead(ctx, window.Process.WorkflowURL+"/flow.json", &workflow))
	require.Equal(t, "ingest.bitsy_foo", workflow.Rule.ClickHouseDestination().Target)
}
