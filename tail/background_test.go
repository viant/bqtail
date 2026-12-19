package tail

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/viant/afs"
	"github.com/viant/afs/storage"
	"github.com/viant/bqtail/service/clickhouse"
	"github.com/viant/bqtail/tail/config"
	"github.com/viant/bqtail/tail/contract"
)

type migrationFS struct{ afs.Service }

func (m migrationFS) DownloadWithURL(ctx context.Context, u string, opts ...storage.Option) ([]byte, error) {
	if strings.HasPrefix(u, "gs://trigger/") {
		return []byte("."), nil
	}
	return m.Service.DownloadWithURL(ctx, u, opts...)
}

func TestFrozenBackgroundSwitch(t *testing.T) {
	ctx := context.Background()
	root := "mem://localhost/" + t.Name()
	state := root + "/destination"
	fs := migrationFS{afs.New()}
	defer fs.Delete(ctx, root)
	var calls atomic.Int32
	var ids []string
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		raw, _ := io.ReadAll(r.Body)
		sql := string(raw)
		assert.Contains(t, sql, "system.query_log")
		assert.Contains(t, sql, "system.processes")
		assert.NotContains(t, sql, "_source_path")
		assert.NotContains(t, sql, "events")
		var rows []map[string]any
		for _, id := range ids {
			assert.Contains(t, sql, "'"+id+"'")
			rows = append(rows, map[string]any{"ID": id, "State": "QueryFinish", "Initial": 1, "ReadRows": 100, "WrittenRows": 100, "Files": 1})
		}
		json.NewEncoder(w).Encode(map[string]any{"rows": len(rows), "data": rows})
	}))
	defer server.Close()
	oldClient, oldHTTP := clickHouseClient, http.DefaultTransport
	defer func() { clickHouseClient = oldClient; http.DefaultTransport = oldHTTP }()
	http.DefaultTransport = server.Client().Transport
	clickHouseClient = func() (*clickhouse.Client, error) { return clickhouse.NewClient("test", "test") }
	d := clickhouse.Destination{Endpoint: server.URL, SourceBucket: "source-bucket", Target: "db.events", Cluster: "poc", ExpectedEngine: "Distributed", IngestionMode: "distributed_read", ImmutableNames: true, Columns: []clickhouse.Column{{Name: "id", Type: "UInt64"}}, Batch: clickhouse.Limits{MaxFiles: 1, MaxBytes: 1000}, InsertSettings: clickhouse.Settings{MaxThreads: 4, MaxInsertThreads: 2, MaxMemoryUsage: 1 << 30, MaxExecutionTime: 60}}
	frozen := &config.Rule{Dest: &config.Destination{ClickHouse: &d}}
	frozen.Info.URL = "gs://rules/a.yaml"
	live := *frozen
	changed := d
	changed.BackgroundInsert = true
	changed.Target = "other.table"
	changed.Batch.MaxFiles = 9
	live.Dest = &config.Destination{ClickHouse: &changed}
	cfg := &Config{}
	cfg.TriggerBucket = "trigger"
	cfg.Rules = []*config.Rule{&live}
	s := &service{config: cfg, fs: fs}
	f := &clickHouseWorkflow{Rule: frozen, StateURL: root, WindowURL: root + "/clickhouse@flow-a_0.win"}
	require.NoError(t, s.workflowCreate(ctx, state+"/destination.json", d))
	var batches []map[string]any
	for i := range 2 {
		name := fmt.Sprintf("p%d.parquet", i)
		f.Sources = append(f.Sources, workflowSource{URL: "gs://source-bucket/a/" + name, Bytes: 100})
		batches = append(batches, map[string]any{"Names": []string{name}, "SourceBytes": 100})
		key := fmt.Sprintf("%s/0/%06d", state, i)
		id := fmt.Sprintf("bqtail-%x", sha256.Sum256([]byte(key)))
		ids = append(ids, id)
		require.NoError(t, fs.Upload(ctx, key+".submitted", 0644, strings.NewReader(id)))
		if i == 0 {
			require.NoError(t, fs.Upload(ctx, key+".written", 0644, strings.NewReader(id)))
		}
	}
	require.NoError(t, s.workflowCreate(ctx, state+"/0/manifest.json", map[string]any{"Destination": d, "Prefix": "a/", "Batches": batches}))
	result, err := s.loadWorkflowClickHouse(ctx, f, d, state)
	require.NoError(t, err)
	require.EqualValues(t, 1, calls.Load())
	require.True(t, result.Destination.BackgroundInsert)
	result.Destination.BackgroundInsert = false
	require.Equal(t, d, result.Destination)
	for i := range 2 {
		ok, e := fs.Exists(ctx, fmt.Sprintf("%s/0/%06d.verified", state, i))
		require.NoError(t, e)
		require.True(t, ok)
	}
}

func TestBackgroundTriggerLifecycle(t *testing.T) {
	ctx := context.Background()
	fs := afs.New()
	s := &service{fs: fs}
	key := "mem://localhost/" + t.Name() + "/clickhouse@flow-test_0.win"
	require.NoError(t, fs.Upload(ctx, key, 0644, strings.NewReader("{}")))
	for _, pending := range []bool{true, false} {
		res := contract.NewResponse("event")
		res.KeepBatchTrigger = pending
		s.OnDone(ctx, &contract.Request{SourceURL: key}, res)
		ok, e := fs.Exists(ctx, key)
		require.NoError(t, e)
		require.Equal(t, pending, ok)
	}
}
