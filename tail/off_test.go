package tail

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/viant/afs"
	"github.com/viant/afs/storage"
	"github.com/viant/bqtail/base"
	"github.com/viant/bqtail/service/clickhouse"
	"github.com/viant/bqtail/tail/config"
)

type syncCallStore struct {
	afs.Service
	calls []string
}

func (f *syncCallStore) List(ctx context.Context, u string, o ...storage.Option) ([]storage.Object, error) {
	f.calls = append(f.calls, "list "+u)
	if u == "gs://rules" {
		return nil, fmt.Errorf("rule reload unavailable")
	}
	return f.Service.List(ctx, u, o...)
}
func (f *syncCallStore) Exists(ctx context.Context, u string, o ...storage.Option) (bool, error) {
	f.calls = append(f.calls, "exists "+u)
	return f.Service.Exists(ctx, u, o...)
}
func (f *syncCallStore) DownloadWithURL(ctx context.Context, u string, o ...storage.Option) ([]byte, error) {
	f.calls = append(f.calls, "read "+u)
	return f.Service.DownloadWithURL(ctx, u, o...)
}
func (f *syncCallStore) Upload(ctx context.Context, u string, m os.FileMode, r io.Reader, o ...storage.Option) error {
	f.calls = append(f.calls, "write "+u)
	return f.Service.Upload(ctx, u, m, r, o...)
}

func TestSyncOffStorage(t *testing.T) {
	ctx := context.Background()
	root := "mem://localhost/" + t.Name()
	state := root + "/destination"
	dir := state + "/0"
	key := dir + "/000000"
	id := fmt.Sprintf("bqtail-%x", sha256.Sum256([]byte(key)))
	fs := &syncCallStore{Service: afs.New()}
	defer fs.Delete(ctx, root)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		switch sql := string(raw); {
		case strings.HasPrefix(sql, "SELECT engine_full"):
			fmt.Fprint(w, "Distributed('poc', db, events, rand())")
		case strings.HasPrefix(sql, "SELECT engine"):
			fmt.Fprint(w, "Distributed")
		case strings.HasPrefix(sql, "INSERT"):
			if r.URL.Query().Get("run_query_in_background") != "" {
				t.Error("unexpected background INSERT")
			}
		case strings.HasPrefix(sql, "SELECT _ingest_batch_id"):
			fmt.Fprintf(w, `{"rows":1,"data":[{"batch_id":"%s","paths":["source-bucket/a/p.parquet"]}]}`, id)
		default:
			t.Errorf("unexpected SQL %s", sql)
		}
	}))
	defer srv.Close()
	oldClient, oldHTTP := clickHouseClient, http.DefaultTransport
	defer func() { clickHouseClient = oldClient; http.DefaultTransport = oldHTTP }()
	http.DefaultTransport = srv.Client().Transport
	clickHouseClient = func() (*clickhouse.Client, error) { return clickhouse.NewClient("test", "test") }
	d := clickhouse.Destination{Endpoint: srv.URL, SourceBucket: "source-bucket", Target: "db.events", Cluster: "poc", ExpectedEngine: "Distributed", IngestionMode: "distributed_read", ImmutableNames: true, Columns: []clickhouse.Column{{Name: "id", Type: "UInt64"}}, Batch: clickhouse.Limits{MaxFiles: 1, MaxBytes: 1000}, InsertSettings: clickhouse.Settings{MaxThreads: 4, MaxInsertThreads: 1, MaxMemoryUsage: 1 << 30, MaxExecutionTime: 60}}
	rule := &config.Rule{Dest: &config.Destination{ClickHouse: &d}}
	rule.Info.URL = "gs://rules/a.yaml"
	cfg := &Config{}
	cfg.Rules = []*config.Rule{rule}
	cfg.Loader = base.NewLoader("gs://rules", time.Minute, fs, nil, nil)
	s := service{config: cfg, fs: fs, cfs: fs}
	f := &clickHouseWorkflow{Rule: rule, StateURL: root, Sources: []workflowSource{{URL: "gs://source-bucket/a/p.parquet", Bytes: 100}}}
	frozen, err := json.Marshal(d)
	require.NoError(t, err)
	dest := state + "/destination.json"
	require.NoError(t, fs.Service.Upload(ctx, dest, 0644, strings.NewReader(string(frozen))))
	_, err = s.loadWorkflowClickHouse(ctx, f, d, state)
	require.NoError(t, err)
	manifest := dir + "/manifest.json"
	require.Equal(t, []string{"exists " + dest, "read " + dest, "exists " + manifest, "write " + manifest,
		"exists " + key + ".written", "exists " + key + ".submitted", "write " + key + ".submitted", "write " + key + ".written",
		"read " + manifest, "list " + dir, "write " + key + ".verified", "read " + manifest}, fs.calls)
}
