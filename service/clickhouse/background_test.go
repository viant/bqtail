package clickhouse

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/viant/afs"
	"github.com/viant/afs/storage"
	"github.com/viant/bqtail/shared"
	"google.golang.org/api/googleapi"
)

func TestBackgroundRecovery(t *testing.T) {
	now := time.Now()
	b := backgroundChunk{names: []string{"part.parquet"}, attempt: attempt{Number: 1, Submitted: now}}
	for _, tc := range []struct {
		name string
		r    backgroundResult
		want string
	}{
		{"missing", backgroundResult{}, "pending"},
		{"running", backgroundResult{Running: 1}, "pending"},
		{"late shard", backgroundResult{Initial: 1, State: "QueryFinish", ReadRows: 10, WrittenRows: 10}, "pending"},
		{"partial", backgroundResult{Initial: 1, State: "ExceptionWhileProcessing", ShardRows: 10}, "possible partial write"},
		{"unknown zero", backgroundResult{Initial: 1, State: "ExceptionWhileProcessing"}, "possible partial write"},
		{"quota", backgroundResult{Initial: 1, State: "ExceptionBeforeStart", Code: 201}, "retry"},
		{"shard wrote", backgroundResult{Initial: 1, State: "ExceptionBeforeStart", Code: 201, ShardRows: 1}, "rejected"},
		{"invalid", backgroundResult{Initial: 1, State: "ExceptionBeforeStart", Code: 60}, "rejected"},
		{"success", backgroundResult{Initial: 1, State: "QueryFinish", ReadRows: 10, WrittenRows: 10, Files: 1}, "complete"},
	} {
		t.Run(tc.name, func(t *testing.T) { require.Equal(t, tc.want, b.decide(tc.r, now)) })
	}
	require.Equal(t, "missing or inconsistent query evidence", b.decide(backgroundResult{}, now.Add(11*time.Minute)))
	b.written = true
	require.NotEqual(t, "retry", b.decide(backgroundResult{Initial: 1, State: "ExceptionBeforeStart", Code: 201}, now))
}

func backgroundTestDestination(endpoint string) Destination {
	return Destination{BackgroundInsert: true, Endpoint: endpoint, SourceBucket: "source-bucket", Target: "db.events", Cluster: "poc", ExpectedEngine: "Distributed", IngestionMode: "distributed_read", ImmutableNames: true, Columns: []Column{{Name: "id", Type: "UInt64"}}, Batch: Limits{MaxFiles: 100, MaxBytes: 1 << 30}, InsertSettings: Settings{MaxThreads: 4, MaxInsertThreads: 2, MaxMemoryUsage: 1 << 30, MaxExecutionTime: 60}}
}

func TestBackgroundAdvance(t *testing.T) {
	ctx := context.Background()
	state := "mem://localhost/" + t.Name()
	fs := afs.New()
	defer fs.Delete(ctx, state)
	var inserts, checks atomic.Int32
	_, id := chunkKey(state+"/0", 0)
	_, second := chunkKey(state+"/0", 1)
	_, third := chunkKey(state+"/1", 0)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		sql := string(raw)
		q := r.URL.Query()
		switch {
		case strings.HasPrefix(sql, "SELECT engine_full"):
			fmt.Fprint(w, "Distributed('poc', db, events, rand())")
		case strings.HasPrefix(sql, "SELECT engine"):
			fmt.Fprint(w, "Distributed")
		case strings.HasPrefix(sql, "INSERT"):
			inserts.Add(1)
			assert.Equal(t, "1", q.Get("run_query_in_background"))
			assert.Empty(t, q.Get("wait_end_of_query"))
			assert.Empty(t, q.Get("workload"))
			assert.Equal(t, "1", q.Get("distributed_foreground_insert"))
			assert.Contains(t, sql, literal(strings.TrimSuffix(strings.TrimSuffix(q.Get("query_id"), "-1"), "-2")))
			if q.Get("query_id") == id+"-1" {
				w.WriteHeader(502)
			}
		case strings.Contains(sql, "system.query_log"):
			assert.Empty(t, q.Get("workload"))
			assert.Contains(t, sql, "system.processes")
			assert.NotContains(t, sql, "_source_path")
			n := checks.Add(1)
			if n <= 2 {
				w.Header().Set("X-ClickHouse-Exception-Code", []string{"497", "201"}[n-1])
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			n -= 2
			rows := []backgroundResult{}
			if n == 2 {
				rows = []backgroundResult{{ID: id + "-1", Initial: 1, State: "QueryFinish", ReadRows: 200, WrittenRows: 200, Files: 100}, {ID: second + "-1", Initial: 1, State: "ExceptionBeforeStart", Code: 201}, {ID: third + "-1", Running: 1}}
			} else if n == 3 {
				assert.Contains(t, sql, second+"-2")
				assert.NotContains(t, sql, id+"-1")
				rows = []backgroundResult{{ID: second + "-2", Initial: 1, State: "QueryFinish", ReadRows: 56, WrittenRows: 56, Files: 28}, {ID: third + "-1", Initial: 1, State: "QueryFinish", ReadRows: 2, WrittenRows: 2, Files: 1}}
			}
			json.NewEncoder(w).Encode(map[string]any{"rows": len(rows), "data": rows})
		default:
			t.Errorf("unexpected SQL: %.120s", sql)
		}
	}))
	defer server.Close()
	c, err := NewClient("test", "test")
	require.NoError(t, err)
	c.http = server.Client()
	d := backgroundTestDestination(server.URL)
	dirs := [][]Object{nil, {{URL: "gs://source-bucket/b/part.parquet", Bytes: 100}}}
	for i := range 128 {
		dirs[0] = append(dirs[0], Object{URL: fmt.Sprintf("gs://source-bucket/a/%03d.parquet", i), Bytes: 100})
	}
	advance := func() error {
		return c.Advance(ctx, fs, state, d, dirs, shared.ChunkGrant{state + "/0/000000.submitted": true, state + "/0/000001.submitted": true, state + "/1/000000.submitted": true, state + "/0/000001.submitted-2": true})
	}
	require.ErrorIs(t, advance(), ErrPending)
	require.EqualValues(t, 3, inserts.Load())
	require.ErrorContains(t, advance(), `exception "497"`)
	require.ErrorIs(t, advance(), ErrPending) // status 201, no new attempt
	require.EqualValues(t, 3, inserts.Load())
	require.ErrorIs(t, advance(), ErrPending)
	require.EqualValues(t, 3, inserts.Load())
	require.ErrorIs(t, advance(), ErrPending)
	require.EqualValues(t, 4, inserts.Load())
	require.NoError(t, advance())
	require.NoError(t, advance())
	require.EqualValues(t, 4, inserts.Load())
	require.EqualValues(t, 5, checks.Load())
}

// The memory backend returns plain text for a create-only conflict.
// Match the typed error GCS returns when the previous decision already exists.
type claimFS struct{ afs.Service }

func (f claimFS) Upload(ctx context.Context, u string, m os.FileMode, r io.Reader, opts ...storage.Option) error {
	err := f.Service.Upload(ctx, u, m, r, opts...)
	if err != nil && strings.HasPrefix(err.Error(), "precondition failed: 412") {
		return &googleapi.Error{Code: http.StatusPreconditionFailed}
	}
	return err
}

func TestBackgroundLegacyRetryAndManualClearance(t *testing.T) {
	for _, manual := range []bool{false, true} {
		t.Run(fmt.Sprintf("manual=%t", manual), func(t *testing.T) {
			ctx := context.Background()
			state := "mem://localhost/" + t.Name()
			fs := claimFS{afs.New()}
			defer fs.Delete(ctx, state)
			key, id := chunkKey(state+"/0", 0)
			var inserts atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				raw, _ := io.ReadAll(r.Body)
				sql := string(raw)
				switch {
				case strings.Contains(sql, "system.query_log"):
					result := backgroundResult{ID: id, Initial: 1, State: "ExceptionBeforeStart", Code: 201}
					if strings.Contains(sql, literal(id+"-2")) {
						result = backgroundResult{ID: id + "-2", Running: 1}
					} else {
						assert.Contains(t, sql, literal(id))
						if manual {
							result.State = "ExceptionWhileProcessing"
							result.ShardRows = 10
						}
					}
					json.NewEncoder(w).Encode(map[string]any{"rows": 1, "data": []backgroundResult{result}})
				case strings.HasPrefix(sql, "SELECT engine_full"):
					fmt.Fprint(w, "Distributed('poc', db, events, rand())")
				case strings.HasPrefix(sql, "SELECT engine"):
					fmt.Fprint(w, "Distributed")
				case strings.HasPrefix(sql, "INSERT"):
					inserts.Add(1)
					assert.Equal(t, id+"-2", r.URL.Query().Get("query_id"))
					assert.Contains(t, sql, literal(id))
				default:
					t.Errorf("unexpected SQL %.100s", sql)
				}
			}))
			defer server.Close()
			c, err := NewClient("test", "test")
			require.NoError(t, err)
			c.http = server.Client()
			d := backgroundTestDestination(server.URL)
			dirs := [][]Object{{{URL: "gs://source-bucket/a/a.parquet", Bytes: 100}}}
			put := func(path string) {
				ok, err := create(ctx, fs, key+path, []byte(id))
				require.NoError(t, err)
				require.True(t, ok)
			}
			put(".submitted")
			advance := func(g shared.ChunkGrant) error { return c.Advance(ctx, fs, state, d, dirs, g) }
			grant := shared.ChunkGrant{key + ".submitted-2": true}
			if manual {
				require.ErrorIs(t, advance(nil), ErrPending)
				reason, err := fs.DownloadWithURL(ctx, key+".failed")
				require.NoError(t, err)
				require.Equal(t, "possible partial write", string(reason))
				put(".recovered-1")
				require.ErrorIs(t, advance(grant), ErrPending)
				require.NoError(t, fs.Delete(ctx, key+".failed"))
			}
			require.ErrorIs(t, advance(nil), ErrPending)
			require.Zero(t, inserts.Load())
			require.ErrorIs(t, advance(grant), ErrPending)
			require.ErrorIs(t, advance(grant), ErrPending)
			require.EqualValues(t, 1, inserts.Load())
			original, err := fs.DownloadWithURL(ctx, key+".submitted")
			require.NoError(t, err)
			require.Equal(t, id, string(original))
		})
	}
}
