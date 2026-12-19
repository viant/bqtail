package clickhouse

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/viant/afs"
	"github.com/viant/bqtail/shared"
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
		{"invalid", backgroundResult{Initial: 1, State: "ExceptionBeforeStart", Code: 60}, "rejected"},
		{"success", backgroundResult{Initial: 1, State: "QueryFinish", ReadRows: 10, WrittenRows: 10, Files: 1}, "complete"},
	} {
		t.Run(tc.name, func(t *testing.T) { require.Equal(t, tc.want, b.decide(tc.r, now)) })
	}
	require.Equal(t, "missing or inconsistent query evidence", b.decide(backgroundResult{}, now.Add(11*time.Minute)))
	b.written = true
	require.NotEqual(t, "retry", b.decide(backgroundResult{Initial: 1, State: "ExceptionBeforeStart", Code: 201}, now))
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
	d := Destination{BackgroundInsert: true, Endpoint: server.URL, SourceBucket: "source-bucket", Target: "db.events", Cluster: "poc", ExpectedEngine: "Distributed", IngestionMode: "distributed_read", ImmutableNames: true, Columns: []Column{{Name: "id", Type: "UInt64"}}, Batch: Limits{MaxFiles: 100, MaxBytes: 1 << 30}, InsertSettings: Settings{MaxThreads: 4, MaxInsertThreads: 2, MaxMemoryUsage: 1 << 30, MaxExecutionTime: 60}}
	dirs := [][]Object{nil, {{URL: "gs://source-bucket/b/part.parquet", Bytes: 100}}}
	for i := range 128 {
		dirs[0] = append(dirs[0], Object{URL: fmt.Sprintf("gs://source-bucket/a/%03d.parquet", i), Bytes: 100})
	}
	advance := func() error {
		return c.Advance(ctx, fs, state, d, dirs, shared.ChunkGrant{state + "/0/000000.submitted": true, state + "/0/000001.submitted": true, state + "/1/000000.submitted": true, state + "/0/000001.submitted-2": true})
	}
	require.ErrorIs(t, advance(), ErrPending)
	require.EqualValues(t, 3, inserts.Load())
	require.ErrorIs(t, advance(), ErrPending)
	require.EqualValues(t, 3, inserts.Load())
	require.ErrorIs(t, advance(), ErrPending)
	require.EqualValues(t, 4, inserts.Load())
	require.NoError(t, advance())
	require.NoError(t, advance())
	require.EqualValues(t, 4, inserts.Load())
	require.EqualValues(t, 3, checks.Load())
}

func TestBackgroundRecoveryGrant(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(fmt.Sprintf("legacy=%t", legacy), func(t *testing.T) {
			ctx := context.Background()
			state := "mem://localhost/" + t.Name()
			fs := afs.New()
			defer fs.Delete(ctx, state)
			key, id := chunkKey(state+"/0", 0)
			var inserts atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				switch {
				case strings.HasPrefix(string(body), "SELECT engine_full"):
					fmt.Fprint(w, "Distributed('poc', db, events, rand())")
				case strings.HasPrefix(string(body), "SELECT engine"):
					fmt.Fprint(w, "Distributed")
				case strings.HasPrefix(string(body), "INSERT"):
					inserts.Add(1)
					assert.Equal(t, id+"-2", r.URL.Query().Get("query_id"))
					assert.Empty(t, r.URL.Query().Get("workload"))
					assert.Contains(t, string(body), literal(id))
				default:
					t.Errorf("unexpected SQL %s", body)
				}
			}))
			defer server.Close()
			c, err := NewClient("test", "test")
			require.NoError(t, err)
			c.http = server.Client()
			d := Destination{BackgroundInsert: true, Endpoint: server.URL, SourceBucket: "source-bucket", Target: "db.events", Cluster: "poc", ExpectedEngine: "Distributed", IngestionMode: "distributed_read", ImmutableNames: true, Columns: []Column{{Name: "id", Type: "UInt64"}}, Batch: Limits{MaxFiles: 1, MaxBytes: 1000}, InsertSettings: Settings{MaxThreads: 4, MaxInsertThreads: 1, MaxMemoryUsage: 1 << 30, MaxExecutionTime: 60}}
			dirs := [][]Object{{{URL: "gs://source-bucket/a/a.parquet", Bytes: 100}, {URL: "gs://source-bucket/a/b.parquet", Bytes: 100}}}
			raw, err := json.Marshal(attempt{1, id + "-1", time.Now()})
			require.NoError(t, err)
			if legacy {
				raw = []byte(id)
			}
			for suffix, data := range map[string][]byte{".submitted": raw, ".attempt-1.json": []byte("{}"), ".recovered-1": []byte(id)} {
				ok, err := create(ctx, fs, key+suffix, data)
				require.NoError(t, err)
				require.True(t, ok)
			}
			require.ErrorIs(t, c.Advance(ctx, fs, state, d, dirs, nil), ErrPending)
			require.Zero(t, inserts.Load())
			require.ErrorIs(t, c.Advance(ctx, fs, state, d, dirs, shared.ChunkGrant{key + ".submitted-2": true}), ErrPending)
			require.EqualValues(t, 1, inserts.Load())
			previous, err := fs.DownloadWithURL(ctx, key+".submitted")
			require.NoError(t, err)
			require.Equal(t, raw, previous)
		})
	}
}
