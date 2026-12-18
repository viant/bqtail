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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/viant/afs"
	"github.com/viant/afs/option"
	"github.com/viant/afs/storage"
)

func TestVerifyChunkAcceptsEscapedPaths(t *testing.T) {
	const bucket = "source-bucket"
	const prefix = "forecasting-index/ready/fact/audience_event_v1/batch-1/"
	names := make([]string, 192)
	paths := make([]string, len(names))
	for i := range names {
		names[i] = fmt.Sprintf("part-%012d.parquet", i)
		paths[i] = bucket + "/" + prefix + names[i]
	}
	state := "mem://localhost/" + t.Name()
	key, id := chunkKey(state, 0)
	jsonBody, err := json.Marshal(map[string]any{"rows": 1, "data": []any{map[string]any{"batch_id": id, "paths": paths}}})
	require.NoError(t, err)
	body := strings.ReplaceAll(string(jsonBody), "/", `\/`) + "\n"
	require.Greater(t, len(body), len(jsonBody)+128)

	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(body))
	}))
	defer server.Close()
	client, err := NewClient("test-user", "test-password")
	require.NoError(t, err)
	client.http = server.Client()

	ctx := context.Background()
	fs := afs.New()
	prepareVerification(t, fs, server.URL, state, prefix, []chunk{{Names: names}})
	require.NoError(t, client.Verify(ctx, fs, state))
	verified, err := fs.Exists(ctx, key+".verified", option.NewObjectKind(true))
	require.NoError(t, err)
	require.True(t, verified)
}

type verifyFS struct {
	afs.Service
	listCalls, existsCalls int
}

func (f *verifyFS) List(ctx context.Context, location string, opts ...storage.Option) ([]storage.Object, error) {
	f.listCalls++
	return f.Service.List(ctx, location, opts...)
}

func (f *verifyFS) Exists(ctx context.Context, location string, opts ...storage.Option) (bool, error) {
	f.existsCalls++
	return f.Service.Exists(ctx, location, opts...)
}

func TestVerifyGroupsAndResumes(t *testing.T) {
	ctx := context.Background()
	state := "mem://localhost/" + t.Name()
	fs := &verifyFS{Service: afs.New()}
	batches := make([]chunk, maxVerifyChunks+1)
	ids := make([]string, len(batches))
	for i := range batches {
		batches[i].Names = []string{fmt.Sprintf("part-%03d.parquet", i)}
		_, ids[i] = chunkKey(state, i)
	}
	var calls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		sql, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		assert.Contains(t, string(sql), "WHERE _ingest_batch_id IN (")
		assert.Contains(t, string(sql), "GROUP BY _ingest_batch_id")
		assert.Equal(t, "0", r.URL.Query().Get("skip_unavailable_shards"))
		assert.Equal(t, "0", r.URL.Query().Get("optimize_skip_unused_shards"))
		assert.Equal(t, "4", r.URL.Query().Get("max_threads"))
		start, end := 0, maxVerifyChunks
		if n > 1 {
			start, end = maxVerifyChunks, len(batches)
		}
		assert.Equal(t, end-start, strings.Count(string(sql), "'bqtail-"))
		assert.Equal(t, ids[start]+"-verify", r.URL.Query().Get("query_id"))
		if n == 2 {
			w.Header().Set("X-ClickHouse-Exception-Code", "159")
			w.WriteHeader(http.StatusRequestTimeout)
			return
		}
		var rows []map[string]any
		for i := end - 1; i >= start; i-- {
			assert.Contains(t, string(sql), literal(ids[i]))
			rows = append(rows, map[string]any{"batch_id": ids[i], "paths": []string{"source-bucket/feed/" + batches[i].Names[0]}})
		}
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"rows": len(rows), "data": rows}))
	}))
	defer server.Close()
	client, err := NewClient("test-user", "test-password")
	require.NoError(t, err)
	client.http = server.Client()
	prepareVerification(t, fs, server.URL, state, "feed/", batches)
	lastKey, lastID := chunkKey(state, maxVerifyChunks)
	require.NoError(t, fs.Delete(ctx, lastKey+".written"))
	require.ErrorContains(t, client.Verify(ctx, fs, state), "no durable INSERT acknowledgement")
	require.Zero(t, calls.Load())
	_, err = create(ctx, fs, lastKey+".written", []byte(lastID))
	require.NoError(t, err)
	require.ErrorContains(t, client.Verify(ctx, fs, state), "HTTP 408")
	require.EqualValues(t, 2, calls.Load())
	require.NoError(t, client.Verify(ctx, fs, state))
	require.EqualValues(t, 3, calls.Load())
	require.NoError(t, client.Verify(ctx, fs, state))
	require.EqualValues(t, 3, calls.Load())
	require.Equal(t, 4, fs.listCalls)
	require.Zero(t, fs.existsCalls)
}

func TestVerifyRejectsIncompleteOrMisassignedCoverage(t *testing.T) {
	for _, tc := range []struct{ name, body, expected string }{
		{"swapped", `{"rows":2,"data":[{"batch_id":"ID0","paths":["source-bucket/b.parquet"]},{"batch_id":"ID1","paths":["source-bucket/a.parquet"]}]}`, "unexpected ClickHouse source"},
		{"duplicate", `{"rows":2,"data":[{"batch_id":"ID0","paths":[]},{"batch_id":"ID0","paths":[]}]}`, "duplicate"},
		{"unknown", `{"rows":1,"data":[{"batch_id":"other","paths":[]}]}`, "unexpected"},
		{"missing", `{"rows":0,"data":[]}`, "missing frozen GCS generation"},
		{"incomplete", `{"rows":2,"data":[]}`, "incomplete"},
		{"truncated", `{"rows":2,"data":[`, "decode ClickHouse coverage"},
		{"exception", `{"rows":0,"data":[],"exception":"internal failure"}`, "incomplete"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			state := "mem://localhost/" + t.Name()
			key, id0 := chunkKey(state, 0)
			_, id1 := chunkKey(state, 1)
			body := strings.NewReplacer("ID0", id0, "ID1", id1).Replace(tc.body)
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, body)
			}))
			defer server.Close()
			fs := afs.New()
			client, err := NewClient("test-user", "test-password")
			require.NoError(t, err)
			client.http = server.Client()
			prepareVerification(t, fs, server.URL, state, "", []chunk{{Names: []string{"a.parquet"}}, {Names: []string{"b.parquet"}}})
			require.ErrorContains(t, client.Verify(ctx, fs, state), tc.expected)
			ok, err := fs.Exists(ctx, key+".verified", option.NewObjectKind(true))
			require.NoError(t, err)
			require.False(t, ok)
		})
	}
}

func prepareVerification(t *testing.T, fs afs.Service, endpoint, state, prefix string, batches []chunk) {
	t.Helper()
	d := Destination{
		Endpoint: endpoint, Target: "ci_event.fact", SourceBucket: "source-bucket",
		ExpectedEngine: "Distributed", ImmutableNames: true, Columns: []Column{{Name: "id", Type: "UInt64"}},
		Batch:          Limits{MaxFiles: 192, MaxBytes: 1 << 30},
		InsertSettings: Settings{MaxThreads: 8, MaxInsertThreads: 2, MaxMemoryUsage: 1 << 30, MaxExecutionTime: 60},
	}
	raw, err := json.Marshal(manifest{Destination: d, Prefix: prefix, Batches: batches})
	require.NoError(t, err)
	ctx := context.Background()
	t.Cleanup(func() { require.NoError(t, fs.Delete(ctx, state)) })
	_, err = create(ctx, fs, state+"/manifest.json", raw)
	require.NoError(t, err)
	for i := range batches {
		key, id := chunkKey(state, i)
		_, err = create(ctx, fs, key+".written", []byte(id))
		require.NoError(t, err)
	}
}
