package main

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/afs"
	"github.com/viant/afs/option"
	"github.com/viant/afs/storage"
)

type markerStore struct{ afs.Service }

func (f markerStore) Object(ctx context.Context, u string, opts ...storage.Option) (storage.Object, error) {
	for _, o := range opts {
		if g, ok := o.(*option.Generation); ok {
			g.Generation = 1
		}
	}
	return f.Service.Object(ctx, u)
}

func TestRepair(t *testing.T) {
	ctx := context.Background()
	fs := markerStore{afs.New()}
	key := "mem://localhost/reconcile/destination/0/000000"
	defer fs.Delete(ctx, "mem://localhost/reconcile")
	for u, v := range map[string]string{strings.TrimSuffix(key, "000000") + "manifest.json": `{"Destination":{"Target":"default.dest","Cluster":"cjdzl"},"Batches":[{}]}`, key + ".failed": "unknown", key + ".submitted": "attempt"} {
		require.NoError(t, fs.Upload(ctx, u, 0644, strings.NewReader(v)))
	}
	running := true
	deletes := 0
	run := func(ctx context.Context, host, sql string) (string, error) {
		switch {
		case strings.Contains(sql, "engine_full"):
			return "Distributed('cjdzl', '', 'events', cityHash64(n))", nil
		case strings.Contains(sql, "system.clusters"):
			return `{"shard_num":1,"host_name":"node","default_database":"shard_1"}`, nil
		case strings.Contains(sql, "system.processes") && running:
			return "1", nil
		case strings.HasPrefix(sql, "SELECT engine "):
			return "ReplicatedMergeTree", nil
		case strings.HasPrefix(sql, "ALTER"):
			deletes++
			require.Contains(t, sql, "mutations_sync=2")
		}
		return "0", nil
	}
	require.ErrorContains(t, repair(ctx, fs, key, true, run), "still running")
	require.Zero(t, deletes)
	running = false
	require.NoError(t, repair(ctx, fs, key, false, run))
	require.Zero(t, deletes)
	require.NoError(t, repair(ctx, fs, key, true, run))
	require.Equal(t, 1, deletes)
	for suffix, want := range map[string]bool{".failed": false, ".submitted": true, ".recovered-1": true} {
		ok, err := fs.Exists(ctx, key+suffix)
		require.NoError(t, err)
		require.Equal(t, want, ok, suffix)
	}
}
