package dispatch

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/viant/afs"
	"github.com/viant/afs/file"
	"github.com/viant/afs/object"
	"github.com/viant/afs/option"
	"github.com/viant/afs/storage"
	"github.com/viant/bqtail/dispatch/contract"
	"github.com/viant/bqtail/dispatch/project"
	"github.com/viant/bqtail/shared"
	"google.golang.org/api/googleapi"
)

// Map trigger writes to memory. Force both dispatchers to reach the first
// conditional budget write before either can commit it.
type grantFS struct {
	afs.Service
	mu       sync.Mutex
	barrier  *sync.WaitGroup
	age      time.Duration
	versions map[string]int64
}

func local(u string) string {
	return strings.Replace(u, "gs://triggers/", "mem://localhost/triggers/", 1)
}

func (f *grantFS) Object(ctx context.Context, u string, opts ...storage.Option) (storage.Object, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	o, e := f.Service.Object(ctx, local(u), opts...)
	if e != nil || o == nil {
		return nil, &googleapi.Error{Code: 404}
	}
	for _, opt := range opts {
		if g, ok := opt.(*option.Generation); ok {
			g.Generation = f.versions[u]
		}
	}
	if strings.HasPrefix(u, "gs://triggers/") {
		return object.New(u, file.NewInfo(o.Name(), 1, 0644, time.Now().Add(-f.age), false, nil), nil), nil
	}
	return o, nil
}

func (f *grantFS) Upload(ctx context.Context, u string, m os.FileMode, r io.Reader, opts ...storage.Option) error {
	if strings.HasSuffix(u, "budget.json") && f.barrier != nil {
		f.barrier.Done()
		f.barrier.Wait()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, opt := range opts {
		if g, ok := opt.(*option.Generation); ok && g.Generation != f.versions[u] {
			return &googleapi.Error{Code: 412}
		}
	}
	f.versions[u]++
	e := f.Service.Upload(ctx, local(u), m, r)
	if e != nil && strings.Contains(e.Error(), "412") {
		return &googleapi.Error{Code: 412}
	}
	return e
}

func TestChunkGrants(t *testing.T) {
	ctx := context.Background()
	fs := &grantFS{Service: afs.New(), versions: map[string]int64{}}
	cfg := &Config{MaxConcurrentClickHouse: 2}
	cfg.AsyncTaskURL = "mem://localhost/" + t.Name()
	cfg.TriggerBucket = "triggers"
	cfg.BatchPrefix = t.Name()
	defer fs.Delete(ctx, cfg.AsyncTaskURL)
	defer fs.Delete(ctx, "mem://localhost/triggers/"+t.Name())
	put := func(u, v string) { require.NoError(t, fs.Upload(ctx, u, 0644, strings.NewReader(v))) }
	var items []storage.Object
	var dirs []string
	for i, id := range []string{"new", "old"} {
		name := "clickhouse@flow-" + id + "_0.win"
		root := cfg.AsyncTaskURL + "/clickhouse-state/flow-" + id
		put(root+"/background/destination.json", `{"Counts":[3],"MaxChunksPerPass":2}`)
		dirs = append(dirs, root+"/destination/0/")
		put(dirs[i]+"manifest.json", "{}")
		items = append(items, object.New(cfg.AsyncTaskURL+"/"+name, file.NewInfo(name, 1, 0644, time.Now().Add(-time.Duration(i)*time.Hour), false, nil), nil))
	}
	cycle := func() error { return (&service{fs: fs, config: cfg}).dispatchClickHouse(ctx, items) }
	read := func(i int) shared.ChunkGrant {
		data, err := fs.DownloadWithURL(ctx, "mem://localhost/triggers/"+t.Name()+"/"+items[i].Name())
		require.NoError(t, err)
		g := shared.ChunkGrant{}
		require.NoError(t, json.Unmarshal(data, &g))
		return g
	}
	fs.barrier = new(sync.WaitGroup)
	fs.barrier.Add(2)
	results := make(chan error, 2)
	for range 2 {
		go func() { results <- cycle() }()
	}
	for range 2 {
		require.NoError(t, <-results)
	}
	fs.barrier = nil
	old := read(1)
	require.Len(t, old, 2)
	require.Empty(t, read(0))
	require.True(t, old[dirs[1]+"000000.submitted"])
	put(dirs[1]+"000000.submitted", "id")
	fs.age = 59 * time.Second
	require.NoError(t, cycle())
	require.Equal(t, old, read(1))
	fs.age = time.Minute
	require.NoError(t, cycle())
	require.Equal(t, shared.ChunkGrant{dirs[1] + "000001.submitted": true}, read(1))
	require.Empty(t, read(0))
	put(dirs[1]+"000001.submitted", "id")
	require.NoError(t, cycle())
	require.Empty(t, read(1))
	require.Empty(t, read(0))
	put(dirs[1]+"000000.verified", "yes")
	put(dirs[1]+"000001.failed", "unknown")
	require.NoError(t, cycle())
	require.Len(t, read(1), 1)
	require.Len(t, read(0), 1)
	put(dirs[1]+"000002.submitted", "id")
	put(dirs[1]+"000002.verified", "yes")
	items = items[:1]
	require.NoError(t, cycle())
	require.Len(t, read(0), 2)
	// A held attempt must be explicitly cleared before granting its successor.
	key := dirs[0] + "000000"
	put(key+".submitted", "id")
	put(key+".attempt-1.json", `{"Outcome":"possible partial write"}`)
	put(key+".failed", "held")
	put(key+".recovered-1", "cleared")
	require.NoError(t, cycle())
	require.False(t, read(0)[key+".submitted-2"])
	require.NoError(t, fs.Delete(ctx, key+".failed"))
	put(dirs[0]+"000002.verified", "yes")
	require.NoError(t, cycle())
	require.True(t, read(0)[key+".submitted-2"])
	cfg.ClickHouseRepublishInSec = 15
	s := &service{config: cfg}
	require.Equal(t, 15*time.Second, s.interval(true))
	require.Equal(t, 30*time.Minute, s.interval(false))
}

func TestBackgroundExplicitBudget(t *testing.T) {
	ctx := context.Background()
	fs := &grantFS{Service: afs.New(), versions: map[string]int64{}}
	cfg := &Config{MaxConcurrentClickHouse: 32}
	cfg.AsyncTaskURL = "mem://localhost/" + t.Name()
	cfg.TriggerBucket = "triggers"
	cfg.BatchPrefix = t.Name()
	defer fs.Delete(ctx, cfg.AsyncTaskURL)
	defer fs.Delete(ctx, "mem://localhost/triggers/"+t.Name())
	var windows []storage.Object
	for i, id := range []string{"e", "d", "c", "b", "a"} {
		root := cfg.AsyncTaskURL + "/clickhouse-state/flow-" + id
		require.NoError(t, fs.Upload(ctx, root+"/background/destination.json", 0644, strings.NewReader(`{"Counts":[10]}`)))
		require.NoError(t, fs.Upload(ctx, root+"/destination/0/manifest.json", 0644, strings.NewReader("{}")))
		name := "clickhouse@flow-" + id + "_0.win"
		windows = append(windows, object.New(cfg.AsyncTaskURL+"/"+name, file.NewInfo(name, 1, 0644, time.Now().Add(-time.Duration(i)*time.Hour), false, nil), nil))
	}
	require.NoError(t, (&service{config: cfg, fs: fs}).dispatchClickHouse(ctx, windows))
	total := 0
	for i, obj := range windows {
		raw, err := fs.DownloadWithURL(ctx, "mem://localhost/triggers/"+t.Name()+"/"+obj.Name())
		require.NoError(t, err)
		var g shared.ChunkGrant
		require.NoError(t, json.Unmarshal(raw, &g))
		if i == 0 {
			require.Empty(t, g)
		} else {
			require.Len(t, g, 8)
		}
		total += len(g)
	}
	require.Equal(t, 32, total)
	// Removing the oldest window alone is insufficient. A terminal flow
	// marker releases all eight unused grants after a dispatcher restart.
	fs.age = time.Minute
	windows = windows[:4]
	cycle := func() shared.ChunkGrant {
		require.NoError(t, (&service{config: cfg, fs: fs}).dispatchClickHouse(ctx, windows))
		raw, err := fs.DownloadWithURL(ctx, "mem://localhost/triggers/"+t.Name()+"/"+windows[0].Name())
		require.NoError(t, err)
		var grants shared.ChunkGrant
		require.NoError(t, json.Unmarshal(raw, &grants))
		return grants
	}
	require.Empty(t, cycle())
	require.NoError(t, fs.Upload(ctx, cfg.AsyncTaskURL+"/clickhouse-state/flow-a/done", 0644, strings.NewReader("validation failed")))
	require.Len(t, cycle(), 8)
	require.Len(t, cycle(), 8)
}

type isolatedStore struct {
	*grantFS
	failure string
}

func (f *isolatedStore) List(ctx context.Context, u string, opts ...storage.Option) ([]storage.Object, error) {
	switch {
	case strings.Contains(u, "flow-plain/background"):
		return nil, &googleapi.Error{Code: 404}
	case strings.Contains(u, "flow-plain/destination"):
		return nil, fmt.Errorf("ordinary window reached marker inventory")
	case f.failure == "list" && strings.Contains(u, "flow-bad/background"),
		f.failure == "inventory" && strings.Contains(u, "flow-bad/destination/0"):
		return nil, fmt.Errorf("list failed")
	}
	return f.Service.List(ctx, u, opts...)
}
func (f *isolatedStore) Upload(ctx context.Context, u string, m os.FileMode, r io.Reader, opts ...storage.Option) error {
	if f.failure == "conflict" && strings.HasSuffix(u, "budget.json") {
		return &googleapi.Error{Code: 412}
	}
	if f.failure == "publish" && strings.HasSuffix(u, "flow-bad_0.win") {
		return fmt.Errorf("publish failed")
	}
	return f.grantFS.Upload(ctx, u, m, r, opts...)
}

func TestWindowErrorIsolation(t *testing.T) {
	for _, failure := range []string{"corrupt", "inventory", "list", "publish", "conflict"} {
		t.Run(failure, func(t *testing.T) {
			ctx := context.Background()
			fs := &isolatedStore{grantFS: &grantFS{Service: afs.New(), versions: map[string]int64{}}, failure: failure}
			cfg := &Config{MaxConcurrentClickHouse: 32}
			cfg.AsyncTaskURL = "mem://localhost/" + t.Name()
			cfg.TriggerBucket = "triggers"
			cfg.BatchPrefix = t.Name()
			defer fs.Delete(ctx, cfg.AsyncTaskURL)
			defer fs.Delete(ctx, "mem://localhost/triggers/"+t.Name())
			events := project.New(shared.ClickHouseWindowPrefix)
			for _, id := range []string{"bad", "plain", "good"} {
				name := "clickhouse@flow-" + id + "_0.win"
				events.Items = append(events.Items, object.New(cfg.AsyncTaskURL+"/"+name, file.NewInfo(name, 1, 0644, time.Unix(1, 0), false, nil), nil))
				if id == "plain" {
					continue
				}
				dir := cfg.AsyncTaskURL + "/clickhouse-state/flow-" + id
				data := `{"Counts":[1]}`
				if failure == "corrupt" && id == "bad" {
					data = "{"
				}
				require.NoError(t, fs.Upload(ctx, dir+"/background/destination.json", 0644, strings.NewReader(data)))
				require.NoError(t, fs.Upload(ctx, dir+"/destination/0/manifest.json", 0644, strings.NewReader("{}")))
			}
			res := contract.NewResponse()
			var wg sync.WaitGroup
			wg.Add(1)
			s := service{config: cfg, fs: fs}
			s.dispatchEvents(ctx, &wg, res, events, project.ScheduleBatches{})
			get := func(id string) string {
				body, err := fs.DownloadWithURL(ctx, "mem://localhost/triggers/"+t.Name()+"/clickhouse@flow-"+id+"_0.win")
				require.NoError(t, err)
				return string(body)
			}
			require.Equal(t, ".", get("plain"))
			if failure == "conflict" {
				require.Empty(t, res.Errors)
				return
			}
			require.Len(t, res.Errors, 1)
			require.Contains(t, res.Errors[0], "flow-bad")
			require.Contains(t, get("good"), "000000.submitted")
		})
	}
}
