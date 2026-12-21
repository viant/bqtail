package dispatch

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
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
	calls    atomic.Int64
	mu       sync.Mutex
	barrier  *sync.WaitGroup
	age      time.Duration
	versions map[string]int64
}

func local(u string) string {
	return strings.Replace(u, "gs://triggers/", "mem://localhost/triggers/", 1)
}

func (f *grantFS) List(ctx context.Context, u string, opts ...storage.Option) ([]storage.Object, error) {
	f.calls.Add(1)
	return f.Service.List(ctx, u, opts...)
}
func (f *grantFS) Exists(ctx context.Context, u string, opts ...storage.Option) (bool, error) {
	f.calls.Add(1)
	return f.Service.Exists(ctx, u, opts...)
}
func (f *grantFS) DownloadWithURL(ctx context.Context, u string, opts ...storage.Option) ([]byte, error) {
	f.calls.Add(1)
	return f.Service.DownloadWithURL(ctx, u, opts...)
}

func (f *grantFS) Object(ctx context.Context, u string, opts ...storage.Option) (storage.Object, error) {
	f.calls.Add(1)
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
	f.calls.Add(1)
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
	require.Zero(t, fs.versions["gs://triggers/"+t.Name()+"/"+items[0].Name()], "waiting flow should have no trigger")
	require.True(t, old[dirs[1]+"000000.submitted"])
	put(dirs[1]+"000000.submitted", "id")
	fs.age = 59 * time.Second
	require.NoError(t, cycle())
	require.Equal(t, old, read(1))
	fs.age = time.Minute
	require.NoError(t, cycle())
	require.Equal(t, shared.ChunkGrant{dirs[1] + "000001.submitted": true}, read(1))
	require.Zero(t, fs.versions["gs://triggers/"+t.Name()+"/"+items[0].Name()], "waiting flow should have no trigger")
	put(dirs[1]+"000001.submitted", "id")
	require.NoError(t, cycle())
	require.Empty(t, read(1))
	require.Zero(t, fs.versions["gs://triggers/"+t.Name()+"/"+items[0].Name()], "waiting flow should have no trigger")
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
		if i == 0 {
			require.Zero(t, fs.versions["gs://triggers/"+t.Name()+"/"+obj.Name()])
			continue
		}
		raw, err := fs.DownloadWithURL(ctx, "mem://localhost/triggers/"+t.Name()+"/"+obj.Name())
		require.NoError(t, err)
		var g shared.ChunkGrant
		require.NoError(t, json.Unmarshal(raw, &g))
		require.Len(t, g, 8)
		total += len(g)
	}
	require.Equal(t, 32, total)
	// Removing the oldest window alone is insufficient. A terminal flow
	// marker releases all eight unused grants after a dispatcher restart.
	fs.age = time.Minute
	windows = windows[:4]
	cycle := func() shared.ChunkGrant {
		require.NoError(t, (&service{config: cfg, fs: fs}).dispatchClickHouse(ctx, windows))
		if fs.versions["gs://triggers/"+t.Name()+"/"+windows[0].Name()] == 0 {
			return nil
		}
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
			// An incomplete first inventory cannot establish the legacy count.
			// Once initialized, a broken flow must not block an unrelated grant.
			if failure == "list" || failure == "inventory" || failure == "corrupt" {
				s := service{config: cfg, fs: fs}
				require.ErrorContains(t, s.dispatchClickHouse(ctx, events.Items), "flow-bad")
				budget := cfg.AsyncTaskURL + "/clickhouse-state/budget.json"
				require.Zero(t, fs.versions[budget])
				require.Zero(t, fs.versions["gs://triggers/"+t.Name()+"/clickhouse@flow-good_0.win"])
				require.Equal(t, int64(1), fs.versions["gs://triggers/"+t.Name()+"/clickhouse@flow-plain_0.win"])
				require.NoError(t, fs.Upload(ctx, budget, 0644, strings.NewReader("{}")))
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
				require.Zero(t, fs.versions["gs://triggers/"+t.Name()+"/clickhouse@flow-good_0.win"])
				require.Zero(t, fs.versions["gs://triggers/"+t.Name()+"/clickhouse@flow-bad_0.win"])
				require.Empty(t, res.Errors)
				return
			}
			require.Len(t, res.Errors, 1)
			require.Contains(t, res.Errors[0], "flow-bad")
			require.Contains(t, get("good"), "000000.submitted")
		})
	}
}

// Each cycle uses a fresh dispatcher. Only the store survives a restart.
func TestReservationPassCost(t *testing.T) {
	const limit = 8
	var baseline []int64
	for _, n := range []int{100, 1000, 5000} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			ctx := t.Context()
			fs := &grantFS{Service: afs.New(), versions: map[string]int64{}, age: time.Minute}
			cfg := &Config{MaxConcurrentClickHouse: limit}
			cfg.AsyncTaskURL = "mem://localhost/" + t.Name()
			cfg.TriggerBucket = "triggers"
			cfg.BatchPrefix = t.Name()
			defer fs.Delete(ctx, cfg.AsyncTaskURL)
			defer fs.Delete(ctx, "mem://localhost/triggers/"+t.Name())
			root := cfg.AsyncTaskURL + "/clickhouse-state/"
			budget := root + "budget.json"
			put := func(u, v string) { require.NoError(t, fs.Upload(ctx, u, 0644, strings.NewReader(v))) }
			slots := shared.ChunkGrant{}
			items := make([]storage.Object, n)
			key := func(i int) string { return fmt.Sprintf("%sflow-%d/destination/0/000000", root, i) }
			for i := range n {
				name := fmt.Sprintf("clickhouse@flow-%d_0.win", i)
				items[n-1-i] = object.New(cfg.AsyncTaskURL+"/"+name, file.NewInfo(name, 1, 0644, time.Unix(int64(i+1), 0), false, nil), nil)
				if i <= limit+2 {
					put(fmt.Sprintf("%sflow-%d/background/destination.json", root, i), `{"Counts":[1]}`)
					put(strings.TrimSuffix(key(i), "000000")+"manifest.json", "{}")
				}
				if i < limit {
					slots[key(i)+".submitted"] = true
					if i != 1 {
						put(key(i)+".submitted", "legacy")
					}
				}
			}
			data, err := json.Marshal(slots)
			require.NoError(t, err)
			put(budget, string(data))
			var counts []int64
			cycle := func() {
				fs.calls.Store(0)
				require.NoError(t, (&service{config: cfg, fs: fs}).dispatchClickHouse(ctx, items))
				counts = append(counts, fs.calls.Load())
				raw, err := fs.DownloadWithURL(ctx, budget)
				require.NoError(t, err)
				var got shared.ChunkGrant
				require.NoError(t, json.Unmarshal(raw, &got))
				require.Equal(t, slots, got)
			}
			cycle()
			fs.age = 0
			cycle() // A fresh trigger and a grant without a claim still consume their slots.
			put(key(0)+".verified", "ok")
			put(key(limit)+".submitted", "held")
			put(key(limit)+".failed", "held")
			delete(slots, key(0)+".submitted")
			slots[key(limit+1)+".submitted"] = true
			cycle() // Skip a held flow and refill the released slot immediately.
			require.Equal(t, int64(1), fs.versions["gs://triggers/"+t.Name()+"/"+items[n-limit-2].Name()])
			put(key(limit+1)+".submitted", "claim")
			put(key(limit+1)+".verified", "ok")
			delete(slots, key(limit+1)+".submitted")
			slots[key(limit+2)+".submitted"] = true
			cycle()
			t.Logf("flows=%d calls [due, fresh, refill past held, next refill]=%v", n, counts)
			require.Equal(t, []int64{67, 34, 42, 46}, counts)
			if baseline == nil {
				baseline = counts
			}
			require.Equal(t, baseline, counts)
			for _, calls := range counts {
				require.Less(t, calls, int64(12*limit))
			}
		})
	}
}

func TestBootstrapAndRetryGrant(t *testing.T) {
	ctx := t.Context()
	fs := &isolatedStore{grantFS: &grantFS{Service: afs.New(), versions: map[string]int64{}, age: time.Minute}}
	cfg := &Config{MaxConcurrentClickHouse: 1}
	cfg.AsyncTaskURL = "mem://localhost/" + t.Name()
	cfg.TriggerBucket = "triggers"
	cfg.BatchPrefix = t.Name()
	defer fs.Delete(ctx, cfg.AsyncTaskURL)
	defer fs.Delete(ctx, "mem://localhost/triggers/"+t.Name())
	root := cfg.AsyncTaskURL + "/clickhouse-state/"
	put := func(u, v string) { require.NoError(t, fs.Upload(ctx, u, 0644, strings.NewReader(v))) }
	var items []storage.Object
	for i, flow := range []string{"plain", "new", "legacy"} {
		name := "clickhouse@flow-" + flow + "_0.win"
		items = append(items, object.New(cfg.AsyncTaskURL+"/"+name, file.NewInfo(name, 1, 0644, time.Unix(int64(i+1), 0), false, nil), nil))
		if flow != "plain" {
			put(root+"flow-"+flow+"/background/destination.json", `{"Counts":[1]}`)
			put(root+"flow-"+flow+"/destination/0/manifest.json", "{}")
		}
	}
	key := root + "flow-legacy/destination/0/000000"
	put(key+".submitted", "bare-id")
	cycle := func(want string) {
		require.NoError(t, (&service{config: cfg, fs: fs}).dispatchClickHouse(ctx, items))
		data, err := fs.DownloadWithURL(ctx, root+"budget.json")
		require.NoError(t, err)
		require.JSONEq(t, fmt.Sprintf(`{"%s":true}`, want), string(data))
	}
	cycle(key + ".submitted")
	trigger := "gs://triggers/" + t.Name() + "/"
	require.Equal(t, int64(1), fs.versions[trigger+items[0].Name()])
	require.Zero(t, fs.versions[trigger+items[1].Name()])
	put(key+".attempt-1.json", `{"Outcome":"retry"}`)
	cycle(root + "flow-new/destination/0/000000.submitted")
	put(root+"flow-new/destination/0/000000.verified", "ok")
	cycle(key + ".submitted-2")
	data, err := fs.DownloadWithURL(ctx, local(trigger+items[2].Name()))
	require.NoError(t, err)
	require.JSONEq(t, fmt.Sprintf(`{"%s.submitted-2":true}`, key), string(data))
}

// Virtual time keeps concurrent descriptor reads in flight together. Only
// overlap and the resulting grants are asserted, never elapsed time.
type waitingStore struct {
	*grantFS
	inFlight, peak, reads atomic.Int32
}

func (f *waitingStore) List(ctx context.Context, u string, opts ...storage.Option) ([]storage.Object, error) {
	if strings.HasSuffix(u, "/background") {
		f.reads.Add(1)
		n := f.inFlight.Add(1)
		defer f.inFlight.Add(-1)
		for old := f.peak.Load(); old < n && !f.peak.CompareAndSwap(old, n); old = f.peak.Load() {
		}
		if strings.HasSuffix(u, "/flow-0/background") {
			time.Sleep(2 * time.Second) // The oldest candidate completes last.
		} else {
			time.Sleep(time.Second)
		}
	}
	return f.grantFS.List(ctx, u, opts...)
}

func TestWaitingFlowBatches(t *testing.T) {
	for _, tc := range []struct {
		name                                      string
		held, free, chunks, eligible, reads, peak int
	}{
		{"held prefix", 25, 1, 1, 1, 26, 12},
		{"oldest first", 0, 3, 1, 6, 3, 3},
		{"full mid batch", 0, 3, 2, 6, 3, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				fs := &waitingStore{grantFS: &grantFS{Service: afs.New(), versions: map[string]int64{}}}
				cfg := &Config{MaxConcurrentClickHouse: tc.free}
				cfg.AsyncTaskURL = "mem://localhost/" + t.Name()
				cfg.TriggerBucket = "triggers"
				cfg.BatchPrefix = t.Name()
				defer fs.Delete(ctx, cfg.AsyncTaskURL)
				defer fs.Delete(ctx, "mem://localhost/triggers/"+t.Name())
				root := cfg.AsyncTaskURL + "/clickhouse-state/"
				put := func(u, v string) { require.NoError(t, fs.Upload(ctx, u, 0644, strings.NewReader(v))) }
				put(root+"budget.json", "{}")
				items := make([]storage.Object, tc.held+tc.eligible)
				want := shared.ChunkGrant{}
				for i := range items {
					flow := fmt.Sprintf("flow-%d", i)
					name := "clickhouse@" + flow + "_0.win"
					items[len(items)-1-i] = object.New(cfg.AsyncTaskURL+"/"+name, file.NewInfo(name, 1, 0644, time.Unix(int64(i+1), 0), false, nil), nil)
					put(root+flow+"/background/destination.json", fmt.Sprintf(`{"Counts":[%d]}`, tc.chunks))
					dir := root + flow + "/destination/0/"
					put(dir+"manifest.json", "{}")
					if i < tc.held {
						put(dir+"000000.submitted", "claim")
						put(dir+"000000.failed", "held")
						continue
					}
					for j := 0; j < tc.chunks && len(want) < tc.free; j++ {
						want[fmt.Sprintf("%s%06d.submitted", dir, j)] = true
					}
				}
				fs.calls.Store(0)
				require.NoError(t, (&service{config: cfg, fs: fs}).dispatchClickHouse(ctx, items))
				t.Logf("calls=%d descriptor reads=%d peak=%d", fs.calls.Load(), fs.reads.Load(), fs.peak.Load())
				require.EqualValues(t, tc.peak, fs.peak.Load())
				require.EqualValues(t, tc.reads, fs.reads.Load())
				raw, err := fs.DownloadWithURL(ctx, root+"budget.json")
				require.NoError(t, err)
				var got shared.ChunkGrant
				require.NoError(t, json.Unmarshal(raw, &got))
				require.Equal(t, want, got)
				published := shared.ChunkGrant{}
				for _, obj := range items {
					trigger := "gs://triggers/" + t.Name() + "/" + obj.Name()
					if fs.versions[trigger] == 0 {
						continue
					}
					raw, err := fs.DownloadWithURL(ctx, local(trigger))
					require.NoError(t, err)
					var grant shared.ChunkGrant
					require.NoError(t, json.Unmarshal(raw, &grant))
					require.NotEmpty(t, grant)
					for key := range grant {
						published[key] = true
					}
				}
				require.Equal(t, want, published)
			})
		})
	}
}
