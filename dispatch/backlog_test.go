package dispatch

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/viant/afs"
	"github.com/viant/afs/file"
	"github.com/viant/afs/object"
	"github.com/viant/afs/storage"
	"github.com/viant/bqtail/dispatch/contract"
	"github.com/viant/bqtail/dispatch/project"
	"github.com/viant/bqtail/shared"
	"google.golang.org/api/googleapi"
)

type dispatchStorage struct {
	afs.Service
	items     []storage.Object
	listDelay time.Duration
	started   chan string
	release   chan struct{}
	fail      map[string]error
	mu        sync.Mutex
	copied    []string
	deleted   []string
}

func (f *dispatchStorage) add(name string, modified time.Time) {
	info := file.NewInfo(name, 1, file.DefaultFileOsMode, modified, false, nil)
	f.items = append(f.items, object.New("gs://dispatch/Tasks/"+name, info, nil))
}

func (f *dispatchStorage) List(context.Context, string, ...storage.Option) ([]storage.Object, error) {
	time.Sleep(f.listDelay)
	return f.items, nil
}

func (f *dispatchStorage) Upload(ctx context.Context, location string, _ os.FileMode, _ io.Reader, _ ...storage.Option) error {
	if !strings.HasSuffix(location, shared.WindowExtScheduled) {
		return nil // performance journal
	}
	if f.started != nil {
		f.started <- path.Base(location)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-f.release:
		}
	}
	return f.fail[path.Base(location)]
}

func (f *dispatchStorage) Copy(_ context.Context, _, target string, _ ...storage.Option) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.copied = append(f.copied, target)
	return nil
}

func (f *dispatchStorage) Delete(_ context.Context, location string, _ ...storage.Option) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = append(f.deleted, path.Base(location))
	return nil
}

func TestBigQueryBatchDispatchBacklog(t *testing.T) {
	const slots = batchDispatchConcurrency + 2
	fs := &dispatchStorage{started: make(chan string, 200), release: make(chan struct{})}
	now := time.Now()
	// Exercise the orphan-schedule sweep in the same cycle. It must never
	// delete an unscheduled .win or race cleanup of a paired .wis.
	old := now.Add(-25 * time.Hour)
	// The oldest windows belong to the tables listed last.
	for i := 0; i < 100; i++ {
		fs.add(fmt.Sprintf("project:table%03d_%d.win", i, 1000-i), old)
	}
	fs.add("project:expired_1.win", old)
	fs.add("project:expired_1.wis", old)
	fs.add("project:recent_2.win", old)
	fs.add("project:recent_2.wis", now)
	fs.add(fmt.Sprintf("project:future_%d.win", now.Add(time.Hour).Unix()), now)

	s := &service{fs: fs, config: &Config{MaxConcurrentLoad: slots + 1}}
	s.config.TriggerBucket = "trigger"
	s.config.BatchPrefix = shared.BatchPrefix
	response := contract.NewResponse()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.dispatchCycle(ctx, response) }()

	// Require real overlap, and require the cycle to wait for its outstanding work.
	for i := 0; i < batchDispatchConcurrency; i++ {
		select {
		case <-fs.started:
		case <-done:
			t.Fatal("cycle returned before the blocked copies finished")
		case <-ctx.Done():
			t.Fatal("schedule creation was serialized")
		}
	}
	close(fs.release)
	require.NoError(t, <-done)
	require.Empty(t, response.Errors)
	require.Len(t, response.Batched, slots)
	require.Equal(t, slots, response.Performance["project/batching"].Running.LoadJobs)
	var expected []string
	for i := 100 - slots; i < 100; i++ {
		expected = append(expected, fmt.Sprintf("gs://trigger/_batch_/project:table%03d_%d.win", i, 1000-i))
	}
	require.ElementsMatch(t, expected, fs.copied)
	require.Equal(t, []string{"project:expired_1.win", "project:expired_1.wis"}, fs.deleted)
}

func TestBigQueryScheduleConflictAndFailure(t *testing.T) {
	failure := errors.New("schedule unavailable")
	fs := &dispatchStorage{fail: map[string]error{
		"project:claimed_1.wis": &googleapi.Error{Code: 412},
		"project:failed_2.wis":  failure,
	}}
	for _, name := range []string{"project:claimed_1.win", "project:failed_2.win", "project:pending_3.win"} {
		fs.add(name, time.Now())
	}
	s := &service{fs: fs, config: &Config{}}
	s.config.TriggerBucket = "trigger"
	s.config.BatchPrefix = shared.BatchPrefix
	events := project.New("project/batching")
	events.Items = fs.items
	err := s.dispatchBatchEvents(context.Background(), contract.NewResponse(), events, project.NewRegistry().ScheduleBatches)
	require.ErrorIs(t, err, failure)
	require.Equal(t, []string{"gs://trigger/_batch_/project:pending_3.win"}, fs.copied)
}

func TestBigQueryBatchCancellation(t *testing.T) {
	fs := &dispatchStorage{started: make(chan string, 100), release: make(chan struct{})}
	for i := 0; i < 100; i++ {
		fs.add(fmt.Sprintf("project:table_%d.win", i), time.Now())
	}
	s := &service{fs: fs, config: &Config{}}
	events := project.New("project/batching")
	events.Items = fs.items
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- s.dispatchBatchEvents(ctx, contract.NewResponse(), events, project.NewRegistry().ScheduleBatches)
	}()
	select {
	case <-fs.started:
		cancel()
	case <-ctx.Done():
		t.Fatal("no marker creation started")
	}
	require.ErrorIs(t, <-done, context.Canceled)
	require.Empty(t, fs.copied)
	require.Less(t, len(fs.started), batchDispatchConcurrency)
}

func TestDispatchPollInterval(t *testing.T) {
	t.Setenv("FUNCTION_TIMEOUT_SEC", "")
	for _, tc := range []struct {
		name      string
		listDelay time.Duration
		interval  time.Duration
		idle      bool
		failure   error
	}{
		{name: "fast batch", listDelay: time.Second, interval: 3 * time.Second},
		{name: "slow batch", listDelay: 5 * time.Second, interval: 5 * time.Second},
		{name: "idle", listDelay: 5 * time.Second, interval: 8 * time.Second, idle: true},
		{name: "failed", listDelay: 5 * time.Second, interval: 8 * time.Second, failure: errors.New("storage unavailable")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				fs := &dispatchStorage{listDelay: tc.listDelay}
				if !tc.idle {
					fs.add("project:table_1.win", time.Now())
				}
				if tc.failure != nil {
					fs.fail = map[string]error{"project:table_1.wis": tc.failure}
				}
				s := &service{fs: fs, config: &Config{}}
				s.config.TriggerBucket = "trigger"
				s.config.BatchPrefix = shared.BatchPrefix
				var ends []time.Time
				s.SetCycleHook(func(end time.Time) {
					ends = append(ends, end)
					if len(ends) == 2 {
						cancel()
					}
				})
				s.Dispatch(ctx)
				require.Len(t, ends, 2)
				require.Equal(t, tc.interval, ends[1].Sub(ends[0]))
			})
		})
	}
}

type blockedClickHouseStore struct {
	*dispatchStorage
	releaseCH chan struct{}
	passes    chan struct{}
}

func (f *blockedClickHouseStore) Object(context.Context, string, ...storage.Option) (storage.Object, error) {
	return nil, &googleapi.Error{Code: 404}
}

func (f *blockedClickHouseStore) List(ctx context.Context, u string, opts ...storage.Option) ([]storage.Object, error) {
	if !strings.HasSuffix(u, "/background") {
		return f.dispatchStorage.List(ctx, u, opts...)
	}
	f.passes <- struct{}{}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-f.releaseCH:
		return nil, errors.New("ClickHouse storage unavailable")
	}
}

func TestContinuousClickHouseDoesNotBlockBigQuery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fs := &blockedClickHouseStore{&dispatchStorage{}, make(chan struct{}), make(chan struct{}, 3)}
		fs.add("project:table_1.win", time.Unix(1, 0))
		fs.add("clickhouse@flow-test_0.win", time.Unix(1, 0))
		s := &service{fs: fs, config: &Config{MaxConcurrentClickHouse: 32}}
		s.config.AsyncTaskURL = "gs://dispatch/Tasks"
		s.config.TriggerBucket = "trigger"
		ctx := WithIndependentClickHouse(t.Context())
		cycle := func() {
			res := contract.NewResponse()
			require.NoError(t, s.dispatchCycle(ctx, res))
			synctest.Wait()
			require.Empty(t, res.Errors)
			require.Len(t, res.Batched, 1)
		}
		cycle()
		cycle()
		require.Len(t, fs.passes, 1)
		close(fs.releaseCH)
		synctest.Wait()
		cycle()
		require.Len(t, fs.passes, 2)
		require.Len(t, fs.copied, 3)
	})
}
