package dispatch

import (
	"context"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/viant/afs"
	"github.com/viant/afs/file"
	"github.com/viant/afs/object"
	"github.com/viant/afs/storage"
	"github.com/viant/bqtail/dispatch/contract"
	"github.com/viant/bqtail/shared"
	"google.golang.org/api/googleapi"
)

type offCycleStore struct {
	afs.Service
	delay time.Duration
	items []storage.Object
	calls []string
}

func (f *offCycleStore) record(method, u string) {
	if f.delay > 0 {
		time.Sleep(f.delay)
	}
	f.calls = append(f.calls, method+" "+u)
}
func (f *offCycleStore) List(_ context.Context, u string, _ ...storage.Option) ([]storage.Object, error) {
	f.record("List", u)
	return f.items, nil
}
func (f *offCycleStore) Object(_ context.Context, u string, _ ...storage.Option) (storage.Object, error) {
	f.record("Object", u)
	return nil, &googleapi.Error{Code: 404}
}
func (f *offCycleStore) Upload(_ context.Context, u string, _ os.FileMode, r io.Reader, _ ...storage.Option) error {
	f.record("Upload", u)
	return nil
}

func offCycle(t testing.TB, n int, delay time.Duration) time.Duration {
	t.Helper()
	f := &offCycleStore{delay: delay}
	cfg := &Config{}
	cfg.ProjectID = "test"
	cfg.AsyncTaskURL = "gs://tasks/open"
	cfg.TriggerBucket = "trigger"
	cfg.BatchPrefix = "batch"
	cfg.JournalURL = "gs://journal"
	want := []string{"List " + cfg.AsyncTaskURL}
	for i := range n {
		name := fmt.Sprintf("clickhouse@flow-%06d_0.win", i)
		f.items = append(f.items, object.New(cfg.AsyncTaskURL+"/"+name, file.NewInfo(name, 1, 0644, time.Unix(1, 0), false, nil), nil))
		trigger := "gs://trigger/batch/" + name
		want = append(want, "Object "+trigger, "Upload "+trigger)
	}
	want = append(want, "Upload gs://journal/"+shared.PerformanceFile)
	s := service{config: cfg, fs: f}
	res := contract.NewResponse()
	start := time.Now()
	err := s.dispatchCycle(context.Background(), res)
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.Empty(t, res.Errors)
	require.Equal(t, want, f.calls)
	return elapsed
}
func TestDispatchOffStorage(t *testing.T) { offCycle(t, 3, 0) }
func BenchmarkDispatchOff(b *testing.B) {
	for _, n := range []int{100, 1000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			var total time.Duration
			for range b.N {
				total += offCycle(b, n, time.Millisecond)
			}
			b.ReportMetric(float64(total.Microseconds())/1000/float64(b.N), "ms/cycle")
		})
	}
}
