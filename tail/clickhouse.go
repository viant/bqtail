package tail

import (
	"context"
	"fmt"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/viant/afs/file"
	"github.com/viant/afs/option"
	"github.com/viant/afs/url"
	"github.com/viant/bqtail/base"
	"github.com/viant/bqtail/service/clickhouse"
	"github.com/viant/bqtail/shared"
	"github.com/viant/bqtail/tail/batch"
	"github.com/viant/bqtail/tail/config"
)

const verifySuffix = ".verify"

var clickHouseClient = sync.OnceValues(func() (*clickhouse.Client, error) {
	return clickhouse.NewClient(os.Getenv("BQTAIL_CH_USER"), os.Getenv("BQTAIL_CH_PASSWORD"))
})

func isClickHouseTrigger(trigger string) bool {
	name := strings.TrimSuffix(path.Base(trigger), verifySuffix)
	return strings.HasPrefix(name, shared.ClickHouseWindowPrefix) && strings.HasSuffix(name, shared.WindowExt)
}

func (s *service) runClickHouseBatch(ctx context.Context, trigger string) error {
	if seconds, _ := strconv.Atoi(os.Getenv("FUNCTION_TIMEOUT_SEC")); seconds > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(seconds)*time.Second)
		defer cancel()
	} else if _, ok := ctx.Deadline(); !ok {
		return fmt.Errorf("ClickHouse requires FUNCTION_TIMEOUT_SEC or an invocation deadline")
	}
	verify := strings.HasSuffix(trigger, verifySuffix)
	name := strings.TrimSuffix(path.Base(trigger), verifySuffix)
	if url.Scheme(s.config.AsyncTaskURL, "") != "gs" || trigger != url.Join("gs://"+s.config.TriggerBucket, s.config.BatchPrefix, path.Base(trigger)) {
		return fmt.Errorf("unexpected ClickHouse batch trigger location")
	}
	client, err := clickHouseClient()
	if err != nil {
		return err
	}
	state := url.Join(s.config.AsyncTaskURL, "clickhouse-state", name)
	if verify {
		return client.Verify(ctx, s.fs, state)
	}
	// Trigger objects carry only the window name. Load the destination from the task bucket.
	windowURL := url.Join(s.config.AsyncTaskURL, name)
	exists, err := s.fs.Exists(ctx, windowURL, option.NewObjectKind(true))
	if err != nil || !exists {
		return err
	}
	window, err := batch.GetWindow(ctx, windowURL, s.fs)
	if err != nil {
		return err
	}
	if window.ClickHouse == nil || window.ClickHouseWhen == nil || window.Process == nil || window.Source == nil || window.URL != windowURL {
		return fmt.Errorf("invalid ClickHouse batch window")
	}
	if time.Now().Before(window.End.Add(shared.StorageListVisibilityDelayMs * time.Millisecond)) {
		return fmt.Errorf("ClickHouse batch window %s is not due", name)
	}
	list := func() ([]clickhouse.Object, error) {
		rule := &config.Rule{When: *window.ClickHouseWhen, ClickHouse: window.ClickHouse, Batch: &config.Batch{}}
		if err := s.batch.MatchWindowDataURLs(ctx, rule, window); err != nil {
			return nil, err
		}
		objects := make([]clickhouse.Object, len(window.Resources))
		for i, resource := range window.Resources {
			objects[i] = clickhouse.Object{URL: resource.URL, Bytes: resource.Bytes}
		}
		return objects, nil
	}
	if err := client.Process(ctx, s.fs, state, window.Source.URL, *window.ClickHouse, list); err != nil {
		return err
	}
	err = s.fs.Upload(ctx, trigger+verifySuffix, file.DefaultFileOsMode, strings.NewReader("."), option.NewGeneration(true, 0))
	if err != nil && !base.IsPreconditionFailed(err) {
		return err
	}
	if err := s.fs.Delete(ctx, window.URL, option.NewObjectKind(true)); err != nil {
		if exists, checkErr := s.fs.Exists(ctx, window.URL, option.NewObjectKind(true)); checkErr != nil || exists {
			return err
		}
	}
	return nil
}
