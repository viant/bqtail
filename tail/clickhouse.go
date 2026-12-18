package tail

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/viant/afs/option"
	"github.com/viant/afs/url"
	"github.com/viant/bqtail/service/clickhouse"
	"github.com/viant/bqtail/shared"
	"github.com/viant/bqtail/tail/batch"
)

var clickHouseClient = sync.OnceValues(func() (*clickhouse.Client, error) {
	return clickhouse.NewClient(os.Getenv("BQTAIL_CH_USER"), os.Getenv("BQTAIL_CH_PASSWORD"))
})

func isClickHouseTrigger(trigger string) bool {
	name := strings.TrimSuffix(path.Base(trigger), ".verify")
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
	name := path.Base(trigger)
	if url.Scheme(s.config.AsyncTaskURL, "") != "gs" || trigger != url.Join("gs://"+s.config.TriggerBucket, s.config.BatchPrefix, name) {
		return fmt.Errorf("unexpected ClickHouse batch trigger location")
	}
	if strings.HasSuffix(name, ".verify") {
		return fmt.Errorf("unsupported legacy ClickHouse verification trigger; reconcile the original pilot batch")
	}
	windowURL := url.Join(s.config.AsyncTaskURL, name)
	data, err := s.fs.DownloadWithURL(ctx, windowURL)
	if err != nil {
		if exists, checkErr := s.fs.Exists(ctx, windowURL, option.NewObjectKind(true)); checkErr == nil && !exists {
			return nil
		}
		return err
	}
	var envelope workflowTrigger
	if err := json.Unmarshal(data, &envelope); err != nil {
		return err
	}
	if envelope.WorkflowVersion != 0 {
		return s.runWorkflow(ctx, envelope)
	}
	var window batch.Window
	if err := json.Unmarshal(data, &window); err != nil {
		return err
	}
	if window.WorkflowRule == nil || window.WorkflowRule.Batch == nil {
		return fmt.Errorf("unsupported legacy ClickHouse window; reconcile it and use Dest.ClickHouse")
	}
	if window.Process == nil || window.Source == nil || window.URL != windowURL {
		return fmt.Errorf("invalid ClickHouse window context")
	}
	if time.Now().Before(window.End.Add(shared.StorageListVisibilityDelayMs * time.Millisecond)) {
		return fmt.Errorf("ClickHouse window is not due")
	}
	rule := window.WorkflowRule
	rule.Batch.Init()
	// Multi-path windows must stop accepting new directories before listing.
	// A single directory is fixed by the window key and can stay open until
	// startWorkflow persists the exact source generations.
	if rule.Batch.MultiPath {
		if err := s.sealWorkflowWindow(ctx, window.URL); err != nil {
			return err
		}
	}
	if err := s.batch.MatchWindowDataURLs(ctx, rule, &window); err != nil {
		return err
	}
	return s.startWorkflow(ctx, rule, window.Process, &window)
}
