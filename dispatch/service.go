package dispatch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/viant/afs"
	"github.com/viant/afs/file"
	"github.com/viant/afs/option"
	astorage "github.com/viant/afs/storage"
	"github.com/viant/afs/url"
	"github.com/viant/bqtail/base"
	"github.com/viant/bqtail/dispatch/contract"
	"github.com/viant/bqtail/dispatch/project"
	"github.com/viant/bqtail/service/batch"
	"github.com/viant/bqtail/service/bq"
	"github.com/viant/bqtail/service/secret"
	"github.com/viant/bqtail/service/slack"
	"github.com/viant/bqtail/service/storage"
	"github.com/viant/bqtail/shared"
	"github.com/viant/bqtail/sortable"
	"github.com/viant/bqtail/stage/activity"
	"github.com/viant/bqtail/task"
	"github.com/viant/toolbox"
	"golang.org/x/sync/errgroup"
	"google.golang.org/api/bigquery/v2"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var thinkTime = 1500 * time.Millisecond
var maxBqJobListLoopback = 6 * time.Hour
var dispatchCycleSlot = make(chan struct{}, 1)
var errDispatchBudget = errors.New("dispatch budget exhausted")

// Service represents event service
type Service interface {
	Dispatch(ctx context.Context) *contract.Response
	Config() *Config
	// SetCycleHook registers a callback invoked after every successful dispatch
	// cycle, with the wall-clock time the cycle completed. Intended for liveness
	// probes / heartbeats. Must be called before Dispatch is invoked. Pass nil
	// to clear. Safe to leave unset.
	SetCycleHook(hook func(time.Time))
}

type service struct {
	task.Registry
	lastCheck *time.Time
	config    *Config
	fs        afs.Service
	bq        bq.Service
	cycleHook func(time.Time)
}

// SetCycleHook registers a per-cycle completion callback. See Service.SetCycleHook.
func (s *service) SetCycleHook(hook func(time.Time)) {
	s.cycleHook = hook
}

// Config returns service config
func (s *service) Config() *Config {
	return s.config
}

// BQService returns bq service
func (s *service) BQService() bq.Service {
	return s.bq
}

func (s *service) Init(ctx context.Context) error {
	err := s.config.Init(ctx, s.fs)
	if err != nil {
		return err
	}
	slackService := slack.New(s.config.Region, s.config.ProjectID, s.fs, secret.New(), s.config.SlackCredentials)
	slack.InitRegistry(s.Registry, slackService)
	bqService, err := bigquery.NewService(ctx)
	if err != nil {
		return err
	}
	s.bq = bq.New(bqService, s.Registry, s.config.ProjectID, s.fs, s.config.Config)
	bq.InitRegistry(s.Registry, s.bq)

	batch.InitRegistry(s.Registry, batch.New(s.fs, s.Registry))
	storage.InitRegistry(s.Registry, storage.New(s.fs))
	return err
}

// Dispatch dispatched BigQuery event
func (s *service) Dispatch(ctx context.Context) *contract.Response {
	response := contract.NewResponse()
	defer response.SetTimeTaken(response.Started)
	err := s.dispatch(ctx, response)
	if err != nil {
		response.SetIfError(err)
	}
	return response
}

// Dispatch dispatched BigQuery event
func (s *service) dispatch(ctx context.Context, response *contract.Response) error {
	timeInSec := toolbox.AsInt(os.Getenv("FUNCTION_TIMEOUT_SEC"))
	if timeInSec > 0 {
		budget := time.Duration(timeInSec) * time.Second
		timeoutDuration := min(s.config.TimeToLive(), budget-min(thinkTime, budget/2))
		fmt.Printf("running with timeout %s\n", timeoutDuration)
		var cancelFunc context.CancelFunc
		ctx, cancelFunc = context.WithTimeoutCause(ctx, timeoutDuration, errDispatchBudget)
		defer cancelFunc()
	} else {
		fmt.Println("running in continuous mode")
	}

	for ctx.Err() == nil {
		// A storage retry can still be unwinding on a warm instance after the previous request returned.
		select {
		case dispatchCycleSlot <- struct{}{}:
		case <-ctx.Done():
			return dispatchContextErr(ctx)
		}
		// Storage retries may outlive the context. Keep their state separate from the HTTP response.
		cycle := contract.NewResponse()
		done := make(chan error, 1)
		go func() {
			defer func() {
				if cause := recover(); cause != nil {
					err := fmt.Errorf("dispatch cycle panic: %v", cause)
					cycle.AddError(err)
					done <- err
				}
				<-dispatchCycleSlot
			}()
			done <- s.dispatchCycle(ctx, cycle)
		}()
		select {
		case <-ctx.Done():
			cycle.Lock()
			failure := cycle.Error
			cycle.UnLock()
			if failure != "" {
				return errors.New(failure)
			}
			return dispatchContextErr(ctx)
		case err := <-done:
			if err != nil {
				if isDispatchCancellation(ctx, err) {
					return dispatchContextErr(ctx)
				}
				return err
			}
		}
		// Count work toward the poll interval only for a busy, successful
		// cycle. The aggregate response may retain errors from earlier cycles.
		delay := 2 * thinkTime
		if len(cycle.Batched) > 0 && cycle.Error == "" {
			delay -= time.Since(cycle.Started)
		}
		cycle.Started = response.Started
		cycle.Cycles = response.Cycles + 1
		cycle.GetCount += response.GetCount
		if cycle.BatchCount == 0 {
			cycle.BatchCount = response.BatchCount
		}
		if cycle.ListTime == "" {
			cycle.ListTime = response.ListTime
		}
		if cycle.Error == "" && response.Error != "" {
			cycle.Status, cycle.Error = response.Status, response.Error
		}
		*response = *cycle

		if s.cycleHook != nil {
			s.cycleHook(time.Now())
		}
		if delay > 0 {
			select {
			case <-time.After(delay):
			case <-ctx.Done():
			}
		}
	}
	return dispatchContextErr(ctx)
}

type clickHousePassKey struct{}

// WithIndependentClickHouse gives the continuous CLI one in-flight pass
// across cycles and Dispatch restarts. Request-scoped callers still wait.
func WithIndependentClickHouse(ctx context.Context) context.Context {
	return context.WithValue(ctx, clickHousePassKey{}, new(atomic.Bool))
}

func (s *service) dispatchCycle(ctx context.Context, response *contract.Response) error {
	registry, err := s.listProjectEvents(ctx)
	if err != nil {
		if !isDispatchCancellation(ctx, err) {
			response.AddError(err)
		}
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	listed := time.Now()
	groups := registry.Events()
	var work sync.WaitGroup
	busy, _ := ctx.Value(clickHousePassKey{}).(*atomic.Bool)
	for _, events := range groups {
		fmt.Printf("Processing: %v:%v %v\n", events.Region, events.ProjectID, len(events.Items))
		if busy != nil && events.ProjectID == shared.ClickHouseWindowPrefix && s.config.MaxConcurrentClickHouse > 0 {
			// A busy pass owns its snapshot. The next cycle lists fresh windows.
			if busy.CompareAndSwap(false, true) {
				go func() {
					defer busy.Store(false)
					if err := s.dispatchClickHouse(ctx, events.Items); err != nil && !isDispatchCancellation(ctx, err) {
						fmt.Printf("ClickHouse dispatch failed: %v\n", err)
					}
				}()
			}
			continue
		}
		work.Add(1)
		go s.dispatchEvents(ctx, &work, response, events, registry.ScheduleBatches)
	}
	work.Add(1)
	s.cleanupScheduled(ctx, registry.ScheduleBatches, &work)
	work.Wait()
	if ctx.Err() != nil {
		return nil
	}
	dispatched := time.Now()
	if err := s.logPerformance(ctx, response); err != nil {
		shared.LogF("%v\n", err)
	}
	shared.LogF("dispatch cycle groups=%d batches=%d list_ms=%d dispatch_ms=%d journal_ms=%d\n",
		len(groups), len(response.Batched), listed.Sub(response.Started).Milliseconds(),
		dispatched.Sub(listed).Milliseconds(), time.Since(dispatched).Milliseconds())
	for _, events := range groups {
		shared.LogF("%v\n", events.Performance)
	}
	return nil
}

func (s *service) cleanupScheduled(ctx context.Context, schedules project.ScheduleBatches, wg *sync.WaitGroup) {
	defer wg.Done()
	now := time.Now()
	count := 0
	for k, event := range schedules.Scheduled {
		if ctx.Err() != nil {
			return
		}
		if age := now.Sub(event.ModTime()); age > 24*time.Hour {
			batchURL := strings.TrimSuffix(k, shared.WindowExtScheduled) + shared.WindowExt
			if !schedules.HasBatch(batchURL) {
				_ = s.fs.Delete(ctx, k)
				count++
			}
		}
	}
	if count > 0 {
		fmt.Printf("cleared schedules: %v\n", count)
	}
}

func (s *service) listProjectEvents(ctx context.Context) (*project.Registry, error) {
	registry := project.NewRegistry()
	// Exclude batch location and workflow state directories before AFS
	// materializes an object and URL for every prefix in the task bucket.
	events, err := s.fs.List(ctx, s.config.AsyncTaskURL, option.Match(func(_ string, info os.FileInfo) bool {
		return !info.IsDir() || strings.HasPrefix(info.Name(), shared.TempProjectPrefix)
	}))
	if err != nil {
		return nil, err
	}
	addEvents(s.config.ProjectID, events, registry)
	waitGroup := sync.WaitGroup{}
	for i, obj := range events {
		if obj.IsDir() && strings.HasPrefix(obj.Name(), shared.TempProjectPrefix) {
			waitGroup.Add(1)
			go func(i int) {
				defer waitGroup.Done()
				event := events[i]
				projectRegion := event.Name()[len(shared.TempProjectPrefix):]
				projectEvents, err := s.fs.List(ctx, event.URL())
				if err != nil {
					return
				}
				addEvents(projectRegion, projectEvents, registry)
			}(i)
		}
	}
	waitGroup.Wait()
	return registry, nil
}

func addEvents(projectID string, events []astorage.Object, registry *project.Registry) {
	for i, event := range events {
		if event.IsDir() {
			continue
		}
		if path.Ext(event.Name()) == shared.WindowExt {
			if strings.HasPrefix(event.Name(), shared.ClickHouseWindowPrefix) {
				registry.Add(shared.ClickHouseWindowPrefix, event)
				continue
			}
			destProject := extractBatchDestProject(event)
			if destProject == "" {
				destProject = projectID
			}
			if destProject == "" {
				destProject = projectID
			}
			registry.Add(destProject+"/batching", events[i])
			registry.AddBatch(events[i])
			continue
		}
		if path.Ext(event.Name()) == shared.WindowExtScheduled {
			registry.AddScheduled(events[i])
			continue
		}
		registry.Add(projectID, events[i])
	}
}

func extractBatchDestProject(event astorage.Object) string {
	URL := event.URL()
	if index := strings.Index(URL, "/Tasks/"); index != -1 {
		batchProject := URL[index+7:]
		if index := strings.Index(batchProject, ":"); index != -1 {
			if batchProject = batchProject[:index]; batchProject != "" {
				return batchProject
			}
		}
		if index := strings.Index(batchProject, "."); index != -1 {
			if batchProject = batchProject[:index]; batchProject != "" {
				return batchProject
			}
		}
	}
	return ""
}

func (s *service) dispatchEvents(ctx context.Context, waitGroup *sync.WaitGroup, response *contract.Response, projectEvents *project.Events, batches project.ScheduleBatches) {
	defer waitGroup.Done()
	if projectEvents.ProjectID == shared.ClickHouseWindowPrefix && s.config.MaxConcurrentClickHouse > 0 {
		if err := s.dispatchClickHouse(ctx, projectEvents.Items); err != nil && !isDispatchCancellation(ctx, err) {
			response.AddError(err)
		}
		return
	}
	if projectEvents.ProjectID == shared.ClickHouseWindowPrefix {
		for _, item := range projectEvents.Items {
			if ctx.Err() != nil {
				return
			}
			due, err := dueWindow(item, time.Now())
			if due != nil {
				err = s.publishClickHouseWindow(ctx, item)
			}
			if err != nil && !isDispatchCancellation(ctx, err) {
				response.AddError(err)
			}
		}
		return
	}
	if len(projectEvents.Items) == 0 {
		return
	}
	// addEvents puts windows and BigQuery job records in separate groups.
	var err error
	if path.Ext(projectEvents.Items[0].Name()) == shared.WindowExt {
		err = s.dispatchBatchEvents(ctx, response, projectEvents, batches)
	} else {
		err = s.dispatchBqEvents(ctx, response, projectEvents)
	}
	if err != nil && !isDispatchCancellation(ctx, err) && !IsNotFound(err) {
		response.AddError(err)
		return
	}
	response.Merge(projectEvents.Performance)
}

func (s *service) logPerformance(ctx context.Context, response *contract.Response) error {
	if deadline, ok := ctx.Deadline(); ok {
		deadline = deadline.Add(-thinkTime)
		if !time.Now().Before(deadline) {
			return nil
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	URL := url.Join(s.config.JournalURL, shared.PerformanceFile)
	JSON, err := json.Marshal(response.Performance)
	if err != nil {
		return err
	}
	err = s.fs.Upload(ctx, URL, file.DefaultFileOsMode, bytes.NewReader(JSON))
	return err
}

func (s *service) filterCandidate(response *contract.Response, objects []astorage.Object, action string) map[string][]astorage.Object {
	var result = make(map[string][]astorage.Object, 0)
	for i, object := range objects {
		if object.IsDir() || path.Ext(object.Name()) == shared.WindowExt || path.Ext(object.Name()) == shared.WindowExtScheduled {
			continue
		}
		if response.Jobs.Has(object.URL()) {
			continue
		}

		age := time.Now().Sub(objects[i].ModTime())
		//if just create skip to next
		if age < thinkTime {
			continue
		}
		jobID := JobID(s.Config().AsyncTaskURL, object.URL())
		stageInfo := activity.Parse(jobID)
		if stageInfo.Action != action {
			continue
		}
		if _, ok := result[stageInfo.DestTable]; !ok {
			result[stageInfo.DestTable] = []astorage.Object{}
		}
		result[stageInfo.DestTable] = append(result[stageInfo.DestTable], objects[i])
	}
	return result
}

func (s *service) notifyDoneProcesses(ctx context.Context, events *project.Events, response *contract.Response, jobsByID *jobs) {
	waitGroup := &sync.WaitGroup{}
	for i, object := range events.Items {
		if ctx.Err() != nil {
			break
		}
		if object.IsDir() || path.Ext(object.Name()) == shared.WindowExt || path.Ext(object.Name()) == shared.WindowExtScheduled {
			continue
		}

		age := time.Now().Sub(events.Items[i].ModTime())
		//if just create skip to next
		if age < thinkTime {
			continue
		}
		if response.Jobs.Has(object.URL()) {
			continue
		}
		jobID := JobID(s.Config().AsyncTaskURL, object.URL())
		var state string
		listJob := jobsByID.get(jobID)
		if listJob != nil {
			state = listJob.State
		} else {
			response.Lock()
			response.GetCount++
			response.UnLock()
			job, err := s.bq.GetJob(ctx, events.Region, events.ProjectID, jobID)
			if err != nil || job == nil {
				events.NoFound++
				continue
			}
			if job.Status != nil {
				state = job.Status.State
			}
		}

		switch strings.ToUpper(state) {
		case shared.DoneState:
			break
		default:
			events.AddEvent(state, jobID)
			continue
		}
		stageInfo := events.AddDispatch(jobID)
		if !s.canNotify(stageInfo.Action, events.Performance) {
			events.AddThrottled(jobID)
			continue
		}
		job := contract.NewJob(jobID, object.URL(), state)

		waitGroup.Add(1)
		go func(job *contract.Job) {
			defer waitGroup.Done()
			if err := s.notify(ctx, job, events); err == nil {
				response.Jobs.Add(job)
			} else if !isDispatchCancellation(ctx, err) {
				response.AddError(err)
			}
		}(job)
	}
	waitGroup.Wait()
}

func (s *service) canNotify(action string, perf *contract.Performance) bool {
	if action == shared.ActionQuery {
		return s.config.MaxConcurrentSQL == 0 || s.config.MaxConcurrentSQL > perf.ActiveQueryCount()+1
	}
	if action == shared.ActionLoad {
		return s.config.MaxConcurrentLoad == 0 || s.config.MaxConcurrentLoad > perf.ActiveLoadCount()+1
	}
	return true
}

func (s *service) dispatchBqEvents(ctx context.Context, response *contract.Response, events *project.Events) error {
	var jobsByID = newJobs()
	stepDuration := 10 * time.Minute
	maxCreated := time.Now()
	minCreated := maxCreated.Add(-stepDuration)
	perf := events.Performance
	if len(events.Items) == 0 {
		return nil
	}
	sorted := sortable.NewObjects(events.Items, sortable.ByModTime)
	events.Items = sorted.Elements
	minListTime := sorted.Elements[len(sorted.Elements)-1].ModTime()

	//if the oldest event is more then maxBqJobListLoopback, cap it
	if minListTime.Before(time.Now().Add(-maxBqJobListLoopback)) {
		minListTime = time.Now().Add(-maxBqJobListLoopback)
	}
	startTime := time.Now()
	waitGroup := &sync.WaitGroup{}
	var firstError sync.Once
	var err error
	for {
		waitGroup.Add(1)
		go func(minCreated, maxCreated time.Time) {
			defer waitGroup.Done()
			if e := s.listBQJobs(ctx, perf.ProjectID, minCreated, maxCreated, jobsByID); e != nil && !isDispatchCancellation(ctx, e) {
				firstError.Do(func() { err = e })
			}
		}(minCreated, maxCreated)
		maxCreated = maxCreated.Add(-stepDuration)
		minCreated = minCreated.Add(-stepDuration)
		candidate := minCreated.Add(-stepDuration)
		if candidate.Before(minListTime) || ctx.Err() != nil {
			break
		}
	}

	waitGroup.Wait()
	if ctx.Err() != nil {
		if err != nil {
			return err
		}
		return ctx.Err()
	}

	response.Lock()
	response.ListTime = fmt.Sprintf("%s", time.Since(startTime))
	response.UnLock()
	// A partial listing still permits per-job lookup for missing jobs.
	s.notifyDoneProcesses(ctx, events, response, jobsByID)
	return err
}

func (s *service) listBQJobs(ctx context.Context, projectID string, minCreated, maxCreated time.Time, jobsByID *jobs) error {
	jobs, err := s.bq.ListJob(ctx, projectID, minCreated, maxCreated, "done", "pending", "running")
	if err != nil {
		return err
	}
	for i := range jobs {
		jobsByID.put(jobs[i])
	}
	return nil
}

// notify notify bqtail
func (s *service) notify(ctx context.Context, job *contract.Job, events *project.Events) error {
	info := activity.Parse(job.ID)
	info.Region = events.Region
	info.ProjectID = events.ProjectID
	taskURL := s.config.BuildTaskURL(info) + shared.JSONExt
	if shared.IsDebugLoggingLevel() {
		shared.LogF("notify: %v -> %v\n", job.URL, taskURL)
	}
	return s.fs.Move(ctx, job.URL, taskURL, option.NewObjectKind(true))
}

// Bound independent GCS operations per project. Admission stays on the dispatch
// goroutine so workers cannot race the project's load budget or each other.
const batchDispatchConcurrency = 24

func (s *service) dispatchBatchEvents(ctx context.Context, response *contract.Response, events *project.Events, scheduled project.ScheduleBatches) error {
	response.Lock()
	response.BatchCount = len(events.Items)
	response.UnLock()

	type window struct {
		object astorage.Object
		due    time.Time
	}
	now := time.Now()
	var pending []window
	var expired []string
	var firstErr error
	maxDelay := s.getMaxTriggerDelay()
	for _, obj := range events.Items {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		due, err := dueWindow(obj, now)
		if err != nil && firstErr == nil {
			firstErr = err
		}
		if due == nil {
			continue
		}
		if marker := scheduled.Scheduled[scheduleURL(obj.URL())]; marker != nil {
			// A backlogged window may already be hours old when first scheduled.
			if now.Sub(marker.ModTime()) > maxDelay && now.Sub(*due) > maxDelay {
				expired = append(expired, obj.URL())
			}
			continue
		}
		pending = append(pending, window{obj, *due})
	}

	// Object listings are ordered by table name. Under sustained load this
	// otherwise starves tables at the end of the listing indefinitely.
	slices.SortStableFunc(pending, func(a, b window) int { return a.due.Compare(b.due) })
	var work errgroup.Group
	work.SetLimit(batchDispatchConcurrency)
	perf := events.Performance
	for _, item := range pending {
		if ctx.Err() != nil || !s.canNotify(shared.ActionLoad, perf) {
			break
		}
		if response.HasBatch(item.object.URL()) {
			continue
		}
		perf.Running.BatchJobs++
		perf.Running.LoadJobs++
		response.AddBatch(item.object.URL(), item.due)
		work.Go(func() error {
			return s.publishBigQueryWindow(ctx, item.object)
		})
	}
	for _, batchURL := range expired {
		if ctx.Err() != nil {
			break
		}
		work.Go(func() error {
			return s.cleanupBigQueryWindow(ctx, batchURL)
		})
	}
	if err := errors.Join(firstErr, work.Wait()); err != nil {
		return err
	}
	return ctx.Err()
}

func dueWindow(obj astorage.Object, now time.Time) (*time.Time, error) {
	if obj.IsDir() || path.Ext(obj.Name()) != shared.WindowExt {
		return nil, nil
	}
	due, err := URLToWindowEndTime(obj.URL())
	if err != nil {
		return nil, err
	}
	if !now.After(due.Add(shared.StorageListVisibilityDelayMs * time.Millisecond)) {
		return nil, nil
	}
	return due, nil
}

func scheduleURL(window string) string {
	return strings.TrimSuffix(window, shared.WindowExt) + shared.WindowExtScheduled
}

func (s *service) publishBigQueryWindow(ctx context.Context, obj astorage.Object) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	marker := scheduleURL(obj.URL())
	if err := s.fs.Upload(ctx, marker, file.DefaultFileOsMode, strings.NewReader("."), option.NewGeneration(true, 0)); err != nil {
		if base.IsPreconditionFailed(err) {
			return nil
		}
		return fmt.Errorf("schedule BigQuery window %s: %w", obj.Name(), err)
	}
	dest := url.Join("gs://"+s.config.TriggerBucket, s.config.BatchPrefix, obj.Name())
	if err := s.fs.Copy(ctx, obj.URL(), dest, option.NewObjectKind(true)); err != nil {
		return fmt.Errorf("copy BigQuery trigger %s: %w", obj.Name(), err)
	}
	return nil
}

func (s *service) cleanupBigQueryWindow(ctx context.Context, window string) error {
	for _, location := range []string{window, scheduleURL(window)} {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := s.fs.Delete(ctx, location, option.NewObjectKind(true))
		if err != nil && !base.IsNotFoundError(err) && !IsNotFound(err) {
			return fmt.Errorf("clean up BigQuery window %s: %w", location, err)
		}
	}
	return nil
}

func (s *service) publishClickHouseWindow(ctx context.Context, obj astorage.Object) error {
	trigger := url.Join("gs://"+s.config.TriggerBucket, s.config.BatchPrefix, obj.Name())
	generation := option.NewGeneration(true, 0)
	current, err := s.fs.Object(ctx, trigger, option.NewObjectKind(true), generation)
	if err != nil && !base.IsNotFoundError(err) {
		return err
	}
	if err == nil {
		if time.Since(current.ModTime()) < 30*time.Minute {
			return nil
		}
		// Refresh stale delivery without overwriting a trigger that another dispatcher just published.
		if generation.Generation <= 0 {
			return fmt.Errorf("could not read generation of ClickHouse trigger %s", trigger)
		}
	}
	err = s.fs.Upload(ctx, trigger, file.DefaultFileOsMode, strings.NewReader("."), generation)
	if base.IsPreconditionFailed(err) {
		return nil
	}
	return err
}

func (s *service) prepareClickHouseWindow(ctx context.Context, r *release) (bool, error) {
	obj := r.obj
	trigger := url.Join("gs://"+s.config.TriggerBucket, s.config.BatchPrefix, obj.Name())
	generation := option.NewGeneration(true, 0)
	current, err := s.fs.Object(ctx, trigger, option.NewObjectKind(true), generation)
	if err != nil && !base.IsNotFoundError(err) {
		return false, err
	}
	if err == nil {
		if time.Since(current.ModTime()) < s.interval(r.pending) {
			return false, nil
		}
		// Refresh stale delivery without overwriting a trigger that another dispatcher just published.
		if generation.Generation <= 0 {
			return false, fmt.Errorf("could not read generation of ClickHouse trigger %s", trigger)
		}
	}
	r.trigger, r.generation = trigger, generation
	return true, nil
}
func (s *service) publishBackgroundWindow(ctx context.Context, r *release) error {
	var err error
	body := []byte(".")
	if r.pending {
		body, err = json.Marshal(r.grant)
		if err != nil {
			return err
		}
	}
	err = s.fs.Upload(ctx, r.trigger, file.DefaultFileOsMode, bytes.NewReader(body), r.generation)
	if base.IsPreconditionFailed(err) {
		return nil
	}
	return err
}

func (s *service) getMaxTriggerDelay() time.Duration {
	maxTriggerDelayMs := s.config.MaxTriggerDelayMs
	if maxTriggerDelayMs == 0 {
		maxTriggerDelayMs = shared.MaxTriggerDelayMs
	}
	return time.Duration(maxTriggerDelayMs) * time.Millisecond
}

// JobID returns job ID for supplied URL
func JobID(baseURL string, URL string) string {
	if len(baseURL) > len(URL) {
		return ""
	}
	encoded := strings.Trim(string(URL[len(baseURL):]), "/")
	encoded = strings.Replace(encoded, ".json", "", 1)
	if strings.HasPrefix(encoded, shared.TempProjectPrefix) {
		if index := strings.Index(encoded, "/"); index != -1 {
			encoded = string(encoded[index+1:])
		}
	}
	jobID := activity.Decode(encoded)
	return jobID
}

// New creates a dispatchBqEvents service
func New(ctx context.Context, config *Config) (Service, error) {
	srv := &service{
		config:   config,
		fs:       afs.New(),
		Registry: task.NewRegistry(),
	}
	return srv, srv.Init(ctx)
}
