package batch

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/pkg/errors"
	"github.com/viant/afs"
	"github.com/viant/afs/file"
	"github.com/viant/afs/option"
	"github.com/viant/afs/url"
	"github.com/viant/afsc/gs"
	"github.com/viant/bqtail/base"
	"github.com/viant/bqtail/shared"
	"github.com/viant/bqtail/stage"
	"github.com/viant/bqtail/tail/config"
	gstorage "google.golang.org/api/storage/v1"
	"log"
	"path"
	"strconv"
	"strings"
	"time"
)

// Service representa a batch service
type Service interface {
	//Try to acquire batch window
	TryAcquireWindow(ctx context.Context, process *stage.Process, rule *config.Rule) (*Info, error)

	//MatchWindowDataURLs returns matching data URLs
	MatchWindowDataURLs(ctx context.Context, rule *config.Rule, window *Window) error

	//AcquireGroup acquired group for the process
	AcquireGroup(ctx context.Context, process *stage.Process, rule *config.Rule) (*Group, error)
}

type service struct {
	taskURLProvider func(rule *config.Rule) string
	fs              afs.Service
}

// addLocationFile tracks parent locations for a batch
func (s *service) addLocationFile(ctx context.Context, window *Window, location string, workflow ...bool) error {
	strict := len(workflow) > 0 && workflow[0]
	locationFile := fmt.Sprintf("%v%v", base.Hash(location), shared.LocationExt)
	URL := strings.Replace(window.URL, shared.WindowExt, "/"+locationFile, 1)
	if ok, _ := s.fs.Exists(ctx, URL, option.NewObjectKind(true)); ok {
		return nil
	}
	err := s.fs.Upload(ctx, URL, file.DefaultDirOsMode, strings.NewReader(location), option.NewGeneration(true, 0))
	if isPreConditionError(err) || (!strict && isRateError(err)) {
		err = nil
	}
	if strict {
		return err
	}
	return nil
}

// TryAcquireWindow try to acquire window for batched transfer, only one cloud function can acquire window
func (s *service) TryAcquireWindow(ctx context.Context, process *stage.Process, rule *config.Rule) (info *Info, err error) {
	err = base.RunWithRetriesOnRetryOrInternalError(func() error {
		info, err = s.tryAcquireWindow(ctx, process, rule)
		return err
	})
	return info, err

}

// TryAcquireWindow try to acquire window for batched transfer, only one cloud function can acquire window
func (s *service) tryAcquireWindow(ctx context.Context, process *stage.Process, rule *config.Rule) (*Info, error) {
	parentURL, _ := url.Split(process.Source.URL, gs.Scheme)
	windowDest := process.DestTable
	ext := path.Ext(process.Source.URL)

	pattenHash := ""
	if rule.Batch != nil && rule.Batch.UsePatternHash {
		hash := rule.Dest.PatternHash(process.Source)
		pattenHash = strconv.Itoa(int(hash))
	}
	groupKey, err := rule.Batch.GroupKey(process.Params)
	if err != nil {
		return nil, err
	}

	suffixRaw := process.DestTable + rule.When.Suffix + pattenHash + groupKey + ext
	if rule.UsesWorkflow() {
		suffixRaw += rule.Identity()
	}

	if !rule.Batch.MultiPath {
		suffixRaw += parentURL
	}
	windowDest = fmt.Sprintf("%v_%v", process.DestTable, base.Hash(suffixRaw))
	if rule.UsesWorkflow() {
		start := rule.Batch.WindowEndTime(process.Source.Time).Add(-rule.Batch.Window.Duration)
		windowDest += "_" + strconv.FormatInt(start.Unix(), 10)
	}
	if rule.UsesWorkflow() {
		windowDest = shared.ClickHouseWindowPrefix + windowDest
	}
	taskURL := s.taskURLProvider(rule)
	batch := rule.Batch
	windowURL := batch.WindowURL(taskURL, windowDest, process.Source.Time)
	if err := s.checkWorkflowWindowOpen(ctx, rule, windowURL); err != nil {
		return nil, err
	}
	exists, _ := s.fs.Exists(ctx, windowURL, option.NewObjectKind(true))

	endTime := batch.WindowEndTime(process.Source.Time)
	startTime := endTime.Add(-batch.Window.Duration)
	var window *Window
	if exists {
		window = NewWindow(process, startTime, endTime, windowURL)
		if rule.Batch.MultiPath {
			err = s.addLocationFile(ctx, window, parentURL, rule.UsesWorkflow())
		}
		if err == nil {
			err = s.checkWorkflowWindowOpen(ctx, rule, windowURL)
		}
		return &Info{OwnerEventID: window.EventID, WindowURL: windowURL}, err
	}

	if batch.RollOver && !batch.IsWithinFirstHalf(process.Source.Time) {
		prevWindowURL := batch.WindowURL(taskURL, windowDest, process.Source.Time.Add(-(1 + batch.Window.Duration)))
		if exists, _ := s.fs.Exists(ctx, prevWindowURL, option.NewObjectKind(true)); !exists {
			startTime = startTime.Add(-batch.Window.Duration)
		}
	}
	window = NewWindow(process, startTime, endTime, windowURL)
	if rule.UsesWorkflow() {
		window.WorkflowRule = rule
	}
	windowData, _ := json.Marshal(window)
	err = s.fs.Upload(ctx, windowURL, file.DefaultFileOsMode, bytes.NewReader(windowData), option.NewGeneration(true, 0))

	//If file does exists by  Exists operation, try to upload batch file,
	//if there is a race condition ignore precondition or rate limit it means batch file exists, - ignore error and quite
	if isPreConditionError(err) || (!rule.UsesWorkflow() && isRateError(err)) {
		window := NewWindow(process, startTime, endTime, windowURL)
		if rule.Batch.MultiPath {
			if err = s.addLocationFile(ctx, window, parentURL, rule.UsesWorkflow()); err != nil {
				return nil, err
			}
		}
		if err := s.checkWorkflowWindowOpen(ctx, rule, windowURL); err != nil {
			return nil, err
		}
		return &Info{OwnerEventID: window.EventID, WindowURL: windowURL}, nil
	}
	if rule.UsesWorkflow() && err != nil {
		return nil, err
	}
	if rule.Batch.MultiPath {
		err = s.addLocationFile(ctx, window, parentURL, rule.UsesWorkflow())
	}
	if err == nil {
		err = s.checkWorkflowWindowOpen(ctx, rule, windowURL)
	}
	return &Info{Window: window}, err
}

func (s *service) getBaseURLS(ctx context.Context, rule *config.Rule, window *Window) ([]string, error) {
	var baseURLs = make(map[string]bool)
	baseURL, _ := url.Split(window.Source.URL, gs.Scheme)
	baseURLs[baseURL] = true

	if rule.Batch.MultiPath {
		window.Locations = make([]string, 0)
		URL := strings.Replace(window.URL, shared.WindowExt, "/", 1)
		objects, err := s.fs.List(ctx, URL)
		if err != nil {
			return nil, err
		}
		for _, object := range objects {
			if object.IsDir() || path.Ext(object.Name()) != shared.LocationExt {
				continue
			}
			location, err := s.fs.Download(ctx, object)
			if err != nil {
				return nil, errors.Wrapf(err, "failed to load location: %v", object.URL())
			}
			window.Locations = append(window.Locations, object.URL())
			baseURLs[string(location)] = true
		}
	}
	var result = make([]string, 0)
	for k := range baseURLs {
		result = append(result, k)
	}
	return result, nil
}

// MatchWindowData matches window data, it waits for window to ends if needed
func (s *service) MatchWindowDataURLs(ctx context.Context, rule *config.Rule, window *Window) (err error) {
	window.Resources = make([]*Resource, 0)
	var baseURLS []string
	err = base.RunWithRetries(func() error {
		baseURLS, err = s.getBaseURLS(ctx, rule, window)
		return err
	})
	if err != nil {
		return errors.Wrapf(err, "failed get batch location: %v", window.URL)
	}
	var result = make([]string, 0)
	for _, baseURL := range baseURLS {
		if err := s.matchData(ctx, window, rule, baseURL, &result); err != nil {
			return err
		}
	}
	window.URIs = result
	return nil
}

func (s *service) matchData(ctx context.Context, window *Window, rule *config.Rule, baseURL string, result *[]string) error {
	windowGroupKey, err := rule.Batch.GroupKey(window.Process.Params)
	if err != nil {
		return err
	}
	objects, err := s.fs.List(ctx, baseURL)
	if err != nil {
		return errors.Wrapf(err, "failed to list batch %v data files", baseURL)
	}
	for _, object := range objects {
		if rule.UsesWorkflow() && object.IsDir() {
			continue
		}
		if rule.HasMatch(object.URL()) {
			candidateTime := object.ModTime()
			if rule.UsesWorkflow() {
				var err error
				candidateTime, err = base.ObjectCreatedTime(object)
				if err != nil {
					return err
				}
			}
			source := stage.NewSource(object.URL(), candidateTime)
			if windowGroupKey != "" {
				params, err := rule.Dest.Params(object.URL())
				if err != nil {
					return errors.Wrapf(err, "failed to extract batch grouping parameters from %v", object.URL())
				}
				candidateGroupKey, err := rule.Batch.GroupKey(params)
				if err != nil {
					return errors.Wrapf(err, "failed to group batch candidate %v", object.URL())
				}
				if candidateGroupKey != windowGroupKey {
					continue
				}
			}
			modSource := source.URL
			if windowGroupKey != "" {
				modSource = windowGroupKey
			}
			if rule.HasBigQuery() {
				table, err := rule.Dest.ExpandTableWithModSource(rule.Dest.Table, source, modSource)
				if err != nil {
					return errors.Wrapf(err, "failed to expand table: %v", rule.Dest.Table)
				}
				if table != window.DestTable {
					continue
				}
			} else if rule.HasClickHouseTargetTemplate() {
				destination, err := rule.ResolveClickHouseDestination(source)
				if err != nil {
					return errors.Wrapf(err, "failed to resolve ClickHouse destination for %v", object.URL())
				}
				if destination.Target != window.DestTable {
					continue
				}
			}
			if candidateTime.After(window.End) || candidateTime.Equal(window.End) {
				continue
			}
			if candidateTime.Before(window.Start) {
				continue
			}
			*result = append(*result, object.URL())
			resource := &Resource{URL: object.URL(), ModTime: object.ModTime()}
			if rule.UsesWorkflow() {
				resource.Bytes = object.Size()
				if meta, ok := object.Sys().(*gstorage.Object); ok && meta != nil {
					resource.Generation = meta.Generation
				}
			}
			window.Resources = append(window.Resources, resource)
		}
	}
	return nil
}

func (s *service) AcquireGroup(ctx context.Context, process *stage.Process, rule *config.Rule) (*Group, error) {
	taskURL := s.taskURLProvider(rule)
	fragment := ""
	if rule.Batch.Group.DurationInSec > 0 {
		groupEnd := rule.Batch.GroupEndTime(process.Source.Time)
		fragment = fmt.Sprintf("_%v", groupEnd.Unix())
	}
	groupURL := url.Join(taskURL, process.DestTable+fragment+shared.GroupExp)
	group := NewGroup(groupURL, s.fs)
	group.SetID(int(time.Now().Unix()))
	counter, err := group.Increment(ctx)
	if err != nil {
		return nil, err
	}
	if counter <= 0 { //sanity check,
		group.Delete(ctx)
		log.Printf("group %v onDone triggered more than once", groupURL)
		if _, err = group.Increment(ctx); err != nil {
			return nil, err
		}
	}
	return group, nil
}

// New create stage service
func New(batchURLProvider func(rule *config.Rule) string, storageService afs.Service) Service {
	return &service{
		taskURLProvider: batchURLProvider,
		fs:              storageService,
	}
}

// SealedWindowError lets the caller distinguish late events from storage failures.
type SealedWindowError struct {
	WindowURL string
}

func (e *SealedWindowError) Error() string {
	return "workflow admission window is sealed: " + e.WindowURL
}

func (s *service) checkWorkflowWindowOpen(ctx context.Context, r *config.Rule, window string) error {
	if !r.UsesWorkflow() {
		return nil
	}
	sealed, err := s.fs.Exists(ctx, WorkflowSealURL(window), option.NewObjectKind(true))
	if err != nil {
		return err
	}
	if sealed {
		return &SealedWindowError{WindowURL: window}
	}
	return nil
}
