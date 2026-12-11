package bq

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/viant/afs/file"
	"github.com/viant/afs/option"
	"github.com/viant/afs/storage"
	"github.com/viant/afs/url"
	"github.com/viant/bqtail/base"
	"github.com/viant/bqtail/task"
	"google.golang.org/api/bigquery/v2"
	"google.golang.org/api/googleapi"
	gstorage "google.golang.org/api/storage/v1"
)

// SubmissionError identifies an error returned by jobs.insert, as distinct from
// a later status lookup. Preserve the existing message and legacy error cause.
type SubmissionError struct{ Err error }

func (e *SubmissionError) Error() string { return e.Err.Error() }
func (e *SubmissionError) Unwrap() error { return e.Err }
func (e *SubmissionError) Cause() error  { return e.Err }

// IsDefinitiveSubmissionError excludes temporary quota failures, even when HTTP is 403.
func IsDefinitiveSubmissionError(err error) bool {
	var submission *SubmissionError
	if !errors.As(err, &submission) {
		return false
	}
	var api *googleapi.Error
	if !errors.As(submission.Err, &api) || retryableRefusal(api) {
		return false
	}
	switch api.Code {
	case 400, 403, 404, 422:
		return true
	}
	return false
}

func retryableRefusal(api *googleapi.Error) bool {
	switch api.Code {
	case 401, 429:
		return true
	case 400, 403, 404, 422:
	default:
		return false
	}
	if base.IsRetryError(api) || base.IsBackendError(api) || base.IsInternalError(api) {
		return true
	}
	for _, detail := range api.Errors {
		switch detail.Reason {
		case "rateLimitExceeded", "jobRateLimitExceeded", "quotaExceeded", "backendError", "internalError":
			return true
		}
	}
	return false
}

// Only the first owner can record a rejection. A takeover means a prior POST
// may still succeed; every subsequent attempt uses the same BigQuery job ID.
type submissionClaim struct {
	Uncertain bool   `json:",omitempty"`
	Code      int    `json:",omitempty"`
	Message   string `json:",omitempty"`
}

func (s *service) writeSubmissionClaim(ctx context.Context, location string, claim submissionClaim, match int64) (int64, error) {
	body, err := json.Marshal(claim)
	if err != nil {
		return 0, err
	}
	var written storage.Object
	if err = s.fs.Upload(ctx, location, file.DefaultFileOsMode, bytes.NewReader(body), option.NewGeneration(true, match), &written); err != nil {
		return 0, err
	}
	if written != nil {
		if meta, ok := written.Sys().(*gstorage.Object); ok && meta != nil && meta.Generation > 0 {
			return meta.Generation, nil
		}
	}
	return 0, fmt.Errorf("missing generation for BigQuery submission claim %s", location)
}

func (s *service) postWorkflowJob(ctx context.Context, job *bigquery.Job, action *task.Action) (*bigquery.Job, error) {
	if action.Actions == nil {
		return nil, fmt.Errorf("workflow BigQuery job has no callback actions")
	}
	ref := job.JobReference
	location := url.Join(action.Meta.WorkflowURL, "bq-jobs", action.Meta.JobFilename()+".json")
	claim := submissionClaim{}
	gen, err := s.writeSubmissionClaim(ctx, location, claim, 0)
	if base.IsPreconditionFailed(err) {
		readGen := &option.Generation{}
		raw, err := s.fs.DownloadWithURL(ctx, location, readGen)
		if err != nil {
			return nil, err
		}
		if err = json.Unmarshal(raw, &claim); err != nil {
			return nil, err
		}
		if readGen.Generation <= 0 {
			return nil, fmt.Errorf("missing generation reading BigQuery submission claim %s", location)
		}
		if claim.Code != 0 {
			return nil, &SubmissionError{Err: &googleapi.Error{Code: claim.Code, Message: claim.Message}}
		}
		found, err := s.GetJob(ctx, ref.Location, ref.ProjectId, ref.JobId)
		if err == nil {
			return s.publishWorkflowCallback(ctx, job, action, found)
		}
		var lookup *googleapi.Error
		if !errors.As(err, &lookup) || lookup.Code != 404 {
			return nil, err
		}
		claim.Uncertain = true
		gen, err = s.writeSubmissionClaim(ctx, location, claim, readGen.Generation)
		if err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}

	var accepted *bigquery.Job
	err = base.RunWithRetriesOnRetryOrInternalError(func() error {
		var postErr error
		accepted, postErr = s.Service.Jobs.Insert(ref.ProjectId, job).Context(ctx).Do()
		if postErr != nil {
			var api *googleapi.Error
			if !errors.As(postErr, &api) || !(retryableRefusal(api) || IsDefinitiveSubmissionError(&SubmissionError{Err: postErr})) {
				// A later refusal cannot settle this attempt. Takeovers already assume uncertainty.
				claim.Uncertain = true
			}
		}
		return postErr
	})
	if base.IsDuplicateJobError(err) {
		accepted, err = s.GetJob(ctx, ref.Location, ref.ProjectId, ref.JobId)
		if err != nil {
			return nil, err
		}
	}
	if err == nil {
		return s.publishWorkflowCallback(ctx, job, action, accepted)
	}
	var api *googleapi.Error
	if claim.Uncertain || !errors.As(err, &api) {
		return nil, err
	}
	rejected := &SubmissionError{Err: err}
	if IsDefinitiveSubmissionError(rejected) {
		claim.Code, claim.Message = api.Code, api.Message
		if _, err := s.writeSubmissionClaim(ctx, location, claim, gen); err != nil {
			return nil, err
		}
		return nil, rejected
	}
	if retryableRefusal(api) {
		if err := s.fs.Delete(ctx, location, option.NewGeneration(true, gen), option.NewObjectKind(true)); err != nil {
			return nil, err
		}
	}
	return nil, err
}

func (s *service) publishWorkflowCallback(ctx context.Context, request *bigquery.Job, action *task.Action, accepted *bigquery.Job) (*bigquery.Job, error) {
	if accepted == nil || accepted.JobReference == nil || accepted.JobReference.JobId != request.JobReference.JobId {
		return nil, fmt.Errorf("missing confirmation for BigQuery job %s", request.JobReference.JobId)
	}
	if err := s.schedulePostTask(ctx, request, action); err != nil {
		return nil, err
	}
	return accepted, nil
}
