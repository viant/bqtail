package bq

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/viant/afs/file"
	"github.com/viant/afs/option"
	"github.com/viant/afs/url"
	"github.com/viant/bqtail/base"
	"github.com/viant/bqtail/task"
	"google.golang.org/api/googleapi"
)

// SubmissionError identifies an error returned by jobs.insert, as distinct from
// a later status lookup. Preserve the existing message and legacy error cause.
type SubmissionError struct{ Err error }

func (e *SubmissionError) Error() string { return e.Err.Error() }
func (e *SubmissionError) Unwrap() error { return e.Err }
func (e *SubmissionError) Cause() error  { return e.Err }

// A durable refusal lets a replay finish callback cleanup without another jobs.insert.
func (s *service) replayRejection(ctx context.Context, location string, action *task.Action) error {
	raw, err := s.fs.DownloadWithURL(ctx, location)
	if base.IsNotFoundError(err) {
		return nil
	}
	if err != nil {
		return err
	}
	var api googleapi.Error
	if err := json.Unmarshal(raw, &api); err != nil {
		return err
	}
	if err := s.removeRejectedCallback(ctx, action); err != nil {
		return err
	}
	return &SubmissionError{Err: &api}
}

func (s *service) recordRejection(ctx context.Context, location string, action *task.Action, err error) error {
	var api *googleapi.Error
	if !errors.As(err, &api) {
		return nil
	}
	switch api.Code {
	case 400, 401, 403, 404, 422:
	default:
		return nil
	}
	raw, err := json.Marshal(googleapi.Error{Code: api.Code, Message: api.Message})
	if err != nil {
		return err
	}
	err = s.fs.Upload(ctx, location, file.DefaultFileOsMode, bytes.NewReader(raw), option.NewGeneration(true, 0))
	if err != nil && !base.IsPreconditionFailed(err) {
		return err
	}
	return s.removeRejectedCallback(ctx, action)
}

func (s *service) removeRejectedCallback(ctx context.Context, action *task.Action) error {
	location := url.Join(s.AsyncTaskURL, action.Meta.JobFilename())
	err := s.fs.Delete(ctx, location, option.NewObjectKind(true))
	if err != nil && !base.IsNotFoundError(err) {
		return fmt.Errorf("remove rejected BigQuery callback: %w", err)
	}
	return nil
}
