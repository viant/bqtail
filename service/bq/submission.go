package bq

// SubmissionError identifies an error returned by jobs.insert, as distinct from
// a later status lookup. Preserve the existing message and legacy error cause.
type SubmissionError struct{ Err error }

func (e *SubmissionError) Error() string { return e.Err.Error() }
func (e *SubmissionError) Unwrap() error { return e.Err }
func (e *SubmissionError) Cause() error  { return e.Err }
