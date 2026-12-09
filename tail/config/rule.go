package config

import (
	"context"
	"fmt"
	"github.com/viant/afs"
	"github.com/viant/afs/file"
	"github.com/viant/afs/matcher"
	"github.com/viant/afs/url"
	"github.com/viant/bqtail/base"
	"github.com/viant/bqtail/service/clickhouse"
	"github.com/viant/bqtail/shared"
	"github.com/viant/bqtail/stage"
	"github.com/viant/bqtail/task"
	"path"
	"strings"
	"time"
)

//Rule represent matching resource route
type Rule struct {
	Disabled              bool           `json:",omitempty"`
	Dest                  *Destination   `json:",omitempty"`
	When                  matcher.Basic  `json:",omitempty"`
	Batch                 *Batch         `json:",omitempty"`
	OnLoad                *task.Action   `json:",omitempty"`
	OnSuccess             []*task.Action `json:",omitempty"`
	OnFailure             []*task.Action `json:",omitempty"`
	Async                 bool           `json:",omitempty"`
	Info                  base.Info      `json:",omitempty"`
	StalledThresholdInSec int            `description:"duration after which unprocessed file will be flag as error"`
	CorruptedFileURL      string         `json:",omitempty"`
	InvalidSchemaURL      string         `json:",omitempty"`
	CounterURL            string         `json:",omitempty"`
	MaxReload             *int           `json:",omitempty"`

	ClickHouse *clickhouse.Destination `json:",omitempty"`
}

//Name returns rule name derived from name
func (r Rule) Name() string {
	_, name := url.Split(r.Info.URL, file.Scheme)
	idx := strings.LastIndex(name, ".")
	if idx != -1 {
		name = name[:idx]
	}
	return name
}

//StalledDuration returns stalled duration
func (r Rule) StalledDuration() time.Duration {
	if r.StalledThresholdInSec == 0 {
		return shared.StalledDuration
	}
	return time.Second * time.Duration(r.StalledThresholdInSec)

}

//MaxReloadAttempts returns max reload attempts
func (r *Rule) MaxReloadAttempts() int {
	if r.MaxReload == nil {
		r.MaxReload = &shared.MaxReload
	}
	return *r.MaxReload
}

//Actions returns a rule actions
func (r *Rule) Actions() *task.Actions {
	result := &task.Actions{
		OnFailure: r.OnFailure,
		OnSuccess: r.OnSuccess,
	}
	return result
}

//IsAppend returns true if appends
func (r *Rule) IsAppend() bool {
	if r.Dest == nil {
		return true
	}
	if r.Dest.Override != nil {
		return !*r.Dest.Override
	}
	return r.Dest.WriteDisposition == "" || r.Dest.WriteDisposition == "WRITE_APPEND"
}

//IsDMLCopy returns true if dml append flag is true
func (r *Rule) IsDMLCopy() bool {
	if r.Dest == nil || r.Dest.Transient == nil {
		return false
	}
	if r.Dest.Transient.CopyMethod == nil {
		return false
	}
	return strings.ToUpper(*r.Dest.Transient.CopyMethod) == shared.CopyMethodDML
}

//DestTable returns dest table
func (r *Rule) DestTable(URL string, modTime time.Time) string {
	if r.ClickHouse != nil {
		return r.ClickHouse.Target
	}
	if r.Dest.Table == "" {
		return ""
	}
	table, _ := r.Dest.ExpandTable(r.Dest.Table, stage.NewSource(URL, modTime))
	if table == "" {
		table = r.Dest.Table
	}
	return table
}

//HasMatch returns true if URL matches prefix or suffix
func (r *Rule) HasMatch(URL string) bool {
	if r.ClickHouse != nil && (url.Scheme(URL, "") != "gs" || url.Host(URL) != r.ClickHouse.SourceBucket) {
		return false
	}
	location := url.Path(URL)
	parent, name := path.Split(location)
	match := r.When.Match(parent, file.NewInfo(name, 0, 0644, time.Now(), false))
	return match
}

//Validate checks if rule is valid
func (r Rule) Validate() error {
	if r.ClickHouse != nil {
		if r.Dest != nil || !r.Async || r.Batch == nil || r.When.Prefix == "" || r.When.Suffix != ".parquet" ||
			r.Batch.MultiPath || r.Batch.RollOver || r.Batch.UsePatternHash || r.Batch.Group != nil || len(r.Batch.GroupByParameters) != 0 ||
			r.OnLoad != nil || len(r.OnSuccess) != 0 || len(r.OnFailure) != 0 {
			return fmt.Errorf("ClickHouse requires an async single-path Parquet batch rule with no BigQuery destination or actions")
		}
		if r.Batch.Window != nil {
			window := *r.Batch.Window
			window.Init()
			if err := window.Validate(); err != nil {
				return err
			}
		}
		return r.ClickHouse.Validate()
	}
	if r.Dest == nil {
		return fmt.Errorf("dest was empty")
	}
	return r.Dest.Validate()
}

//Init initialises rule
func (r *Rule) Init(ctx context.Context, fs afs.Service) error {
	if r.ClickHouse != nil {
		return nil
	}
	actions := r.Actions()
	if r.Dest.Pattern != "" && r.When.Filter == "" {
		r.When.Filter = r.Dest.Pattern
	}
	err := actions.Init(ctx, fs)
	return err
}
