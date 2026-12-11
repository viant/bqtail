package config

import (
	"context"
	"crypto/sha256"
	"encoding/json"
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
	"reflect"
	"strings"
	"time"
)

// Rule represent matching resource route
type Rule struct {
	RuleIndex             int            `json:",omitempty"`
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

// Name returns rule name derived from name
func (r Rule) Name() string {
	_, name := url.Split(r.Info.URL, file.Scheme)
	idx := strings.LastIndex(name, ".")
	if idx != -1 {
		name = name[:idx]
	}
	return name
}

// StalledDuration returns stalled duration
func (r Rule) StalledDuration() time.Duration {
	if r.StalledThresholdInSec == 0 {
		return shared.StalledDuration
	}
	return time.Second * time.Duration(r.StalledThresholdInSec)

}

// MaxReloadAttempts returns max reload attempts
func (r *Rule) MaxReloadAttempts() int {
	if r.MaxReload == nil {
		r.MaxReload = &shared.MaxReload
	}
	return *r.MaxReload
}

// Actions returns a rule actions
func (r *Rule) Actions() *task.Actions {
	result := &task.Actions{
		OnFailure: r.OnFailure,
		OnSuccess: r.OnSuccess,
	}
	return result
}

// IsAppend returns true if appends
func (r *Rule) IsAppend() bool {
	if r.Dest == nil {
		return true
	}
	if r.Dest.Override != nil {
		return !*r.Dest.Override
	}
	return r.Dest.WriteDisposition == "" || r.Dest.WriteDisposition == "WRITE_APPEND"
}

// IsDMLCopy returns true if dml append flag is true
func (r *Rule) IsDMLCopy() bool {
	if r.Dest == nil || r.Dest.Transient == nil {
		return false
	}
	if r.Dest.Transient.CopyMethod == nil {
		return false
	}
	return strings.ToUpper(*r.Dest.Transient.CopyMethod) == shared.CopyMethodDML
}

// DestTable returns dest table
func (r *Rule) DestTable(URL string, modTime time.Time) string {
	if !r.HasBigQuery() && r.ClickHouseDestination() != nil {
		return r.ClickHouseDestination().Target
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

// HasMatch returns true if URL matches prefix or suffix
func (r *Rule) HasMatch(URL string) bool {
	if !r.HasBigQuery() && r.ClickHouseDestination() != nil && (url.Scheme(URL, "") != "gs" || url.Host(URL) != r.ClickHouseDestination().SourceBucket) {
		return false
	}
	location := url.Path(URL)
	parent, name := path.Split(location)
	match := r.When.Match(parent, file.NewInfo(name, 0, 0644, time.Now(), false))
	return match
}

// Validate checks if rule is valid
func (r Rule) Validate() error {
	if r.UsesWorkflow() {
		return r.validateWorkflow()
	}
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

// Init initialises rule
func (r *Rule) Init(ctx context.Context, fs afs.Service) error {
	if r.UsesWorkflow() {
		if r.HasBigQuery() && r.Dest.Pattern != "" && r.When.Filter == "" {
			r.When.Filter = r.Dest.Pattern
		}
		return r.Actions().Init(ctx, fs)
	}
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

// ClickHouseDestination returns the optional destination without changing BigQuery selection.
func (r *Rule) ClickHouseDestination() *clickhouse.Destination {
	if r.Dest != nil && r.Dest.ClickHouse != nil {
		return r.Dest.ClickHouse
	}
	return r.ClickHouse
}

func (r *Rule) HasBigQuery() bool {
	if r.Dest == nil {
		return false
	}
	if r.Dest.ClickHouse == nil {
		return true
	}
	d := *r.Dest
	d.ClickHouse = nil
	return !reflect.DeepEqual(d, Destination{})
}

func hasClickHouseAction(actions []*task.Action) bool {
	for _, a := range actions {
		if a == nil {
			continue
		}
		if strings.HasPrefix(a.Action, "clickhouse.") {
			return true
		}
		if a.Actions != nil && (hasClickHouseAction(a.OnSuccess) || hasClickHouseAction(a.OnFailure)) {
			return true
		}
	}
	return false
}

// UsesWorkflow scopes durable multi-destination coordination to opt-in rules only.
func (r *Rule) UsesWorkflow() bool {
	return (r.Dest != nil && r.Dest.ClickHouse != nil) || hasClickHouseAction(r.OnSuccess) || hasClickHouseAction(r.OnFailure)
}

func (r *Rule) validateWorkflow() error {
	if !r.Async {
		return fmt.Errorf("ClickHouse workflows require Async: true")
	}
	if r.ClickHouse != nil {
		return fmt.Errorf("root and nested/action ClickHouse definitions cannot be combined")
	}
	if r.OnLoad != nil {
		return fmt.Errorf("OnLoad is not supported by ClickHouse workflows")
	}
	if r.Batch != nil {
		w := Window{}
		if r.Batch.Window != nil {
			w = *r.Batch.Window
		}
		w.Init()
		if err := w.Validate(); err != nil {
			return err
		}
	}
	if r.Batch != nil && (r.Batch.RollOver || r.Batch.Group != nil) {
		return fmt.Errorf("ClickHouse workflows do not support rolling or cross-window groups")
	}
	if r.HasBigQuery() {
		if hasAPIJSONOverrides(reflect.ValueOf(r.Dest.JobConfigurationLoad)) {
			return fmt.Errorf("ForceSendFields/NullFields are not supported in frozen ClickHouse workflows")
		}
		if err := r.Dest.Validate(); err != nil {
			return err
		}
	}
	if d := r.ClickHouseDestination(); d != nil {
		if r.When.Suffix != ".parquet" {
			return fmt.Errorf("ClickHouse source loads currently require Parquet")
		}
		if err := d.ValidateConfig(); err != nil {
			return err
		}
	}
	if !r.HasBigQuery() && r.ClickHouseDestination() == nil {
		return fmt.Errorf("no ingestion destination configured")
	}
	return validateWorkflowActions(append(append([]*task.Action{}, r.OnSuccess...), r.OnFailure...), r.HasBigQuery(), r.ClickHouseDestination() != nil)
}

func validateWorkflowActions(actions []*task.Action, bigQuery, ch bool) error {
	for _, a := range actions {
		if a == nil {
			return fmt.Errorf("nil workflow action")
		}
		childCH := ch
		switch a.Action {
		case "clickhouse.load":
			var d clickhouse.Destination
			if a.Request == nil || a.Request["ClickHouse"] == nil {
				return fmt.Errorf("clickhouse.load requires Request.ClickHouse")
			}
			raw, err := json.Marshal(a.Request["ClickHouse"])
			if err != nil {
				return err
			}
			if err = json.Unmarshal(raw, &d); err != nil {
				return err
			}
			if err = d.ValidateConfig(); err != nil {
				return err
			}
			if a.When != nil {
				return fmt.Errorf("ClickHouse action conditions are not yet supported")
			}
			childCH = true
		case "clickhouse.query":
			if !ch {
				return fmt.Errorf("clickhouse.query requires a ClickHouse destination or preceding parent clickhouse.load")
			}
			if a.When != nil {
				return fmt.Errorf("ClickHouse action conditions are not yet supported")
			}
			if a.RequestStringValue("SQL") == "" && a.RequestStringValue("SQLURL") == "" {
				return fmt.Errorf("clickhouse.query requires SQL or SQLURL")
			}
		case shared.ActionQuery, shared.ActionCopy, shared.ActionLoad, shared.ActionExport, shared.ActionDrop:
			if !bigQuery {
				return fmt.Errorf("action %s requires a BigQuery destination", a.Action)
			}
		case shared.ActionInsert:
			return fmt.Errorf("streaming insert actions are not supported by ClickHouse workflows")
		case shared.ActionMove:
			return fmt.Errorf("move actions are not supported by ClickHouse workflows; retain inputs for explicit recovery")
		case shared.ActionDelete, shared.ActionNotify, shared.ActionCall, shared.ActionPush:
		default:
			return fmt.Errorf("unsupported workflow action %q", a.Action)
		}
		if a.Actions != nil {
			if err := validateWorkflowActions(a.OnSuccess, bigQuery, childCH); err != nil {
				return err
			}
			if err := validateWorkflowActions(a.OnFailure, bigQuery, ch); err != nil {
				return err
			}
		}
	}
	return nil
}

// Identity distinguishes logical rules without using delivery IDs.
func (r *Rule) Identity() string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%s#%d", r.Info.URL, r.RuleIndex))))[:24]
}

// The API SDK excludes these flags from JSON snapshots. Reject them on the new
// path rather than silently changing explicit zero/null load semantics on retry.
func hasAPIJSONOverrides(v reflect.Value) bool {
	if !v.IsValid() {
		return false
	}
	if v.Kind() == reflect.Interface || v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return false
		}
		return hasAPIJSONOverrides(v.Elem())
	}
	switch v.Kind() {
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			name := v.Type().Field(i).Name
			field := v.Field(i)
			if (name == "ForceSendFields" || name == "NullFields") && field.Len() > 0 {
				return true
			}
			if hasAPIJSONOverrides(field) {
				return true
			}
		}
	case reflect.Slice, reflect.Array:
		for i := 0; i < v.Len(); i++ {
			if hasAPIJSONOverrides(v.Index(i)) {
				return true
			}
		}
	}
	return false
}
