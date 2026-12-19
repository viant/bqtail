package tail

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/viant/afs/file"
	"github.com/viant/afs/option"
	"github.com/viant/afs/url"
	"github.com/viant/bqtail/base"
	"github.com/viant/bqtail/service/bq"
	"github.com/viant/bqtail/service/clickhouse"
	"github.com/viant/bqtail/shared"
	"github.com/viant/bqtail/stage"
	"github.com/viant/bqtail/stage/activity"
	"github.com/viant/bqtail/stage/load"
	"github.com/viant/bqtail/tail/batch"
	"github.com/viant/bqtail/tail/config"
	"github.com/viant/bqtail/task"
	"github.com/viant/toolbox"
)

var errWorkflowValidation = errors.New("invalid workflow operation")

func workflowValidation(err error) error { return fmt.Errorf("%w: %v", errWorkflowValidation, err) }

type workflowSource struct {
	URL        string
	Bytes      int64
	Generation int64
}
type workflowNode struct {
	Action  *task.Action
	Parent  int
	Failure bool
}
type clickHouseWorkflow struct {
	WorkflowVersion         int
	ID, StateURL, WindowURL string
	Sources                 []workflowSource
	Rule                    *config.Rule
	Process                 *stage.Process
	Nodes                   []workflowNode
}
type workflowTrigger struct {
	WorkflowVersion int
	StateURL        string
}
type workflowBQRequest struct {
	Job     *load.Job
	Request *bq.LoadRequest
	Action  *task.Action
}
type workflowLoadResult struct {
	Destination   clickhouse.Destination
	Relation      string
	NotApplicable bool
}

func workflowHash(value string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(value)))[:32] }
func (s *service) workflowCreate(ctx context.Context, location string, value interface{}) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	err = s.fs.Upload(ctx, location, file.DefaultFileOsMode, bytes.NewReader(raw), option.NewGeneration(true, 0))
	if base.IsPreconditionFailed(err) {
		return nil
	}
	return err
}
func (s *service) workflowRead(ctx context.Context, location string, value interface{}) error {
	raw, err := s.fs.DownloadWithURL(ctx, location)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, value)
}
func (s *service) workflowExists(ctx context.Context, location string) (bool, error) {
	return s.fs.Exists(ctx, location, option.NewObjectKind(true))
}
func (s *service) workflowMark(ctx context.Context, f *clickHouseWorkflow, key, errText string) error {
	return s.workflowCreate(ctx, f.StateURL+"/"+key, map[string]string{"Error": errText})
}
func (s *service) workflowError(ctx context.Context, f *clickHouseWorkflow, key string) (string, bool, error) {
	ok, err := s.workflowExists(ctx, f.StateURL+"/"+key)
	if err != nil || !ok {
		return "", ok, err
	}
	var v struct{ Error string }
	err = s.workflowRead(ctx, f.StateURL+"/"+key, &v)
	return v.Error, true, err
}
func flattenWorkflow(actions []*task.Action, parent int, failure bool, nodes *[]workflowNode) {
	for _, a := range actions {
		index := len(*nodes)
		copy := a.Clone()
		copy.Actions = nil
		*nodes = append(*nodes, workflowNode{Action: copy, Parent: parent, Failure: failure})
		if a.Actions != nil {
			flattenWorkflow(a.OnSuccess, index, false, nodes)
			flattenWorkflow(a.OnFailure, index, true, nodes)
		}
	}
}

func (s *service) workflowLocation(rule *config.Rule, seed string) (id, state, continuation string) {
	id = workflowHash(rule.Identity() + "/" + seed)
	state = url.Join(s.config.AsyncTaskURL, "clickhouse-state", "flow-"+id)
	continuation = url.Join(s.config.AsyncTaskURL, shared.ClickHouseWindowPrefix+"flow-"+id+"_0.win")
	return id, state, continuation
}

func (s *service) sealWorkflowWindow(ctx context.Context, windowURL string) error {
	return s.workflowCreate(ctx, batch.WorkflowSealURL(windowURL), map[string]bool{"Sealed": true})
}

// startWorkflow freezes membership before either destination can write. Pending windows
// remain in BqDispatch's existing GCS namespace until every continuation is durable.
func (s *service) startWorkflow(ctx context.Context, r *config.Rule, p *stage.Process, w *batch.Window) error {
	input := []string{p.Source.URL}
	seed := p.Source.URL + "/" + p.Source.Time.Format(time.RFC3339Nano)
	var listed []*batch.Resource
	if w != nil {
		input = w.URIs
		seed = w.URL
		listed = w.Resources
	}
	id, state, continuation := s.workflowLocation(r, seed)
	var f clickHouseWorkflow
	exists, err := s.workflowExists(ctx, state+"/flow.json")
	if err != nil {
		return err
	}
	if !exists {
		if r.HasBigQuery() && len(input) > 10000 {
			return fmt.Errorf("combined workflow exceeds the verified BigQuery limit of 10000 URIs")
		}
		if r.HasClickHouseTargetTemplate() {
			dest, err := r.ResolveClickHouseDestination(p.Source)
			if err != nil {
				return err
			}
			if dest.Target != p.DestTable {
				return fmt.Errorf("resolved ClickHouse target %q does not match batch target %q", dest.Target, p.DestTable)
			}
			frozenRule := *r
			frozenRule.Dest = &config.Destination{ClickHouse: dest}
			r = &frozenRule
		}
		sources, err := captureWorkflowSources(ctx, s.fs, input, listed)
		if err != nil {
			return err
		}
		f = clickHouseWorkflow{WorkflowVersion: 1, ID: id, StateURL: state, Rule: r, Process: p, Sources: sources}
		f.Process.WorkflowURL = state
		f.WindowURL = continuation
		flattenWorkflow(r.OnSuccess, -1, false, &f.Nodes)
		flattenWorkflow(r.OnFailure, -1, true, &f.Nodes)
		if len(f.Nodes) > 900 {
			return fmt.Errorf("workflow exceeds 900 actions")
		}
		if err = s.workflowCreate(ctx, state+"/flow.json", &f); err != nil {
			return err
		}
	}
	var frozen clickHouseWorkflow
	if err = s.workflowRead(ctx, state+"/flow.json", &frozen); err != nil {
		return err
	}
	f = frozen
	if w != nil && !r.Batch.MultiPath {
		if err = s.sealWorkflowWindow(ctx, w.URL); err != nil {
			return err
		}
	}
	membership := make(map[string]workflowSource, len(f.Sources))
	for _, src := range f.Sources {
		membership[src.URL] = src
	}
	for _, source := range input {
		if _, ok := membership[source]; !ok {
			return fmt.Errorf("workflow membership changed; retain the window for reconciliation: %s", source)
		}
	}
	for _, resource := range listed {
		if resource == nil || resource.Generation <= 0 {
			continue
		}
		if src := membership[resource.URL]; src.Generation != resource.Generation || src.Bytes != resource.Bytes {
			return fmt.Errorf("workflow source changed; reconcile %s generation %d before resuming", resource.URL, resource.Generation)
		}
	}

	if d := f.Rule.ClickHouseDestination(); d != nil && d.BackgroundInsert {
		if err = s.registerBackground(ctx, &f, *d, state+"/destination"); err != nil {
			return err
		}
	}
	trigger := workflowTrigger{1, state}
	if w == nil {
		// A single-file event has no intake window to resume after it claims the source.
		if err = s.workflowCreate(ctx, f.WindowURL, trigger); err != nil {
			return err
		}
	}
	if ready, e := s.workflowExists(ctx, f.StateURL+"/ready"); e != nil {
		return e
	} else if !ready {
		if err = s.claimWorkflowSources(ctx, &f); err != nil {
			return err
		}
		if err = s.workflowMark(ctx, &f, "ready", ""); err != nil {
			return err
		}
	}
	if w != nil {
		// Keep the intake window available until the ready workflow can be dispatched.
		if err = s.workflowCreate(ctx, f.WindowURL, trigger); err != nil {
			return err
		}
		if err = s.fs.Delete(ctx, w.URL, option.NewObjectKind(true)); err != nil && !base.IsNotFoundError(err) {
			return err
		}
	}
	return nil
}

func (s *service) runWorkflow(ctx context.Context, trigger workflowTrigger) error {
	if trigger.WorkflowVersion != 1 || !strings.HasPrefix(trigger.StateURL, strings.TrimSuffix(s.config.AsyncTaskURL, "/")+"/clickhouse-state/flow-") {
		return fmt.Errorf("invalid workflow trigger")
	}
	var f clickHouseWorkflow
	if err := s.workflowRead(ctx, trigger.StateURL+"/flow.json", &f); err != nil {
		return err
	}
	if f.StateURL != trigger.StateURL || f.WorkflowVersion != 1 {
		return fmt.Errorf("invalid frozen workflow")
	}
	if done, err := s.workflowExists(ctx, f.StateURL+"/done"); err != nil {
		return err
	} else if done {
		return s.removeWorkflowWindow(ctx, &f)
	}
	if ready, e := s.workflowExists(ctx, f.StateURL+"/ready"); e != nil {
		return e
	} else if !ready {
		if err := s.claimWorkflowSources(ctx, &f); err != nil {
			return err
		}
		if err := s.workflowMark(ctx, &f, "ready", ""); err != nil {
			return err
		}
	}
	// Start/poll-independent BigQuery work before any ClickHouse network lookup.
	if f.Rule.HasBigQuery() {
		if err := s.startWorkflowBigQuery(ctx, &f); err != nil {
			return err
		}
	}
	bqFailure, bqFailed, err := s.workflowError(ctx, &f, "bq.failure")
	if err != nil {
		return err
	}
	bqDone := !f.Rule.HasBigQuery()
	if !bqDone {
		bqDone, err = s.workflowExists(ctx, f.StateURL+"/bq.success")
		if err != nil {
			return err
		}
	}
	chFailure, chFailed, err := s.workflowError(ctx, &f, "ch.failure")
	if err != nil {
		return err
	}
	chDone := f.Rule.ClickHouseDestination() == nil
	var chResult workflowLoadResult
	var pending error
	if !chDone && !chFailed {
		chDone, err = s.workflowExists(ctx, f.StateURL+"/destination.json")
		if err != nil {
			return err
		}
		if !chDone {
			chResult, err = s.loadWorkflowClickHouse(ctx, &f, *f.Rule.ClickHouseDestination(), f.StateURL+"/destination")
			if err == nil {
				err = s.workflowCreate(ctx, f.StateURL+"/destination.json", chResult)
				chDone = err == nil
			}
			if err != nil {
				if errors.Is(err, errWorkflowValidation) {
					if e := s.workflowMark(ctx, &f, "ch.failure", err.Error()); e != nil {
						return e
					}
					chFailed = true
					chFailure = err.Error()
				} else {
					pending = err
				}
			}
		}
	}
	// A known BigQuery failure selects root failure without discarding other work.
	rootFailed := bqFailed || chFailed
	rootReady := (bqDone && chDone) || rootFailed
	if !rootReady {
		return pending
	}
	rootError := ""
	if bqFailed {
		rootError = "BigQuery: " + bqFailure
	} else if chFailed {
		rootError = "ClickHouse: " + chFailure
	}
	outcomes := make([]string, len(f.Nodes))
	complete := true
	for i, node := range f.Nodes {
		key := fmt.Sprintf("node-%03d", i)
		for _, status := range []string{"success", "failure", "skipped"} {
			ok, e := s.workflowExists(ctx, f.StateURL+"/"+key+"."+status)
			if e != nil {
				return e
			}
			if ok {
				outcomes[i] = status
				break
			}
		}
		if outcomes[i] != "" {
			continue
		}
		eligible := false
		skip := false
		if node.Parent < 0 {
			eligible = node.Failure == rootFailed
			skip = !eligible
		} else {
			parent := outcomes[node.Parent]
			if parent == "" {
				complete = false
				continue
			}
			eligible = (parent == "success" && !node.Failure) || (parent == "failure" && node.Failure)
			skip = !eligible
		}
		if skip {
			if err = s.workflowMark(ctx, &f, key+".skipped", ""); err != nil {
				return err
			}
			outcomes[i] = "skipped"
			continue
		}
		errorText := rootError
		if node.Parent >= 0 && node.Failure {
			errorText, _, err = s.workflowError(ctx, &f, fmt.Sprintf("node-%03d.failure", node.Parent))
			if err != nil {
				return err
			}
		}
		finished, skipped, e := s.runWorkflowNode(ctx, &f, i, errorText, bqDone && chDone && !rootFailed)
		if e != nil {
			if errors.Is(e, errWorkflowValidation) {
				if err = s.workflowMark(ctx, &f, key+".failure", e.Error()); err != nil {
					return err
				}
				outcomes[i] = "failure"
				continue
			}
			if pending == nil || !errors.Is(e, clickhouse.ErrPending) {
				pending = e
			}
			complete = false
			continue
		}
		if skipped {
			if err = s.workflowMark(ctx, &f, key+".skipped", ""); err != nil {
				return err
			}
			outcomes[i] = "skipped"
		} else if finished {
			if err = s.workflowMark(ctx, &f, key+".success", ""); err != nil {
				return err
			}
			outcomes[i] = "success"
		} else {
			complete = false
		}
	}
	if !complete || !(chDone || chFailed) || !(bqDone || bqFailed) {
		return pending
	}
	// Acknowledged action failures remain failures even if their notification succeeds.
	failed := rootFailed
	for _, outcome := range outcomes {
		failed = failed || outcome == "failure"
	}
	if !failed && f.Rule.HasBigQuery() {
		prepared, err := s.preparedWorkflowBigQuery(ctx, &f)
		if err != nil {
			return err
		}
		if prepared.Job.TempTable != "" {
			ref, err := base.NewTableReference(prepared.Job.TempTable)
			if err != nil {
				return err
			}
			a := bq.NewDropAction(prepared.Job.ProjectID, base.EncodeTableReference(ref, false))
			a.Meta = activity.New(prepared.Job.Process, shared.ActionDrop, shared.StepModeNop, 1)
			if _, err = task.Run(ctx, s.Registry, a); err != nil {
				return err
			}
		}
	}
	if err = s.workflowMark(ctx, &f, "done", rootError); err != nil {
		return err
	}
	return s.removeWorkflowWindow(ctx, &f)
}
func (s *service) removeWorkflowWindow(ctx context.Context, f *clickHouseWorkflow) error {
	err := s.fs.Delete(ctx, f.WindowURL, option.NewObjectKind(true))
	if base.IsNotFoundError(err) {
		return nil
	}
	return err
}

func (s *service) completionAction(f *clickHouseWorkflow, key string, failure bool) *task.Action {
	suffix := ".success"
	if failure {
		suffix = ".failure"
	}
	return &task.Action{Action: shared.ActionWorkflowComplete, Request: map[string]interface{}{"StateURL": f.StateURL, "Key": key + suffix}}
}
func (s *service) preparedWorkflowBigQuery(ctx context.Context, f *clickHouseWorkflow) (*workflowBQRequest, error) {
	var p workflowBQRequest
	err := s.workflowRead(ctx, f.StateURL+"/bigquery.json", &p)
	return &p, err
}
func (s *service) startWorkflowBigQuery(ctx context.Context, f *clickHouseWorkflow) error {
	for _, suffix := range []string{"started", "success", "failure"} {
		ok, err := s.workflowExists(ctx, f.StateURL+"/bq."+suffix)
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
	}
	exists, err := s.workflowExists(ctx, f.StateURL+"/bigquery.json")
	if err != nil {
		return err
	}
	if !exists {
		r := *f.Rule
		dest := r.Dest.Clone()
		dest.ClickHouse = nil
		r.Dest = dest
		r.OnSuccess = []*task.Action{s.completionAction(f, "bq", false)}
		r.OnFailure = []*task.Action{s.completionAction(f, "bq", true)}
		p := *f.Process
		p.WorkflowURL = f.StateURL
		uris := make([]string, len(f.Sources))
		for i, v := range f.Sources {
			uris[i] = v.URL
		}
		w := &batch.Window{Process: &p, URIs: uris}
		j, err := load.NewJob(&r, &p, w, nil)
		if err != nil {
			return err
		}
		if err = j.Init(ctx, s.bq); err != nil {
			return err
		}
		s.inheritWorkflowFailure(j.Actions, f)
		req, action := j.NewLoadRequest()
		prepared := workflowBQRequest{j, req, action}
		if err = s.workflowCreate(ctx, f.StateURL+"/bigquery.json", prepared); err != nil {
			return err
		}
	}
	prepared, err := s.preparedWorkflowBigQuery(ctx, f)
	if err != nil {
		return err
	}
	if prepared.Job == nil || prepared.Action == nil || prepared.Request == nil {
		return fmt.Errorf("invalid prepared BigQuery branch")
	}
	// Persist the same job/action IDs before submitting; retries are BigQuery-idempotent.
	prepared.Job.Rule = f.Rule
	if err = prepared.Job.Persist(ctx, s.fs); err != nil {
		return err
	}
	job, err := s.bq.Load(ctx, prepared.Request, prepared.Action)
	if err != nil {
		if bq.IsDefinitiveSubmissionError(err) {
			return s.workflowMark(ctx, f, "bq.failure", err.Error())
		}
		if jobError := base.JobError(job); jobError != nil {
			return s.workflowMark(ctx, f, "bq.failure", jobError.Error())
		}
		return err
	}
	if err = base.JobError(job); err != nil {
		return s.workflowMark(ctx, f, "bq.failure", err.Error())
	}
	return s.workflowMark(ctx, f, "bq.started", "")
}

// Run handles only internal completion callbacks; public ClickHouse actions are
// evaluated by the frozen GCS workflow, never by the BigQuery job poller.
func (s *workflowCompletionService) Run(ctx context.Context, a *task.Action) (task.Response, error) {
	state, key := a.RequestStringValue("StateURL"), a.RequestStringValue("Key")
	if !strings.HasPrefix(state, strings.TrimSuffix(s.s.config.AsyncTaskURL, "/")+"/clickhouse-state/flow-") || strings.Contains(key, "/") || (!strings.HasSuffix(key, ".success") && !strings.HasSuffix(key, ".failure")) {
		return nil, fmt.Errorf("invalid workflow completion")
	}
	var f clickHouseWorkflow
	if err := s.s.workflowRead(ctx, state+"/flow.json", &f); err != nil {
		return nil, err
	}
	if a.Meta != nil && a.Meta.WorkflowURL != "" && a.Meta.WorkflowURL != state {
		return nil, fmt.Errorf("workflow completion context mismatch")
	}
	return nil, s.s.workflowMark(ctx, &f, key, a.RequestStringValue("Error"))
}

type workflowCompletionService struct{ s *service }
type workflowCompletionRequest struct{ StateURL, Key, Error string }

func (s *service) initWorkflows() {
	s.Registry.RegisterService("clickhouse-workflow", &workflowCompletionService{s})
	s.Registry.RegisterAction(shared.ActionWorkflowComplete, task.NewServiceAction("clickhouse-workflow", workflowCompletionRequest{}))
}

func (s *service) workflowExpander(ctx context.Context, f *clickHouseWorkflow) (*stage.Process, []string, error) {
	p := *f.Process
	if f.Rule.HasBigQuery() {
		prepared, err := s.preparedWorkflowBigQuery(ctx, f)
		if err != nil {
			return nil, nil, err
		}
		p = *prepared.Job.Process
	}
	uris := make([]string, len(f.Sources))
	for i, v := range f.Sources {
		uris[i] = v.URL
	}
	return &p, uris, nil
}
func (s *service) workflowClickHouseContext(ctx context.Context, f *clickHouseWorkflow, parent int) (workflowLoadResult, error) {
	for parent >= 0 {
		if f.Nodes[parent].Action.Action == shared.ActionClickHouseLoad {
			location := fmt.Sprintf("%s/node-%03d.load.json", f.StateURL, parent)
			if ok, e := s.workflowExists(ctx, location); e != nil {
				return workflowLoadResult{}, e
			} else if ok {
				var r workflowLoadResult
				e = s.workflowRead(ctx, location, &r)
				return r, e
			}
		}
		parent = f.Nodes[parent].Parent
	}
	location := f.StateURL + "/destination.json"
	if exists, err := s.workflowExists(ctx, location); err != nil {
		return workflowLoadResult{}, err
	} else if !exists {
		if failed, err := s.workflowExists(ctx, f.StateURL+"/ch.failure"); err != nil {
			return workflowLoadResult{}, err
		} else if failed {
			return workflowLoadResult{NotApplicable: true}, nil
		}
	}
	var r workflowLoadResult
	err := s.workflowRead(ctx, location, &r)
	return r, err
}
func (s *service) runWorkflowNode(ctx context.Context, f *clickHouseWorkflow, index int, errorText string, inputsSafe bool) (bool, bool, error) {
	node := f.Nodes[index]
	key := fmt.Sprintf("node-%03d", index)
	switch node.Action.Action {
	case shared.ActionQuery, shared.ActionCopy, shared.ActionLoad, shared.ActionExport:
		if started, e := s.workflowExists(ctx, f.StateURL+"/"+key+".started"); e != nil {
			return false, false, e
		} else if started {
			return false, false, nil
		}
	}

	p, uris, err := s.workflowExpander(ctx, f)
	if err != nil {
		return false, false, err
	}
	expander := p.Expander(uris)
	expander["Error"] = errorText
	a := node.Action.Clone()
	a.Actions = nil
	var queryContext workflowLoadResult
	if a.Action == shared.ActionClickHouseQuery {
		context, err := s.workflowClickHouseContext(ctx, f, node.Parent)
		if err != nil {
			return false, false, err
		}
		if context.NotApplicable {
			return true, true, nil
		}
		queryContext = context
		expander["TempTable"] = context.Relation
		expander[shared.JobSourceKey] = context.Relation
	}
	a.Request = toolbox.AsMap(expander.Expand(a.Request))
	if a.When != nil {
		location := f.StateURL + "/" + key + ".condition.json"
		if exists, e := s.workflowExists(ctx, location); e != nil {
			return false, false, e
		} else if !exists {
			allowed := false
			if a.When.Exists != "" {
				v, e := task.Run(ctx, s.Registry, &task.Action{Action: shared.ActionTableExists, Request: map[string]interface{}{"table": expander.ExpandAsText(a.When.Exists)}})
				if e != nil {
					return false, false, e
				}
				allowed = toolbox.AsBoolean(v)
			}
			if e = s.workflowCreate(ctx, location, allowed); e != nil {
				return false, false, e
			}
		}
		var allowed bool
		if e := s.workflowRead(ctx, location, &allowed); e != nil {
			return false, false, e
		}
		if !allowed {
			return true, true, nil
		}
		a.When = nil
	}

	if a.Action == shared.ActionClickHouseLoad {
		location := f.StateURL + "/" + key + ".load.json"
		if exists, err := s.workflowExists(ctx, location); err != nil {
			return false, false, err
		} else if exists {
			var result workflowLoadResult
			if err = s.workflowRead(ctx, location, &result); err != nil {
				return false, false, err
			}
			return true, result.NotApplicable, nil
		}
		var d clickhouse.Destination
		if err = toolbox.DefaultConverter.AssignConverted(&d, a.Request["ClickHouse"]); err != nil {
			return false, false, err
		}
		result, err := s.loadWorkflowClickHouse(ctx, f, d, f.StateURL+"/"+key+".load")
		if err != nil {
			return false, false, err
		}
		return true, result.NotApplicable, s.workflowCreate(ctx, location, result)
	}
	if a.Action == shared.ActionClickHouseQuery {
		var appendValue interface{}
		present := false
		for key, v := range a.Request {
			if strings.EqualFold(key, "Append") {
				appendValue = v
				present = true
				break
			}
		}
		if present && !toolbox.AsBoolean(appendValue) {
			return false, false, workflowValidation(fmt.Errorf("clickhouse.query supports Append: true only"))
		}
		result := queryContext
		client, err := clickHouseClient()
		if err != nil {
			return false, false, err
		}
		if err = clickhouse.ValidateAppend(a.RequestStringValue("Dest"), a.RequestStringValue("SQL")); err != nil {
			return false, false, workflowValidation(err)
		}
		err = client.Append(ctx, s.fs, f.StateURL+"/"+key+".append", result.Destination, a.RequestStringValue("Dest"), a.RequestStringValue("SQL"))
		return err == nil, false, err
	}
	if a.Action == shared.ActionDelete {
		if !inputsSafe || errorText != "" {
			return true, true, nil
		}
		for i, n := range f.Nodes {
			if n.Action.Action == shared.ActionClickHouseLoad || n.Action.Action == shared.ActionLoad {
				if failed, e := s.workflowExists(ctx, fmt.Sprintf("%s/node-%03d.failure", f.StateURL, i)); e != nil {
					return false, false, e
				} else if failed {
					return true, true, nil
				}
				ready := false
				for _, suffix := range []string{"success", "skipped"} {
					ok, e := s.workflowExists(ctx, fmt.Sprintf("%s/node-%03d.%s", f.StateURL, i, suffix))
					if e != nil {
						return false, false, e
					}
					ready = ready || ok
				}
				if !ready {
					return false, false, nil
				}
			}
		}
		return true, false, s.deleteWorkflowSources(ctx, f, a)
	}
	if a.Action == shared.ActionMove {
		return false, false, fmt.Errorf("source moves require explicit recovery and are not supported in ClickHouse workflows")
	}
	p.EventID = workflowHash(f.ID + "/" + key)[:24]
	p.WorkflowURL = f.StateURL
	a.Meta = activity.New(p, a.Action, p.Mode(a.Action), 1)
	// Each BQ node has its own stable IDs and a durable completion callback.
	switch a.Action {
	case shared.ActionQuery, shared.ActionCopy, shared.ActionLoad, shared.ActionExport, shared.ActionInsert:
		started, err := s.workflowExists(ctx, f.StateURL+"/"+key+".started")
		if err != nil {
			return false, false, err
		}
		if started {
			return false, false, nil
		}
		a.Actions = &task.Actions{OnSuccess: []*task.Action{s.completionAction(f, key, false)}, OnFailure: []*task.Action{s.completionAction(f, key, true)}}
		if _, err = task.Run(ctx, s.Registry, a); err != nil {
			if bq.IsDefinitiveSubmissionError(err) {
				return false, false, workflowValidation(err)
			}
			return false, false, err
		}
		return false, false, s.workflowMark(ctx, f, key+".started", "")
	default:
		if _, err = task.Run(ctx, s.Registry, a); err != nil {
			return false, false, err
		}
		return true, false, nil
	}
}

func workflowInputs(f *clickHouseWorkflow, d clickhouse.Destination) [][]clickhouse.Object {
	groups := map[string][]clickhouse.Object{}
	for _, source := range f.Sources {
		if url.Host(source.URL) != d.SourceBucket {
			continue
		}
		dir := source.URL[:strings.LastIndex(source.URL, "/")+1]
		groups[dir] = append(groups[dir], clickhouse.Object{URL: source.URL, Bytes: source.Bytes, Generation: source.Generation})
	}
	var dirs []string
	for dir := range groups {
		dirs = append(dirs, dir)
	}
	sort.Strings(dirs)
	inputs := make([][]clickhouse.Object, len(dirs))
	for i, dir := range dirs {
		inputs[i] = groups[dir]
	}
	return inputs
}

func (s *service) registerBackground(ctx context.Context, f *clickHouseWorkflow, d clickhouse.Destination, state string) error {
	counts, err := clickhouse.ChunkCounts(d, workflowInputs(f, d))
	if err != nil {
		return err
	}
	if len(counts) == 0 {
		return nil
	}
	return s.workflowCreate(ctx, f.StateURL+"/background/"+path.Base(state)+".json", shared.BackgroundLoad{Counts: counts, MaxChunksPerPass: d.MaxChunksPerPass})
}

// Consult only cached rules. Synchronous continuations must not depend on
// a rule refresh or a background descriptor lookup.
func (s *service) backgroundMode(ctx context.Context, f *clickHouseWorkflow, d clickhouse.Destination, state string) (bool, error) {
	if !d.BackgroundInsert {
		for _, rule := range s.config.Rules {
			if rule.Identity() != f.Rule.Identity() || rule.Disabled {
				continue
			}
			live := rule.ClickHouseDestination()
			if state != f.StateURL+"/destination" {
				// Match a clickhouse.load by its frozen action position, never copy
				// a destination rule's execution mode onto an unrelated action.
				live = nil
				var nodes []workflowNode
				flattenWorkflow(rule.OnSuccess, -1, false, &nodes)
				flattenWorkflow(rule.OnFailure, -1, true, &nodes)
				for i, node := range nodes {
					if node.Action.Action == shared.ActionClickHouseLoad && state == fmt.Sprintf("%s/node-%03d.load", f.StateURL, i) {
						live = &clickhouse.Destination{}
						if err := toolbox.DefaultConverter.AssignConverted(live, node.Action.Request["ClickHouse"]); err != nil {
							return false, err
						}
						break
					}
				}
			}
			if live != nil && live.BackgroundInsert {
				d.BackgroundInsert = true
				d.MaxChunksPerPass = live.MaxChunksPerPass
			}
			break
		}
	}
	if !d.BackgroundInsert {
		return false, nil
	}
	registered, err := s.workflowExists(ctx, f.StateURL+"/background/"+path.Base(state)+".json")
	if err != nil || registered {
		return registered, err
	}
	if err = d.Validate(); err != nil {
		return false, err
	}
	return true, s.registerBackground(ctx, f, d, state)
}

func (s *service) loadWorkflowClickHouse(ctx context.Context, f *clickHouseWorkflow, d clickhouse.Destination, state string) (workflowLoadResult, error) {
	var result workflowLoadResult
	if err := d.ValidateConfig(); err != nil {
		return result, workflowValidation(err)
	}
	inputs := workflowInputs(f, d)
	if len(inputs) == 0 {
		return workflowLoadResult{Destination: d, NotApplicable: true}, nil
	}
	for _, objects := range inputs {
		if err := clickhouse.ValidateObjects(d, objects[0].URL, objects); err != nil {
			return result, workflowValidation(err)
		}
	}
	client, err := clickHouseClient()
	if err != nil {
		return result, err
	}
	// Pin discovered metadata once per logical load; a later retry cannot switch clusters.
	resolved := state + "/destination.json"
	if exists, e := s.workflowExists(ctx, resolved); e != nil {
		return result, e
	} else if exists {
		if err = s.workflowRead(ctx, resolved, &d); err != nil {
			return result, err
		}
	} else {
		d, err = client.Resolve(ctx, d, workflowHash(state))
		if err != nil {
			return result, err
		}
		if err = s.workflowCreate(ctx, resolved, d); err != nil {
			return result, err
		}
		if err = s.workflowRead(ctx, resolved, &d); err != nil {
			return result, err
		}
	}
	background, err := s.backgroundMode(ctx, f, d, state)
	if err != nil {
		return result, err
	}
	if background {
		d.BackgroundInsert = true
		var grant shared.ChunkGrant
		trigger := url.Join("gs://"+s.config.TriggerBucket, s.config.BatchPrefix, path.Base(f.WindowURL))
		raw, e := s.fs.DownloadWithURL(ctx, trigger)
		if e != nil && !base.IsNotFoundError(e) {
			return result, e
		}
		if len(raw) > 0 && string(raw) != "." {
			if err = json.Unmarshal(raw, &grant); err != nil {
				return result, err
			}
			// Only BqDispatch's generation-fenced state authorizes a submission.
			// A stale or forged trigger alone must never increase the budget.
			if len(grant) > 0 {
				var reserved shared.ChunkGrant
				if err = s.workflowRead(ctx, url.Join(s.config.AsyncTaskURL, "clickhouse-state", "budget.json"), &reserved); err != nil {
					return result, err
				}
				for marker := range grant {
					if !reserved[marker] {
						delete(grant, marker)
					}
				}
			}
		}
		if err = client.Advance(ctx, s.fs, state, d, inputs, grant); err != nil {
			return result, err
		}
	}
	relations := make([]string, 0, len(inputs))
	for i, objects := range inputs {
		stateURL := state + "/" + strconv.Itoa(i)
		if !d.BackgroundInsert {
			if err = client.Process(ctx, s.fs, stateURL, objects[0].URL, d, func() ([]clickhouse.Object, error) { return objects, nil }); err != nil {
				return result, err
			}
			if err = client.Verify(ctx, s.fs, stateURL, objects...); err != nil {
				return result, err
			}
		}
		relation, err := client.Relation(ctx, s.fs, stateURL)
		if err != nil {
			return result, err
		}
		relations = append(relations, "SELECT * FROM "+relation)
	}
	result = workflowLoadResult{Destination: d, Relation: "(" + strings.Join(relations, " UNION ALL ") + ")"}
	return result, nil
}

// Split/copy jobs must report failure even before their final completion leaf.
func (s *service) inheritWorkflowFailure(actions *task.Actions, f *clickHouseWorkflow) {
	if actions == nil {
		return
	}
	if len(actions.OnFailure) == 0 {
		actions.OnFailure = []*task.Action{s.completionAction(f, "bq", true)}
	}
	for _, a := range actions.OnSuccess {
		if a.Actions != nil {
			s.inheritWorkflowFailure(a.Actions, f)
		}
	}
}
