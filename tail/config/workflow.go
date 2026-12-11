package config

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/viant/bqtail/service/clickhouse"
	"github.com/viant/bqtail/task"
	"github.com/viant/toolbox"
	"gopkg.in/yaml.v2"
)

func normalizedMap(value interface{}) (map[string]interface{}, error) {
	n, err := toolbox.NormalizeKVPairs(value)
	if err != nil {
		return nil, err
	}
	m, ok := n.(map[string]interface{})
	if !ok {
		return nil, fmt.Errorf("expected configuration object")
	}
	return m, nil
}
func field(m map[string]interface{}, name string) (interface{}, bool) {
	for key, v := range m {
		if strings.EqualFold(key, name) {
			return v, true
		}
	}
	return nil, false
}
func normalizeWorkflowRule(r *Rule, raw map[string]interface{}) error {
	if v, ok := field(raw, "ClickHouse"); ok {
		if r.ClickHouse == nil {
			return fmt.Errorf("ClickHouse must be a nonempty object")
		}
		if err := NormalizeClickHouseDestination(r.ClickHouse, v); err != nil {
			return err
		}
	}
	if v, ok := field(raw, "Dest"); ok {
		d, err := normalizedMap(v)
		if err != nil {
			return err
		}
		if value, present := field(d, "ClickHouse"); present {
			if r.Dest == nil || r.Dest.ClickHouse == nil {
				return fmt.Errorf("Dest.ClickHouse must be a nonempty object")
			}
			if r.ClickHouse != nil {
				return fmt.Errorf("use either legacy root ClickHouse or Dest.ClickHouse, never both")
			}
			if _, ok := field(d, "Mode"); ok {
				return fmt.Errorf("Dest.Mode is not supported; configure provider blocks explicitly")
			}
			if err = NormalizeClickHouseDestination(r.Dest.ClickHouse, value); err != nil {
				return err
			}
			if len(d) > 1 && !r.HasBigQuery() {
				return fmt.Errorf("incomplete BigQuery destination alongside ClickHouse")
			}
		}
	}
	// Decode the pilot's old spelling as an alias. Existing persisted windows keep
	// their original handler and frozen identities; new admissions use one path.
	if r.ClickHouse != nil {
		if r.Dest != nil {
			return fmt.Errorf("legacy root ClickHouse cannot be combined with Dest")
		}
		r.Dest = &Destination{ClickHouse: r.ClickHouse}
		r.ClickHouse = nil
	}
	if err := normalizeWorkflowActionDefaults(r.OnSuccess); err != nil {
		return err
	}
	if err := normalizeWorkflowActionDefaults(r.OnFailure); err != nil {
		return err
	}
	if r.Dest != nil && r.Dest.ClickHouse != nil && !r.HasBigQuery() && r.Batch == nil {
		r.Batch = &Batch{Window: &Window{DurationInSec: 10}}
	}
	return nil
}
func normalizeWorkflowActionDefaults(actions []*task.Action) error {
	for _, a := range actions {
		if a == nil {
			return fmt.Errorf("nil action")
		}
		if a.Action == "clickhouse.load" {
			raw, ok := field(a.Request, "ClickHouse")
			if !ok {
				return fmt.Errorf("clickhouse.load requires Request.ClickHouse")
			}
			var d clickhouse.Destination
			if err := toolbox.DefaultConverter.AssignConverted(&d, raw); err != nil {
				return err
			}
			if err := NormalizeClickHouseDestination(&d, raw); err != nil {
				return err
			}
			for key := range a.Request {
				if strings.EqualFold(key, "ClickHouse") {
					delete(a.Request, key)
				}
			}
			a.Request["ClickHouse"] = &d
		}
		if a.Actions != nil {
			if err := normalizeWorkflowActionDefaults(a.OnSuccess); err != nil {
				return err
			}
			if err := normalizeWorkflowActionDefaults(a.OnFailure); err != nil {
				return err
			}
		}
	}
	return nil
}

// Decode with the existing converter, then normalize only explicitly configured
// ClickHouse extensions. Existing BigQuery-only destinations retain their defaults.
func loadRules(data []byte, ext string) ([]*Rule, error) {
	rules, err := loadLegacyRules(data, ext)
	if err != nil {
		return nil, err
	}
	var raw interface{}
	if ext == ".yaml" {
		err = yaml.Unmarshal(data, &raw)
	} else {
		err = json.Unmarshal(data, &raw)
	}
	if err != nil {
		return nil, err
	}
	var values []interface{}
	if items, ok := raw.([]interface{}); ok {
		values = items
	} else {
		values = []interface{}{raw}
	}
	if len(values) != len(rules) {
		return nil, fmt.Errorf("rule normalization count mismatch")
	}
	for i, r := range rules {
		m, err := normalizedMap(values[i])
		if err != nil {
			return nil, err
		}
		if err = normalizeWorkflowRule(r, m); err != nil {
			return nil, fmt.Errorf("rule %d: %w", i, err)
		}
	}
	return rules, nil
}

// MarshalJSON prevents the embedded BigQuery API load marshaler from dropping
// destination fields in new workflow snapshots. Legacy rule encoding is unchanged.
func (r Rule) MarshalJSON() ([]byte, error) {
	type legacy Rule
	if !r.UsesWorkflow() {
		return json.Marshal(legacy(r))
	}
	// A field shadows the promoted method; encoding/json can then see the actual
	// destination fields instead of invoking JobConfigurationLoad.MarshalJSON.
	type destinationFields struct {
		*Destination
		MarshalJSON struct{} `json:"-"`
	}
	raw, err := json.Marshal(destinationFields{Destination: r.Dest})
	if err != nil {
		return nil, err
	}
	value := legacy(r)
	return json.Marshal(struct {
		*legacy
		Dest json.RawMessage
	}{&value, raw})
}
