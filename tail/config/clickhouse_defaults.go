package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/viant/bqtail/service/clickhouse"
)

// NormalizeClickHouseDestination applies defaults to a newly decoded rule. raw is its ClickHouse
// mapping (YAML or JSON). Never normalize a destination recovered from a manifest.
func NormalizeClickHouseDestination(d *clickhouse.Destination, raw interface{}) error {
	if d == nil {
		return fmt.Errorf("missing ClickHouse destination")
	}
	fields, err := clickHouseFields(raw)
	if err != nil {
		return err
	}
	allowed := map[string]bool{"backgroundinsert": true, "maxchunksperpass": true, "auth": true, "ingestionmode": true, "cluster": true, "endpoint": true, "target": true, "expectedengine": true, "gcscollection": true, "gcsreadview": true, "sourcebucket": true, "immutablenames": true, "columns": true, "batch": true, "insertsettings": true}
	for key := range fields {
		if !allowed[key] {
			return fmt.Errorf("unsupported ClickHouse field %q", key)
		}
	}
	for _, key := range []string{"ingestionmode", "expectedengine", "cluster"} {
		if value, present := fields[key]; present {
			if text, ok := value.(string); !ok || text == "" {
				return fmt.Errorf("ClickHouse %s requires a nonempty string", key)
			}
		}
	}
	if value, present := fields["auth"]; present {
		auth, err := normalizedMap(value)
		if err != nil {
			return fmt.Errorf("ClickHouse Auth requires a mapping")
		}
		data, err := json.Marshal(auth)
		if err != nil {
			return fmt.Errorf("invalid ClickHouse Auth")
		}
		var decoded clickhouse.Auth
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&decoded); err != nil {
			return fmt.Errorf("invalid ClickHouse Auth: %w", err)
		}
		d.Auth = &decoded
	}
	resolved := *d
	if _, present := fields["ingestionmode"]; !present {
		resolved.IngestionMode = "coordinator_read"
	}
	rows := 0
	resolved.Batch = clickhouse.Limits{MaxFiles: 100, MaxBytes: 64 << 20}
	resolved.InsertSettings = clickhouse.Settings{
		MaxThreads: 2, MaxInsertThreads: 1, MaxMemoryUsage: 1 << 30, MaxExecutionTime: 60,
		MinInsertBlockRows: &rows, MinInsertBlockBytes: 16 << 20,
	}
	for name, dst := range map[string]any{"batch": &resolved.Batch, "insertsettings": &resolved.InsertSettings} {
		value, present := fields[name]
		if !present {
			continue
		}
		settings, err := clickHouseFields(value)
		if err != nil {
			return fmt.Errorf("ClickHouse %s: %w", name, err)
		}
		for key, v := range settings {
			if text, ok := v.(string); ok {
				// Existing YAML rules may quote integer settings.
				n, err := strconv.ParseInt(text, 10, 64)
				if err != nil {
					return fmt.Errorf("ClickHouse %s.%s requires an integer", name, key)
				}
				settings[key] = n
			}
			if v == nil {
				return fmt.Errorf("ClickHouse %s.%s requires an integer", name, key)
			}
		}
		data, err := json.Marshal(settings)
		if err != nil {
			return fmt.Errorf("ClickHouse %s: %w", name, err)
		}
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(dst); err != nil {
			return fmt.Errorf("ClickHouse %s: %w", name, err)
		}
	}
	if err := resolved.ValidateSettings(); err != nil {
		return err
	}
	*d = resolved
	return nil
}

func clickHouseFields(raw any) (map[string]any, error) {
	fields := make(map[string]any)
	add := func(key string, value any) error {
		key = strings.ToLower(key)
		if _, ok := fields[key]; ok {
			return fmt.Errorf("duplicate ClickHouse field %q", key)
		}
		fields[key] = value
		return nil
	}
	switch m := raw.(type) {
	case map[string]any:
		for k, v := range m {
			if err := add(k, v); err != nil {
				return nil, err
			}
		}
	case map[any]any:
		for k, v := range m {
			key, ok := k.(string)
			if !ok {
				return nil, fmt.Errorf("ClickHouse requires string field names")
			}
			if err := add(key, v); err != nil {
				return nil, err
			}
		}
	default:
		return nil, fmt.Errorf("expected a ClickHouse mapping")
	}
	return fields, nil
}
