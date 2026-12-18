package config

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/viant/bqtail/stage"
)

const clickHouseTargetRules = `- Async: true
  When:
    Prefix: /ready/fact/
    Suffix: .parquet
  Dest:
    ClickHouse: &connection
      Endpoint: https://clickhouse.example.net
      Target: ingest.events
      SourceBucket: source-bucket
      ImmutableNames: true
      Columns:
        - Name: id
          Type: Int64
- Async: true
  When:
    Prefix: /ready/int/
    Suffix: .parquet
  Dest:
    Pattern: '^/ready/int/(bitsy_[a-z_]+)/[^/]+/[^/]+\.parquet$'
    Parameters:
      - Name: tableName
        Expression: '$1'
    AllowedClickHouseTargets:
      - ingest.bitsy_foo
      - ingest.bitsy_bar
    ClickHouse:
      <<: *connection
      Target: 'ingest.${tableName}'
  OnSuccess:
    - Action: delete
`

func TestClickHouseTargetTemplateYAMLRules(t *testing.T) {
	rules, err := loadRules([]byte(clickHouseTargetRules), ".yaml")
	require.NoError(t, err)
	require.Len(t, rules, 2)
	set := Ruleset{Rules: rules}
	require.NoError(t, set.Validate())
	for _, rule := range rules {
		require.False(t, rule.HasBigQuery())
		require.NotNil(t, rule.Batch)
	}

	const foo = "gs://source-bucket/ready/int/bitsy_foo/batch/part.parquet"
	const bar = "gs://source-bucket/ready/int/bitsy_bar/batch/part.parquet"
	require.Equal(t, []*Rule{rules[0]}, set.Match("gs://source-bucket/ready/fact/test/part.parquet"))
	for _, test := range []struct{ source, target string }{{foo, "ingest.bitsy_foo"}, {bar, "ingest.bitsy_bar"}} {
		require.Equal(t, []*Rule{rules[1]}, set.Match(test.source))
		require.Equal(t, test.target, rules[1].DestTable(test.source, time.Time{}))
	}
	for _, source := range []string{
		"gs://source-bucket/ready/int/bitsy_unknown/batch/part.parquet",
		"gs://source-bucket/ready/int/bitsy_foo/extra/batch/part.parquet",
		"gs://source-bucket/ready/int/bitsy_foo/batch/part.json",
		"gs://other-bucket/ready/int/bitsy_foo/batch/part.parquet",
	} {
		require.Empty(t, set.Match(source), source)
	}

	data, err := json.Marshal(rules[1])
	require.NoError(t, err)
	var frozen Rule
	require.NoError(t, json.Unmarshal(data, &frozen))
	dest, err := frozen.ResolveClickHouseDestination(stage.NewSource(foo, time.Time{}))
	require.NoError(t, err)
	require.Equal(t, "ingest.bitsy_foo", dest.Target)
	require.Equal(t, "ingest.${tableName}", frozen.ClickHouseDestination().Target)
	require.False(t, frozen.HasBigQuery())
}

func TestRejectInvalidClickHouseTargetTemplate(t *testing.T) {
	for _, test := range []struct {
		from, to, message string
	}{
		{"ingest.bitsy_bar", "other.bitsy_bar", "must be in database"},
		{"ingest.bitsy_bar", "ingest.bitsy-bar", "invalid allowed ClickHouse target"},
		{"- Name: tableName", "- Name: wrong", "requires parameter"},
		{"    AllowedClickHouseTargets:\n      - ingest.bitsy_foo\n      - ingest.bitsy_bar", "    AllowedClickHouseTargets: []", "require database"},
		{"    Pattern: '^/ready/int/", "    Pattern: '(^/ready/int/", "invalid ClickHouse destination pattern"},
		{"    AllowedClickHouseTargets:", "    Table: project:dataset.events\n    AllowedClickHouseTargets:", "require a ClickHouse-only destination"},
	} {
		t.Run(test.message, func(t *testing.T) {
			rules, err := loadRules([]byte(strings.Replace(clickHouseTargetRules, test.from, test.to, 1)), ".yaml")
			require.NoError(t, err)
			require.ErrorContains(t, rules[1].Validate(), test.message)
		})
	}
}
