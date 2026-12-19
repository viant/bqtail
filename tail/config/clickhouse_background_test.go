package config

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestClickHouseBackgroundRule(t *testing.T) {
	for ext, raw := range map[string]string{
		".json": `{"Async":true,"When":{"Prefix":"/events/","Suffix":".parquet"},"Dest":{"ClickHouse":{"Endpoint":"https://clickhouse.example.net","Target":"db.events","SourceBucket":"source-bucket","ImmutableNames":true,"Columns":[{"Name":"id","Type":"UInt64"}],"IngestionMode":"distributed_read","Cluster":"test","ExpectedEngine":"Distributed","BackgroundInsert":true,"MaxChunksPerPass":8}}}`,
		".yaml": `Async: true
When: {Prefix: /events/, Suffix: .parquet}
Dest:
  ClickHouse:
    Endpoint: https://clickhouse.example.net
    Target: db.events
    SourceBucket: source-bucket
    ImmutableNames: true
    Columns: [{Name: id, Type: UInt64}]
    IngestionMode: distributed_read
    Cluster: test
    ExpectedEngine: Distributed
    BackgroundInsert: true
    MaxChunksPerPass: 8`,
	} {
		t.Run(ext, func(t *testing.T) {
			rules, err := loadRules([]byte(raw), ext)
			require.NoError(t, err)
			require.Len(t, rules, 1)
			set := Ruleset{Rules: rules}
			require.NoError(t, set.Validate())
			d := rules[0].ClickHouseDestination()
			require.NotNil(t, d)
			require.True(t, d.BackgroundInsert)
			require.Equal(t, 8, d.MaxChunksPerPass)
		})
	}
}
