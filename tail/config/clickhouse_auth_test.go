package config

import (
	"encoding/json"
	"testing"

	"github.com/viant/bqtail/service/clickhouse"
	"github.com/viant/toolbox"
)

func TestClickHouseAuthRuleAndAction(t *testing.T) {
	data := []byte(`Async: true
When:
  Prefix: /auth-test/
  Suffix: .parquet
Dest:
  ClickHouse:
    Endpoint: https://cluster-a.example.net
    Target: ingest.events
    SourceBucket: source-bucket
    ImmutableNames: true
    Columns:
      - Name: id
        Type: Int64
    Auth:
      IAM: true
      IAPClientID: 123-cluster-a.apps.googleusercontent.com
      Credentials:
        URL: gs://config/cluster-a.enc
        Key: projects/p/locations/r/keyRings/k/cryptoKeys/c
OnSuccess:
  - Action: clickhouse.load
    Request:
      ClickHouse:
        Endpoint: https://cluster-b.example.net
        Target: ingest.events
        SourceBucket: source-bucket
        ImmutableNames: true
        Columns:
          - Name: id
            Type: Int64
        Auth:
          IAM: true
          IAPClientID: 456-cluster-b.apps.googleusercontent.com
          Credentials:
            URL: gs://config/cluster-b.enc
            Key: projects/p/locations/r/keyRings/k/cryptoKeys/c
    OnSuccess:
      - Action: clickhouse.query
        Request:
          SQL: SELECT * FROM $TempTable
          Dest: ingest.summary
`)
	rules, err := loadRules(data, ".yaml")
	if err != nil {
		t.Fatal(err)
	}
	check := func(r *Rule) {
		t.Helper()
		if r.Dest.ClickHouse.Auth == nil || !r.Dest.ClickHouse.Auth.IAM || r.Dest.ClickHouse.Auth.IAPClientID != "123-cluster-a.apps.googleusercontent.com" || r.Dest.ClickHouse.Auth.Credentials.URL != "gs://config/cluster-a.enc" {
			t.Fatalf("destination auth lost: %+v", r.Dest.ClickHouse.Auth)
		}
		var d clickhouse.Destination
		if err := toolbox.DefaultConverter.AssignConverted(&d, r.OnSuccess[0].Request["ClickHouse"]); err != nil {
			t.Fatal(err)
		}
		if d.Auth == nil || !d.Auth.IAM || d.Auth.IAPClientID != "456-cluster-b.apps.googleusercontent.com" || d.Auth.Credentials.URL != "gs://config/cluster-b.enc" {
			t.Fatalf("action auth lost: %+v", d.Auth)
		}
	}
	check(rules[0])
	frozen, err := json.Marshal(rules[0])
	if err != nil {
		t.Fatal(err)
	}
	var restored Rule
	if err = json.Unmarshal(frozen, &restored); err != nil {
		t.Fatal(err)
	}
	check(&restored)
}
