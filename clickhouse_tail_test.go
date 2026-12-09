package bqtail

import (
	"context"
	"testing"

	"github.com/cloudevents/sdk-go/v2/event"
)

func TestClickHouseTailEventTypes(t *testing.T) {
	e := event.New()
	e.SetType("google.cloud.storage.object.v1.deleted")
	if err := ClickHouseTail(context.Background(), e); err != nil {
		t.Fatalf("ignored event initialized ingestion: %v", err)
	}
	e.SetType("google.cloud.storage.object.v1.finalized")
	e.DataEncoded = []byte("{not a storage event}")
	if err := ClickHouseTail(context.Background(), e); err == nil {
		t.Fatal("malformed finalized event was accepted")
	}
}
