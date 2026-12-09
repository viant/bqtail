package bqtail

import (
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/GoogleCloudPlatform/functions-framework-go/functions"
	"github.com/cloudevents/sdk-go/v2/event"
	"github.com/googleapis/google-cloudevents-go/cloud/storagedata"
	"github.com/viant/bqtail/service/clickhouse"
	"google.golang.org/protobuf/encoding/protojson"
)

func init() {
	functions.CloudEvent("ClickHouseTail", ClickHouseTail)
}

var clickHouseIngress = sync.OnceValues(func() (func(context.Context, clickhouse.Object) error, error) {
	cfg, err := clickhouse.LoadConfig(os.Getenv("BQTAIL_CH_CONFIG"))
	if err != nil {
		return nil, err
	}
	journal, err := clickhouse.OpenJournal(os.Getenv("BQTAIL_CH_JOURNAL_DSN"))
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, obj clickhouse.Object) error {
		return journal.Enqueue(ctx, cfg, obj)
	}, nil
})

// ClickHouseTail records finalized objects for the independent bulk insert worker.
func ClickHouseTail(ctx context.Context, e event.Event) error {
	if e.Type() != "google.cloud.storage.object.v1.finalized" {
		return nil
	}
	var data storagedata.StorageObjectData
	if err := protojson.Unmarshal(e.Data(), &data); err != nil {
		return fmt.Errorf("decode ClickHouse storage event: %w", err)
	}
	enqueue, err := clickHouseIngress()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return enqueue(ctx, clickhouse.Object{
		Bucket: data.GetBucket(), Name: data.GetName(), Generation: data.GetGeneration(), Bytes: data.GetSize(),
	})
}
