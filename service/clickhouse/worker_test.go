package clickhouse

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

func exampleConfig(t *testing.T) Config {
	t.Helper()
	cfg, err := LoadConfig("../../usage/clickhouse/rule.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func object(cfg Config, i int) Object {
	return Object{Bucket: cfg.When.Bucket, Name: fmt.Sprintf("%sfile-%04d.parquet", cfg.When.Prefix, i), Generation: 1, Bytes: 100}
}

func TestBatchLimitsAndExactSelector(t *testing.T) {
	cfg := exampleConfig(t)
	cfg.ClickHouse.Batch.MaxFiles = 125
	items := make([]Object, 253)
	for i := range items {
		items[i] = object(cfg, i)
	}
	first, ready := selectObjects(cfg, items, 0)
	if !ready || len(first) != 125 {
		t.Fatalf("first batch files=%d ready=%v", len(first), ready)
	}
	sql, err := insertSQL(&Batch{ID: "pilot-test", Config: cfg, Objects: first})
	if err != nil || strings.Count(sql, ".parquet") != 125 || !strings.Contains(sql, "file-0124.parquet}") ||
		strings.Contains(sql, "file-0125.parquet") {
		t.Fatalf("incorrect exact-file SQL: %v", err)
	}
	if _, ready := selectObjects(cfg, items[250:], time.Second); ready {
		t.Fatal("partial batch should wait")
	}
	if tail, ready := selectObjects(cfg, items[250:], 31*time.Second); !ready || len(tail) != 3 {
		t.Fatal("partial batch did not close by age")
	}
	cfg.ClickHouse.Batch.MaxBytes = 250
	if batch, ready := selectObjects(cfg, items, 0); !ready || len(batch) != 2 {
		t.Fatal("batch did not split on bytes")
	}
	cfg.ClickHouse.Batch.MaxBytes = 99
	if batch, ready := selectObjects(cfg, items, 0); !ready || len(batch) != 1 {
		t.Fatal("oversized object should be claimed alone")
	} else if _, err := insertSQL(&Batch{Config: cfg, Objects: batch}); err == nil {
		t.Fatal("oversized object reached INSERT")
	}
}

func TestConfigRejectsUnknownSettings(t *testing.T) {
	raw, err := os.ReadFile("../../usage/clickhouse/rule.yaml")
	if err != nil {
		t.Fatal(err)
	}
	bad := strings.ReplaceAll(string(raw), "max_threads", "max_thread")
	if _, err := decodeConfig(strings.NewReader(bad)); err == nil {
		t.Fatal("unknown insert setting was accepted")
	}
}

func TestJournalWorker253Files(t *testing.T) {
	dsn := os.Getenv("BQTAIL_CH_TEST_DSN")
	if dsn == "" {
		t.Skip("set BQTAIL_CH_TEST_DSN to a disposable PostgreSQL server")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	pg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	admin := stdlib.OpenDB(*pg)
	defer admin.Close()
	schema := fmt.Sprintf("bqtail_test_%d", time.Now().UnixNano())
	if _, err := admin.ExecContext(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer admin.ExecContext(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
	pg.RuntimeParams["search_path"] = schema
	j := &Journal{db: stdlib.OpenDB(*pg)}
	defer j.Close()
	if err := j.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := j.db.ExecContext(ctx, `INSERT INTO bqtail_ch_batches (id,feed,state) VALUES ('legacy-done','legacy','done')`); err != nil {
		t.Fatal(err)
	}
	if err := j.Migrate(ctx); err != nil {
		t.Fatalf("repeat migration with a legacy done row: %v", err)
	}

	var mu sync.Mutex
	inserts := make(map[string]int)
	failNextInsert := false
	verifyStarted := make(chan struct{})
	releaseVerify := make(chan struct{})
	failVerification := true
	server := httptest.NewTLSServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		query, _ := io.ReadAll(r.Body)
		switch {
		case strings.HasPrefix(string(query), "SELECT engine"):
			fmt.Fprintln(rw, "MergeTree")
		case strings.HasPrefix(string(query), "INSERT INTO"):
			params := r.URL.Query()
			if params.Get("async_insert") != "0" || params.Get("max_threads") != "4" ||
				params.Get("min_insert_block_size_rows") != "0" || params.Get("wait_end_of_query") != "1" {
				t.Error("configured insert settings were not sent")
			}
			mu.Lock()
			defer mu.Unlock()
			inserts[params.Get("query_id")] = strings.Count(string(query), ".parquet")
			if failNextInsert {
				fmt.Fprint(rw, "late server exception")
			}
		case strings.HasPrefix(string(query), "SELECT toUInt8"):
			if r.URL.Query().Get("max_threads") != "1" {
				t.Error("verification did not use its own thread limit")
			}
			mu.Lock()
			fail := failVerification
			failVerification = false
			mu.Unlock()
			if fail {
				close(verifyStarted)
				select {
				case <-releaseVerify:
				case <-r.Context().Done():
				}
				rw.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			fmt.Fprintln(rw, "1")
		default:
			t.Errorf("unexpected query: %.120s", query)
			rw.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()
	cfg := exampleConfig(t)
	cfg.ClickHouse.Endpoint = server.URL
	cfg.ClickHouse.Batch.MaxFiles = 125
	for i := range 253 {
		if err := j.Enqueue(ctx, cfg, object(cfg, i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.Enqueue(ctx, cfg, object(cfg, 9)); err != nil {
		t.Fatal(err)
	}
	switchConfig := cfg
	switchConfig.ClickHouse.Target = "ingest.next_events"
	if err := j.Enqueue(ctx, switchConfig, object(cfg, 9)); err != nil {
		t.Fatal(err)
	}
	var pinnedTarget string
	err = j.db.QueryRowContext(ctx, `SELECT config->'ClickHouse'->>'Target' FROM bqtail_ch_objects WHERE name=$1`,
		object(cfg, 9).Name).Scan(&pinnedTarget)
	if err != nil || pinnedTarget != cfg.ClickHouse.Target {
		t.Fatalf("redelivery changed target: target=%q err=%v", pinnedTarget, err)
	}
	replaced := object(cfg, 9)
	replaced.Generation++
	if err := j.Enqueue(ctx, cfg, replaced); err == nil {
		t.Fatal("overwrite of immutable name was accepted")
	}
	w, err := NewWorker(j, "test", "test")
	if err != nil {
		t.Fatal(err)
	}
	w.client = server.Client()
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 6 {
				if _, err := w.RunOne(ctx); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	var written int
	if err := j.db.QueryRowContext(ctx, `SELECT count(*) FROM bqtail_ch_batches WHERE state='written'`).Scan(&written); err != nil || written != 2 {
		t.Fatalf("writer did not checkpoint before verification: written=%d err=%v", written, err)
	}
	leased, err := j.claimVerification(ctx, "abandoned")
	if err != nil || leased == nil {
		t.Fatalf("could not acquire test lease: %v", err)
	}
	if _, err := j.db.ExecContext(ctx, `UPDATE bqtail_ch_batches SET verify_after=now()-interval '1 minute' WHERE id=$1`, leased.ID); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := j.claimVerification(ctx, "reclaimed")
	if err != nil || reclaimed == nil || reclaimed.ID != leased.ID {
		t.Fatalf("expired verification was not reclaimed: %v", err)
	}
	if err := j.finishVerification(ctx, leased.ID, "abandoned", "verified", ""); err == nil {
		t.Fatal("expired verifier completed a reclaimed lease")
	}
	if err := j.finishVerification(ctx, reclaimed.ID, "reclaimed", "written", ""); err != nil {
		t.Fatal(err)
	}
	verifyResult := make(chan error, 1)
	go func() {
		_, err := w.VerifyOne(ctx)
		verifyResult <- err
	}()
	select {
	case <-verifyStarted:
	case <-ctx.Done():
		t.Fatal("verifier never started")
	}
	var unblock sync.Once
	defer unblock.Do(func() { close(releaseVerify) })
	if _, err := j.db.ExecContext(ctx, "UPDATE bqtail_ch_objects SET received_at=now()-interval '1 minute' WHERE batch_id IS NULL"); err != nil {
		t.Fatal(err)
	}
	if done, err := w.RunOne(ctx); err != nil || !done {
		t.Fatalf("aged final batch: done=%v err=%v", done, err)
	}
	unblock.Do(func() { close(releaseVerify) })
	if err := <-verifyResult; err == nil {
		t.Fatal("verification read failure was not reported")
	}
	if _, err := j.db.ExecContext(ctx, `UPDATE bqtail_ch_batches SET verify_after=now() WHERE state='written'`); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if ok, err := w.VerifyOne(ctx); err != nil || !ok {
			t.Fatalf("retry and drain verification: claimed=%v err=%v", ok, err)
		}
	}
	if ok, err := w.VerifyOne(ctx); err != nil || ok {
		t.Fatalf("verifier picked up legacy done work: claimed=%v err=%v", ok, err)
	}
	mu.Lock()
	var counts = map[int]int{}
	for _, size := range inserts {
		counts[size]++
	}
	failNextInsert = true
	mu.Unlock()
	if len(counts) != 2 || counts[125] != 2 || counts[3] != 1 {
		t.Fatalf("unexpected insert counts: %v", counts)
	}
	cfg.ClickHouse.Batch.MaxFiles = 1
	if err := j.Enqueue(ctx, cfg, object(cfg, 254)); err != nil {
		t.Fatal(err)
	}
	if done, err := w.RunOne(ctx); err == nil || !done {
		t.Fatal("HTTP 200 with a late exception was marked successful")
	}
	if done, err := w.RunOne(ctx); err != nil || done {
		t.Fatalf("held batch was retried: done=%v err=%v", done, err)
	}
	var done, held, files int
	err = j.db.QueryRowContext(ctx, `SELECT count(*) FILTER (WHERE state='verified'), count(*) FILTER (WHERE state='held'),
		(SELECT count(*) FROM bqtail_ch_objects) FROM bqtail_ch_batches`).Scan(&done, &held, &files)
	if err != nil || done != 3 || held != 1 || files != 254 {
		t.Fatalf("unexpected journal: done=%d held=%d files=%d err=%v", done, held, files, err)
	}
}
