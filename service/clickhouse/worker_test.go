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

func TestConfigAcceptsOnlyAppendEngines(t *testing.T) {
	raw, err := os.ReadFile("../../usage/clickhouse/rule.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, engine := range []string{"MergeTree", "ReplicatedMergeTree", "ReplacingMergeTree", "ReplicatedReplacingMergeTree"} {
		data := strings.Replace(string(raw), "expected_engine: MergeTree", "expected_engine: "+engine, 1)
		_, err := decodeConfig(strings.NewReader(data))
		if wantValid := engine == "MergeTree" || engine == "ReplicatedMergeTree"; (err == nil) != wantValid {
			t.Errorf("engine %s: %v", engine, err)
		}
	}
}

func TestVerificationSQLSharesPrefix(t *testing.T) {
	cfg := exampleConfig(t)
	cfg.When.Prefix = strings.Repeat("partition/", 80)
	cfg.ClickHouse.Batch.MaxFiles = 1000
	b := &Batch{ID: "test", Config: cfg, Objects: make([]Object, 1000)}
	for i := range b.Objects {
		b.Objects[i] = object(cfg, i)
	}
	if _, err := insertSQL(b); err != nil {
		t.Fatal(err)
	}
	query := verificationSQL(b)
	if len(query) > maxSelectorBytes || strings.Count(query, cfg.When.Bucket+"/"+cfg.When.Prefix) != 1 ||
		strings.Count(query, ".parquet") != 1000 || !strings.Contains(query, "'file-0999.parquet'") {
		t.Fatalf("verification SQL does not preserve the exact list compactly: %d bytes", len(query))
	}
}

func testJournal(t *testing.T) (context.Context, *Journal) {
	t.Helper()
	dsn := os.Getenv("BQTAIL_CH_TEST_DSN")
	if dsn == "" {
		t.Skip("set BQTAIL_CH_TEST_DSN to a disposable PostgreSQL server")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	t.Cleanup(cancel)
	pg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	admin := stdlib.OpenDB(*pg)
	t.Cleanup(func() { admin.Close() })
	schema := fmt.Sprintf("bqtail_test_%d", time.Now().UnixNano())
	if _, err := admin.ExecContext(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec("DROP SCHEMA " + schema + " CASCADE"); err != nil {
			t.Error(err)
		}
	})
	pg.RuntimeParams["search_path"] = schema
	j := &Journal{db: stdlib.OpenDB(*pg)}
	t.Cleanup(func() { j.Close() })
	if err := j.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return ctx, j
}

func TestJournalWorker253Files(t *testing.T) {
	ctx, j := testJournal(t)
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
	err := j.db.QueryRowContext(ctx, `SELECT config->'ClickHouse'->>'Target' FROM bqtail_ch_objects WHERE name=$1`,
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
	if _, err := j.finishVerification(ctx, leased.ID, "abandoned", "verified", ""); err == nil {
		t.Fatal("expired verifier completed a reclaimed lease")
	}
	if _, err := j.finishVerification(ctx, reclaimed.ID, "reclaimed", "written", ""); err != nil {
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

func TestClaimSkipsOlderPartialRevision(t *testing.T) {
	ctx, j := testJournal(t)
	older := exampleConfig(t)
	older.ClickHouse.Batch.MaxFiles = 2
	newer := older
	newer.ClickHouse.Target = "ingest.next_events"
	if err := j.Enqueue(ctx, older, object(older, 0)); err != nil {
		t.Fatal(err)
	}
	for _, i := range []int{1, 2} {
		if err := j.Enqueue(ctx, newer, object(newer, i)); err != nil {
			t.Fatal(err)
		}
	}
	// Older persisted configurations can lack an optional setting.
	if _, err := j.db.ExecContext(ctx, `UPDATE bqtail_ch_objects SET config=config #- '{ClickHouse,InsertSettings,MinInsertBlockRows}'
		WHERE config->'ClickHouse'->>'Target'=$1`, newer.ClickHouse.Target); err != nil {
		t.Fatal(err)
	}
	b, err := j.Claim(ctx, "newer")
	if err != nil || b == nil || b.Config.ClickHouse.Target != newer.ClickHouse.Target || len(b.Objects) != 2 {
		t.Fatalf("ready revision was blocked: batch=%+v err=%v", b, err)
	}
	if b.Config.ClickHouse.InsertSettings.MinInsertBlockRows != nil {
		t.Fatal("ready revision inherited a setting from the skipped revision")
	}
	if _, err := j.db.ExecContext(ctx, `UPDATE bqtail_ch_objects SET received_at=now()-interval '1 minute' WHERE batch_id IS NULL`); err != nil {
		t.Fatal(err)
	}
	for _, i := range []int{3, 4} {
		if err := j.Enqueue(ctx, newer, object(newer, i)); err != nil {
			t.Fatal(err)
		}
	}
	b, err = j.Claim(ctx, "older")
	if err != nil || b == nil || b.Config.ClickHouse.Target != older.ClickHouse.Target || len(b.Objects) != 1 {
		t.Fatalf("aged revision did not flush: batch=%+v err=%v", b, err)
	}
}

func TestWriteRetryLimitAndBackoff(t *testing.T) {
	ctx, j := testJournal(t)
	cfg := exampleConfig(t)
	cfg.ClickHouse.Batch.MaxFiles = 1
	if err := j.Enqueue(ctx, cfg, object(cfg, 0)); err != nil {
		t.Fatal(err)
	}
	var firstSubmission time.Time
	for attempt := 0; attempt < maxReadFailures; attempt++ {
		b, err := j.Claim(ctx, fmt.Sprintf("attempt-%d", attempt))
		if err != nil || b == nil || b.ID != "attempt-0" {
			t.Fatalf("attempt %d did not reuse the manifest: batch=%+v err=%v", attempt, b, err)
		}
		saved, err := j.finish(ctx, b.ID, "retry_write", "unavailable")
		if err != nil {
			t.Fatal(err)
		}
		var submitted time.Time
		var delay float64
		if err := j.db.QueryRowContext(ctx, `SELECT submitted_at,EXTRACT(EPOCH FROM (write_after-now()))
			FROM bqtail_ch_batches WHERE id=$1`, b.ID).Scan(&submitted, &delay); err != nil {
			t.Fatal(err)
		}
		if attempt == 0 {
			firstSubmission = submitted
		}
		if !submitted.Equal(firstSubmission) {
			t.Fatal("retry changed the original submission time")
		}
		wantState := "retry_write"
		if attempt == maxReadFailures-1 {
			wantState = "held"
		} else if wantDelay := float64(int64(10) << uint(attempt)); delay > wantDelay || delay < wantDelay-2 {
			t.Fatalf("attempt %d scheduled a %f second backoff", attempt, delay)
		}
		if saved != wantState {
			t.Fatalf("attempt %d entered %q, want %q", attempt, saved, wantState)
		}
		if _, err := j.db.ExecContext(ctx, `UPDATE bqtail_ch_batches SET write_after=now() WHERE id=$1`, b.ID); err != nil {
			t.Fatal(err)
		}
	}
	if b, err := j.Claim(ctx, "exhausted"); err != nil || b != nil {
		t.Fatalf("exhausted batch was retried: batch=%+v err=%v", b, err)
	}
}

func TestWriteRetryDrainsOnShutdownAndVerificationStops(t *testing.T) {
	ctx, j := testJournal(t)
	var failPreflight sync.Once
	var blockVerification sync.Once
	inserts := make(chan string, 2)
	releaseInsert := make(chan struct{})
	verifyStarted := make(chan struct{})
	server := httptest.NewTLSServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		query, _ := io.ReadAll(r.Body)
		switch {
		case strings.HasPrefix(string(query), "SELECT engine"):
			fail := false
			failPreflight.Do(func() { fail = true })
			if fail {
				rw.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			fmt.Fprintln(rw, "MergeTree")
		case strings.HasPrefix(string(query), "INSERT INTO"):
			if !strings.Contains(string(query), "file-0001.parquet") || strings.Count(string(query), ".parquet") != 1 {
				t.Errorf("retried INSERT changed membership: %s", query)
			}
			select {
			case inserts <- r.URL.Query().Get("query_id"):
			case <-r.Context().Done():
				return
			}
			select {
			case <-releaseInsert:
			case <-r.Context().Done():
			}
		case strings.HasPrefix(string(query), "SELECT toUInt8"):
			blockVerification.Do(func() {
				close(verifyStarted)
				<-r.Context().Done()
			})
			rw.WriteHeader(http.StatusServiceUnavailable)
		default:
			t.Errorf("unexpected query: %.120s", query)
			rw.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()
	var release sync.Once
	unblock := func() { release.Do(func() { close(releaseInsert) }) }
	defer unblock()
	cfg := exampleConfig(t)
	cfg.ClickHouse.Endpoint = server.URL
	cfg.ClickHouse.Batch.MaxFiles = 1
	if err := j.Enqueue(ctx, cfg, object(cfg, 1)); err != nil {
		t.Fatal(err)
	}
	w, err := NewWorker(j, "test", "test")
	if err != nil {
		t.Fatal(err)
	}
	w.client = server.Client()
	if ok, err := w.RunOne(ctx); !ok || err == nil || len(inserts) != 0 {
		t.Fatalf("preflight failure dispatched a write or disappeared: claimed=%v err=%v", ok, err)
	}
	var id string
	if err := j.db.QueryRowContext(ctx, `SELECT id FROM bqtail_ch_batches WHERE state='retry_write'`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	if ok, err := w.RunOne(ctx); ok || err != nil {
		t.Fatalf("write bypassed retry delay: claimed=%v err=%v", ok, err)
	}
	if _, err := j.db.ExecContext(ctx, `UPDATE bqtail_ch_batches SET write_after=now() WHERE id=$1`, id); err != nil {
		t.Fatal(err)
	}
	if err := j.Enqueue(ctx, cfg, object(cfg, 2)); err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopped := make(chan struct{})
	go func() {
		w.Run(runCtx)
		close(stopped)
	}()
	select {
	case queryID := <-inserts:
		if queryID != id {
			t.Fatalf("write used %q instead of pinned batch ID %q", queryID, id)
		}
	case <-ctx.Done():
		t.Fatal("retry did not reach ClickHouse")
	}
	cancel()
	select {
	case <-stopped:
		t.Fatal("writer stopped before ClickHouse acknowledged the insert")
	case <-time.After(50 * time.Millisecond):
	}
	unblock()
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("writer did not drain on shutdown")
	}
	var state string
	var pending int
	if err := j.db.QueryRowContext(ctx, `SELECT state,
		(SELECT count(*) FROM bqtail_ch_objects WHERE batch_id IS NULL) FROM bqtail_ch_batches WHERE id=$1`, id).Scan(&state, &pending); err != nil || state != "written" || pending != 1 {
		t.Fatalf("shutdown lost acknowledgment or made another claim: state=%q pending=%d err=%v", state, pending, err)
	}
	verifyCtx, cancelVerify := context.WithCancel(ctx)
	defer cancelVerify()
	verifyResult := make(chan error, 1)
	go func() {
		_, err := w.VerifyOne(verifyCtx)
		verifyResult <- err
	}()
	select {
	case <-verifyStarted:
	case <-ctx.Done():
		t.Fatal("verification never started")
	}
	cancelVerify()
	if err := <-verifyResult; err != nil {
		t.Fatalf("verification treated shutdown as a failed read: %v", err)
	}
	if _, err := j.db.ExecContext(ctx, `UPDATE bqtail_ch_batches SET verify_after=now() WHERE id=$1`, id); err != nil {
		t.Fatal(err)
	}
	for attempt := 1; attempt <= 5; attempt++ {
		if ok, err := w.VerifyOne(ctx); !ok || err == nil {
			t.Fatalf("attempt %d: claimed=%v err=%v", attempt, ok, err)
		}
		if ok, err := w.VerifyOne(ctx); ok || err != nil {
			t.Fatalf("verifier retried immediately: claimed=%v err=%v", ok, err)
		}
		if _, err := j.db.ExecContext(ctx, `UPDATE bqtail_ch_batches SET verify_after=now() WHERE id=$1`, id); err != nil {
			t.Fatal(err)
		}
	}
	var failures int
	if err := j.db.QueryRowContext(ctx, `SELECT state,verify_failures FROM bqtail_ch_batches WHERE id=$1`, id).Scan(&state, &failures); err != nil || state != "held" || failures != 5 {
		t.Fatalf("verifier did not escalate: state=%q failures=%d err=%v", state, failures, err)
	}
	if ok, err := w.VerifyOne(ctx); ok || err != nil || len(inserts) != 0 {
		t.Fatalf("held batch was retried: claimed=%v err=%v", ok, err)
	}
}
