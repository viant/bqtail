package clickhouse

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type Worker struct {
	journal *Journal
	client  *http.Client
	user    string
	pass    string
}

func NewWorker(j *Journal, user, pass string) (*Worker, error) {
	if user == "" || pass == "" {
		return nil, fmt.Errorf("BQTAIL_CH_USER and BQTAIL_CH_PASSWORD are required")
	}
	transport := http.DefaultTransport
	if base, ok := transport.(*http.Transport); ok {
		pooled := base.Clone()
		pooled.MaxIdleConnsPerHost = 12 // Retain connections for the maximum writer and verifier slots.
		transport = pooled
	}
	return &Worker{journal: j, user: user, pass: pass, client: &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (w *Worker) Run(ctx context.Context) {
	runLoop(ctx, w.RunOne)
}

func (w *Worker) RunVerification(ctx context.Context) {
	runLoop(ctx, w.VerifyOne)
}

func runLoop(ctx context.Context, runOne func(context.Context) (bool, error)) {
	for ctx.Err() == nil {
		done, err := runOne(ctx)
		if err != nil {
			log.Printf("ClickHouse worker: %v", err)
		}
		if !done || err != nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}
}

func (w *Worker) RunOne(ctx context.Context) (bool, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return false, err
	}
	claimCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	b, err := w.journal.Claim(claimCtx, "bqtail-"+hex.EncodeToString(nonce[:]))
	cancel()
	if b == nil || err != nil {
		return false, err
	}
	start := time.Now()
	// Shutdown stops new claims. The active write keeps its existing query deadlines.
	retry, err := w.insert(context.WithoutCancel(ctx), b)
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	state, failure := "written", ""
	if err != nil {
		state, failure = "held", err.Error()
		if retry {
			state = "retry_write"
		}
	}
	saved, finishErr := w.journal.finish(finishCtx, b.ID, state, failure)
	if finishErr != nil {
		return true, fmt.Errorf("batch %s remains submitted pending reconciliation: %w", b.ID, finishErr)
	}
	if err != nil {
		return true, fmt.Errorf("batch %s write (%s): %w", b.ID, saved, err)
	}
	var bytes int64
	for _, obj := range b.Objects {
		bytes += obj.Bytes
	}
	log.Printf("ClickHouse batch %s written feed=%s target=%s files=%d source_bytes=%d write_ms=%d",
		b.ID, b.Config.Feed, b.Config.ClickHouse.Target, len(b.Objects), bytes, time.Since(start).Milliseconds())
	return true, nil
}

func (w *Worker) insert(ctx context.Context, b *Batch) (retry bool, err error) {
	d := b.Config.ClickHouse
	query, err := insertSQL(b)
	if err != nil {
		return false, err
	}
	preflightCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	database, table, _ := strings.Cut(d.Target, ".")
	actual, err := w.query(preflightCtx, d, b.ID+"-engine", "SELECT engine FROM system.tables WHERE database = "+
		literal(database)+" AND name = "+literal(table)+" FORMAT TabSeparatedRaw", nil)
	if err != nil {
		return !permanentHTTP(err), err
	}
	if strings.TrimSpace(actual) != d.ExpectedEngine {
		return false, fmt.Errorf("target engine does not match expected_engine")
	}
	ctx, cancelInsert := context.WithTimeout(ctx, time.Duration(d.InsertSettings.MaxExecutionTime+30)*time.Second)
	defer cancelInsert()
	response, err := w.query(ctx, d, b.ID, query, d.InsertSettings.params())
	if err != nil {
		return false, err
	}
	if strings.TrimSpace(response) != "" {
		return false, fmt.Errorf("unexpected response body from INSERT, inspect ClickHouse query log")
	}
	return false, nil
}

var errSourceCoverage = errors.New("ClickHouse source paths do not match the manifest; inspect for missing or zero-row files")

// VerifyOne only reads ClickHouse. An expired verification lease can safely be reclaimed.
func (w *Worker) VerifyOne(ctx context.Context) (bool, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return false, err
	}
	token := hex.EncodeToString(nonce[:])
	claimCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	b, err := w.journal.claimVerification(claimCtx, token)
	cancel()
	if b == nil || err != nil {
		return false, err
	}
	verifyCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
	err = w.verify(verifyCtx, b, token)
	cancel()
	if err != nil && ctx.Err() != nil {
		// A shutdown interrupted this read. The next verifier can reclaim the lease.
		return true, nil
	}
	state, failure := "verified", ""
	if err != nil {
		state, failure = "written", err.Error()
		if errors.Is(err, errSourceCoverage) || permanentHTTP(err) {
			state = "held"
		}
	}
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	saved, finishErr := w.journal.finishVerification(finishCtx, b.ID, token, state, failure)
	if finishErr != nil {
		return true, finishErr
	}
	if err != nil {
		return true, fmt.Errorf("batch %s verification (%s): %w", b.ID, saved, err)
	}
	log.Printf("ClickHouse batch %s verified source coverage files=%d", b.ID, len(b.Objects))
	return true, nil
}

func (w *Worker) verify(ctx context.Context, b *Batch, token string) error {
	d := b.Config.ClickHouse
	actual, err := w.query(ctx, d, b.ID+"-verify-"+token, verificationSQL(b), url.Values{
		"max_threads":        {"1"},
		"max_execution_time": {"30"},
		"max_memory_usage":   {strconv.FormatInt(d.InsertSettings.MaxMemoryUsage, 10)},
	})
	if err != nil {
		return err
	}
	if strings.TrimSpace(actual) != "1" {
		if strings.TrimSpace(actual) == "0" {
			return errSourceCoverage
		}
		return fmt.Errorf("unexpected response from ClickHouse verification query")
	}
	return nil
}

func verificationSQL(b *Batch) string {
	cfg := b.Config
	database, table, _ := strings.Cut(cfg.ClickHouse.Target, ".")
	names := make([]string, 0, len(b.Objects))
	for _, obj := range b.Objects {
		names = append(names, literal(strings.TrimPrefix(obj.Name, cfg.When.Prefix)))
	}
	return "SELECT toUInt8(arraySort(groupUniqArray(_source_path)) = arraySort(arrayMap(name -> concat(" +
		literal(cfg.When.Bucket+"/"+cfg.When.Prefix) + ", name), [" + strings.Join(names, ", ") +
		"]))) FROM `" + database + "`.`" + table + "` WHERE _ingest_batch_id = " + literal(b.ID) + " FORMAT TabSeparatedRaw"
}

type queryRejection struct {
	id, code string
	status   int
}

func (e *queryRejection) Error() string {
	return fmt.Sprintf("ClickHouse rejected query %s (HTTP %d, exception %q)", e.id, e.status, e.code)
}

func permanentHTTP(err error) bool {
	var rejection *queryRejection
	// ClickHouse can use HTTP 400 for query resource limits as well as permanent errors.
	return errors.As(err, &rejection) && (rejection.status == http.StatusUnauthorized ||
		rejection.status == http.StatusForbidden || rejection.status == http.StatusNotFound)
}

func (w *Worker) query(ctx context.Context, d Destination, id, query string, settings url.Values) (string, error) {
	if settings == nil {
		settings = make(url.Values)
	}
	settings.Set("query_id", id)
	settings.Set("wait_end_of_query", "1")
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimSuffix(d.Endpoint, "/")+"/?"+settings.Encode(), strings.NewReader(query))
	if err != nil {
		return "", fmt.Errorf("invalid ClickHouse request")
	}
	req.SetBasicAuth(w.user, w.pass)
	req.Header.Set("Content-Type", "text/plain")
	resp, err := w.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("ClickHouse transport failed, inspect query %s", id)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
	if err != nil || len(body) > 4096 {
		return "", fmt.Errorf("incomplete ClickHouse acknowledgement for query %s", id)
	}
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-ClickHouse-Exception-Code") != "" {
		return "", &queryRejection{id: id, code: resp.Header.Get("X-ClickHouse-Exception-Code"), status: resp.StatusCode}
	}
	return string(body), nil
}

func insertSQL(b *Batch) (string, error) {
	cfg, d := b.Config, b.Config.ClickHouse
	if err := d.validate(); err != nil {
		return "", err
	}
	if len(b.Objects) == 0 || len(b.Objects) > d.Batch.MaxFiles || !bucketName.MatchString(cfg.When.Bucket) {
		return "", fmt.Errorf("invalid batch membership")
	}
	for _, part := range strings.Split(strings.TrimSuffix(cfg.When.Prefix, "/"), "/") {
		if !pathPart.MatchString(part) {
			return "", fmt.Errorf("invalid literal source prefix")
		}
	}
	var bytes int64
	names := make([]string, 0, len(b.Objects))
	for _, obj := range b.Objects {
		name := strings.TrimPrefix(obj.Name, cfg.When.Prefix)
		if obj.Bucket != cfg.When.Bucket || name == obj.Name || !pathPart.MatchString(name) ||
			obj.Bytes < 0 || obj.Bytes > d.Batch.MaxBytes-bytes {
			return "", fmt.Errorf("batch exceeds the size cap or contains an invalid source path")
		}
		bytes += obj.Bytes
		names = append(names, name)
	}
	selector := names[0]
	if len(names) > 1 {
		selector = "{" + strings.Join(names, ",") + "}"
	}
	source := "https://storage.googleapis.com/" + cfg.When.Bucket + "/" + cfg.When.Prefix + selector
	if len(source) > maxSelectorBytes {
		return "", fmt.Errorf("object selector exceeds query limit")
	}
	columns := make([]string, 0, len(d.Columns))
	structure := make([]string, 0, len(d.Columns))
	for _, c := range d.Columns {
		name := "`" + c.Name + "`"
		columns = append(columns, name)
		structure = append(structure, name+" "+c.Type)
	}
	db, table, _ := strings.Cut(d.Target, ".")
	projection := strings.Join(columns, ", ")
	return "INSERT INTO `" + db + "`.`" + table + "` (" + projection + ", _ingest_batch_id, _source_path) " +
		"SELECT " + projection + ", " + literal(b.ID) + ", concat(" +
		literal(cfg.When.Bucket+"/"+cfg.When.Prefix) + ", _file) FROM gcs(" + d.GCSCollection +
		", url=" + literal(source) + ", format='Parquet', structure=" + literal(strings.Join(structure, ", ")) + ")", nil
}

func literal(value string) string {
	return "'" + strings.NewReplacer("\\", "\\\\", "'", "\\'").Replace(value) + "'"
}

func (s Settings) params() url.Values {
	args := url.Values{
		"async_insert":                               {"0"},
		"max_threads":                                {strconv.Itoa(s.MaxThreads)},
		"max_insert_threads":                         {strconv.Itoa(s.MaxInsertThreads)},
		"max_memory_usage":                           {strconv.FormatInt(s.MaxMemoryUsage, 10)},
		"max_execution_time":                         {strconv.Itoa(s.MaxExecutionTime)},
		"s3_skip_empty_files":                        {"0"},
		"s3_throw_on_zero_files_match":               {"1"},
		"input_format_parquet_allow_missing_columns": {"0"},
		"input_format_allow_errors_num":              {"0"},
		"input_format_allow_errors_ratio":            {"0"},
	}
	if s.MinInsertBlockRows != nil {
		args.Set("min_insert_block_size_rows", strconv.Itoa(*s.MinInsertBlockRows))
	}
	if s.MinInsertBlockBytes > 0 {
		args.Set("min_insert_block_size_bytes", strconv.FormatInt(s.MinInsertBlockBytes, 10))
	}
	if s.InsertQuorum > 0 {
		args.Set("insert_quorum", strconv.Itoa(s.InsertQuorum))
	}
	return args
}
