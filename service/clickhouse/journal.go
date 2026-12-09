package clickhouse

import (
	"context"
	"crypto/sha256"
	"database/sql"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

//go:embed journal.sql
var journalSQL string

type Journal struct{ db *sql.DB }

func OpenJournal(dsn string) (*Journal, error) {
	if dsn == "" {
		return nil, fmt.Errorf("BQTAIL_CH_JOURNAL_DSN is required")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(4)
	return &Journal{db: db}, nil
}

func (j *Journal) Close() error { return j.db.Close() }

func (j *Journal) Migrate(ctx context.Context) error {
	tx, err := j.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, stmt := range strings.Split(journalSQL, ";") {
		if strings.TrimSpace(stmt) != "" {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

type Object struct {
	ID         int64
	Bucket     string
	Name       string
	Generation int64
	Bytes      int64
}

type Batch struct {
	ID      string
	Config  Config
	Objects []Object
}

func (j *Journal) Enqueue(ctx context.Context, cfg Config, obj Object) error {
	if obj.Bucket != cfg.When.Bucket || !strings.HasPrefix(obj.Name, cfg.When.Prefix) ||
		!strings.HasSuffix(obj.Name, cfg.When.Suffix) {
		return nil
	}
	name := strings.TrimPrefix(obj.Name, cfg.When.Prefix)
	if obj.Generation <= 0 || obj.Bytes < 0 || len(obj.Name) > 1024 || !pathPart.MatchString(name) {
		return fmt.Errorf("matched object must have a generation, size and a literal filename directly under the configured prefix")
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		return err
	}
	revision := sha256.Sum256(raw)
	result, err := j.db.ExecContext(ctx, `INSERT INTO bqtail_ch_objects
		(feed,bucket,name,generation,bytes,revision,config)
		VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb) ON CONFLICT (feed,bucket,name) DO NOTHING`,
		cfg.Feed, obj.Bucket, obj.Name, obj.Generation, obj.Bytes, hex.EncodeToString(revision[:]), string(raw))
	if err != nil {
		return err
	}
	if count, err := result.RowsAffected(); err != nil || count == 1 {
		return err
	}
	var existing int64
	err = j.db.QueryRowContext(ctx, `SELECT generation FROM bqtail_ch_objects
		WHERE feed=$1 AND bucket=$2 AND name=$3`, cfg.Feed, obj.Bucket, obj.Name).Scan(&existing)
	if err != nil {
		return err
	}
	if existing != obj.Generation {
		return fmt.Errorf("source key was reused with a different generation")
	}
	return nil
}

func (j *Journal) Claim(ctx context.Context, id string) (*Batch, error) {
	tx, err := j.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var locked bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock(104237, 1)`).Scan(&locked); err != nil || !locked {
		return nil, err
	}
	var retryID string
	err = tx.QueryRowContext(ctx, `UPDATE bqtail_ch_batches SET state='submitted'
		WHERE id=(SELECT id FROM bqtail_ch_batches WHERE state='retry_write' AND write_after <= now()
		          ORDER BY write_after,id LIMIT 1) RETURNING id`).Scan(&retryID)
	if err == nil {
		b, err := loadAssignedBatch(ctx, tx, retryID)
		if err != nil {
			return nil, err
		}
		return b, tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	b := &Batch{ID: id}
	// The revision hashes the full configuration, including the feed.
	skipped := []string{}
	var headID int64
	for {
		var raw []byte
		var revision, feed string
		var receivedAt, now time.Time
		err = tx.QueryRowContext(ctx, `SELECT id,feed,revision,config,received_at,now()
			FROM bqtail_ch_objects WHERE batch_id IS NULL AND id>$1 AND NOT (revision=ANY($2))
			ORDER BY id LIMIT 1`, headID, skipped).Scan(&headID, &feed, &revision, &raw, &receivedAt, &now)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		var cfg Config
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return nil, err
		}
		candidates, err := readObjects(ctx, tx, `SELECT id,bucket,name,generation,bytes FROM bqtail_ch_objects
			WHERE batch_id IS NULL AND feed=$1 AND revision=$2 ORDER BY id LIMIT $3`,
			feed, revision, cfg.ClickHouse.Batch.MaxFiles+1)
		if err != nil {
			return nil, err
		}
		files, ready := selectObjects(cfg, candidates, now.Sub(receivedAt))
		if ready && len(files) > 0 {
			b.Config = cfg
			b.Objects = files
			break
		}
		skipped = append(skipped, revision)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO bqtail_ch_batches (id,feed,state) VALUES ($1,$2,'submitted')`, b.ID, b.Config.Feed); err != nil {
		return nil, err
	}
	ids := make([]int64, len(b.Objects))
	for i, obj := range b.Objects {
		ids[i] = obj.ID
	}
	result, err := tx.ExecContext(ctx, `UPDATE bqtail_ch_objects SET batch_id=$1 WHERE id=ANY($2) AND batch_id IS NULL`, b.ID, ids)
	if err != nil {
		return nil, err
	}
	if count, err := result.RowsAffected(); err != nil || count != int64(len(ids)) {
		return nil, fmt.Errorf("batch assignment affected %d of %d objects", count, len(ids))
	}
	return b, tx.Commit()
}

func readObjects(ctx context.Context, tx *sql.Tx, query string, args ...any) ([]Object, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var objects []Object
	for rows.Next() {
		var obj Object
		if err := rows.Scan(&obj.ID, &obj.Bucket, &obj.Name, &obj.Generation, &obj.Bytes); err != nil {
			return nil, err
		}
		objects = append(objects, obj)
	}
	return objects, rows.Err()
}

func loadAssignedBatch(ctx context.Context, tx *sql.Tx, id string) (*Batch, error) {
	b := &Batch{ID: id}
	var raw []byte
	if err := tx.QueryRowContext(ctx, `SELECT config FROM bqtail_ch_objects
		WHERE batch_id=$1 ORDER BY id LIMIT 1`, id).Scan(&raw); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(raw, &b.Config); err != nil {
		return nil, err
	}
	var err error
	b.Objects, err = readObjects(ctx, tx, `SELECT id,bucket,name,generation,bytes
		FROM bqtail_ch_objects WHERE batch_id=$1 ORDER BY id`, id)
	return b, err
}

func selectObjects(cfg Config, candidates []Object, age time.Duration) ([]Object, bool) {
	limits := cfg.ClickHouse.Batch
	var bytes int64
	selectorBytes := len(cfg.When.Prefix) + len(cfg.When.Bucket) + 64
	for i, obj := range candidates {
		selectorBytes += len(strings.TrimPrefix(obj.Name, cfg.When.Prefix)) + 1
		if i == limits.MaxFiles || (i > 0 && (obj.Bytes > limits.MaxBytes-bytes || selectorBytes > maxSelectorBytes)) {
			return candidates[:i], true
		}
		// Oversized files get a singleton manifest. The worker holds it before any insert.
		if i == 0 && obj.Bytes > limits.MaxBytes {
			return candidates[:1], true
		}
		bytes += obj.Bytes
		if bytes == limits.MaxBytes || i+1 == limits.MaxFiles {
			return candidates[:i+1], true
		}
	}
	return candidates, age >= time.Duration(limits.MaxAgeSeconds)*time.Second
}

const maxReadFailures = 5

func (j *Journal) finish(ctx context.Context, id, state, failure string) (string, error) {
	var saved string
	err := j.db.QueryRowContext(ctx, `UPDATE bqtail_ch_batches
		SET state=CASE WHEN $2='retry_write' AND write_failures+1 >= $4 THEN 'held' ELSE $2 END,
		    failure=NULLIF($3,''),
		    written_at=CASE WHEN $2='written' THEN now() END, verify_after=now(),
		    write_after=CASE WHEN $2='retry_write' THEN now()+interval '10 seconds'*power(2,write_failures) ELSE write_after END,
		    finished_at=CASE WHEN $2='held' OR ($2='retry_write' AND write_failures+1 >= $4) THEN now() END,
		    write_failures=write_failures+CASE WHEN $2='retry_write' THEN 1 ELSE 0 END
		WHERE id=$1 AND state='submitted' RETURNING state`, id, state, failure, maxReadFailures).Scan(&saved)
	if errors.Is(err, sql.ErrNoRows) {
		err = fmt.Errorf("batch %s is no longer submitted", id)
	}
	return saved, err
}

func (j *Journal) claimVerification(ctx context.Context, token string) (*Batch, error) {
	tx, err := j.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var id string
	err = tx.QueryRowContext(ctx, `WITH candidate AS (
		SELECT id FROM bqtail_ch_batches WHERE state='written' AND verify_after <= now()
		ORDER BY verify_after, written_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
	)
	UPDATE bqtail_ch_batches AS batch SET verify_token=$1, verify_after=now()+interval '90 seconds'
	FROM candidate WHERE batch.id=candidate.id RETURNING batch.id`, token).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	b, err := loadAssignedBatch(ctx, tx, id)
	if err != nil {
		return nil, err
	}
	return b, tx.Commit()
}

func (j *Journal) finishVerification(ctx context.Context, id, token, state, failure string) (string, error) {
	var saved string
	err := j.db.QueryRowContext(ctx, `UPDATE bqtail_ch_batches
		SET state=CASE WHEN $3='written' AND verify_failures+1 >= $5 THEN 'held' ELSE $3 END,
		    failure=NULLIF($4,''), verify_token=NULL,
		    verify_failures=verify_failures+CASE WHEN $3='written' THEN 1 ELSE 0 END,
		    verify_after=now()+interval '30 seconds'*power(2,verify_failures),
		    finished_at=CASE WHEN $3<>'written' OR verify_failures+1 >= $5 THEN now() END
		WHERE id=$1 AND verify_token=$2 AND state='written' RETURNING state`,
		id, token, state, failure, maxReadFailures).Scan(&saved)
	if errors.Is(err, sql.ErrNoRows) {
		err = fmt.Errorf("batch %s verification lease was lost", id)
	}
	return saved, err
}
