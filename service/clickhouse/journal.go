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
	var b Batch
	b.ID = id
	var raw []byte
	var revision, feed string
	var oldest time.Time
	var now time.Time
	err = tx.QueryRowContext(ctx, `SELECT feed,revision,config,received_at,now()
		FROM bqtail_ch_objects WHERE batch_id IS NULL ORDER BY id LIMIT 1`).Scan(&feed, &revision, &raw, &oldest, &now)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(raw, &b.Config); err != nil {
		return nil, err
	}
	limits := b.Config.ClickHouse.Batch
	rows, err := tx.QueryContext(ctx, `SELECT id,bucket,name,generation,bytes FROM bqtail_ch_objects
		WHERE batch_id IS NULL AND feed=$1 AND revision=$2 ORDER BY id LIMIT $3`, feed, revision, limits.MaxFiles+1)
	if err != nil {
		return nil, err
	}
	var candidates []Object
	for rows.Next() {
		var obj Object
		if err := rows.Scan(&obj.ID, &obj.Bucket, &obj.Name, &obj.Generation, &obj.Bytes); err != nil {
			rows.Close()
			return nil, err
		}
		candidates = append(candidates, obj)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	b.Objects, locked = selectObjects(b.Config, candidates, now.Sub(oldest))
	if !locked || len(b.Objects) == 0 {
		return nil, nil
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO bqtail_ch_batches (id,feed,state) VALUES ($1,$2,'submitted')`, b.ID, feed); err != nil {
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
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &b, nil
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

func (j *Journal) finish(ctx context.Context, id, state, failure string) error {
	result, err := j.db.ExecContext(ctx, `UPDATE bqtail_ch_batches
		SET state=$2,failure=NULLIF($3,''),finished_at=now() WHERE id=$1 AND state='submitted'`, id, state, failure)
	if err != nil {
		return err
	}
	if count, err := result.RowsAffected(); err != nil || count != 1 {
		return fmt.Errorf("batch %s finalization affected %d rows", id, count)
	}
	return nil
}
