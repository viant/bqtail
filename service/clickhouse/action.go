package clickhouse

import (
	"context"
	"crypto/sha256"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/viant/afs"
	"github.com/viant/afs/option"
)

// Workflow SQL is a single SELECT. Reject ambiguous text even inside literals,
// including SETTINGS that could override the bounded HTTP parameters.
var selectStart = regexp.MustCompile("(?i)^SELECT[ \t\r\n]+")
var unsafeSelect = regexp.MustCompile(`(?i);|--|//|/\*|\*/|#|\x00|\b(SETTINGS|INTO|FORMAT|INSERT|DELETE|TRUNCATE|ALTER|DROP|CREATE|UPDATE)\b`)

// Append executes one workflow INSERT SELECT per durable state key.
func (c *Client) Append(ctx context.Context, fs afs.Service, stateURL string, d Destination, target string, selectSQL string) error {
	if err := ValidateAppend(target, selectSQL); err != nil {
		return err
	}
	db, table, _ := strings.Cut(target, ".")
	selectSQL = strings.TrimSpace(selectSQL)
	if strings.TrimSpace(stateURL) == "" {
		return fmt.Errorf("append requires a state URL")
	}
	written, err := fs.Exists(ctx, stateURL+".written", option.NewObjectKind(true))
	if err != nil || written {
		return err
	}
	id := fmt.Sprintf("bqtail-%x", sha256.Sum256([]byte(stateURL)))
	submitted, err := fs.Exists(ctx, stateURL+".submitted", option.NewObjectKind(true))
	if err != nil {
		return err
	}
	if submitted {
		return fmt.Errorf("append %s requires reconciliation at %s", id, stateURL)
	}

	if d.Target != target {
		d.ExpectedEngine = ""
	}
	d.Target = target
	// Background execution applies to file loads only.
	d.BackgroundInsert, d.Workload = false, ""
	// SELECT reads the workflow relation independently of the ingestion read mode.
	d.IngestionMode, d.Cluster = "coordinator_read", ""
	d, err = c.Resolve(ctx, d, id)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= time.Duration(d.InsertSettings.MaxExecutionTime+45)*time.Second {
		return fmt.Errorf("insufficient time to submit and checkpoint append %s", id)
	}
	claimCtx, cancelClaim := context.WithTimeout(ctx, 5*time.Second)
	acquired, err := create(claimCtx, fs, stateURL+".submitted", []byte(id))
	cancelClaim()
	if err != nil {
		return fmt.Errorf("claim append %s: %w", id, err)
	}
	if !acquired {
		return fmt.Errorf("concurrent append %s requires reconciliation at %s", id, stateURL)
	}
	params := d.InsertSettings.params()
	if d.ExpectedEngine == "Distributed" {
		params.Set("distributed_foreground_insert", "1")
		params.Set("parallel_distributed_insert_select", "0")
		params.Set("insert_distributed_one_random_shard", "0")
		params.Set("skip_unavailable_shards", "0")
	}
	insertCtx, cancel := context.WithTimeout(ctx, time.Duration(d.InsertSettings.MaxExecutionTime+30)*time.Second)
	defer cancel()
	reply, err := c.query(insertCtx, d, id, "INSERT INTO `"+db+"`.`"+table+"` "+selectSQL, params)
	if err != nil {
		return fmt.Errorf("append %s requires reconciliation: %w", id, err)
	}
	if strings.TrimSpace(reply) != "" {
		return fmt.Errorf("unexpected INSERT response for append %s, reconciliation required", id)
	}
	return acknowledge(ctx, fs, stateURL, id)
}

// Relation returns the source columns and frozen batch scope for a verified workflow directory.
func (c *Client) Relation(ctx context.Context, fs afs.Service, stateURL string) (string, error) {
	m, err := readManifest(ctx, fs, stateURL+"/manifest.json")
	if err != nil {
		return "", err
	}
	if err := m.validate(); err != nil {
		return "", err
	}
	if len(m.Batches) == 0 {
		return "", fmt.Errorf("empty ClickHouse manifest at %s", stateURL)
	}
	columns := make([]string, len(m.Destination.Columns))
	for i, col := range m.Destination.Columns {
		columns[i] = "`" + col.Name + "`"
	}
	ids := make([]string, len(m.Batches))
	for i := range m.Batches {
		_, id := chunkKey(stateURL, i)
		ids[i] = literal(id)
	}
	db, table, _ := strings.Cut(m.Destination.Target, ".")
	return "(SELECT " + strings.Join(columns, ", ") + " FROM `" + db + "`.`" + table + "` WHERE _ingest_batch_id IN (" + strings.Join(ids, ", ") + "))", nil
}

// ValidateAppend checks the bounded append-only SQL surface before submission.
func ValidateAppend(target, sql string) error {
	db, table, ok := strings.Cut(target, ".")
	if !ok || !identifier.MatchString(db) || !identifier.MatchString(table) {
		return fmt.Errorf("append target must be a qualified table identifier")
	}
	sql = strings.TrimSpace(sql)
	if !selectStart.MatchString(sql) || unsafeSelect.MatchString(sql) {
		return fmt.Errorf("append requires a single SELECT without comments, output clauses or settings")
	}
	return nil
}

// ValidateObjects rejects invalid source selectors and oversized files before any INSERT.
func ValidateObjects(d Destination, source string, objects []Object) error {
	_, err := freeze(d, source, objects)
	return err
}
