package clickhouse

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/viant/afs"
	"golang.org/x/sync/errgroup"
)

// Bound both the IN list and the expected coverage response. A single valid
// chunk can exceed the grouping budget when its directory prefix is long.
const (
	maxVerifyChunks = 128
	maxVerifyBytes  = 4 << 20
)

type verificationChunk struct {
	key, id string
	names   []string
}

// Verify checks the exact source paths for every acknowledged chunk in a directory.
func (c *Client) Verify(ctx context.Context, fs afs.Service, stateURL string, sources ...Object) error {
	m, err := readManifest(ctx, fs, stateURL+"/manifest.json")
	if err != nil {
		return err
	}
	if err := m.validate(); err != nil {
		return err
	}
	if len(m.Batches) == 0 {
		return nil
	}
	// Markers are immutable. A concurrent acknowledgement missed by this
	// listing is retried, and verified markers are still created conditionally.
	objects, err := fs.List(ctx, stateURL)
	if err != nil {
		return fmt.Errorf("list ClickHouse verification checkpoints: %w", err)
	}
	markers := make(map[string]bool, len(objects))
	for _, obj := range objects {
		if !obj.IsDir() {
			markers[obj.URL()] = true
		}
	}
	var pending []verificationChunk
	for i, chunk := range m.Batches {
		key, id := chunkKey(stateURL, i)
		if !markers[key+".written"] {
			return fmt.Errorf("batch %s has no durable INSERT acknowledgement", id)
		}
		if !markers[key+".verified"] {
			pending = append(pending, verificationChunk{key, id, chunk.Names})
		}
	}
	if len(pending) == 0 {
		return nil
	}

	// Only missing paths need the generation index. Reuse it across groups.
	sourcesByURL := sync.OnceValue(func() map[string]Object {
		index := make(map[string]Object, len(sources))
		for _, source := range sources {
			index[source.URL] = source
		}
		return index
	})
	prefix := m.Destination.SourceBucket + "/" + m.Prefix
	// ClickHouse JSON can escape each slash in the source path.
	prefixBytes := len(prefix) + strings.Count(prefix, "/")
	for len(pending) > 0 {
		limit := int64(4096) // JSON metadata and statistics
		count := 0
		for _, item := range pending[:min(len(pending), maxVerifyChunks)] {
			size := int64(len(item.id) + 128)
			for _, name := range item.names {
				size += int64(prefixBytes + len(name) + 4)
			}
			if count > 0 && limit+size > maxVerifyBytes {
				break
			}
			limit += size
			count++
		}
		group := pending[:count]
		paths, err := c.queryCoverage(ctx, m.Destination, group, limit)
		if err != nil {
			return err
		}
		if err := verifyCoverage(ctx, fs, prefix, group, paths, sourcesByURL); err != nil {
			return err
		}
		pending = pending[count:]
	}
	return nil
}

type coverageResult struct {
	Data []struct {
		ID    string   `json:"batch_id"`
		Paths []string `json:"paths"`
	} `json:"data"`
	Rows       *int   `json:"rows"`
	Exception  string `json:"exception"`
	Statistics struct {
		RowsRead  uint64 `json:"rows_read"`
		BytesRead uint64 `json:"bytes_read"`
	} `json:"statistics"`
}

func (c *Client) queryCoverage(ctx context.Context, d Destination, chunks []verificationChunk, limit int64) (map[string][]string, error) {
	ids := make([]string, len(chunks))
	paths := make(map[string][]string, len(chunks))
	for i, chunk := range chunks {
		ids[i] = literal(chunk.id)
		paths[chunk.id] = nil
	}
	database, table, _ := strings.Cut(d.Target, ".")
	// One extra distinct path is enough to detect an overfull batch.
	sql := "SELECT _ingest_batch_id AS batch_id, groupUniqArray(" + strconv.Itoa(d.Batch.MaxFiles+1) +
		")(_source_path) AS paths FROM `" + database + "`.`" + table +
		"` WHERE _ingest_batch_id IN (" + strings.Join(ids, ",") + ") GROUP BY _ingest_batch_id FORMAT JSON"
	settings := url.Values{
		"max_threads": {strconv.Itoa(min(4, d.InsertSettings.MaxThreads))}, "max_execution_time": {"30"},
		"max_memory_usage": {strconv.FormatInt(d.InsertSettings.MaxMemoryUsage, 10)},
	}
	if d.ExpectedEngine == "Distributed" {
		settings.Set("skip_unavailable_shards", "0")
		settings.Set("optimize_skip_unused_shards", "0")
	}
	queryID := chunks[0].id + "-verify"
	started := time.Now()
	queryCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
	actual, err := c.queryWithLimit(queryCtx, d, queryID, sql, settings, limit)
	cancel()
	if err != nil {
		return nil, fmt.Errorf("verify %d ClickHouse chunks after %s: %w", len(chunks), time.Since(started), err)
	}
	var result coverageResult
	if err := json.Unmarshal([]byte(actual), &result); err != nil {
		return nil, fmt.Errorf("decode ClickHouse coverage for %s: %w", queryID, err)
	}
	if result.Data == nil || result.Rows == nil || *result.Rows != len(result.Data) || result.Exception != "" {
		return nil, fmt.Errorf("incomplete ClickHouse coverage for %s", queryID)
	}
	for _, row := range result.Data {
		existing, expected := paths[row.ID]
		if !expected || existing != nil || row.Paths == nil {
			return nil, fmt.Errorf("unexpected or duplicate ClickHouse coverage row for %s", queryID)
		}
		paths[row.ID] = row.Paths
	}
	log.Printf("ClickHouse coverage query=%s target=%s chunks=%d rows_read=%d bytes_read=%d elapsed_ms=%d",
		queryID, d.Target, len(chunks), result.Statistics.RowsRead, result.Statistics.BytesRead, time.Since(started).Milliseconds())

	return paths, nil
}

func verifyCoverage(ctx context.Context, fs afs.Service, prefix string, chunks []verificationChunk, paths map[string][]string, sources func() map[string]Object) error {
	// Keep checkpoint progress for earlier chunks when a later chunk fails.
	var checkpoints errgroup.Group
	checkpoints.SetLimit(8)
	var coverageErr error
	for _, chunk := range chunks {
		if ctx.Err() != nil {
			break
		}
		coverageErr = chunk.checkPaths(ctx, prefix, paths[chunk.id], sources)
		if coverageErr != nil {
			break
		}
		checkpoints.Go(func() error {
			_, err := create(ctx, fs, chunk.key+".verified", []byte(chunk.id))
			if err != nil {
				return fmt.Errorf("checkpoint verified batch %s: %w", chunk.id, err)
			}
			return nil
		})
	}
	return errors.Join(coverageErr, checkpoints.Wait(), ctx.Err())
}

func (chunk verificationChunk) checkPaths(ctx context.Context, prefix string, paths []string, sources func() map[string]Object) error {
	expected := make(map[string]bool, len(chunk.names))
	for _, name := range chunk.names {
		expected[prefix+name] = true
	}
	for _, loaded := range paths {
		if !expected[loaded] {
			return fmt.Errorf("unexpected ClickHouse source in batch %s", chunk.id)
		}
		delete(expected, loaded)
	}
	if len(expected) == 0 {
		return nil
	}
	// GROUP BY omits a chunk entirely if all its inputs produced zero rows.
	missing := make([]Object, 0, len(expected))
	index := sources()
	for path := range expected {
		source, ok := index["gs://"+path]
		if !ok || source.Generation <= 0 {
			return fmt.Errorf("missing frozen GCS generation for source in batch %s", chunk.id)
		}
		missing = append(missing, source)
	}
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	if err := confirmEmptyParquet(ctx, missing); err != nil {
		return fmt.Errorf("ClickHouse source coverage could not be confirmed for batch %s: %w", chunk.id, err)
	}
	return nil
}
