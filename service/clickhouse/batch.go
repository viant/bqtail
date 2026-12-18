package clickhouse

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/viant/afs"
	"github.com/viant/afs/file"
	"github.com/viant/afs/option"
	"github.com/viant/bqtail/base"
)

type Object struct {
	URL        string
	Bytes      int64
	Generation int64
}

type manifest struct {
	Destination Destination
	Prefix      string
	Batches     []chunk
}

type chunk struct {
	Names       []string
	SourceBytes int64
}

func freeze(d Destination, source string, objects []Object) (*manifest, error) {
	dir, _, ok := strings.Cut(strings.TrimPrefix(source, "gs://"), "/")
	if !ok || !strings.HasPrefix(source, "gs://") || dir != d.SourceBucket {
		return nil, fmt.Errorf("ClickHouse requires the configured GCS source bucket")
	}
	i := strings.LastIndex(source, "/")
	baseURL := source[:i+1]
	prefix := strings.TrimPrefix(baseURL, "gs://"+dir+"/")
	if !validPrefix(prefix) {
		return nil, fmt.Errorf("invalid literal GCS directory")
	}
	m := &manifest{Destination: d, Prefix: prefix}
	sort.Slice(objects, func(i, j int) bool { return objects[i].URL < objects[j].URL })
	overhead := m.selectorOverhead()
	var names []string
	var size int64
	selector := overhead
	previous := ""
	for _, obj := range objects {
		name := strings.TrimPrefix(obj.URL, baseURL)
		if name == obj.URL || !validName(name) ||
			obj.Bytes < 0 || obj.Bytes > d.Batch.MaxBytes || overhead+len(name)+1 > maxSelectorBytes {
			return nil, fmt.Errorf("object exceeds ClickHouse batch limits or has an invalid GCS filename: %q", obj.URL)
		}
		if name == previous {
			continue
		}
		previous = name
		if len(names) == d.Batch.MaxFiles || obj.Bytes > d.Batch.MaxBytes-size || selector+len(name)+1 > maxSelectorBytes {
			m.Batches = append(m.Batches, chunk{Names: names, SourceBytes: size})
			names, size, selector = nil, 0, overhead
		}
		names = append(names, name)
		size += obj.Bytes
		selector += len(name) + 1
	}
	if len(names) > 0 {
		m.Batches = append(m.Batches, chunk{Names: names, SourceBytes: size})
	}
	return m, nil
}

func validPrefix(prefix string) bool {
	if prefix == "" {
		return true
	}
	dir, trailingSlash := strings.CutSuffix(prefix, "/")
	if !trailingSlash {
		return false
	}
	for _, part := range strings.Split(dir, "/") {
		if !pathPart.MatchString(part) {
			return false
		}
	}
	return true
}

func validName(name string) bool {
	return pathPart.MatchString(name) && strings.HasSuffix(name, ".parquet")
}

func (m *manifest) selectorOverhead() int {
	return len("https://storage.googleapis.com/") + len(m.Destination.SourceBucket) + 1 + len(m.Prefix) + 2
}

func (m *manifest) validate() error {
	if err := m.Destination.Validate(); err != nil {
		return err
	}
	if !validPrefix(m.Prefix) {
		return fmt.Errorf("invalid GCS prefix in ClickHouse manifest")
	}
	previous := ""
	for _, chunk := range m.Batches {
		if len(chunk.Names) == 0 || len(chunk.Names) > m.Destination.Batch.MaxFiles ||
			chunk.SourceBytes < 0 || chunk.SourceBytes > m.Destination.Batch.MaxBytes {
			return fmt.Errorf("invalid chunk in ClickHouse manifest")
		}
		selector := m.selectorOverhead()
		for _, name := range chunk.Names {
			selector += len(name) + 1
			if !validName(name) || name <= previous || selector > maxSelectorBytes {
				return fmt.Errorf("invalid filename, order or selector size in ClickHouse manifest")
			}
			previous = name
		}
	}
	return nil
}

// Process freezes a window once. A submitted chunk without a written marker requires reconciliation.
func (c *Client) Process(ctx context.Context, fs afs.Service, stateURL, source string, d Destination, list func() ([]Object, error)) error {
	if err := d.Validate(); err != nil {
		return err
	}
	manifestURL := stateURL + "/manifest.json"
	m, err := loadManifest(ctx, fs, manifestURL, d, source, list)
	if err != nil {
		return err
	}
	d = m.Destination
	if err := m.validate(); err != nil {
		return err
	}
	engineChecked := false
	for i, chunk := range m.Batches {
		key, id := chunkKey(stateURL, i)
		written, err := fs.Exists(ctx, key+".written", option.NewObjectKind(true))
		if err != nil {
			return err
		}
		if written {
			continue
		}
		submitted, err := fs.Exists(ctx, key+".submitted", option.NewObjectKind(true))
		if err != nil {
			return err
		}
		if submitted {
			return fmt.Errorf("batch %s has an unresolved INSERT at %s", id, key)
		}
		if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= time.Duration(d.InsertSettings.MaxExecutionTime+55)*time.Second {
			return fmt.Errorf("batch invocation needs more time to submit and checkpoint %s", id)
		}
		if !engineChecked {
			if err := c.checkEngine(ctx, d, id); err != nil {
				return err
			}
			engineChecked = true
		}
		if err := c.checkReadView(ctx, d, id, m.Prefix, chunk.Names); err != nil {
			return err
		}
		if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= time.Duration(d.InsertSettings.MaxExecutionTime+45)*time.Second {
			return fmt.Errorf("batch invocation needs more time after preflight to submit and checkpoint %s", id)
		}
		started := time.Now()
		claimCtx, cancelClaim := context.WithTimeout(ctx, 5*time.Second)
		acquired, err := create(claimCtx, fs, key+".submitted", []byte(id))
		cancelClaim()
		if err != nil {
			return err
		}
		if !acquired {
			return fmt.Errorf("batch %s already submitted by another invocation", id)
		}
		if err := c.insert(ctx, d, d.SourceBucket, m.Prefix, id, chunk.Names); err != nil {
			return fmt.Errorf("batch %s requires reconciliation: %w", id, err)
		}
		if err := acknowledge(ctx, fs, key, id); err != nil {
			return fmt.Errorf("batch %s acknowledgement checkpoint failed: %w", id, err)
		}
		log.Printf("ClickHouse batch %s written target=%s files=%d source_bytes=%d write_ms=%d", id, d.Target, len(chunk.Names), chunk.SourceBytes, time.Since(started).Milliseconds())
	}
	return nil
}

func chunkKey(state string, i int) (string, string) {
	key := fmt.Sprintf("%s/%06d", state, i)
	return key, fmt.Sprintf("bqtail-%x", sha256.Sum256([]byte(key)))
}

func acknowledge(ctx context.Context, fs afs.Service, key, id string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	var err error
	for range 3 {
		if _, err = create(ctx, fs, key+".written", []byte(id)); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(200 * time.Millisecond):
		}
	}
	return err
}

func loadManifest(ctx context.Context, fs afs.Service, location string, d Destination, source string, list func() ([]Object, error)) (*manifest, error) {
	exists, err := fs.Exists(ctx, location, option.NewObjectKind(true))
	if err != nil {
		return nil, err
	}
	if !exists {
		objects, err := list()
		if err != nil {
			return nil, err
		}
		m, err := freeze(d, source, objects)
		if err != nil {
			return nil, err
		}
		raw, err := json.Marshal(m)
		if err != nil {
			return nil, err
		}
		created, err := create(ctx, fs, location, raw)
		if err != nil || created {
			return m, err
		}
	}
	return readManifest(ctx, fs, location)
}

func readManifest(ctx context.Context, fs afs.Service, location string) (*manifest, error) {
	raw, err := fs.DownloadWithURL(ctx, location)
	if err != nil {
		return nil, err
	}
	var m manifest
	err = json.Unmarshal(raw, &m)
	return &m, err
}

func create(ctx context.Context, fs afs.Service, location string, body []byte) (bool, error) {
	err := fs.Upload(ctx, location, file.DefaultFileOsMode, bytes.NewReader(body), option.NewGeneration(true, 0))
	if base.IsPreconditionFailed(err) {
		return false, nil
	}
	return err == nil, err
}

func (c *Client) Verify(ctx context.Context, fs afs.Service, stateURL string, sources ...Object) error {
	m, err := readManifest(ctx, fs, stateURL+"/manifest.json")
	if err != nil {
		return err
	}
	if err := m.validate(); err != nil {
		return err
	}
	sourcesByURL := make(map[string]Object, len(sources))
	for _, source := range sources {
		sourcesByURL[source.URL] = source
	}
	for i, chunk := range m.Batches {
		key, id := chunkKey(stateURL, i)
		written, err := fs.Exists(ctx, key+".written", option.NewObjectKind(true))
		if err != nil {
			return err
		}
		if !written {
			return fmt.Errorf("batch %s has no durable INSERT acknowledgement", id)
		}
		if err := c.verifyChunk(ctx, fs, key, m, id, chunk.Names, sourcesByURL); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) verifyChunk(ctx context.Context, fs afs.Service, key string, m *manifest, id string, names []string, sources map[string]Object) error {
	verified, err := fs.Exists(ctx, key+".verified", option.NewObjectKind(true))
	if err != nil || verified {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	d := m.Destination
	database, table, _ := strings.Cut(d.Target, ".")
	sql := "SELECT groupUniqArray(_source_path) AS paths FROM `" + database + "`.`" + table +
		"` WHERE _ingest_batch_id = " + literal(id) + " FORMAT JSONEachRow"
	settings := url.Values{
		"max_threads": {"1"}, "max_execution_time": {"30"},
		"max_memory_usage": {strconv.FormatInt(d.InsertSettings.MaxMemoryUsage, 10)},
	}
	if d.ExpectedEngine == "Distributed" {
		settings.Set("skip_unavailable_shards", "0")
		settings.Set("optimize_skip_unused_shards", "0")
	}
	prefix := d.SourceBucket + "/" + m.Prefix
	expected := make(map[string]struct{}, len(names))
	limit := int64(128)
	// ClickHouse JSON can escape forward slashes in the GCS object path.
	escapedPrefixLength := len(prefix) + strings.Count(prefix, "/")
	for _, name := range names {
		expected[prefix+name] = struct{}{}
		limit += int64(escapedPrefixLength + len(name) + 3)
	}
	actual, err := c.queryWithLimit(ctx, d, id+"-verify", sql, settings, limit)
	if err != nil {
		return err
	}
	var coverage struct{ Paths []string }
	if err := json.Unmarshal([]byte(actual), &coverage); err != nil || coverage.Paths == nil {
		return fmt.Errorf("invalid ClickHouse source coverage response for batch %s", id)
	}
	for _, loaded := range coverage.Paths {
		if _, ok := expected[loaded]; !ok {
			return fmt.Errorf("unexpected ClickHouse source %q in batch %s", loaded, id)
		}
		delete(expected, loaded)
	}
	if len(expected) > 0 {
		missing := make([]Object, 0, len(expected))
		for source := range expected {
			object, ok := sources["gs://"+source]
			if !ok || object.Generation <= 0 {
				return fmt.Errorf("missing frozen GCS generation for source %q in batch %s", source, id)
			}
			missing = append(missing, object)
		}
		if err := confirmEmptyParquet(ctx, missing); err != nil {
			return fmt.Errorf("ClickHouse source coverage could not be confirmed for batch %s: %w", id, err)
		}
	}
	_, err = create(ctx, fs, key+".verified", []byte(id))
	return err
}
