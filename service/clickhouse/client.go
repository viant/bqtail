package clickhouse

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sync"

	"github.com/viant/afs"
	"github.com/viant/bqtail/service/secret"

	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/compute/metadata"
)

type queryRejection struct {
	error
	code string
}

type Client struct {
	http          *http.Client
	user, pass    string
	secrets       secret.Service
	fs            afs.Service
	credentialsMu sync.Mutex
	credentials   map[string]cachedCredentials
}

func NewClient(user, pass string) (*Client, error) {
	return &Client{user: user, pass: pass, secrets: secret.New(), fs: afs.New(), credentials: make(map[string]cachedCredentials), http: &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (c *Client) checkEngine(ctx context.Context, d Destination, id string) error {
	_, err := c.Resolve(ctx, d, id)
	return err
}

// Resolve discovers omitted assertions and verifies explicit ones.
// Persist its return value at activation so pending writes can recheck the same target.
func (c *Client) Resolve(ctx context.Context, d Destination, id string) (Destination, error) {
	if err := d.ValidateConfig(); err != nil {
		return Destination{}, err
	}
	if d.IngestionMode == "" {
		d.IngestionMode = "coordinator_read"
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	database, table, _ := strings.Cut(d.Target, ".")
	from := " FROM system.tables WHERE database = " + literal(database) + " AND name = " + literal(table) + " FORMAT TabSeparatedRaw"
	actual, err := c.query(ctx, d, id+"-engine", "SELECT engine"+from, nil)
	if err != nil {
		return Destination{}, err
	}
	engine := strings.TrimSpace(actual)
	if engine == "" || (d.ExpectedEngine != "" && engine != d.ExpectedEngine) {
		return Destination{}, fmt.Errorf("target engine does not match expected_engine for batch %s", id)
	}
	d.ExpectedEngine = engine
	if d.clusterRead() {
		if engine != "Distributed" {
			return Destination{}, fmt.Errorf("cluster reads require a Distributed target")
		}
		definition, err := c.queryWithLimit(ctx, d, id+"-cluster", "SELECT engine_full"+from, nil, 1<<20)
		if err != nil {
			return Destination{}, err
		}
		cluster, err := c.targetCluster(ctx, d, id, definition)
		if err != nil {
			return Destination{}, err
		}
		if d.Cluster != "" && d.Cluster != cluster {
			return Destination{}, fmt.Errorf("target cluster does not match configured cluster")
		}
		d.Cluster = cluster
	}
	if err := d.Validate(); err != nil {
		return Destination{}, err
	}
	return d, nil
}

// Accept only a literal or identifier as the complete first Distributed argument.
var distributedCluster = regexp.MustCompile("^Distributed\\s*\\(\\s*(?:'([^']+)'|`([^`]+)`|([A-Za-z_][A-Za-z0-9_]*))\\s*,")
var clusterMacro = regexp.MustCompile(`\{([A-Za-z0-9_.-]+)\}`)

func (c *Client) targetCluster(ctx context.Context, d Destination, id, definition string) (string, error) {
	first := distributedCluster.FindStringSubmatch(strings.TrimSpace(definition))
	if first == nil {
		return "", fmt.Errorf("unsupported Distributed cluster argument")
	}
	cluster := first[1] + first[2] + first[3]
	if strings.Contains(cluster, "{") {
		raw, err := c.queryWithLimit(ctx, d, id+"-macros", "SELECT macro, substitution FROM system.macros FORMAT JSONEachRow", nil, 1<<20)
		if err != nil {
			return "", err
		}
		macros := make(map[string]string)
		decoder := json.NewDecoder(strings.NewReader(raw))
		for {
			var row struct{ Macro, Substitution string }
			err := decoder.Decode(&row)
			if err == io.EOF {
				break
			}
			if _, exists := macros[row.Macro]; err != nil || row.Macro == "" || exists {
				return "", fmt.Errorf("invalid target cluster macros")
			}
			macros[row.Macro] = row.Substitution
		}
		for range 100 {
			match := clusterMacro.FindStringSubmatchIndex(cluster)
			if match == nil {
				break
			}
			value, ok := macros[cluster[match[2]:match[3]]]
			if !ok || len(cluster)-(match[1]-match[0])+len(value) > 1<<20 {
				return "", fmt.Errorf("could not resolve target cluster macro")
			}
			cluster = cluster[:match[0]] + value + cluster[match[1]:]
		}
	}
	if !identifier.MatchString(cluster) {
		return "", fmt.Errorf("target cluster is not a supported identifier")
	}
	return cluster, nil
}

func (c *Client) insert(ctx context.Context, d Destination, bucket, prefix, id string, names []string) error {
	return c.insertAttempt(ctx, d, bucket, prefix, id, id, names)
}

func (c *Client) insertAttempt(ctx context.Context, d Destination, bucket, prefix, id, queryID string, names []string) error {
	timeout := time.Duration(d.InsertSettings.MaxExecutionTime+30) * time.Second
	if d.BackgroundInsert {
		timeout = 10 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	settings := d.InsertSettings.params()
	if d.ExpectedEngine == "Distributed" {
		settings.Set("distributed_foreground_insert", "1")
		mode := "0"
		if d.IngestionMode == "shard_local" {
			mode = "2"
		}
		settings.Set("parallel_distributed_insert_select", mode)
		settings.Set("insert_distributed_one_random_shard", "0")
		settings.Set("skip_unavailable_shards", "0")
	}
	if d.BackgroundInsert {
		settings.Set("run_query_in_background", "1")
	}
	reply, err := c.query(ctx, d, queryID, insertSQL(d, bucket, prefix, id, names), settings)
	if err != nil {
		return err
	}
	if strings.TrimSpace(reply) != "" {
		return fmt.Errorf("unexpected response body from INSERT, inspect ClickHouse query %s", id)
	}
	return nil
}

func (c *Client) query(ctx context.Context, d Destination, id, query string, settings url.Values) (string, error) {
	return c.queryWithLimit(ctx, d, id, query, settings, 4096)
}

func (c *Client) queryWithLimit(ctx context.Context, d Destination, id, query string, settings url.Values, limit int64) (string, error) {
	if settings == nil {
		settings = make(url.Values)
	}
	settings.Set("query_id", id)
	if settings.Get("run_query_in_background") != "1" {
		settings.Set("wait_end_of_query", "1")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimSuffix(d.Endpoint, "/")+"/?"+settings.Encode(), strings.NewReader(query))
	if err != nil {
		return "", fmt.Errorf("invalid ClickHouse request")
	}
	if err := d.Auth.validate(); err != nil {
		return "", err
	}
	user, pass, err := c.basicCredentials(ctx, d)
	if err != nil {
		return "", err
	}
	origin := "https://" + req.URL.Host
	iam := os.Getenv("BQTAIL_CH_IAM_ORIGIN") == origin
	if d.Auth != nil {
		iam = d.Auth.IAM
	}
	// Tokens go only to the configured endpoint; redirects are disabled.
	if iam && req.URL.Scheme == "https" {
		audience, header := origin, "X-Serverless-Authorization"
		params := make(url.Values)
		if d.Auth != nil && d.Auth.IAPClientID != "" {
			audience, header = d.Auth.IAPClientID, "Proxy-Authorization"
			params.Set("format", "full")
		}
		params.Set("audience", audience)
		token, err := metadata.GetWithContext(ctx, "instance/service-accounts/default/identity?"+params.Encode())
		if err != nil {
			return "", fmt.Errorf("could not obtain Google identity token for ClickHouse query %s", id)
		}
		req.Header.Set(header, "Bearer "+token)
	}
	req.SetBasicAuth(user, pass)
	req.Header.Set("Content-Type", "text/plain")
	resp, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return "", fmt.Errorf("ClickHouse query %s: %w", id, ctx.Err())
		}
		return "", fmt.Errorf("ClickHouse transport failed, inspect query %s", id)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil && ctx.Err() != nil {
		return "", fmt.Errorf("read ClickHouse response for query %s: %w", id, ctx.Err())
	}
	if err != nil || int64(len(body)) > limit {
		return "", fmt.Errorf("incomplete ClickHouse acknowledgement for query %s", id)
	}
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-ClickHouse-Exception-Code") != "" {
		code := resp.Header.Get("X-ClickHouse-Exception-Code")
		return "", &queryRejection{fmt.Errorf("ClickHouse rejected query %s (HTTP %d, exception %q)", id, resp.StatusCode, code), code}
	}
	return string(body), nil
}

func insertSQL(d Destination, bucket, prefix, id string, names []string) string {
	source, fileColumn := sourceSQL(d, bucket, prefix, names)
	columns := make([]string, 0, len(d.Columns))
	for _, column := range d.Columns {
		columns = append(columns, "`"+column.Name+"`")
	}
	db, table, _ := strings.Cut(d.Target, ".")
	projection := strings.Join(columns, ", ")
	return "INSERT INTO `" + db + "`.`" + table + "` (" + projection + ", _ingest_batch_id, _source_path) " +
		"SELECT " + projection + ", " + literal(id) + ", concat(" + literal(bucket+"/"+prefix) + ", " + fileColumn + ") FROM " + source
}

func sourceSQL(d Destination, bucket, prefix string, names []string) (string, string) {
	selector := names[0]
	if len(names) > 1 {
		selector = "{" + strings.Join(names, ",") + "}"
	}
	if d.GCSReadView != "" {
		db, _, _ := strings.Cut(d.Target, ".")
		args := "prefix=" + literal(prefix) + ", selector=" + literal(selector)
		if d.IngestionMode == "distributed_read" {
			args += ", cluster=" + literal(d.Cluster)
		}
		return "`" + db + "`.`" + d.GCSReadView + "`(" + args + ")", "source_file"
	}
	structure := make([]string, 0, len(d.Columns))
	for _, column := range d.Columns {
		structure = append(structure, "`"+column.Name+"` "+column.Type)
	}
	source := "https://storage.googleapis.com/" + bucket + "/" + prefix + selector
	args := literal(source) + ", 'Parquet', " + literal(strings.Join(structure, ", "))
	if d.GCSCollection != "" {
		args = d.GCSCollection + ", url=" + literal(source) + ", format='Parquet', structure=" + literal(strings.Join(structure, ", "))
	}
	if d.IngestionMode == "distributed_read" || d.IngestionMode == "shard_local" {
		return "s3Cluster(" + literal(d.Cluster) + ", " + args + ")", "_file"
	}
	return "gcs(" + args + ")", "_file"
}

var clusterViewSource = regexp.MustCompile(`(?i)\bs3Cluster\(\s*([^,]+),`)

type readPlan struct {
	Node  string `json:"Node Type"`
	Plans []readPlan
}

func (p readPlan) clusterReadCount() int {
	if len(p.Plans) == 0 {
		if p.Node == "ReadFromCluster" {
			return 1
		}
		return -1
	}
	count := 0
	for _, child := range p.Plans {
		readers := child.clusterReadCount()
		if readers < 0 {
			return -1
		}
		count += readers
	}
	return count
}

func (c *Client) checkReadView(ctx context.Context, d Destination, id, prefix string, names []string) error {
	if d.IngestionMode != "distributed_read" || d.GCSReadView == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	db, _, _ := strings.Cut(d.Target, ".")
	parameters, err := c.query(ctx, d, id+"-parameters", "SELECT toUInt8(arraySort(parameterized_view_parameters) = "+
		"arraySort([('prefix', 'String'), ('selector', 'String'), ('cluster', 'String')])) FROM system.tables WHERE database = "+
		literal(db)+" AND name = "+literal(d.GCSReadView)+" FORMAT TabSeparatedRaw", nil)
	if err != nil {
		return err
	}
	if strings.TrimSpace(parameters) != "1" {
		return fmt.Errorf("distributed_read view requires prefix, selector and cluster String parameters")
	}
	definition, err := c.queryWithLimit(ctx, d, id+"-view", "SELECT create_table_query FROM system.tables WHERE database = "+
		literal(db)+" AND name = "+literal(d.GCSReadView)+" FORMAT TabSeparatedRaw", nil, 1<<20)
	if err != nil {
		return err
	}
	sources := clusterViewSource.FindAllStringSubmatch(definition, -1)
	if len(sources) != 1 || (strings.TrimSpace(sources[0][1]) != "{cluster:String}" &&
		strings.TrimSpace(sources[0][1]) != literal(d.Cluster)) {
		return fmt.Errorf("distributed_read view must bind s3Cluster to the configured cluster")
	}
	source, _ := sourceSQL(d, d.SourceBucket, prefix, names)
	raw, err := c.queryWithLimit(ctx, d, id+"-plan", "EXPLAIN PLAN json=1 SELECT * FROM "+source+" FORMAT TabSeparatedRaw", nil, 1<<20)
	if err != nil {
		return err
	}
	var plans []struct{ Plan readPlan }
	if json.Unmarshal([]byte(raw), &plans) != nil || len(plans) != 1 || plans[0].Plan.clusterReadCount() != 1 {
		return fmt.Errorf("distributed_read view must resolve to exactly one cluster source")
	}
	return nil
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
