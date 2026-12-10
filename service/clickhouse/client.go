package clickhouse

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"

	"cloud.google.com/go/compute/metadata"
	"strconv"
	"strings"
	"time"
)

type Client struct {
	http       *http.Client
	user, pass string
}

func NewClient(user, pass string) (*Client, error) {
	if user == "" || pass == "" {
		return nil, fmt.Errorf("BQTAIL_CH_USER and BQTAIL_CH_PASSWORD are required")
	}
	return &Client{user: user, pass: pass, http: &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (c *Client) checkEngine(ctx context.Context, d Destination, id string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	database, table, _ := strings.Cut(d.Target, ".")
	actual, err := c.query(ctx, d, id+"-engine", "SELECT engine FROM system.tables WHERE database = "+
		literal(database)+" AND name = "+literal(table)+" FORMAT TabSeparatedRaw", nil)
	if err != nil {
		return err
	}
	if strings.TrimSpace(actual) != d.ExpectedEngine {
		return fmt.Errorf("target engine does not match expected_engine for batch %s", id)
	}
	return nil
}

func (c *Client) insert(ctx context.Context, d Destination, bucket, prefix, id string, names []string) error {
	ctx, cancel := context.WithTimeout(ctx, time.Duration(d.InsertSettings.MaxExecutionTime+30)*time.Second)
	defer cancel()
	settings := d.InsertSettings.params()
	if d.ExpectedEngine == "Distributed" {
		settings.Set("distributed_foreground_insert", "1")
		settings.Set("parallel_distributed_insert_select", "0")
		settings.Set("insert_distributed_one_random_shard", "0")
		settings.Set("skip_unavailable_shards", "0")
	}
	reply, err := c.query(ctx, d, id, insertSQL(d, bucket, prefix, id, names), settings)
	if err != nil {
		return err
	}
	if strings.TrimSpace(reply) != "" {
		return fmt.Errorf("unexpected response body from INSERT, inspect ClickHouse query %s", id)
	}
	return nil
}

func (c *Client) query(ctx context.Context, d Destination, id, query string, settings url.Values) (string, error) {
	if settings == nil {
		settings = make(url.Values)
	}
	settings.Set("query_id", id)
	settings.Set("wait_end_of_query", "1")
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimSuffix(d.Endpoint, "/")+"/?"+settings.Encode(), strings.NewReader(query))
	if err != nil {
		return "", fmt.Errorf("invalid ClickHouse request")
	}
	// Pin the token audience and recipient to the same operator-configured origin.
	if origin := os.Getenv("BQTAIL_CH_IAM_ORIGIN"); origin != "" && req.URL.Scheme == "https" && origin == "https://"+req.URL.Host {
		token, err := metadata.GetWithContext(ctx, "instance/service-accounts/default/identity?audience="+url.QueryEscape(origin))
		if err != nil {
			return "", fmt.Errorf("could not obtain Cloud Run identity token for ClickHouse query %s", id)
		}
		req.Header.Set("X-Serverless-Authorization", "Bearer "+token)
	}
	req.SetBasicAuth(c.user, c.pass)
	req.Header.Set("Content-Type", "text/plain")
	resp, err := c.http.Do(req)
	if err != nil {
		return "", fmt.Errorf("ClickHouse transport failed, inspect query %s", id)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
	if err != nil || len(body) > 4096 {
		return "", fmt.Errorf("incomplete ClickHouse acknowledgement for query %s", id)
	}
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-ClickHouse-Exception-Code") != "" {
		return "", fmt.Errorf("ClickHouse rejected query %s (HTTP %d, exception %q)", id, resp.StatusCode, resp.Header.Get("X-ClickHouse-Exception-Code"))
	}
	return string(body), nil
}

func insertSQL(d Destination, bucket, prefix, id string, names []string) string {
	selector := names[0]
	if len(names) > 1 {
		selector = "{" + strings.Join(names, ",") + "}"
	}
	source := "https://storage.googleapis.com/" + bucket + "/" + prefix + selector
	columns := make([]string, 0, len(d.Columns))
	structure := make([]string, 0, len(d.Columns))
	for _, c := range d.Columns {
		name := "`" + c.Name + "`"
		columns = append(columns, name)
		structure = append(structure, name+" "+c.Type)
	}
	db, table, _ := strings.Cut(d.Target, ".")
	projection := strings.Join(columns, ", ")
	if d.GCSReadView != "" {
		return "INSERT INTO `" + db + "`.`" + table + "` (" + projection + ", _ingest_batch_id, _source_path) " +
			"SELECT " + projection + ", " + literal(id) + ", concat(" + literal(bucket+"/"+prefix) + ", source_file) FROM `" +
			db + "`.`" + d.GCSReadView + "`(prefix=" + literal(prefix) + ", selector=" + literal(selector) + ")"
	}
	sourceStructure := literal(strings.Join(structure, ", "))
	args := literal(source) + ", 'Parquet', " + sourceStructure
	if d.GCSCollection != "" {
		args = d.GCSCollection + ", url=" + literal(source) + ", format='Parquet', structure=" + sourceStructure
	}
	return "INSERT INTO `" + db + "`.`" + table + "` (" + projection + ", _ingest_batch_id, _source_path) " +
		"SELECT " + projection + ", " + literal(id) + ", concat(" +
		literal(bucket+"/"+prefix) + ", _file) FROM gcs(" + args + ")"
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
