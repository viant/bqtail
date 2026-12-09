package clickhouse

import (
	"fmt"
	"io"
	"net/url"
	"os"
	"regexp"
	"strings"

	"gopkg.in/yaml.v2"
)

const maxSelectorBytes = 32768

var (
	identifier = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)
	bucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{1,221}[a-z0-9]$`)
	pathPart   = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9_.-]*$`)
	typeName   = regexp.MustCompile(`^[a-zA-Z0-9_(), ':+-]+$`)
)

type Config struct {
	Feed string
	When struct {
		Bucket string
		Prefix string
		Suffix string
	}
	ClickHouse Destination `yaml:"clickhouse"`
}

type Column struct {
	Name string
	Type string
}

type Destination struct {
	Endpoint       string
	Target         string
	ExpectedEngine string `yaml:"expected_engine"`
	GCSCollection  string `yaml:"gcs_collection"`
	ImmutableNames bool   `yaml:"immutable_names"`
	Columns        []Column
	Batch          Limits
	InsertSettings Settings `yaml:"insert_settings"`
}

type Limits struct {
	MaxFiles      int   `yaml:"max_files"`
	MaxBytes      int64 `yaml:"max_bytes"`
	MaxAgeSeconds int   `yaml:"max_age_seconds"`
}

type Settings struct {
	MaxThreads          int   `yaml:"max_threads"`
	MaxInsertThreads    int   `yaml:"max_insert_threads"`
	MaxMemoryUsage      int64 `yaml:"max_memory_usage"`
	MaxExecutionTime    int   `yaml:"max_execution_time"`
	MinInsertBlockRows  *int  `yaml:"min_insert_block_size_rows"`
	MinInsertBlockBytes int64 `yaml:"min_insert_block_size_bytes"`
	InsertQuorum        int   `yaml:"insert_quorum"`
}

func LoadConfig(path string) (Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return Config{}, err
	}
	defer file.Close()
	return decodeConfig(file)
}

func decodeConfig(r io.Reader) (Config, error) {
	var cfg Config
	decoder := yaml.NewDecoder(r)
	decoder.SetStrict(true)
	if err := decoder.Decode(&cfg); err != nil {
		return cfg, err
	}
	var extra interface{}
	if err := decoder.Decode(&extra); err != io.EOF {
		return cfg, fmt.Errorf("expected one ClickHouse rule per YAML file")
	}
	if !identifier.MatchString(cfg.Feed) || !bucketName.MatchString(cfg.When.Bucket) ||
		!strings.HasSuffix(cfg.When.Prefix, "/") || cfg.When.Suffix != ".parquet" {
		return cfg, fmt.Errorf("invalid feed, bucket, prefix or Parquet suffix")
	}
	for _, part := range strings.Split(strings.TrimSuffix(cfg.When.Prefix, "/"), "/") {
		if !pathPart.MatchString(part) {
			return cfg, fmt.Errorf("prefix must be a non-empty, relative literal GCS directory")
		}
	}
	return cfg, cfg.ClickHouse.validate()
}

func (d Destination) validate() error {
	endpoint, err := url.Parse(d.Endpoint)
	if err != nil || endpoint.Scheme != "https" || endpoint.Hostname() == "" || endpoint.User != nil ||
		endpoint.ForceQuery || endpoint.RawQuery != "" || endpoint.Fragment != "" || (endpoint.Path != "" && endpoint.Path != "/") {
		return fmt.Errorf("endpoint must be an HTTPS ClickHouse origin without credentials")
	}
	table := strings.Split(d.Target, ".")
	if len(table) != 2 || !identifier.MatchString(table[0]) || !identifier.MatchString(table[1]) ||
		!identifier.MatchString(d.GCSCollection) || !d.ImmutableNames {
		return fmt.Errorf("target, GCS named collection and immutable source keys are required")
	}
	switch d.ExpectedEngine {
	case "MergeTree", "ReplicatedMergeTree", "ReplacingMergeTree", "ReplicatedReplacingMergeTree":
	default:
		return fmt.Errorf("unsupported expected_engine")
	}
	if d.Batch.MaxFiles < 1 || d.Batch.MaxFiles > 1000 || d.Batch.MaxBytes <= 0 ||
		d.Batch.MaxAgeSeconds < 1 || d.Batch.MaxAgeSeconds > 3600 {
		return fmt.Errorf("invalid batch limits")
	}
	s := d.InsertSettings
	if s.MaxThreads < 1 || s.MaxThreads > 64 || s.MaxInsertThreads < 1 || s.MaxInsertThreads > 32 ||
		s.MaxMemoryUsage <= 0 || s.MaxExecutionTime < 1 || s.MaxExecutionTime > 1800 ||
		(s.MinInsertBlockRows != nil && *s.MinInsertBlockRows < 0) || s.MinInsertBlockBytes < 0 ||
		s.InsertQuorum < 0 || (s.InsertQuorum > 0 && !strings.HasPrefix(d.ExpectedEngine, "Replicated")) {
		return fmt.Errorf("invalid insert settings")
	}
	seen := map[string]bool{"_ingest_batch_id": true, "_source_path": true, "_path": true}
	for _, c := range d.Columns {
		if !identifier.MatchString(c.Name) || seen[c.Name] || strings.TrimSpace(c.Type) == "" || !typeName.MatchString(c.Type) {
			return fmt.Errorf("invalid or repeated source column")
		}
		seen[c.Name] = true
	}
	if len(d.Columns) == 0 {
		return fmt.Errorf("source columns are required")
	}
	return nil
}
