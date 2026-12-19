package clickhouse

import (
	"fmt"
	"net/url"
	"regexp"
	"strings"

	"github.com/viant/bqtail/base"
)

const maxSelectorBytes = 32768

var (
	identifier = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)
	bucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{1,221}[a-z0-9]$`)
	pathPart   = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9_.-]*$`)
	typeName   = regexp.MustCompile(`^[a-zA-Z0-9_(), ':+-]+$`)
)

type Column struct {
	Name string
	Type string
}

type Auth struct {
	IAM         bool
	IAPClientID string `json:",omitempty"`
	Credentials *base.Secret
}

type Destination struct {
	MaxChunksPerPass int    `json:",omitempty"`
	BackgroundInsert bool   `json:",omitempty"`
	Workload         string `json:",omitempty"`
	Auth             *Auth  `json:",omitempty"`
	IngestionMode    string
	Cluster          string
	Endpoint         string
	Target           string
	ExpectedEngine   string `yaml:"expected_engine"`
	GCSCollection    string `yaml:"gcs_collection"`
	GCSReadView      string `yaml:"gcs_read_view"`
	SourceBucket     string
	ImmutableNames   bool `yaml:"immutable_names"`
	Columns          []Column
	Batch            Limits
	InsertSettings   Settings `yaml:"insert_settings"`
}

type Limits struct {
	MaxFiles int   `yaml:"max_files"`
	MaxBytes int64 `yaml:"max_bytes"`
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

// Validate checks a fully resolved destination, including one read from a manifest.
func (d Destination) Validate() error {
	if d.ExpectedEngine == "" || (d.clusterRead() && d.Cluster == "") {
		return fmt.Errorf("ClickHouse engine and cluster must be resolved before processing")
	}
	return d.ValidateConfig()
}

func (d Destination) clusterRead() bool {
	return d.IngestionMode == "distributed_read" || d.IngestionMode == "shard_local"
}

// ValidateConfig checks a candidate before engine and cluster discovery.
func (d Destination) ValidateConfig() error {
	if d.MaxChunksPerPass < 0 {
		return fmt.Errorf("negative MaxChunksPerPass")
	}
	if d.BackgroundInsert && (d.IngestionMode != "distributed_read" || d.GCSReadView != "") {
		return fmt.Errorf("BackgroundInsert requires distributed_read with a direct s3Cluster source")
	}
	if d.Workload != "" && (!d.BackgroundInsert || !identifier.MatchString(d.Workload)) {
		return fmt.Errorf("Workload requires BackgroundInsert and a valid workload identifier")
	}
	endpoint, err := url.Parse(d.Endpoint)
	if err != nil || endpoint.Scheme != "https" || endpoint.Hostname() == "" || endpoint.User != nil ||
		endpoint.ForceQuery || endpoint.RawQuery != "" || endpoint.Fragment != "" || (endpoint.Path != "" && endpoint.Path != "/") {
		return fmt.Errorf("endpoint must be an HTTPS ClickHouse origin without credentials")
	}
	if err := d.Auth.validate(); err != nil {
		return err
	}

	table := strings.Split(d.Target, ".")
	if len(table) != 2 || !identifier.MatchString(table[0]) || !identifier.MatchString(table[1]) ||
		!d.ImmutableNames || !bucketName.MatchString(d.SourceBucket) {
		return fmt.Errorf("target, source bucket and immutable source keys are required")
	}
	if d.GCSCollection != "" && !identifier.MatchString(d.GCSCollection) {
		return fmt.Errorf("invalid GCS named collection")
	}
	if d.GCSReadView != "" && (!identifier.MatchString(d.GCSReadView) || d.GCSCollection != "") {
		return fmt.Errorf("gcs_read_view must be an identifier in the target database and cannot be combined with gcs_collection")
	}
	switch d.IngestionMode {
	case "", "coordinator_read":
		if d.Cluster != "" {
			return fmt.Errorf("cluster is only used with distributed_read or shard_local")
		}
	case "distributed_read", "shard_local":
		if (d.Cluster != "" && !identifier.MatchString(d.Cluster)) || (d.ExpectedEngine != "" && d.ExpectedEngine != "Distributed") {
			return fmt.Errorf("cluster reads require a cluster identifier and a Distributed target")
		}
	default:
		return fmt.Errorf("unsupported ingestion mode %q: use coordinator_read, distributed_read or shard_local", d.IngestionMode)
	}
	if d.IngestionMode == "shard_local" && d.GCSReadView != "" {
		return fmt.Errorf("shard_local requires a direct s3Cluster source; gcs_read_view prevents local-write optimization")
	}
	switch d.ExpectedEngine {
	case "", "MergeTree", "ReplicatedMergeTree", "Distributed":
	default:
		return fmt.Errorf("unsupported expected_engine")
	}
	if d.InsertSettings.InsertQuorum > 0 && (d.clusterRead() || (d.ExpectedEngine != "" && d.ExpectedEngine != "ReplicatedMergeTree")) {
		return fmt.Errorf("insert_quorum requires a ReplicatedMergeTree target")
	}
	if err := d.ValidateSettings(); err != nil {
		return err
	}
	seen := map[string]bool{"_ingest_batch_id": true, "_source_path": true, "_path": true, "_file": true}
	if d.GCSReadView != "" {
		seen["source_file"] = true
	}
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

// ValidateSettings checks the numeric limits independently of target metadata.
func (d Destination) ValidateSettings() error {
	if d.Batch.MaxFiles < 1 || d.Batch.MaxFiles > 1000 || d.Batch.MaxBytes <= 0 {
		return fmt.Errorf("invalid batch limits")
	}
	s := d.InsertSettings
	if s.MaxThreads < 1 || s.MaxThreads > 64 || s.MaxInsertThreads < 1 || s.MaxInsertThreads > 32 ||
		s.MaxMemoryUsage <= 0 || s.MaxExecutionTime < 1 || s.MaxExecutionTime > 1800 ||
		(s.MinInsertBlockRows != nil && *s.MinInsertBlockRows < 0) || s.MinInsertBlockBytes < 0 ||
		s.InsertQuorum < 0 {
		return fmt.Errorf("invalid insert settings")
	}
	return nil
}

var iapClientID = regexp.MustCompile(`^[A-Za-z0-9_-]+\.apps\.googleusercontent\.com$`)

func (a *Auth) validate() error {
	if a == nil {
		return nil
	}
	if a.IAPClientID != "" && (!a.IAM || !iapClientID.MatchString(a.IAPClientID)) {
		return fmt.Errorf("ClickHouse IAPClientID requires IAM: true and an OAuth client ID ending in .apps.googleusercontent.com")
	}
	if a.Credentials != nil && (a.Credentials.URL == "" || a.Credentials.Key == "") {
		return fmt.Errorf("ClickHouse auth credentials require a secret URL and KMS key")
	}
	return nil
}
