// chreconcile uses the operator's clickhouse-client config and GCS ADC.
// Run without -apply first. The configured seed and all replica hosts must
// be reachable on the configured native port.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/viant/afs"
	"github.com/viant/afs/file"
	"github.com/viant/afs/option"
	_ "github.com/viant/afsc/gs"
	"github.com/viant/bqtail/base"
	"github.com/viant/bqtail/shared"
)

func main() {
	key := flag.String("chunk", "", "gs://.../destination/0/000000 (without .failed)")
	apply := flag.Bool("apply", false, "delete this batch on all shards and enable a new attempt")
	flag.Parse()
	if !strings.HasPrefix(*key, "gs://") {
		log.Fatal("expected a GCS chunk key")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	if err := repair(ctx, afs.New(), *key, *apply, query); err != nil {
		log.Fatal(err)
	}
}

type runner func(context.Context, string, string) (string, error)

func query(ctx context.Context, host, sql string) (string, error) {
	args := []string{"--query", sql}
	if !strings.Contains(sql, "FORMAT JSONEachRow") {
		args = append(args, "--format=TabSeparatedRaw")
	}
	if host != "" {
		args = append(args, "--host", host)
	}
	out, err := exec.CommandContext(ctx, "clickhouse-client", args...).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("%s: %w: %s", host, err, out)
	}
	return strings.TrimSpace(string(out)), nil
}

var chunk = regexp.MustCompile("^(.+/(?:destination|node-[0-9]+[.]load)/[0-9]+)/([0-9]{6,})$")
var name = regexp.MustCompile("^[a-zA-Z_][a-zA-Z0-9_]*$")
var engine = regexp.MustCompile("^Distributed[(]'?([a-zA-Z0-9_]+)'?, *'([a-zA-Z0-9_]*)', *'?([a-zA-Z0-9_]+)'? *,")

type replica struct {
	Shard int    `json:"shard_num"`
	Host  string `json:"host_name"`
	DB    string `json:"default_database"`
}

func repair(ctx context.Context, fs afs.Service, key string, apply bool, run runner) error {
	parts := chunk.FindStringSubmatch(key)
	if parts == nil {
		return fmt.Errorf("invalid chunk key")
	}
	manifest, err := fs.DownloadWithURL(ctx, parts[1]+"/manifest.json")
	if err != nil {
		return err
	}
	var m struct {
		Destination struct{ Target, Cluster string }
		Batches     []json.RawMessage
	}
	idx, e := strconv.Atoi(parts[2])
	if json.Unmarshal(manifest, &m) != nil || e != nil || idx >= len(m.Batches) || fmt.Sprintf("%06d", idx) != parts[2] {
		return fmt.Errorf("invalid manifest or chunk index")
	}
	db, table, _ := strings.Cut(m.Destination.Target, ".")
	if !name.MatchString(db) || !name.MatchString(table) || !name.MatchString(m.Destination.Cluster) {
		return fmt.Errorf("invalid frozen destination")
	}
	id := fmt.Sprintf("bqtail-%x", sha256.Sum256([]byte(key)))
	failed := key + ".failed"
	gen := option.NewGeneration(true, 0)
	if _, err = fs.Object(ctx, failed, option.NewObjectKind(true), gen); err != nil {
		return err
	}
	if gen.Generation <= 0 {
		return fmt.Errorf("missing failure generation")
	}
	if apply {
		lock := key + ".repair"
		if err = fs.Upload(ctx, lock, file.DefaultFileOsMode, strings.NewReader(id), option.NewGeneration(true, 0)); err != nil {
			return err
		}
		defer func() {
			if e := fs.Delete(context.WithoutCancel(ctx), lock); e != nil {
				log.Printf("release %s: %v", lock, e)
			}
		}()
		check := option.NewGeneration(true, 0)
		if _, err = fs.Object(ctx, failed, option.NewObjectKind(true), check); err != nil || check.Generation != gen.Generation {
			return fmt.Errorf("failure changed")
		}
	}
	entries, err := fs.List(ctx, parts[1])
	if err != nil {
		return err
	}
	marks := map[string]bool{}
	for _, o := range entries {
		marks[o.URL()] = true
	}
	if marks[key+".verified"] {
		return fmt.Errorf("already verified")
	}
	n := 0
	for marks[shared.Submission(key, n+1)] {
		n++
	}
	if n == 0 && !marks[key+".written"] {
		return fmt.Errorf("missing submission evidence")
	}
	def, err := run(ctx, "", fmt.Sprintf("SELECT engine_full FROM system.tables WHERE database='%s' AND name='%s'", db, table))
	if err != nil {
		return err
	}
	target := engine.FindStringSubmatch(def)
	if target == nil || target[1] != m.Destination.Cluster {
		return fmt.Errorf("unsupported or mismatched Distributed target")
	}
	data, err := run(ctx, "", "SELECT toUInt32(shard_num) AS shard_num,host_name,default_database FROM system.clusters WHERE cluster='"+target[1]+"' ORDER BY shard_num, replica_num FORMAT JSONEachRow")
	if err != nil {
		return err
	}
	var nodes []replica
	for _, line := range strings.Split(data, "\n") {
		var r replica
		if json.Unmarshal([]byte(line), &r) != nil || r.Host == "" || r.Shard < 1 {
			return fmt.Errorf("invalid replica")
		}
		if target[2] != "" {
			r.DB = target[2]
		}
		if !name.MatchString(r.DB) {
			return fmt.Errorf("invalid replica database")
		}
		nodes = append(nodes, r)
	}
	idle := func() error {
		count, e := run(ctx, "", "SELECT count() FROM clusterAllReplicas('"+target[1]+"',system.processes) WHERE startsWith(initial_query_id,'"+id+"') OR startsWith(query_id,'"+id+"') SETTINGS skip_unavailable_shards=0")
		if e != nil {
			return e
		}
		if count != "0" {
			return fmt.Errorf("batch still running: %s", id)
		}
		return nil
	}
	if err = idle(); err != nil {
		return err
	}
	where := " WHERE _ingest_batch_id='" + id + "'"
	local := func(r replica) string { return "`" + r.DB + "`.`" + target[3] + "`" }
	counts := func(empty bool) error {
		for _, r := range nodes {
			result, e := run(ctx, r.Host, "SELECT count() FROM "+local(r)+where)
			if e != nil {
				return e
			}
			rows, e := strconv.ParseUint(result, 10, 64)
			if e != nil {
				return e
			}
			log.Printf("%s shard=%d host=%s table=%s rows=%d", id, r.Shard, r.Host, local(r), rows)
			if empty && rows != 0 {
				return fmt.Errorf("rows remain on %s", r.Host)
			}
		}
		return nil
	}
	if err = counts(false); err != nil || !apply {
		return err
	}
	if err = idle(); err != nil {
		return err
	}
	for _, r := range nodes {
		kind, e := run(ctx, r.Host, "SELECT engine FROM system.tables WHERE database='"+r.DB+"' AND name='"+target[3]+"'")
		if e != nil {
			return e
		}
		if kind != "ReplicatedMergeTree" {
			return fmt.Errorf("expected ReplicatedMergeTree on %s", r.Host)
		}
	}
	done := map[int]bool{}
	for _, r := range nodes {
		if done[r.Shard] {
			continue
		}
		if _, err = run(ctx, r.Host, "ALTER TABLE "+local(r)+" DELETE"+where+" SETTINGS mutations_sync=2"); err != nil {
			return err
		}
		done[r.Shard] = true
	}
	if err = counts(true); err != nil {
		return err
	}
	if err = idle(); err != nil {
		return err
	}
	if n == 0 {
		if err = fs.Upload(ctx, key+".submitted", file.DefaultFileOsMode, strings.NewReader(id), option.NewGeneration(true, 0)); err != nil {
			return err
		}
		n = 1
	}
	reset := fmt.Sprintf("%s.recovered-%d", key, n)
	if err = fs.Upload(ctx, reset, file.DefaultFileOsMode, strings.NewReader(id), option.NewGeneration(true, 0)); err != nil && !base.IsPreconditionFailed(err) {
		return err
	}
	return fs.Delete(ctx, failed, gen)
}
