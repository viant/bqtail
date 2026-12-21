package clickhouse

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/viant/afs"
	"github.com/viant/bqtail/shared"
	"golang.org/x/sync/errgroup"
)

// ErrPending keeps the durable window open without failing the trigger delivery.
var ErrPending = errors.New("ClickHouse background load pending")

type attempt struct {
	Number    int       `json:"attempt"`
	QueryID   string    `json:"query_id"`
	Submitted time.Time `json:"submitted_at"`
}

type backgroundChunk struct {
	key, id, prefix string
	names           []string
	attempt
	written bool
}

func (b backgroundChunk) marker(n int) string {
	return shared.Submission(b.key, n)
}

// Advance runs one pass across the sorted workflow directories. Only submission
// requests run concurrently. ClickHouse owns scheduling and execution.
func (c *Client) Advance(ctx context.Context, fs afs.Service, state string, d Destination, dirs [][]Object, grant shared.ChunkGrant) error {
	if err := d.Validate(); err != nil {
		return err
	}
	if !d.BackgroundInsert || len(dirs) == 0 {
		return errors.New("expected a background load with sources")
	}
	var ready, active []backgroundChunk
	pending := false
	for i, objects := range dirs {
		if len(objects) == 0 {
			return errors.New("empty background directory")
		}
		dir := state + "/" + strconv.Itoa(i)
		m, err := loadManifest(ctx, fs, dir+"/manifest.json", d, objects[0].URL, func() ([]Object, error) { return objects, nil })
		if err != nil {
			return err
		}
		if err = m.validate(); err != nil {
			return err
		}
		m.Destination.BackgroundInsert = d.BackgroundInsert
		m.Destination.MaxChunksPerPass = d.MaxChunksPerPass
		if !reflect.DeepEqual(m.Destination, d) || len(m.Batches) == 0 {
			return errors.New("background manifest destination changed")
		}
		list, err := fs.List(ctx, dir)
		if err != nil {
			return err
		}
		markers := make(map[string]bool, len(list))
		for _, o := range list {
			markers[o.URL()] = true
		}
		for j, ch := range m.Batches {
			key, id := chunkKey(dir, j)
			b := backgroundChunk{key: key, id: id, prefix: m.Prefix, names: ch.Names, written: markers[key+".written"]}
			if markers[key+".failed"] {
				pending = true
				continue
			}
			if b.written && markers[key+".verified"] {
				continue
			}
			// Each retry gets an immutable create-if-absent claim. A stale pass
			// cannot overwrite a newer attempt or acquire the same attempt twice.
			for markers[b.marker(b.Number+1)] {
				b.Number++
			}
			if b.Number == 0 {
				if b.written {
					b.QueryID = id
					active = append(active, b)
					continue
				}
				if markers[key+".verified"] {
					return fmt.Errorf("inconsistent checkpoints for %s", id)
				}
				ready = append(ready, b)
				continue
			}
			n := b.Number
			data, err := fs.DownloadWithURL(ctx, b.marker(n))
			if err != nil {
				return err
			}
			if string(data) == id && n == 1 {
				// Legacy claims occupy slot one but used the bare batch ID.
				b.attempt = attempt{Number: 1, QueryID: id}
			} else if json.Unmarshal(data, &b.attempt) != nil || b.Number != n || b.QueryID != fmt.Sprintf("%s-%d", id, n) || b.Submitted.IsZero() {
				return fmt.Errorf("invalid submission for %s", id)
			}
			if markers[shared.Recovered(key, n)] {
				ready = append(ready, b)
				continue
			}
			active = append(active, b)
		}
	}
	for len(active) > 0 {
		group := active[:min(len(active), maxVerifyChunks)]
		active = active[len(group):]
		results, err := c.backgroundStatus(ctx, d, group)
		if err != nil {
			// A rejected lookup says nothing about the INSERT. Let dispatch revisit it.
			var rejection *queryRejection
			if errors.As(err, &rejection) && rejection.code == "201" {
				return ErrPending
			}
			return err
		}
		for _, b := range group {
			r := results[b.QueryID]
			decision := b.decide(r, time.Now())
			if decision == "pending" {
				pending = true
				continue
			}
			// Fence concurrent decisions (including a late log flush vs timeout).
			path := fmt.Sprintf("%s.attempt-%d.json", b.key, b.Number)
			raw, err := json.Marshal(struct {
				Attempt attempt
				Outcome string
				Status  backgroundResult
			}{b.attempt, decision, r})
			if err != nil {
				return err
			}
			won, err := create(ctx, fs, path, raw)
			if err != nil {
				return err
			}
			if !won {
				data, err := fs.DownloadWithURL(ctx, path)
				if err != nil {
					return err
				}
				var saved struct {
					Outcome string
					Attempt attempt
				}
				if json.Unmarshal(data, &saved) != nil || saved.Attempt.QueryID != b.QueryID {
					return fmt.Errorf("invalid outcome for %s", b.QueryID)
				}
				decision = saved.Outcome
			}
			switch decision {
			case "complete":
				if !b.written {
					if _, err = create(ctx, fs, b.key+".written", []byte(b.id)); err != nil {
						return err
					}
				}
				if _, err = create(ctx, fs, b.key+".verified", []byte(b.id)); err != nil {
					return err
				}
			case "retry":
				if b.written || b.Number == 0 {
					return fmt.Errorf("cannot replay acknowledged or unclaimed batch %s", b.id)
				}
				ready = append(ready, b)
			default:
				created, err := create(ctx, fs, b.key+".failed", []byte(decision))
				if err != nil {
					return err
				}
				if created {
					log.Printf("query %s requires reconciliation at %s: %s", b.QueryID, b.key, decision)
				}
				pending = true
			}
		}
	}
	if len(ready) > 0 {
		pending = true
		selected := ready[:0]
		for _, b := range ready {
			if grant[b.marker(b.Number+1)] {
				selected = append(selected, b)
			}
		}
		ready = selected
	}
	if len(ready) > 0 {
		if err := c.submitBackground(ctx, fs, d, ready); err != nil {
			return err
		}
	}
	if pending {
		return ErrPending
	}
	return nil
}

type backgroundResult struct {
	ID                                                        string
	State                                                     string
	Code                                                      int
	Initial, Running, ReadRows, WrittenRows, ShardRows, Files uint64
}

func (b backgroundChunk) decide(r backgroundResult, now time.Time) string {
	if r.Running > 0 {
		return "pending"
	}
	if r.Initial == 1 {
		switch r.State {
		case "QueryFinish":
			if r.Code == 0 && r.ReadRows == r.WrittenRows && r.Files == uint64(len(b.names)) {
				return "complete"
			}
		case "ExceptionBeforeStart":
			// Only retry a confirmed transient rejection. Never infer non-execution
			// from a zero row counter on an execution error.
			if !b.written && b.Number > 0 && r.WrittenRows == 0 && r.ShardRows == 0 && (r.Code == 201 || r.Code == 202) {
				return "retry"
			}
			return "rejected"
		case "ExceptionWhileProcessing":
			return "possible partial write"
		}
	}
	if now.Sub(b.Submitted) >= 10*time.Minute {
		return "missing or inconsistent query evidence"
	}
	return "pending"
}

func (c *Client) backgroundStatus(ctx context.Context, d Destination, group []backgroundChunk) (map[string]backgroundResult, error) {
	ids := make([]string, len(group))
	earliest := group[0].Submitted
	for i, b := range group {
		ids[i] = literal(b.QueryID)
		if b.Submitted.Before(earliest) {
			earliest = b.Submitted
		}
	}
	filter := "initial_query_id IN (" + strings.Join(ids, ",") + ")"
	cluster := literal(d.Cluster)
	since := "today() - 7"
	if !earliest.IsZero() {
		since = fmt.Sprintf("toDate(toDateTime(%d))", earliest.Add(-time.Minute).Unix())
	}
	sql := `SELECT initial_query_id AS ID, countIf(is_initial_query) AS Initial,
 anyIf(toString(type),is_initial_query) AS State, anyIf(exception_code,is_initial_query) AS Code,
 maxIf(read_rows,is_initial_query) AS ReadRows, maxIf(written_rows,is_initial_query) AS WrittenRows,
 sumIf(written_rows,NOT is_initial_query) AS ShardRows,
 sum(ProfileEvents['EngineFileLikeReadFiles']) AS Files, toUInt64(0) AS Running
 FROM clusterAllReplicas(` + cluster + `,system.query_log)
 WHERE event_date >= ` + since + ` AND type != 'QueryStart' AND ` + filter + `
 GROUP BY initial_query_id
 UNION ALL
 SELECT initial_query_id,0,'',0,0,0,0,0,count()
 FROM clusterAllReplicas(` + cluster + `,system.processes) WHERE ` + filter + `
 GROUP BY initial_query_id FORMAT JSON`
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	settings := url.Values{"skip_unavailable_shards": {"0"}, "output_format_json_quote_64bit_integers": {"0"}, "max_execution_time": {"10"}}
	body, err := c.queryWithLimit(ctx, d, fmt.Sprintf("%s-status-%d", group[0].id, time.Now().UnixNano()), sql, settings, 1<<20)
	if err != nil {
		return nil, err
	}
	var reply struct {
		Data      []backgroundResult
		Rows      *int
		Exception string
	}
	if json.Unmarshal([]byte(body), &reply) != nil || reply.Rows == nil || reply.Data == nil || *reply.Rows != len(reply.Data) || reply.Exception != "" {
		return nil, errors.New("incomplete ClickHouse background status")
	}
	results := map[string]backgroundResult{}
	for _, row := range reply.Data {
		prev := results[row.ID]
		if row.Running > 0 {
			prev.Running += row.Running
			results[row.ID] = prev
			continue
		}
		row.Running = prev.Running
		results[row.ID] = row
	}
	return results, nil
}

func (c *Client) submitBackground(ctx context.Context, fs afs.Service, d Destination, ready []backgroundChunk) error {
	if err := c.checkEngine(ctx, d, ready[0].id); err != nil {
		return err
	}
	var submits errgroup.Group
	for _, b := range ready {
		submits.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			n := b.Number + 1
			id := fmt.Sprintf("%s-%d", b.id, n)
			data, err := json.Marshal(attempt{n, id, time.Now().UTC()})
			if err != nil {
				return err
			}
			acquired, err := create(ctx, fs, b.marker(n), data)
			if err != nil || !acquired {
				return err
			}
			if err = c.insertAttempt(ctx, d, d.SourceBucket, b.prefix, b.id, id, b.names); err != nil {
				// Even an HTTP error may follow an accepted submission.
				log.Printf("ClickHouse background submission uncertain query=%s: %v", id, err)
			} else {
				log.Printf("ClickHouse background submission accepted query=%s target=%s files=%d", id, d.Target, len(b.names))
			}
			return nil
		})
	}
	return submits.Wait()
}
