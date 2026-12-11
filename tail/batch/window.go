package batch

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/pkg/errors"
	"github.com/viant/afs"
	"github.com/viant/afs/matcher"
	"github.com/viant/afs/url"
	"github.com/viant/bqtail/service/clickhouse"
	"github.com/viant/bqtail/stage"
	"github.com/viant/bqtail/tail/config"
	"time"
)

// Info represents batch info, process can be owner of be owner by existing batch
type Info struct {
	*Window
	WindowURL    string
	OwnerEventID string
}

type Resource struct {
	URL     string
	ModTime time.Time
	Bytes   int64 `json:",omitempty"`
}

// Window represent batching window
type Window struct {
	WorkflowRule *config.Rule `json:",omitempty"`
	*stage.Process
	URL       string      `json:",omitempty"`
	Start     time.Time   `json:",omitempty"`
	End       time.Time   `json:",omitempty"`
	URIs      []string    `json:",omitempty"`
	Resources []*Resource `json:",omitempty"`
	Locations []string    `json:",omitempty"`

	ClickHouse     *clickhouse.Destination `json:",omitempty"`
	ClickHouseWhen *matcher.Basic          `json:",omitempty"`
}

// NewWindow create a stage batch window
func NewWindow(process *stage.Process, startTime, endTime time.Time, windowURL string) *Window {
	return &Window{
		Process: process,
		URL:     windowURL,
		Start:   startTime,
		End:     endTime,
	}
}

// GetWindow returns a batch window or error
func GetWindow(ctx context.Context, URL string, fs afs.Service) (*Window, error) {
	data, err := fs.DownloadWithURL(ctx, URL)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to read window: %v", URL)
	}
	window := &Window{}
	err = json.Unmarshal(data, window)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to unmarshal window: %v", URL)
	}
	return window, nil
}

// WorkflowSealURL coordinates late directory registration with manifest discovery.
func WorkflowSealURL(windowURL string) string {
	parent, _ := url.Split(windowURL, "gs")
	return url.Join(parent, "clickhouse-state", "intake", fmt.Sprintf("%x", sha256.Sum256([]byte(windowURL))), "sealed")
}
