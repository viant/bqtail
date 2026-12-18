package dispatch

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/afs"
	"github.com/viant/afs/file"
	"github.com/viant/bqtail/shared"
)

func TestClickHouseWindowUsesIndependentDispatchGroup(t *testing.T) {
	ctx := context.Background()
	fs := afs.New()
	root := "mem://localhost/" + t.Name() + "/Tasks/"
	for _, name := range []string{
		"viant-e2e:bqtail.probe_100.win",
		"viant-e2e:bqtail.probe_100.wis",
		"load.json", "copy.json", "query.json",
		"proj:other:US/job.json",
		"clickhouse-state/flow-abc/flow.json",
		"viant-e2e:bqtail.probe_100/location.loc",
		"clickhouse@ci_event.audience_event_v1_100.win",
		"clickhouse@flow-abc_0.win",
	} {
		require.NoError(t, fs.Upload(ctx, root+name, file.DefaultFileOsMode, strings.NewReader(".")))
	}
	s := &service{fs: fs, config: &Config{}}
	s.config.ProjectID = "viant-e2e"
	s.config.AsyncTaskURL = root
	registry, err := s.listProjectEvents(ctx)
	require.NoError(t, err)

	groups := map[string][]string{}
	for _, group := range registry.Events() {
		for _, object := range group.Items {
			groups[group.ProjectID] = append(groups[group.ProjectID], object.Name())
		}
	}
	require.Len(t, groups, 4)
	require.Equal(t, []string{"job.json"}, groups["other"])
	require.ElementsMatch(t, []string{"clickhouse@ci_event.audience_event_v1_100.win", "clickhouse@flow-abc_0.win"}, groups[shared.ClickHouseWindowPrefix])
	require.Equal(t, []string{"viant-e2e:bqtail.probe_100.win"}, groups["viant-e2e/batching"])
	require.ElementsMatch(t, []string{"load.json", "copy.json", "query.json"}, groups["viant-e2e"])
	require.True(t, registry.HasSchedule(root+"viant-e2e:bqtail.probe_100.wis"))
}
