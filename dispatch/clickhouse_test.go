package dispatch

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/afs"
	"github.com/viant/afs/file"
	"github.com/viant/bqtail/dispatch/project"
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
		"clickhouse@ci_event.audience_event_v1_100.win",
		"clickhouse@flow-abc_0.win",
	} {
		require.NoError(t, fs.Upload(ctx, root+name, file.DefaultFileOsMode, strings.NewReader(".")))
	}
	objects, err := fs.List(ctx, root)
	require.NoError(t, err)
	registry := project.NewRegistry()
	addEvents("viant-e2e", objects, registry)

	groups := map[string][]string{}
	for _, group := range registry.Events() {
		for _, object := range group.Items {
			groups[group.ProjectID] = append(groups[group.ProjectID], object.Name())
		}
	}
	require.Len(t, groups, 3)
	require.ElementsMatch(t, []string{"clickhouse@ci_event.audience_event_v1_100.win", "clickhouse@flow-abc_0.win"}, groups[shared.ClickHouseWindowPrefix])
	require.Equal(t, []string{"viant-e2e:bqtail.probe_100.win"}, groups["viant-e2e/batching"])
	require.ElementsMatch(t, []string{"load.json", "copy.json", "query.json"}, groups["viant-e2e"])
	require.True(t, registry.HasSchedule(root+"viant-e2e:bqtail.probe_100.wis"))
}
