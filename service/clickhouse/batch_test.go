package clickhouse

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/afs"
	"github.com/viant/afs/option"
)

func TestVerifyChunkAcceptsEscapedPaths(t *testing.T) {
	const bucket = "source-bucket"
	const prefix = "forecasting-index/ready/fact/audience_event_v1/batch-1/"
	names := make([]string, 192)
	paths := make([]string, len(names))
	for i := range names {
		names[i] = fmt.Sprintf("part-%012d.parquet", i)
		paths[i] = bucket + "/" + prefix + names[i]
	}
	jsonBody, err := json.Marshal(map[string][]string{"paths": paths})
	require.NoError(t, err)
	body := strings.ReplaceAll(string(jsonBody), "/", `\/`) + "\n"
	require.Greater(t, len(body), len(jsonBody)+128)

	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(body))
	}))
	defer server.Close()
	client, err := NewClient("test-user", "test-password")
	require.NoError(t, err)
	client.http = server.Client()

	ctx := context.Background()
	fs := afs.New()
	key := "mem://localhost/" + t.Name() + "/000000"
	m := &manifest{Destination: Destination{Endpoint: server.URL, Target: "ci_event.fact", SourceBucket: bucket}, Prefix: prefix}
	require.NoError(t, client.verifyChunk(ctx, fs, key, m, "batch-id", names, nil))
	verified, err := fs.Exists(ctx, key+".verified", option.NewObjectKind(true))
	require.NoError(t, err)
	require.True(t, verified)
}
