package clickhouse

import (
	"bytes"
	"context"
	"encoding/binary"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
	"github.com/stretchr/testify/require"
)

func TestConfirmEmptyParquet(t *testing.T) {
	for _, tc := range []struct {
		name       string
		rows       int64
		createdBy  string
		generation string
		trailer    string
		wantErr    string
	}{
		{name: "empty", generation: "7", trailer: "PAR1"},
		{name: "empty with a large footer", generation: "7", createdBy: strings.Repeat("metadata", 3000), trailer: "PAR1"},
		{name: "nonempty source", generation: "7", rows: 12, trailer: "PAR1", wantErr: "has 12 Parquet rows"},
		{name: "changed generation", generation: "8", trailer: "PAR1", wantErr: "412"},
		{name: "invalid trailer", generation: "7", trailer: "BAD1", wantErr: "invalid Parquet trailer"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			metadata := format.FileMetaData{
				Version: 1, Schema: []format.SchemaElement{{Name: "root"}}, NumRows: tc.rows, CreatedBy: tc.createdBy,
			}
			footer, err := thrift.Marshal(&thrift.CompactProtocol{}, &metadata)
			require.NoError(t, err)
			data := append([]byte("PAR1"), footer...)
			data = binary.LittleEndian.AppendUint32(data, uint32(len(footer)))
			data = append(data, tc.trailer...)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				condition := r.Header.Get("x-goog-if-generation-match")
				if condition == "" {
					condition = r.URL.Query().Get("ifGenerationMatch")
				}
				if condition != tc.generation {
					http.Error(w, "generation condition did not match", http.StatusPreconditionFailed)
					return
				}
				http.ServeContent(w, r, "source.parquet", time.Time{}, bytes.NewReader(data))
			}))
			t.Cleanup(srv.Close)
			t.Setenv("STORAGE_EMULATOR_HOST", srv.URL)
			err = confirmEmptyParquet(context.Background(), []Object{{
				URL: "gs://test-bucket/batch/source.parquet", Bytes: int64(len(data)), Generation: 7,
			}})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
