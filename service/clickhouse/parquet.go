package clickhouse

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"strings"

	"cloud.google.com/go/storage"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
	"golang.org/x/sync/errgroup"
)

// Verify the frozen GCS generations for files that produced no ClickHouse rows.
func confirmEmptyParquet(ctx context.Context, sources []Object) error {
	client, err := storage.NewClient(ctx)
	if err != nil {
		return err
	}
	defer client.Close()

	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(8)
	for _, source := range sources {
		group.Go(func() error {
			bucket, key, ok := strings.Cut(strings.TrimPrefix(source.URL, "gs://"), "/")
			if !ok || bucket == "" || key == "" || source.Generation <= 0 {
				return fmt.Errorf("invalid frozen GCS source %q", source.URL)
			}
			object := client.Bucket(bucket).Object(key).If(storage.Conditions{GenerationMatch: source.Generation})
			rows, err := parquetRows(ctx, object, source.Bytes)
			if err != nil {
				return fmt.Errorf("read Parquet footer for %s: %w", source.URL, err)
			}
			if rows != 0 {
				return fmt.Errorf("source %s has %d Parquet rows and no ClickHouse rows", source.URL, rows)
			}
			return nil
		})
	}
	return group.Wait()
}

func parquetRows(ctx context.Context, object *storage.ObjectHandle, size int64) (int64, error) {
	const trailerSize = 8
	if size < 4+trailerSize {
		return 0, fmt.Errorf("file is too short for a Parquet footer")
	}
	offset := max(0, size-16*1024)
	reader, err := object.NewRangeReader(ctx, offset, size-offset)
	if err != nil {
		return 0, err
	}
	tail := make([]byte, size-offset)
	_, err = io.ReadFull(reader, tail)
	reader.Close()
	if err != nil {
		return 0, err
	}
	end := len(tail) - trailerSize
	if string(tail[end+4:]) != "PAR1" {
		return 0, fmt.Errorf("invalid Parquet trailer")
	}
	length := int64(binary.LittleEndian.Uint32(tail[end : end+4]))
	start := size - trailerSize - length
	if length == 0 || start < 4 {
		return 0, fmt.Errorf("invalid Parquet footer length")
	}

	protocol := &thrift.CompactProtocol{}
	var metadata format.FileMetaData
	if start >= offset {
		err = thrift.Unmarshal(protocol, tail[start-offset:end], &metadata)
	} else {
		footer, err := object.NewRangeReader(ctx, start, length)
		if err != nil {
			return 0, err
		}
		defer footer.Close()
		if err := thrift.NewDecoder(protocol.NewReader(footer)).Decode(&metadata); err != nil {
			return 0, err
		}
	}
	if err != nil {
		return 0, err
	}
	if metadata.NumRows < 0 {
		return 0, fmt.Errorf("invalid Parquet row count")
	}
	return metadata.NumRows, nil
}
