package base

import (
	"fmt"
	"time"

	"github.com/viant/afs/storage"
	gstorage "google.golang.org/api/storage/v1"
)

// ObjectCreatedTime reads the immutable GCS creation timestamp used to assign workflow windows.
func ObjectCreatedTime(obj storage.Object) (time.Time, error) {
	if obj == nil {
		return time.Time{}, fmt.Errorf("missing GCS source object")
	}
	meta, ok := obj.Sys().(*gstorage.Object)
	if !ok || meta == nil {
		return time.Time{}, fmt.Errorf("missing GCS metadata for %s", obj.URL())
	}
	created, err := time.Parse(time.RFC3339Nano, meta.TimeCreated)
	if err != nil || created.IsZero() {
		return time.Time{}, fmt.Errorf("invalid GCS creation time %q for %s", meta.TimeCreated, obj.URL())
	}
	return created, nil
}
