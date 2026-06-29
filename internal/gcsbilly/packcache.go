// packcache.go supplies the FetchFn that the storage-neutral internal/packcache
// uses to download a pack object from GCS.

package gcsbilly

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"time"

	"cloud.google.com/go/storage"
)

// packFetch is the GCS FetchFn the pack cache uses to download an object. A
// missing object is mapped to fs.ErrNotExist so the cache reports a "no such
// file" the open path can fall back on.
func (f *FS) packFetch(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	start := time.Now()
	r, err := f.obj(key).NewReader(ctx)
	observeGCS("NewReader", start, err)
	if err != nil {
		if errors.Is(err, storage.ErrObjectNotExist) {
			return nil, 0, &os.PathError{Op: "open", Path: key, Err: fs.ErrNotExist}
		}
		return nil, 0, fmt.Errorf("gcsbilly: pack fetch %q: %w", key, err)
	}
	return r, r.Attrs.Size, nil
}
