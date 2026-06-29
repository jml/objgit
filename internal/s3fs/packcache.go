// packcache.go adapts the storage-neutral internal/packcache to S3: it supplies
// the FetchFn that downloads a pack object via GetObject, and re-exports the
// cache's constructor so existing callers (main.go) keep using s3fs.NewPackCache
// / s3fs.WithPackCache.

package s3fs

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/tigrisdata/objgit/internal/packcache"
)

// PackCache is the shared pack-file cache. Re-exported so callers that build an
// S3FS keep a single import.
type PackCache = packcache.PackCache

// NewPackCache creates a pack cache; see internal/packcache.NewPackCache.
func NewPackCache(parent string, maxBytes int64) (*PackCache, error) {
	return packcache.NewPackCache(parent, maxBytes)
}

// packFetch is the S3 FetchFn the pack cache uses to download an object. A
// missing object is mapped to fs.ErrNotExist so callers fall back to a directory
// probe, matching the pre-cache GetObject behaviour.
func (fs3 *S3FS) packFetch(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	start := time.Now()
	out, err := fs3.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &fs3.bucket, Key: &key})
	observeS3("GetObject", start, err)
	if err != nil {
		if isNotFound(err) {
			return nil, 0, &os.PathError{Op: "open", Path: key, Err: fs.ErrNotExist}
		}
		return nil, 0, fmt.Errorf("pack cache GetObject %q: %w", key, err)
	}
	size := int64(-1)
	if out.ContentLength != nil {
		size = *out.ContentLength
	}
	return out.Body, size, nil
}
