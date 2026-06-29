package s3fs

import (
	"context"
	"io"
	"io/fs"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/go-git/go-billy/v6"
	"github.com/tigrisdata/objgit/internal/packcache"
)

// isPackCacheable reports whether key names an immutable pack-directory file
// that benefits from the local temp-file cache.
func isPackCacheable(key string) bool { return packcache.IsPackCacheable(key) }

// ringCap re-exports the constant for tests in this package.
const ringCap = packcache.RingCap

// PackCache materialises immutable pack-directory objects to local temp files
// and serves their reads from disk. It wraps internal/packcache with an S3
// fetch function. See that package for details on the streaming download model.
type PackCache struct {
	c *packcache.Cache
}

// NewPackCache creates a pack cache writing temp files under a fresh directory
// inside parent (os.TempDir() when empty). maxBytes bounds the total size of
// cached files; opens past the budget evict the least-recently-opened entries.
// A maxBytes <= 0 disables the budget (no eviction). Call Cleanup to remove
// the temp directory.
func NewPackCache(parent string, maxBytes int64) (*PackCache, error) {
	c, err := packcache.New(parent, maxBytes)
	if err != nil {
		return nil, err
	}
	return &PackCache{c: c}, nil
}

// Cleanup removes the cache's temp directory and all files in it.
func (pc *PackCache) Cleanup() error { return pc.c.Cleanup() }

// open returns a billy.File for key, fetching from S3 on first use.
func (pc *PackCache) open(ctx context.Context, client s3Client, bucket, key, name string) (billy.File, error) {
	fetch := func(ctx context.Context, k string) (io.ReadCloser, int64, error) {
		began := time.Now()
		out, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &k})
		observeS3("GetObject", began, err)
		if err != nil {
			if isNotFound(err) {
				return nil, 0, fs.ErrNotExist
			}
			return nil, 0, err
		}
		var size int64 = -1
		if out.ContentLength != nil {
			size = *out.ContentLength
		}
		return out.Body, size, nil
	}
	return pc.c.Open(ctx, fetch, key, name)
}
