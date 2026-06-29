// listingcache.go adapts the storage-neutral internal/listingcache to S3: it
// supplies the ListFn (ListObjectsV2, full-key entries) and HeadFn (HeadObject)
// the cache needs, re-exports the cache types so existing callers (main.go) keep
// using s3fs.NewListingCache / s3fs.CacheConfig, and bridges the cached head
// metadata back to the s3.HeadObjectOutput the read path expects. isNotFound and
// splitKey are S3 helpers that also lived in the old listing-cache file.

package s3fs

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/tigrisdata/objgit/internal/listingcache"
)

// ListingCache, CacheConfig, and CacheStats are re-exported so callers that
// build an S3FS keep a single import.
type (
	ListingCache = listingcache.Cache
	CacheConfig  = listingcache.Config
	CacheStats   = listingcache.Stats
)

// NewListingCache builds a process-local listing cache backed by S3. client/
// bucket/separator are the root filesystem's, so cached prefixes are
// full-canonical keys that every Chroot view agrees on.
func NewListingCache(cfg CacheConfig, client s3Client, bucket, separator string) *ListingCache {
	if cfg.MaxSubtreeKeys <= 0 {
		cfg.MaxSubtreeKeys = 50000
	}

	// list lists prefix with the given delimiter, returning full-key entries. A
	// recursive scan (empty delimiter) is capped at MaxSubtreeKeys+1 so an
	// unbounded namespace can't blow up memory; the cache treats anything past
	// MaxSubtreeKeys as truncated and falls back to per-folder listing.
	list := func(ctx context.Context, prefix, delimiter string) ([]listingcache.Entry, error) {
		limit := 0
		if delimiter == "" {
			limit = cfg.MaxSubtreeKeys
		}
		return s3ListRaw(ctx, client, bucket, prefix, delimiter, limit)
	}

	// head fetches one object's metadata via HeadObject.
	head := func(ctx context.Context, key string) (listingcache.HeadData, error) {
		start := time.Now()
		ho, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &bucket, Key: &key})
		observeS3("HeadObject", start, err)
		if err != nil {
			return listingcache.HeadData{}, err
		}
		return listingcache.HeadData{
			Size:  aws.ToInt64(ho.ContentLength),
			Mtime: aws.ToTime(ho.LastModified).UnixNano(),
			Meta:  ho.Metadata,
		}, nil
	}

	return listingcache.New(cfg, separator, list, head)
}

// headInfo bridges the cache's storage-neutral HeadData back to the
// s3.HeadObjectOutput the read path (newS3ReadFile / newFileInfoFromHead)
// consumes. needMeta forces a real HeadObject when the caller requires user
// metadata a listing seed can't carry.
func (fs3 *S3FS) headInfo(ctx context.Context, key string, needMeta bool) (*s3.HeadObjectOutput, error) {
	d, err := fs3.cache.Head(ctx, key, needMeta)
	if err != nil {
		return nil, err
	}
	return &s3.HeadObjectOutput{
		ContentLength: aws.Int64(d.Size),
		LastModified:  aws.Time(time.Unix(0, d.Mtime)),
		Metadata:      d.Meta,
	}, nil
}

// isNotFound reports whether err is an S3 "object does not exist" error.
func isNotFound(err error) bool {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "NotFound", "NoSuchKey":
			return true
		}
	}
	return false
}

// splitKey splits a canonical key into its parent prefix and base name. The
// prefix matches ReadDir's convention: "" for a root-level key, otherwise it
// ends in "/".
func splitKey(key string) (prefix, base string) {
	if i := strings.LastIndex(key, "/"); i >= 0 {
		return key[:i+1], key[i+1:]
	}
	return "", key
}
