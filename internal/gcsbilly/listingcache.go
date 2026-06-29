// listingcache.go adapts the storage-neutral internal/listingcache to GCS: it
// supplies the ListFn (object iterator, full-key entries) and HeadFn (Attrs) the
// cache needs, and re-exports the cache types so main.go can build a cache for
// either backend with the same -listing-cache-* flags.

package gcsbilly

import (
	"context"
	"time"

	"cloud.google.com/go/storage"
	"github.com/tigrisdata/objgit/internal/listingcache"
)

// ListingCache, CacheConfig, and CacheStats are re-exported so callers that
// build a GCS filesystem keep a single import.
type (
	ListingCache = listingcache.Cache
	CacheConfig  = listingcache.Config
	CacheStats   = listingcache.Stats
)

// NewListingCache builds a process-local listing cache backed by GCS. client/
// bucket/separator are the root filesystem's, so cached prefixes are
// full-canonical keys that every Chroot view agrees on.
func NewListingCache(cfg CacheConfig, client *storage.Client, bucket, separator string) *ListingCache {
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
		return gcsListRaw(ctx, client, bucket, prefix, delimiter, limit)
	}

	// head fetches one object's metadata via Attrs.
	head := func(ctx context.Context, key string) (listingcache.HeadData, error) {
		start := time.Now()
		attrs, err := client.Bucket(bucket).Object(key).Attrs(ctx)
		observeGCS("Attrs", start, err)
		if err != nil {
			return listingcache.HeadData{}, err
		}
		return listingcache.HeadData{
			Size:  attrs.Size,
			Mtime: attrs.Updated.UnixNano(),
			Meta:  attrs.Metadata,
		}, nil
	}

	return listingcache.New(cfg, separator, list, head)
}
