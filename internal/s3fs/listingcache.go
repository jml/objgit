// listingcache.go wraps internal/listingcache with S3-specific callbacks:
// ListObjectsV2 for folder/subtree listing and HeadObject for head metadata.
// The ListingCache type presented to the rest of s3fs is a thin facade that
// translates S3 SDK types into the generic internal/listingcache API.
package s3fs

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/tigrisdata/objgit/internal/listingcache"
)

// CacheConfig configures a ListingCache. TTL must be > 0 (callers gate the
// whole feature on it). The remaining fields have sane zero-value behaviour.
type CacheConfig = listingcache.CacheConfig

// CacheStats is a snapshot of the cache's counters for export to metrics.
type CacheStats = listingcache.CacheStats

// childKind and childEntry are kept for compatibility with the rest of s3fs
// (basic.go, dir.go).
type childKind = listingcache.EntryKind

const (
	kindFile = listingcache.EntryFile
	kindDir  = listingcache.EntryDir
)

// childEntry is a type alias for listingcache.Entry so existing s3fs code
// compiles without changes.
type childEntry = listingcache.Entry

// ListingCache is a process-local cache of directory listings, recursive
// subtrees, and per-object head metadata. It wraps internal/listingcache with
// S3-specific list and head callbacks.
type ListingCache struct {
	c         *listingcache.Cache
	client    s3Client
	bucket    string
	separator string
}

// NewListingCache builds a process-local listing cache using client and bucket
// for S3 round-trips on cache misses. separator is the key delimiter (typically
// "/").
func NewListingCache(cfg CacheConfig, client s3Client, bucket, separator string) *ListingCache {
	lc := &ListingCache{
		client:    client,
		bucket:    bucket,
		separator: separator,
	}
	lc.c = listingcache.New(cfg, separator, lc.listFn, lc.subtreeFn, lc.headFn)
	return lc
}

// listFn is the ListFn callback passed to internal/listingcache. It translates
// ListObjectsV2 responses into []listingcache.Entry.
func (lc *ListingCache) listFn(ctx context.Context, prefix, delimiter string) ([]listingcache.Entry, error) {
	var ct *string
	var dirs, files []listingcache.Entry
	for {
		start := time.Now()
		res, err := lc.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
			Bucket:            &lc.bucket,
			Prefix:            &prefix,
			ContinuationToken: ct,
			Delimiter:         &delimiter,
		})
		observeS3("ListObjectsV2", start, err)
		if err != nil {
			return nil, err
		}
		for _, d := range res.CommonPrefixes {
			name := strings.TrimSuffix(strings.TrimPrefix(aws.ToString(d.Prefix), prefix), "/")
			if name == "" {
				continue
			}
			dirs = append(dirs, listingcache.Entry{Name: name, Kind: listingcache.EntryDir})
		}
		for _, f := range res.Contents {
			full := aws.ToString(f.Key)
			if full == prefix {
				continue // directory placeholder
			}
			name := strings.TrimPrefix(full, prefix)
			if name == "" {
				continue
			}
			files = append(files, listingcache.Entry{
				Name:  pathBase(name),
				Kind:  listingcache.EntryFile,
				Size:  aws.ToInt64(f.Size),
				Mtime: aws.ToTime(f.LastModified).UnixNano(),
			})
		}
		if !aws.ToBool(res.IsTruncated) {
			break
		}
		ct = res.NextContinuationToken
	}
	return append(dirs, files...), nil
}

// subtreeFn is the ListSubtreeFn callback for internal/listingcache.
func (lc *ListingCache) subtreeFn(ctx context.Context, root string, maxKeys int) ([]listingcache.SubtreeObject, bool, error) {
	var ct *string
	var objs []listingcache.SubtreeObject
	for {
		start := time.Now()
		res, err := lc.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
			Bucket:            &lc.bucket,
			Prefix:            &root,
			ContinuationToken: ct,
		})
		observeS3("ListObjectsV2", start, err)
		if err != nil {
			return nil, false, err
		}
		for _, o := range res.Contents {
			objs = append(objs, listingcache.SubtreeObject{
				Key:   aws.ToString(o.Key),
				Size:  aws.ToInt64(o.Size),
				Mtime: aws.ToTime(o.LastModified).UnixNano(),
			})
		}
		if maxKeys > 0 && len(objs) > maxKeys {
			return objs, true, nil
		}
		if !aws.ToBool(res.IsTruncated) {
			return objs, false, nil
		}
		ct = res.NextContinuationToken
	}
}

// headFn is the HeadFn callback for internal/listingcache.
func (lc *ListingCache) headFn(ctx context.Context, objKey string, _ bool) (listingcache.HeadResult, error) {
	start := time.Now()
	ho, err := lc.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &lc.bucket, Key: &objKey})
	observeS3("HeadObject", start, err)
	if err != nil {
		return listingcache.HeadResult{}, err
	}
	return listingcache.HeadResult{
		Size:  aws.ToInt64(ho.ContentLength),
		Mtime: aws.ToTime(ho.LastModified),
		Meta:  ho.Metadata,
	}, nil
}

// registerRoot adds root — a chroot repo root — to the recursive subtree
// prefixes. See internal/listingcache.Cache.RegisterRoot.
func (lc *ListingCache) registerRoot(root string) {
	lc.c.RegisterRoot(root)
}

// list returns the immediate children of prefix. Delegates to
// internal/listingcache.Cache.List.
func (lc *ListingCache) list(ctx context.Context, prefix string) ([]childEntry, error) {
	return lc.c.List(ctx, prefix)
}

// headInfo returns the object's head metadata. Returns a *s3.HeadObjectOutput
// reconstructed from the cached generic HeadResult so callers in basic.go and
// file.go don't need to change their types.
func (lc *ListingCache) headInfo(ctx context.Context, objKey string, needMeta bool) (*s3.HeadObjectOutput, error) {
	res, err := lc.c.HeadInfo(ctx, objKey, needMeta)
	if err != nil {
		return nil, err
	}
	return &s3.HeadObjectOutput{
		ContentLength: aws.Int64(res.Size),
		LastModified:  aws.Time(res.Mtime),
		Metadata:      res.Meta,
	}, nil
}

// invalidate bumps the local generation of prefix and its ancestors.
func (lc *ListingCache) invalidate(prefix string) {
	lc.c.Invalidate(prefix)
}

// RunWarmer refreshes every recently-accessed prefix on each tick. See
// internal/listingcache.Cache.RunWarmer.
func (lc *ListingCache) RunWarmer(ctx context.Context) {
	lc.c.RunWarmer(ctx)
}

// innerForTesting returns the underlying internal cache for white-box tests in
// this package. Not for production use.
func (lc *ListingCache) innerForTesting() *listingcache.Cache { return lc.c }

// Stats snapshots hit/miss counters and resident item counts.
func (lc *ListingCache) Stats() CacheStats {
	return lc.c.Stats()
}

// splitKey splits a canonical key into its parent prefix and base name.
func splitKey(key string) (prefix, base string) {
	return listingcache.SplitKey(key)
}

// pathBase returns the last element of a path.
func pathBase(name string) string {
	if i := strings.LastIndex(name, "/"); i >= 0 {
		return name[i+1:]
	}
	return name
}

// Ensure slog import is used.
var _ = slog.Debug
