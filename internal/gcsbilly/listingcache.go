// listingcache.go wraps internal/listingcache with GCS-specific callbacks:
// Objects iterator for folder/subtree listing and Attrs for head metadata.

package gcsbilly

import (
	"context"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	"github.com/tigrisdata/objgit/internal/listingcache"
	"google.golang.org/api/iterator"
)

// NewListingCache builds a process-local listing cache that uses client and
// bucket for GCS round-trips on cache misses. separator is the key delimiter
// (typically "/").
func NewListingCache(cfg listingcache.CacheConfig, client *storage.Client, bucket, separator string) *listingcache.Cache {
	lc := &gcsListingCallbacks{
		client:    client,
		bucket:    bucket,
		separator: separator,
	}
	return listingcache.New(cfg, separator, lc.listFn, lc.subtreeFn, lc.headFn)
}

// gcsListingCallbacks holds GCS state for the listFn/subtreeFn/headFn
// callbacks passed to internal/listingcache.
type gcsListingCallbacks struct {
	client    *storage.Client
	bucket    string
	separator string
}

// listFn is the ListFn callback. It translates GCS Objects iterator responses
// into []listingcache.Entry.
func (lc *gcsListingCallbacks) listFn(ctx context.Context, prefix, delimiter string) ([]listingcache.Entry, error) {
	q := &storage.Query{Prefix: prefix, Delimiter: delimiter}
	if err := q.SetAttrSelection([]string{"Name", "Size", "Updated"}); err != nil {
		return nil, err
	}

	it := lc.client.Bucket(lc.bucket).Objects(ctx, q)
	began := time.Now()
	var dirs, files []listingcache.Entry
	for {
		attrs, err := it.Next()
		if err == iterator.Done {
			observeGCS("Objects", began, nil)
			break
		}
		if err != nil {
			observeGCS("Objects", began, err)
			return nil, err
		}
		if attrs.Prefix != "" {
			name := strings.TrimSuffix(strings.TrimPrefix(attrs.Prefix, prefix), "/")
			if name == "" {
				continue
			}
			dirs = append(dirs, listingcache.Entry{Name: name, Kind: listingcache.EntryDir})
			continue
		}
		if attrs.Name == prefix {
			continue // zero-byte directory placeholder
		}
		name := strings.TrimPrefix(attrs.Name, prefix)
		if name == "" {
			continue
		}
		files = append(files, listingcache.Entry{
			Name:  baseName(name),
			Kind:  listingcache.EntryFile,
			Size:  attrs.Size,
			Mtime: attrs.Updated.UnixNano(),
		})
	}
	return append(dirs, files...), nil
}

// subtreeFn is the ListSubtreeFn callback for internal/listingcache. It scans
// all objects under root without any delimiter.
func (lc *gcsListingCallbacks) subtreeFn(ctx context.Context, root string, maxKeys int) ([]listingcache.SubtreeObject, bool, error) {
	q := &storage.Query{Prefix: root}
	if err := q.SetAttrSelection([]string{"Name", "Size", "Updated"}); err != nil {
		return nil, false, err
	}

	it := lc.client.Bucket(lc.bucket).Objects(ctx, q)
	began := time.Now()
	var objs []listingcache.SubtreeObject
	for {
		attrs, err := it.Next()
		if err == iterator.Done {
			observeGCS("Objects", began, nil)
			break
		}
		if err != nil {
			observeGCS("Objects", began, err)
			return nil, false, err
		}
		objs = append(objs, listingcache.SubtreeObject{
			Key:   attrs.Name,
			Size:  attrs.Size,
			Mtime: attrs.Updated.UnixNano(),
		})
		if maxKeys > 0 && len(objs) > maxKeys {
			return objs, true, nil
		}
	}
	return objs, false, nil
}

// headFn is the HeadFn callback for internal/listingcache.
func (lc *gcsListingCallbacks) headFn(ctx context.Context, key string, _ bool) (listingcache.HeadResult, error) {
	began := time.Now()
	attrs, err := lc.client.Bucket(lc.bucket).Object(key).Attrs(ctx)
	observeGCS("Attrs", began, err)
	if err != nil {
		return listingcache.HeadResult{}, err
	}
	return listingcache.HeadResult{
		Size:  attrs.Size,
		Mtime: attrs.Updated,
	}, nil
}
