// dir.go implements the interface billy.Dir

package gcsbilly

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	"github.com/tigrisdata/objgit/internal/listingcache"
	"google.golang.org/api/iterator"
)

// gcsListRaw lists the objects under prefix via the GCS object iterator,
// returning each as a listingcache.Entry carrying its full canonical key
// (common-prefix directories included, with Key ending in the separator). When
// delimiter is non-empty the listing is delimited (immediate children); when
// empty it is a recursive subtree scan. limit > 0 stops the scan once more than
// limit entries accumulate, so the caller can treat the result as truncated;
// limit <= 0 lists to completion. It is the leaf operation the listing cache's
// ListFn wraps, and the no-cache ReadDir path calls it directly.
func gcsListRaw(ctx context.Context, client *storage.Client, bucket, prefix, delimiter string, limit int) ([]listingcache.Entry, error) {
	it := client.Bucket(bucket).Objects(ctx, &storage.Query{Prefix: prefix, Delimiter: delimiter})
	var out []listingcache.Entry
	start := time.Now()
	for {
		attrs, err := it.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			observeGCS("List", start, err)
			return nil, err
		}
		if attrs.Prefix != "" {
			// A delimiter common-prefix: a child "directory". Key already ends in
			// the separator.
			out = append(out, listingcache.Entry{Key: attrs.Prefix})
		} else {
			out = append(out, listingcache.Entry{
				Key:   attrs.Name,
				Size:  attrs.Size,
				Mtime: attrs.Updated.UnixNano(),
			})
		}
		if limit > 0 && len(out) > limit {
			break // oversized; the cache detects truncation via len > limit
		}
	}
	observeGCS("List", start, nil)
	return out, nil
}

// ReadDir reads the directory named by dirname. When a listing cache is attached
// the listing is served through it (and reused by later Stat/Open of siblings).
func (f *FS) ReadDir(dir string) ([]fs.DirEntry, error) {
	key := strings.TrimPrefix(f.cleanPath(dir), "/")
	var prefix string
	if key != "" && key != "." {
		prefix = key + f.separator
	}

	ctx := context.TODO()

	var children []listingcache.Child
	var err error
	if f.cache != nil {
		children, err = f.cache.List(ctx, prefix)
	} else {
		var raw []listingcache.Entry
		raw, err = gcsListRaw(ctx, f.client, f.bucket, prefix, f.separator, 0)
		if err == nil {
			children = listingcache.Synthesize(raw, prefix)
		}
	}
	if err != nil {
		return nil, err
	}

	out := make([]fs.DirEntry, 0, len(children))
	for _, e := range children {
		if e.IsDir {
			out = append(out, fs.FileInfoToDirEntry(newDirInfo(e.Name)))
			continue
		}
		out = append(out, fs.FileInfoToDirEntry(newFileInfo(e.Name, e.Size, time.Unix(0, e.Mtime))))
	}

	return out, nil
}

// MkdirAll records a directory by writing a zero-byte placeholder object whose
// key ends in the separator, so a delimited listing of the parent reports it as
// a directory. GCS has no real directories; the placeholder lets a Stat/ReadDir
// of a freshly-made-but-empty directory resolve before any file is written into
// it. perm is ignored.
func (f *FS) MkdirAll(filename string, perm os.FileMode) error {
	key := f.key(filename)
	if key == "" || key == "." {
		return nil // the bucket root always exists
	}
	marker := key + f.separator

	ctx := context.TODO()
	w := f.obj(marker).NewWriter(ctx)
	start := time.Now()
	err := w.Close() // no body: a zero-byte directory marker
	observeGCS("Write", start, err)
	if err != nil {
		return fmt.Errorf("gcsbilly: mkdir %q: %w", filename, err)
	}
	f.invalidatePrefix(key)
	return nil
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
