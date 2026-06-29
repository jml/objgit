// dir.go implements billy.Dir for GCS: ReadDir and MkdirAll.

package gcsbilly

import (
	"context"
	"io/fs"
	"os"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	"github.com/tigrisdata/objgit/internal/listingcache"
	"google.golang.org/api/iterator"
)

// kindDir and kindFile are local aliases for the listingcache constants.
const (
	kindDir  = listingcache.EntryDir
	kindFile = listingcache.EntryFile
)

// listChildren lists the immediate children of prefix from GCS using an
// Objects iterator with the configured delimiter. It is used when no listing
// cache is attached.
func listChildren(ctx context.Context, client *storage.Client, bucket, separator, prefix string) ([]listingcache.Entry, error) {
	q := &storage.Query{Prefix: prefix, Delimiter: separator}
	if err := q.SetAttrSelection([]string{"Name", "Size", "Updated"}); err != nil {
		return nil, err
	}

	began := time.Now()
	it := client.Bucket(bucket).Objects(ctx, q)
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
			// Directory common-prefix.
			name := strings.TrimSuffix(strings.TrimPrefix(attrs.Prefix, prefix), "/")
			if name == "" {
				continue
			}
			dirs = append(dirs, listingcache.Entry{Name: name, Kind: listingcache.EntryDir})
			continue
		}
		// Object.
		if attrs.Name == prefix {
			// Zero-byte directory placeholder; skip.
			continue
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

// ReadDir lists the directory named by dir and returns fs.DirEntry values.
func (g *FS) ReadDir(dir string) ([]fs.DirEntry, error) {
	ctx := context.TODO()
	key := strings.TrimPrefix(g.cleanPath(dir), "/")
	var prefix string
	if key != "" && key != "." {
		prefix = key + "/"
	}

	var entries []listingcache.Entry
	var err error
	if g.cache != nil {
		entries, err = g.cache.List(ctx, prefix)
	} else {
		entries, err = listChildren(ctx, g.client, g.bucket, g.separator, prefix)
	}
	if err != nil {
		return nil, err
	}

	out := make([]fs.DirEntry, 0, len(entries))
	for _, e := range entries {
		if e.Kind == kindDir {
			out = append(out, fs.FileInfoToDirEntry(newDirInfo(e.Name)))
		} else {
			out = append(out, fs.FileInfoToDirEntry(newFileInfo(e.Name, e.Size, time.Unix(0, e.Mtime))))
		}
	}
	return out, nil
}

// MkdirAll creates a directory named path, along with any necessary parents.
// In GCS there are no real directories: this creates a zero-byte placeholder
// object at path + "/" so callers that probe the path see a directory entry.
func (g *FS) MkdirAll(filename string, _ os.FileMode) error {
	ctx := context.TODO()
	key := g.key(filename) + "/"
	began := time.Now()
	w := g.bkt().Object(key).NewWriter(ctx)
	err := w.Close()
	observeGCS("Write", began, err)
	if err != nil {
		return err
	}
	if g.cache != nil {
		prefix, _ := splitKey(key)
		g.cache.Invalidate(prefix)
	}
	return nil
}

// baseName returns the last path component of name (no imports of path package
// needed: just scan for the last slash).
func baseName(name string) string {
	if i := strings.LastIndex(name, "/"); i >= 0 {
		return name[i+1:]
	}
	return name
}
