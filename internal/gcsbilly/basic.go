// basic.go implements billy.Basic for GCS: Create, Open, OpenFile, Stat,
// Rename, Remove, and Join.

package gcsbilly

import (
	"bytes"
	"context"
	"io"
	"io/fs"
	"os"
	"path"
	"time"

	"cloud.google.com/go/storage"
	"github.com/go-git/go-billy/v6"
	"github.com/tigrisdata/objgit/internal/packcache"
	"google.golang.org/api/iterator"
)

// Create creates the named file, truncating it if it already exists.
func (g *FS) Create(filename string) (billy.File, error) {
	return g.OpenFile(filename, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o666)
}

// Open opens the named file for reading.
func (g *FS) Open(filename string) (billy.File, error) {
	return g.OpenFile(filename, os.O_RDONLY, 0o666)
}

// OpenFile is the generalised open call.
func (g *FS) OpenFile(filename string, flag int, _ os.FileMode) (billy.File, error) {
	ctx := context.TODO()
	key := g.key(filename)

	if flag&os.O_WRONLY != 0 || flag&os.O_RDWR != 0 {
		return newGCSWriteFile(ctx, g.client, g.bucket, key, filename, g.cache), nil
	}

	// Read path.

	// Bucket root is always a directory.
	if key == "" || key == "." {
		return newGCSDirFile(key, filename), nil
	}

	// TempFile buffer: serve from memory so go-git's PackWriter can read back
	// the pack it just wrote before the rename completes.
	if buf, ok := g.lookupTemp(filename); ok {
		return newTempReadFile(buf, filename), nil
	}

	// Immutable pack files: serve from local disk cache to avoid thousands of
	// GCS round-trips during delta compression.
	if g.packCache != nil && packcache.IsPackCacheable(key) {
		fetch := func(ctx context.Context, k string) (io.ReadCloser, int64, error) {
			began := time.Now()
			r, err := g.client.Bucket(g.bucket).Object(k).NewReader(ctx)
			observeGCS("NewReader", began, err)
			if err != nil {
				if isNotExist(err) {
					return nil, 0, fs.ErrNotExist
				}
				return nil, 0, err
			}
			return r, r.Attrs.Size, nil
		}
		return g.packCache.Open(ctx, fetch, key, filename)
	}

	// Cache fast path: if the parent listing is known, avoid a round-trip.
	if g.cache != nil {
		prefix, base := splitKey(key)
		if entries, err := g.cache.List(ctx, prefix); err == nil {
			found := false
			isDir := false
			for _, e := range entries {
				if e.Name == base {
					found = true
					isDir = e.Kind == kindDir
					break
				}
			}
			if !found {
				return nil, &os.PathError{Op: "open", Path: filename, Err: fs.ErrNotExist}
			}
			if isDir {
				return newGCSDirFile(key, filename), nil
			}
			// File in cache; open with attrs from head lookup.
			if hr, err := g.cache.HeadInfo(ctx, key, false); err == nil {
				attrs := &storage.ObjectAttrs{Size: hr.Size, Updated: hr.Mtime}
				return newGCSReadFile(ctx, g.client, g.bucket, key, filename, attrs)
			}
		}
	}

	// Slow path: open the object directly.
	f, err := newGCSReadFile(ctx, g.client, g.bucket, key, filename, nil)
	if err == nil {
		return f, nil
	}
	if !isNotExist(err) {
		return nil, err
	}

	// Object not found: probe whether key is a directory prefix.
	if isDir, err := g.isDir(ctx, key); err != nil {
		return nil, err
	} else if isDir {
		return newGCSDirFile(key, filename), nil
	}
	return nil, &os.PathError{Op: "open", Path: filename, Err: fs.ErrNotExist}
}

// Stat returns a FileInfo for filename.
func (g *FS) Stat(filename string) (os.FileInfo, error) {
	ctx := context.TODO()
	key := g.key(filename)

	if key == "" || key == "." {
		return newDirInfo("/"), nil
	}

	// In-memory temp file: report its current size.
	if buf, ok := g.lookupTemp(filename); ok {
		return newFileInfo(path.Base(filename), buf.Size(), time.Now()), nil
	}

	// Cache fast path.
	if g.cache != nil {
		prefix, base := splitKey(key)
		if entries, err := g.cache.List(ctx, prefix); err == nil {
			found := false
			isDir := false
			var size int64
			var mtime time.Time
			for _, e := range entries {
				if e.Name == base {
					found = true
					isDir = e.Kind == kindDir
					size = e.Size
					mtime = time.Unix(0, e.Mtime)
					break
				}
			}
			if !found {
				return nil, &os.PathError{Op: "stat", Path: filename, Err: fs.ErrNotExist}
			}
			if isDir {
				return newDirInfo(path.Base(key)), nil
			}
			return newFileInfo(path.Base(key), size, mtime), nil
		}
	}

	// Direct object attrs.
	began := time.Now()
	attrs, err := g.obj(key).Attrs(ctx)
	observeGCS("Attrs", began, err)
	if err == nil {
		return newFileInfo(path.Base(key), attrs.Size, attrs.Updated), nil
	}
	if !isNotExist(err) {
		return nil, err
	}

	if isDir, derr := g.isDir(ctx, key); derr != nil {
		return nil, derr
	} else if isDir {
		return newDirInfo(path.Base(key)), nil
	}
	return nil, &os.PathError{Op: "stat", Path: filename, Err: fs.ErrNotExist}
}

// Rename moves oldpath to newpath. For in-memory TempFile buffers the bytes
// are uploaded to GCS and the registry entry is removed. For existing GCS
// objects a copy+delete is performed.
func (g *FS) Rename(oldpath, newpath string) error {
	ctx := context.TODO()
	src := g.key(oldpath)
	dst := g.key(newpath)

	if buf, ok := g.detachTemp(oldpath); ok {
		data := buf.Snapshot()
		w := g.obj(dst).NewWriter(ctx)
		began := time.Now()
		_, werr := io.Copy(w, bytes.NewReader(data))
		cerr := w.Close()
		observeGCS("Write", began, cerr)
		if werr != nil {
			return werr
		}
		if cerr != nil {
			return cerr
		}
		if g.cache != nil {
			prefix, _ := splitKey(dst)
			g.cache.Invalidate(prefix)
		}
		return nil
	}

	// Copy source to destination, then delete source.
	began := time.Now()
	_, err := g.obj(dst).CopierFrom(g.obj(src)).Run(ctx)
	observeGCS("CopyObject", began, err)
	if err != nil {
		return err
	}
	began = time.Now()
	err = g.obj(src).Delete(ctx)
	observeGCS("DeleteObject", began, err)
	if err != nil {
		return err
	}

	if g.cache != nil {
		srcPrefix, _ := splitKey(src)
		dstPrefix, _ := splitKey(dst)
		g.cache.Invalidate(srcPrefix)
		g.cache.Invalidate(dstPrefix)
	}
	return nil
}

// Remove deletes the named file or directory. In-memory TempFile entries are
// dropped from the registry without a GCS call.
func (g *FS) Remove(filename string) error {
	if _, ok := g.detachTemp(filename); ok {
		return nil
	}
	ctx := context.TODO()
	key := g.key(filename)
	began := time.Now()
	err := g.obj(key).Delete(ctx)
	observeGCS("DeleteObject", began, err)
	if err != nil {
		return err
	}
	if g.cache != nil {
		prefix, _ := splitKey(key)
		g.cache.Invalidate(prefix)
	}
	return nil
}

// Join joins path elements using path.Join.
func (g *FS) Join(elem ...string) string {
	return path.Clean(path.Join(elem...))
}

// isDir probes GCS to determine whether key is a directory prefix (has any
// objects beneath it).
func (g *FS) isDir(ctx context.Context, key string) (bool, error) {
	prefix := key + "/"
	q := &storage.Query{Prefix: prefix, Delimiter: g.separator}
	if err := q.SetAttrSelection([]string{"Name"}); err != nil {
		return false, err
	}
	it := g.bkt().Objects(ctx, q)
	began := time.Now()
	_, err := it.Next()
	observeGCS("Objects", began, err)
	if err == nil {
		return true, nil
	}
	if err == iterator.Done {
		return false, nil
	}
	return false, err
}
