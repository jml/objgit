// basic.go implements the interface billy.Basic

package gcsbilly

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	"github.com/go-git/go-billy/v6"
	"github.com/tigrisdata/objgit/internal/listingcache"
	"github.com/tigrisdata/objgit/internal/packcache"
	"google.golang.org/api/iterator"
)

const (
	O_RDONLY int = os.O_RDONLY // open the file read-only.
	O_WRONLY int = os.O_WRONLY // open the file write-only.

	// SupportedOFlags are the open flags gcsbilly accepts; go-git only ever opens
	// for read or (via Create) write.
	SupportedOFlags = O_RDONLY | O_WRONLY
)

// Create creates (or truncates) the named file and returns a write handle. The
// bytes are uploaded when the handle is closed.
func (f *FS) Create(filename string) (billy.File, error) {
	return f.OpenFile(filename, O_WRONLY, 0666)
}

// Open opens the named file for reading.
func (f *FS) Open(filename string) (billy.File, error) {
	return f.OpenFile(filename, O_RDONLY, 0666)
}

// OpenFile opens the named file with the given flag. Only O_RDONLY and O_WRONLY
// are supported (the flags go-git uses on a bare repo).
func (f *FS) OpenFile(filename string, flag int, perm os.FileMode) (billy.File, error) {
	if flag&SupportedOFlags != flag {
		return nil, errors.New("gcsbilly: unsupported open flag")
	}

	key := f.key(filename)

	switch flag & SupportedOFlags {
	case O_RDONLY:
		// The bucket root is always a directory.
		if key == "" || key == "." {
			return newGcsDirFile(key), nil
		}

		// A TempFile not yet renamed lives only in memory; serve reads from that
		// buffer so go-git's PackWriter can read the pack back while writing it.
		if buf, ok := f.lookupTemp(filename); ok {
			return &tempReadFile{buf: buf, name: filename}, nil
		}

		// Immutable pack-directory files are re-read with random access thousands
		// of times while serving a clone. Download each once to a local temp file
		// and serve from disk instead of one GCS round-trip per access.
		if f.packCache != nil && packcache.IsCacheable(key) {
			return f.packCache.Open(context.TODO(), f.packFetch, key, filename)
		}

		// If the parent folder's listing is cached, resolve without a round-trip:
		// absent → not-exist, a sub-prefix → directory, a present file → a read
		// handle seeded with the listing's size (no extra Attrs call).
		if info, found, known := f.resolve(context.TODO(), key); known {
			switch {
			case !found:
				return nil, &os.PathError{Op: "open", Path: filename, Err: fs.ErrNotExist}
			case info.IsDir:
				return newGcsDirFile(key), nil
			default:
				return newGcsReadFile(f.obj(key), key, filename, info.Size)
			}
		}

		// Uncached: open a reader now (its error is the existence check).
		rf, err := newGcsReadFile(f.obj(key), key, filename, -1)
		if err == nil {
			return rf, nil
		}
		if !errors.Is(err, storage.ErrObjectNotExist) {
			return nil, err
		}
		// The object doesn't exist; the path may still be a directory prefix.
		if isDir, perr := f.isDirPrefix(context.TODO(), key); perr != nil {
			return nil, perr
		} else if isDir {
			return newGcsDirFile(key), nil
		}
		return nil, &os.PathError{Op: "open", Path: filename, Err: fs.ErrNotExist}

	case O_WRONLY:
		return newGcsWriteFile(f.obj(key), key, filename, f.separator, f.cache), nil

	default:
		return nil, errors.New("gcsbilly: unsupported open flag")
	}
}

// resolve consults the listing cache for key's parent folder. known is false when
// the cache is disabled or the lookup failed — the caller then falls back to a
// live GCS round-trip, so cache problems never fail an operation. When known,
// found reports whether base exists under the parent and info describes it.
func (f *FS) resolve(ctx context.Context, key string) (info listingcache.Child, found, known bool) {
	if f.cache == nil {
		return listingcache.Child{}, false, false
	}
	prefix, base := splitKey(key)
	entries, err := f.cache.List(ctx, prefix)
	if err != nil {
		return listingcache.Child{}, false, false
	}
	for _, e := range entries {
		if e.Name == base {
			return e, true, true
		}
	}
	return listingcache.Child{}, false, true
}

// isDirPrefix reports whether any object exists under key+"/", i.e. whether key
// names a directory in the flat keyspace.
func (f *FS) isDirPrefix(ctx context.Context, key string) (bool, error) {
	it := f.bkt().Objects(ctx, &storage.Query{Prefix: key + f.separator})
	start := time.Now()
	_, err := it.Next()
	if errors.Is(err, iterator.Done) {
		observeGCS("List", start, nil)
		return false, nil
	}
	if err != nil {
		observeGCS("List", start, err)
		return false, err
	}
	observeGCS("List", start, nil)
	return true, nil
}

// Stat returns a FileInfo describing the named file.
func (f *FS) Stat(filename string) (os.FileInfo, error) {
	key := strings.TrimPrefix(f.cleanPath(filename), "/")
	if key == "" || key == "." {
		return newDirInfo("/"), nil
	}

	// A still-open TempFile lives only in memory; report its current size.
	if buf, ok := f.lookupTemp(filename); ok {
		return newFileInfo(path.Base(filename), buf.Size(), time.Now()), nil
	}

	ctx := context.TODO()

	// If the parent folder's listing is cached, answer without a round-trip.
	if info, found, known := f.resolve(ctx, key); known {
		if !found {
			return nil, &os.PathError{Op: "stat", Path: filename, Err: fs.ErrNotExist}
		}
		if info.IsDir {
			return newDirInfo(path.Base(key)), nil
		}
		return newFileInfo(path.Base(key), info.Size, time.Unix(0, info.Mtime)), nil
	}

	start := time.Now()
	attrs, err := f.obj(key).Attrs(ctx)
	observeGCS("Attrs", start, err)
	if err == nil {
		return newFileInfo(path.Base(key), attrs.Size, attrs.Updated), nil
	}
	if !errors.Is(err, storage.ErrObjectNotExist) {
		return nil, err
	}

	// Not an object; probe for a directory prefix.
	isDir, perr := f.isDirPrefix(ctx, key)
	if perr != nil {
		return nil, perr
	}
	if isDir {
		return newDirInfo(path.Base(key)), nil
	}
	return nil, &os.PathError{Op: "stat", Path: filename, Err: fs.ErrNotExist}
}

// Rename moves oldpath to newpath. An in-memory TempFile is uploaded to newpath
// (the PackWriter "tmp_pack_… → pack-<sha>.pack" promotion); otherwise the object
// is moved server-side.
func (f *FS) Rename(oldpath, newpath string) error {
	ctx := context.TODO()
	dst := f.key(newpath)

	if buf, ok := f.detachTemp(oldpath); ok {
		data := buf.Snapshot()
		w := f.obj(dst).NewWriter(ctx)
		if _, werr := w.Write(data); werr != nil {
			w.Close()
			observeGCS("Write", time.Now(), werr)
			return fmt.Errorf("gcsbilly: upload temp %q to %q: %w", oldpath, newpath, werr)
		}
		start := time.Now()
		cerr := w.Close()
		observeGCS("Write", start, cerr)
		if cerr != nil {
			return fmt.Errorf("gcsbilly: upload temp %q to %q: %w", oldpath, newpath, cerr)
		}
		f.invalidatePrefix(dst)
		return nil
	}

	src := f.key(oldpath)
	if err := f.move(ctx, src, dst); err != nil {
		return fmt.Errorf("gcsbilly: rename %q to %q: %w", oldpath, newpath, err)
	}
	f.invalidatePrefix(src)
	f.invalidatePrefix(dst)
	return nil
}

// move renames src to dst server-side, preferring the atomic Move and falling
// back to copy+delete for backends that don't support it (older buckets, and
// fake-gcs-server, which panics on Move — see tryMove). A genuinely missing
// source (ErrObjectNotExist) is surfaced rather than retried.
func (f *FS) move(ctx context.Context, src, dst string) error {
	err := f.tryMove(ctx, src, dst)
	if err == nil {
		return nil
	}
	if errors.Is(err, storage.ErrObjectNotExist) {
		return err
	}

	// Fallback: copy then delete.
	start := time.Now()
	_, cerr := f.obj(dst).CopierFrom(f.obj(src)).Run(ctx)
	observeGCS("Copy", start, cerr)
	if cerr != nil {
		return cerr
	}
	start = time.Now()
	derr := f.obj(src).Delete(ctx)
	observeGCS("Delete", start, derr)
	return derr
}

// tryMove attempts the atomic ObjectHandle.Move, recovering from a panic (the
// fake-gcs-server emulator panics rather than returning an error) so move can
// fall back to copy+delete.
func (f *FS) tryMove(ctx context.Context, src, dst string) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("gcsbilly: Move panicked: %v", r)
		}
	}()
	start := time.Now()
	_, err = f.obj(src).Move(ctx, storage.MoveObjectDestination{Object: dst})
	observeGCS("Move", start, err)
	return err
}

// Remove removes the named file. In-memory TempFile entries are dropped without a
// GCS call; a missing object is treated as already-removed (idempotent, matching
// S3's delete semantics).
func (f *FS) Remove(filename string) error {
	if _, ok := f.detachTemp(filename); ok {
		return nil
	}

	ctx := context.TODO()
	key := f.key(filename)
	start := time.Now()
	err := f.obj(key).Delete(ctx)
	observeGCS("Delete", start, err)
	if err != nil && !errors.Is(err, storage.ErrObjectNotExist) {
		return fmt.Errorf("gcsbilly: remove %q: %w", filename, err)
	}
	f.invalidatePrefix(key)
	return nil
}

// invalidatePrefix drops the cached listing of key's parent folder, if a cache
// is attached.
func (f *FS) invalidatePrefix(key string) {
	if f.cache != nil {
		prefix, _ := splitKey(key)
		f.cache.Invalidate(prefix)
	}
}
