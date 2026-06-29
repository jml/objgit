package gcsbilly

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"sync"
	"syscall"
	"time"

	"cloud.google.com/go/storage"
	"github.com/tigrisdata/objgit/internal/listingcache"
)

// readChunkSize is the amount ReadAt fetches per range request on a window miss.
// The fetched chunk is cached so the many small, sequential ReadAt calls go-git
// issues coalesce into a handful of range reads instead of one request per call.
const readChunkSize = 1 << 20 // 1 MiB

// gcsReadFile implements billy.File for a GCS object opened read-only. It fetches
// lazily: no object bytes are buffered at Open. Sequential Read streams a reader
// read on demand; ReadAt issues range reads backed by a small read-ahead window.
//
// All mutable state is guarded by mu. The io.ReaderAt contract (ReadAt is
// independent of the read cursor and safe for concurrent use) is honoured:
// ReadAt never touches pos/body, and a ReadAt drops any open sequential body so a
// later Read reopens it at pos.
type gcsReadFile struct {
	obj  *storage.ObjectHandle
	key  string
	name string

	mu     sync.Mutex
	closed bool
	size   int64 // full object size; -1 until known

	// Sequential streaming path (Read/Seek).
	pos     int64
	body    io.ReadCloser
	bodyPos int64

	// Random-access read-ahead window (ReadAt).
	win      []byte
	winStart int64
}

// newGcsReadFile creates a read handle. When size >= 0 the caller already
// resolved the object's existence and size (e.g. from the listing cache), so no
// I/O happens here — the body is fetched lazily on the first Read. When size is
// negative a reader is opened now: it both confirms existence (callers rely on a
// storage.ErrObjectNotExist to fall back to a directory probe) and supplies the
// size; the body is kept for streaming, not read into memory.
func newGcsReadFile(obj *storage.ObjectHandle, key, name string, size int64) (*gcsReadFile, error) {
	f := &gcsReadFile{obj: obj, key: key, name: name, size: -1}
	if size >= 0 {
		f.size = size
		return f, nil
	}
	start := time.Now()
	r, err := obj.NewReader(context.TODO())
	observeGCS("NewReader", start, err)
	if err != nil {
		return nil, err
	}
	f.size = r.Attrs.Size
	f.body = r
	f.bodyPos = 0
	return f, nil
}

func (f *gcsReadFile) Name() string { return f.name }

func (f *gcsReadFile) Write(p []byte) (int, error)              { return 0, ErrCantWriteToReadOnly }
func (f *gcsReadFile) WriteAt(p []byte, off int64) (int, error) { return 0, ErrCantWriteToReadOnly }

func (f *gcsReadFile) Read(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, os.ErrClosed
	}
	if f.size >= 0 && f.pos >= f.size {
		return 0, io.EOF
	}
	if f.body == nil {
		if err := f.openBodyLocked(f.pos); err != nil {
			return 0, err
		}
	}
	n, err := f.body.Read(p)
	f.pos += int64(n)
	f.bodyPos += int64(n)
	return n, err
}

// openBodyLocked starts a range reader whose body begins at offset at. Callers
// hold f.mu.
func (f *gcsReadFile) openBodyLocked(at int64) error {
	start := time.Now()
	r, err := f.obj.NewRangeReader(context.TODO(), at, -1)
	observeGCS("NewRangeReader", start, err)
	if err != nil {
		return fmt.Errorf("gcsbilly: open reader %q: %w", f.key, err)
	}
	if f.size < 0 {
		f.size = r.Attrs.Size
	}
	f.body = r
	f.bodyPos = at
	return nil
}

func (f *gcsReadFile) ReadAt(p []byte, off int64) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, os.ErrClosed
	}
	if off < 0 {
		return 0, fmt.Errorf("gcsbilly: ReadAt negative offset %d", off)
	}

	// Random access abandons any sequential stream; Read reopens it lazily.
	if f.body != nil {
		f.body.Close()
		f.body = nil
	}

	if f.size < 0 {
		if err := f.headLocked(); err != nil {
			return 0, err
		}
	}
	if off >= f.size {
		return 0, io.EOF
	}

	// Serve fully-covered requests straight from the window.
	end := off + int64(len(p))
	if f.win != nil && off >= f.winStart && end <= f.winStart+int64(len(f.win)) {
		copy(p, f.win[off-f.winStart:end-f.winStart])
		return len(p), nil
	}

	// Window miss: fetch a chunk (at least len(p)) starting at off, bounded by EOF.
	chunk := max(int64(len(p)), readChunkSize)
	if off+chunk > f.size {
		chunk = f.size - off
	}
	start := time.Now()
	r, err := f.obj.NewRangeReader(context.TODO(), off, chunk)
	observeGCS("NewRangeReader", start, err)
	if err != nil {
		return 0, fmt.Errorf("gcsbilly: range read %q: %w", f.key, err)
	}
	buf, rerr := io.ReadAll(r)
	r.Close()
	if rerr != nil {
		return 0, fmt.Errorf("gcsbilly: read range body %q: %w", f.key, rerr)
	}

	f.win = buf
	f.winStart = off
	n := copy(p, buf)
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *gcsReadFile) Seek(offset int64, whence int) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, os.ErrClosed
	}

	var np int64
	switch whence {
	case io.SeekStart:
		np = offset
	case io.SeekCurrent:
		np = f.pos + offset
	case io.SeekEnd:
		if f.size < 0 {
			if err := f.headLocked(); err != nil {
				return 0, err
			}
		}
		np = f.size + offset
	default:
		return 0, fmt.Errorf("gcsbilly: Seek invalid whence %d", whence)
	}
	if np < 0 {
		return 0, fmt.Errorf("gcsbilly: Seek negative position %d", np)
	}

	if f.body != nil && np != f.pos {
		f.body.Close()
		f.body = nil
	}
	f.pos = np
	return np, nil
}

// headLocked fetches the object size via Attrs. Callers hold f.mu.
func (f *gcsReadFile) headLocked() error {
	start := time.Now()
	attrs, err := f.obj.Attrs(context.TODO())
	observeGCS("Attrs", start, err)
	if err != nil {
		return &os.PathError{Op: "stat", Path: f.key, Err: err}
	}
	f.size = attrs.Size
	return nil
}

func (f *gcsReadFile) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return ErrFileClosed
	}
	if f.body != nil {
		f.body.Close()
		f.body = nil
	}
	f.win = nil
	f.closed = true
	return nil
}

func (f *gcsReadFile) Lock() error               { return ErrLockNotSupported }
func (f *gcsReadFile) Unlock() error             { return ErrLockNotSupported }
func (f *gcsReadFile) Truncate(size int64) error { return ErrTruncateNotSupported }

func (f *gcsReadFile) Stat() (fs.FileInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.size < 0 {
		if err := f.headLocked(); err != nil {
			return nil, err
		}
	}
	return newFileInfo(f.name, f.size, time.Now()), nil
}

// gcsWriteFile buffers writes and uploads the object on Close. go-git's pack
// write path goes through TempFile (an in-memory buffer promoted by Rename), so
// this handle only ever carries small files (refs, HEAD, config, loose objects).
type gcsWriteFile struct {
	obj       *storage.ObjectHandle
	key       string
	name      string
	closed    bool
	buf       *bytes.Buffer
	cache     *listingcache.Cache
	separator string
}

func newGcsWriteFile(obj *storage.ObjectHandle, key, name, separator string, cache *listingcache.Cache) *gcsWriteFile {
	return &gcsWriteFile{
		obj:       obj,
		key:       key,
		name:      name,
		buf:       bytes.NewBuffer(nil),
		cache:     cache,
		separator: separator,
	}
}

func (f *gcsWriteFile) Name() string { return f.name }

func (f *gcsWriteFile) Write(p []byte) (int, error) {
	if f.closed {
		return 0, ErrFileClosed
	}
	return f.buf.Write(p)
}

func (f *gcsWriteFile) WriteAt(p []byte, off int64) (int, error) {
	return 0, &os.PathError{Op: "write", Path: f.key, Err: ErrNotImplemented}
}

func (f *gcsWriteFile) Read(p []byte) (int, error)              { return 0, ErrCantReadFromWriteOnly }
func (f *gcsWriteFile) ReadAt(p []byte, off int64) (int, error) { return 0, ErrCantReadFromWriteOnly }

func (f *gcsWriteFile) Seek(offset int64, whence int) (int64, error) {
	return 0, &os.PathError{Op: "seek", Path: f.key, Err: ErrNotImplemented}
}

func (f *gcsWriteFile) Close() error {
	if f.closed {
		return ErrFileClosed
	}
	f.closed = true

	ctx := context.TODO()
	w := f.obj.NewWriter(ctx)
	_, werr := w.Write(f.buf.Bytes())
	if werr != nil {
		w.Close()
		observeGCS("Write", time.Now(), werr)
		return fmt.Errorf("gcsbilly: write %q: %w", f.key, werr)
	}
	start := time.Now()
	cerr := w.Close()
	observeGCS("Write", start, cerr)
	if cerr != nil {
		return fmt.Errorf("gcsbilly: upload %q: %w", f.key, cerr)
	}

	// The new object changes its parent folder's listing; drop the cached listing
	// so the next read re-lists and sees it.
	if f.cache != nil {
		prefix, _ := splitKey(f.key)
		f.cache.Invalidate(prefix)
	}
	return nil
}

func (f *gcsWriteFile) Stat() (fs.FileInfo, error) {
	return newFileInfo(f.name, int64(f.buf.Len()), time.Now()), nil
}

func (f *gcsWriteFile) Lock() error               { return ErrLockNotSupported }
func (f *gcsWriteFile) Unlock() error             { return ErrLockNotSupported }
func (f *gcsWriteFile) Truncate(size int64) error { return ErrTruncateNotSupported }

// gcsDirFile is a billy.File handle for a directory. GCS has no real directories,
// but go-git (and WASI guests) open a path and then ask IsDir(); we return a
// pseudo-file that reports as a directory and rejects byte I/O with EISDIR.
type gcsDirFile struct {
	name   string
	closed bool
}

func newGcsDirFile(name string) *gcsDirFile { return &gcsDirFile{name: name} }

func (f *gcsDirFile) Name() string { return f.name }

func (f *gcsDirFile) eisdir(op string) error {
	return &os.PathError{Op: op, Path: f.name, Err: syscall.EISDIR}
}

func (f *gcsDirFile) Read(p []byte) (int, error)                   { return 0, f.eisdir("read") }
func (f *gcsDirFile) ReadAt(p []byte, off int64) (int, error)      { return 0, f.eisdir("read") }
func (f *gcsDirFile) Write(p []byte) (int, error)                  { return 0, f.eisdir("write") }
func (f *gcsDirFile) WriteAt(p []byte, off int64) (int, error)     { return 0, f.eisdir("write") }
func (f *gcsDirFile) Seek(offset int64, whence int) (int64, error) { return 0, f.eisdir("seek") }
func (f *gcsDirFile) Truncate(size int64) error                    { return f.eisdir("truncate") }

func (f *gcsDirFile) Stat() (fs.FileInfo, error) {
	return newDirInfo(f.name), nil
}

func (f *gcsDirFile) Close() error {
	if f.closed {
		return ErrFileClosed
	}
	f.closed = true
	return nil
}

func (f *gcsDirFile) Lock() error   { return ErrLockNotSupported }
func (f *gcsDirFile) Unlock() error { return ErrLockNotSupported }
