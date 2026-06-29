// file.go implements billy.File for GCS read and write handles.

package gcsbilly

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/storage"
	"github.com/tigrisdata/objgit/internal/listingcache"
)

// readChunkSize is the amount ReadAt fetches per range read on a window miss.
// Coalesces the many small sequential ReadAt calls go-git issues into a
// handful of GCS requests.
const readChunkSize = 1 << 20 // 1 MiB

// gcsReadFile implements billy.File for a GCS object in read mode. Streaming
// is lazy: no bytes are fetched at Open. Sequential Read streams a NewReader
// body on demand; ReadAt issues range readers backed by a small window.
type gcsReadFile struct {
	client *storage.Client
	bucket string
	key    string
	name   string

	mu     sync.Mutex
	closed bool
	size   int64 // -1 until known

	// Sequential streaming path (Read/Seek).
	pos     int64
	body    io.ReadCloser
	bodyPos int64

	// Random-access window (ReadAt).
	win      []byte
	winStart int64
}

func newGCSReadFile(ctx context.Context, client *storage.Client, bucket, key, name string, attrs *storage.ObjectAttrs) (*gcsReadFile, error) {
	f := &gcsReadFile{
		client: client,
		bucket: bucket,
		key:    key,
		name:   name,
		size:   -1,
	}
	if attrs != nil {
		f.size = attrs.Size
		return f, nil
	}
	// No attrs supplied: open the reader now to verify existence and get size.
	began := time.Now()
	r, err := client.Bucket(bucket).Object(key).NewReader(ctx)
	observeGCS("NewReader", began, err)
	if err != nil {
		return nil, err
	}
	f.size = r.Attrs.Size
	f.body = r
	f.bodyPos = 0
	return f, nil
}

func (f *gcsReadFile) Name() string { return f.name }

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

func (f *gcsReadFile) openBodyLocked(at int64) error {
	obj := f.client.Bucket(f.bucket).Object(f.key)
	var r *storage.Reader
	var err error
	began := time.Now()
	if at > 0 {
		r, err = obj.NewRangeReader(context.TODO(), at, -1)
	} else {
		r, err = obj.NewReader(context.TODO())
	}
	observeGCS("NewReader", began, err)
	if err != nil {
		return fmt.Errorf("gcsbilly: open %q: %w", f.key, err)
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
	// Drop any sequential body; Read reopens lazily.
	if f.body != nil {
		f.body.Close()
		f.body = nil
	}
	if f.size >= 0 && off >= f.size {
		return 0, io.EOF
	}
	// Serve from window if fully covered.
	end := off + int64(len(p))
	if f.win != nil && off >= f.winStart && end <= f.winStart+int64(len(f.win)) {
		copy(p, f.win[off-f.winStart:end-f.winStart])
		return len(p), nil
	}
	// Window miss: fetch a chunk (at least len(p)).
	chunkLen := max(int64(len(p)), readChunkSize)
	var length int64 = -1 // -1 = read to end
	if f.size >= 0 {
		length = chunkLen
		if off+length > f.size {
			length = f.size - off
		}
	}
	began := time.Now()
	r, err := f.client.Bucket(f.bucket).Object(f.key).NewRangeReader(context.TODO(), off, length)
	observeGCS("NewRangeReader", began, err)
	if err != nil {
		if isNotExist(err) {
			return 0, io.EOF
		}
		return 0, fmt.Errorf("gcsbilly: range read %q: %w", f.key, err)
	}
	if f.size < 0 {
		f.size = r.Attrs.Size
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

func (f *gcsReadFile) headLocked() error {
	began := time.Now()
	attrs, err := f.client.Bucket(f.bucket).Object(f.key).Attrs(context.TODO())
	observeGCS("Attrs", began, err)
	if err != nil {
		return &os.PathError{Op: "stat", Path: f.key, Err: err}
	}
	f.size = attrs.Size
	return nil
}

func (f *gcsReadFile) Stat() (fs.FileInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil, os.ErrClosed
	}
	if f.size < 0 {
		if err := f.headLocked(); err != nil {
			return nil, err
		}
	}
	return newFileInfo(f.name, f.size, time.Time{}), nil
}

func (f *gcsReadFile) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return errFileClosed
	}
	if f.body != nil {
		f.body.Close()
		f.body = nil
	}
	f.win = nil
	f.closed = true
	return nil
}

func (f *gcsReadFile) Write(p []byte) (int, error)              { return 0, errReadOnly }
func (f *gcsReadFile) WriteAt(p []byte, off int64) (int, error) { return 0, errReadOnly }
func (f *gcsReadFile) Truncate(size int64) error                { return errTruncate }
func (f *gcsReadFile) Lock() error                              { return errLock }
func (f *gcsReadFile) Unlock() error                            { return errLock }

// gcsWriteFile is a billy.File opened for writing. Bytes stream directly to
// GCS via a storage.Writer; Close finalises the upload and invalidates the
// listing cache.
type gcsWriteFile struct {
	client *storage.Client
	bucket string
	key    string
	name   string
	cache  *listingcache.Cache

	mu     sync.Mutex
	closed bool
	w      *storage.Writer
	ctx    context.Context
}

func newGCSWriteFile(ctx context.Context, client *storage.Client, bucket, key, name string, cache *listingcache.Cache) *gcsWriteFile {
	return &gcsWriteFile{
		client: client,
		bucket: bucket,
		key:    key,
		name:   name,
		cache:  cache,
		w:      client.Bucket(bucket).Object(key).NewWriter(ctx),
		ctx:    ctx,
	}
}

func (f *gcsWriteFile) Name() string { return f.name }

func (f *gcsWriteFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, errFileClosed
	}
	return f.w.Write(p)
}

func (f *gcsWriteFile) WriteAt(p []byte, off int64) (int, error) {
	return 0, &os.PathError{Op: "write", Path: f.name, Err: errNotImpl}
}

func (f *gcsWriteFile) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return errFileClosed
	}
	f.closed = true
	began := time.Now()
	err := f.w.Close()
	observeGCS("Write", began, err)
	if err != nil {
		return fmt.Errorf("gcsbilly: write %q: %w", f.key, err)
	}
	if f.cache != nil {
		prefix, _ := splitKey(f.key)
		f.cache.Invalidate(prefix)
	}
	return nil
}

func (f *gcsWriteFile) Read(p []byte) (int, error)              { return 0, errWriteOnly }
func (f *gcsWriteFile) ReadAt(p []byte, off int64) (int, error) { return 0, errWriteOnly }
func (f *gcsWriteFile) Seek(offset int64, whence int) (int64, error) {
	return 0, &os.PathError{Op: "seek", Path: f.name, Err: errNotImpl}
}
func (f *gcsWriteFile) Truncate(size int64) error { return errTruncate }
func (f *gcsWriteFile) Lock() error               { return errLock }
func (f *gcsWriteFile) Unlock() error             { return errLock }
func (f *gcsWriteFile) Stat() (fs.FileInfo, error) {
	return newFileInfo(f.name, -1, time.Time{}), nil
}

// splitKey splits a canonical key into its parent prefix and base name.
func splitKey(key string) (prefix, base string) {
	if i := strings.LastIndex(key, "/"); i >= 0 {
		return key[:i+1], key[i+1:]
	}
	return "", key
}
