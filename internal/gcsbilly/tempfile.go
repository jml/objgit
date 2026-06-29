// tempfile.go backs billy.TempFile with an in-memory buffer. go-git's
// streaming PackWriter creates a temp pack, immediately opens it for reading,
// and reads it back concurrently while writing. GCS can't serve that on a
// single object, so until the final Rename uploads the bytes the buffer is
// the file.

package gcsbilly

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"os"
	"time"

	"github.com/go-git/go-billy/v6"
	"github.com/tigrisdata/objgit/internal/tempbuf"
)

// TempFile creates a named temporary file in dir whose name begins with
// prefix. The bytes live in an in-memory buffer; a subsequent Open of the
// same path returns a reader backed by that buffer so go-git's PackWriter can
// read the pack as it is being written. The buffer is uploaded to GCS on
// Rename; Remove discards it.
func (g *FS) TempFile(dir, prefix string) (billy.File, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return nil, fmt.Errorf("gcsbilly: generating temp file name: %w", err)
	}
	name := g.Join(dir, prefix+hex.EncodeToString(b[:]))
	buf := &tempbuf.Buffer{}
	g.registerTemp(name, buf)
	return &tempWriteFile{buf: buf, name: name}, nil
}

// tempWriteFile is the billy.File returned by TempFile. Close marks the handle
// closed but does not upload; the final Rename uploads to GCS.
type tempWriteFile struct {
	buf    *tempbuf.Buffer
	name   string
	closed bool
}

func (f *tempWriteFile) Name() string { return f.name }

func (f *tempWriteFile) Write(p []byte) (int, error) {
	if f.closed {
		return 0, errFileClosed
	}
	return f.buf.Write(p)
}

func (f *tempWriteFile) WriteAt(p []byte, off int64) (int, error) {
	return 0, &os.PathError{Op: "write", Path: f.name, Err: errNotImpl}
}
func (f *tempWriteFile) Read(p []byte) (int, error)              { return 0, errReadOnly }
func (f *tempWriteFile) ReadAt(p []byte, off int64) (int, error) { return 0, errReadOnly }
func (f *tempWriteFile) Seek(offset int64, whence int) (int64, error) {
	return 0, &os.PathError{Op: "seek", Path: f.name, Err: errNotImpl}
}
func (f *tempWriteFile) Truncate(size int64) error  { return errTruncate }
func (f *tempWriteFile) Lock() error                { return errLock }
func (f *tempWriteFile) Unlock() error              { return errLock }
func (f *tempWriteFile) Stat() (fs.FileInfo, error) { return newFileInfo(f.name, f.buf.Size(), time.Now()), nil }

func (f *tempWriteFile) Close() error {
	if f.closed {
		return errFileClosed
	}
	f.closed = true
	return nil
}

// newTempReadFile wraps a shared tempbuf.Buffer for reading. Each handle
// carries its own cursor; Read returns (0, io.EOF) at the current end of the
// buffer so go-git's syncedReader can sleep and retry as new bytes arrive.
type tempReadFile struct {
	buf    *tempbuf.Buffer
	name   string
	pos    int64
	closed bool
}

func newTempReadFile(buf *tempbuf.Buffer, name string) *tempReadFile {
	return &tempReadFile{buf: buf, name: name}
}

func (f *tempReadFile) Name() string { return f.name }

func (f *tempReadFile) Read(p []byte) (int, error) {
	if f.closed {
		return 0, errFileClosed
	}
	n, err := f.buf.ReadAt(p, f.pos)
	f.pos += int64(n)
	return n, err
}

func (f *tempReadFile) ReadAt(p []byte, off int64) (int, error) {
	if f.closed {
		return 0, errFileClosed
	}
	return f.buf.ReadAt(p, off)
}

func (f *tempReadFile) Seek(offset int64, whence int) (int64, error) {
	if f.closed {
		return 0, errFileClosed
	}
	switch whence {
	case io.SeekStart:
		f.pos = offset
	case io.SeekCurrent:
		f.pos += offset
	case io.SeekEnd:
		f.pos = f.buf.Size() + offset
	default:
		return 0, fmt.Errorf("gcsbilly: invalid whence %d", whence)
	}
	return f.pos, nil
}

func (f *tempReadFile) Write(p []byte) (int, error)              { return 0, errWriteOnly }
func (f *tempReadFile) WriteAt(p []byte, off int64) (int, error) { return 0, errWriteOnly }
func (f *tempReadFile) Truncate(size int64) error                { return errTruncate }
func (f *tempReadFile) Lock() error                              { return errLock }
func (f *tempReadFile) Unlock() error                            { return errLock }
func (f *tempReadFile) Stat() (fs.FileInfo, error) {
	return newFileInfo(f.name, f.buf.Size(), time.Now()), nil
}

func (f *tempReadFile) Close() error {
	if f.closed {
		return errFileClosed
	}
	f.closed = true
	return nil
}

// gcsDirFile is a read-only directory handle returned by Open/OpenFile on a
// GCS key that is a directory prefix rather than an object.
type gcsDirFile struct {
	key  string
	name string
}

func newGCSDirFile(key, name string) *gcsDirFile {
	return &gcsDirFile{key: key, name: name}
}

func (f *gcsDirFile) Name() string                              { return f.name }
func (f *gcsDirFile) Write(p []byte) (int, error)              { return 0, errReadOnly }
func (f *gcsDirFile) WriteAt(p []byte, off int64) (int, error) { return 0, errReadOnly }
func (f *gcsDirFile) Read(p []byte) (int, error)               { return 0, io.EOF }
func (f *gcsDirFile) ReadAt(p []byte, off int64) (int, error)  { return 0, io.EOF }
func (f *gcsDirFile) Seek(offset int64, whence int) (int64, error) {
	return 0, &os.PathError{Op: "seek", Path: f.name, Err: errNotImpl}
}
func (f *gcsDirFile) Truncate(size int64) error { return errTruncate }
func (f *gcsDirFile) Lock() error               { return errLock }
func (f *gcsDirFile) Unlock() error             { return errLock }
func (f *gcsDirFile) Stat() (fs.FileInfo, error) {
	return newDirInfo(f.name), nil
}
func (f *gcsDirFile) Close() error { return nil }

// Compile-time assertions.
var (
	_ billy.File = (*tempWriteFile)(nil)
	_ billy.File = (*tempReadFile)(nil)
	_ billy.File = (*gcsDirFile)(nil)
)
