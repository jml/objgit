// tempfile.go implements billy.TempFile on top of the storage-neutral
// read-while-write buffer in internal/tempbuf. go-git's streaming PackWriter
// creates a temp pack file, opens the same path for reading, and reads it back
// while writing to build the index; GCS cannot serve reads on an object that
// hasn't been uploaded, so until the final Rename the buffer is the file.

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

// TempFile creates a uniquely named file under dir and returns a write handle.
// The bytes live in an in-memory buffer registered against the filesystem; a
// subsequent Open of the same path returns a reader over that same buffer. The
// buffer is uploaded to GCS only when the caller renames the path to its final
// location; Remove discards it.
func (f *FS) TempFile(dir, prefix string) (billy.File, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return nil, fmt.Errorf("gcsbilly: generating temp file name: %w", err)
	}
	name := f.Join(dir, prefix+hex.EncodeToString(b[:]))
	buf := &tempbuf.Buffer{}
	f.registerTemp(name, buf)
	return &tempWriteFile{buf: buf, name: name}, nil
}

// lookupTemp returns the buffer for a path if it is currently registered, keyed
// by the canonical key so the lookup matches the key used when inserting.
func (f *FS) lookupTemp(name string) (*tempbuf.Buffer, bool) {
	f.tempMu.Lock()
	defer f.tempMu.Unlock()
	buf, ok := f.temps[f.key(name)]
	return buf, ok
}

// registerTemp installs buf at the canonical key for name.
func (f *FS) registerTemp(name string, buf *tempbuf.Buffer) {
	f.tempMu.Lock()
	if f.temps == nil {
		f.temps = make(map[string]*tempbuf.Buffer)
	}
	f.temps[f.key(name)] = buf
	f.tempMu.Unlock()
}

// detachTemp removes a path from the registry and returns its buffer, if any.
func (f *FS) detachTemp(name string) (*tempbuf.Buffer, bool) {
	f.tempMu.Lock()
	defer f.tempMu.Unlock()
	k := f.key(name)
	buf, ok := f.temps[k]
	if ok {
		delete(f.temps, k)
	}
	return buf, ok
}

// tempWriteFile is the billy.File returned by TempFile. Close marks the handle
// closed but does not upload; the final Rename uploads to GCS and Remove
// discards.
type tempWriteFile struct {
	buf    *tempbuf.Buffer
	name   string
	closed bool
}

func (f *tempWriteFile) Name() string { return f.name }

func (f *tempWriteFile) Write(p []byte) (int, error) {
	if f.closed {
		return 0, ErrFileClosed
	}
	return f.buf.Write(p)
}

func (f *tempWriteFile) WriteAt(p []byte, off int64) (int, error) {
	return 0, &os.PathError{Op: "write", Path: f.name, Err: ErrNotImplemented}
}

func (f *tempWriteFile) Read(p []byte) (int, error)              { return 0, ErrCantReadFromWriteOnly }
func (f *tempWriteFile) ReadAt(p []byte, off int64) (int, error) { return 0, ErrCantReadFromWriteOnly }

func (f *tempWriteFile) Seek(offset int64, whence int) (int64, error) {
	return 0, &os.PathError{Op: "seek", Path: f.name, Err: ErrNotImplemented}
}

func (f *tempWriteFile) Truncate(size int64) error { return ErrTruncateNotSupported }
func (f *tempWriteFile) Lock() error               { return ErrLockNotSupported }
func (f *tempWriteFile) Unlock() error             { return ErrLockNotSupported }

func (f *tempWriteFile) Close() error {
	if f.closed {
		return ErrFileClosed
	}
	f.closed = true
	return nil
}

func (f *tempWriteFile) Stat() (fs.FileInfo, error) {
	return newFileInfo(f.name, f.buf.Size(), time.Now()), nil
}

// tempReadFile is what Open returns for a path still in the temp registry. It
// carries its own cursor; Read returns (0, io.EOF) at the current end of the
// buffer so go-git's syncedReader can sleep and retry.
type tempReadFile struct {
	buf    *tempbuf.Buffer
	name   string
	pos    int64
	closed bool
}

func (f *tempReadFile) Name() string { return f.name }

func (f *tempReadFile) Read(p []byte) (int, error) {
	if f.closed {
		return 0, ErrFileClosed
	}
	n, err := f.buf.ReadAt(p, f.pos)
	f.pos += int64(n)
	return n, err
}

func (f *tempReadFile) ReadAt(p []byte, off int64) (int, error) {
	if f.closed {
		return 0, ErrFileClosed
	}
	return f.buf.ReadAt(p, off)
}

func (f *tempReadFile) Seek(offset int64, whence int) (int64, error) {
	if f.closed {
		return 0, ErrFileClosed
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

func (f *tempReadFile) Write(p []byte) (int, error)              { return 0, ErrCantWriteToReadOnly }
func (f *tempReadFile) WriteAt(p []byte, off int64) (int, error) { return 0, ErrCantWriteToReadOnly }
func (f *tempReadFile) Truncate(size int64) error                { return ErrTruncateNotSupported }
func (f *tempReadFile) Lock() error                              { return ErrLockNotSupported }
func (f *tempReadFile) Unlock() error                            { return ErrLockNotSupported }

func (f *tempReadFile) Close() error {
	if f.closed {
		return ErrFileClosed
	}
	f.closed = true
	return nil
}

func (f *tempReadFile) Stat() (fs.FileInfo, error) {
	return newFileInfo(f.name, f.buf.Size(), time.Now()), nil
}

// Compile-time assertions: the temp handles satisfy billy.File.
var (
	_ billy.File = (*tempWriteFile)(nil)
	_ billy.File = (*tempReadFile)(nil)
)
