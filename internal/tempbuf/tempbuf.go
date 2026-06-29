// Package tempbuf backs billy.TempFile with an in-memory buffer that supports
// read-while-write on the same path. go-git/v6's streaming PackWriter creates a
// temp pack file, immediately opens the same path for reading, and reads it back
// concurrently while writing to build the index. Object stores cannot offer that
// on a single object before the final upload, so until then the buffer is the
// file. The logic is storage-neutral, so both the S3 and GCS billy backends share
// it.
package tempbuf

import (
	"fmt"
	"io"
	"sync"
)

// Buffer is a growable byte buffer that one writer and one reader can access
// concurrently. It is the backing store for a single TempFile entry in a
// backend's temp registry.
type Buffer struct {
	mu   sync.Mutex
	data []byte
}

// Write appends p to the buffer.
func (b *Buffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	b.data = append(b.data, p...)
	b.mu.Unlock()
	return len(p), nil
}

// ReadAt copies bytes starting at off. It returns (0, io.EOF) when off is at or
// past the current end so callers (most notably go-git's syncedReader) can
// distinguish "no data right now" from a hard error and retry.
func (b *Buffer) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, fmt.Errorf("tempbuf: negative offset")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if off >= int64(len(b.data)) {
		return 0, io.EOF
	}
	return copy(p, b.data[off:]), nil
}

// Size reports the number of bytes written so far.
func (b *Buffer) Size() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return int64(len(b.data))
}

// Snapshot returns a copy of the current bytes. Used when the final Rename
// uploads the buffer so the network call holds no lock on the buffer.
func (b *Buffer) Snapshot() []byte {
	b.mu.Lock()
	out := make([]byte, len(b.data))
	copy(out, b.data)
	b.mu.Unlock()
	return out
}
