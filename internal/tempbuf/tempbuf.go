// Package tempbuf provides a growable byte buffer that one writer and one
// reader can access concurrently. It backs the TempFile entry in a filesystem's
// temp registry: the write handle appends to it while the read handle's ReadAt
// returns (0, io.EOF) when the offset is past the current end, so go-git's
// syncedReader knows to retry.
package tempbuf

import (
	"fmt"
	"io"
	"sync"
)

// Buffer is a growable byte buffer safe for one concurrent writer and one
// concurrent reader. The writer appends via Write; the reader uses ReadAt
// with (0, io.EOF) signalling "no data at this offset yet, retry later".
type Buffer struct {
	mu   sync.Mutex
	data []byte
}

// Write appends p to the buffer. It always succeeds.
func (b *Buffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	b.data = append(b.data, p...)
	b.mu.Unlock()
	return len(p), nil
}

// ReadAt copies bytes starting at off. It returns (0, io.EOF) when off is at
// or past the current end so callers (most notably go-git's syncedReader) can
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

// Size returns the number of bytes currently in the buffer.
func (b *Buffer) Size() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return int64(len(b.data))
}

// Snapshot returns a copy of the current bytes. Used by Rename to upload the
// final pack without holding the mutex during the network call.
func (b *Buffer) Snapshot() []byte {
	b.mu.Lock()
	out := make([]byte, len(b.data))
	copy(out, b.data)
	b.mu.Unlock()
	return out
}
