// Package packcache materialises immutable pack-directory objects (.pack, .idx,
// .rev) to local temp files and serves their reads from disk. go-git's
// upload-pack re-reads pack objects thousands of times during delta compression;
// without this each access is a fresh network round-trip and a clone never
// finishes.
//
// Downloads stream: Open launches a background pump that writes the remote body
// to a temp file while advancing a watermark, and returns a reader immediately.
// Reads of already-downloaded ranges return at once; reads ahead of the
// watermark block until that range arrives. This overlaps the download with the
// clone instead of blocking it until the whole pack lands.
//
// Entries are keyed by object key. Each downloads its object once and is reused
// across opens; a total-bytes budget evicts the least-recently-opened entries.
// Eviction unlinks the temp file, which on Linux leaves the in-flight writer
// and already-open readers working on the unlinked inode, so eviction never
// corrupts an in-flight read.
package packcache

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/go-git/go-billy/v6"
)

// RingCap bounds the in-RAM trailing window held for an in-flight download.
// Every byte below the watermark is already written to the temp file, so the
// window is only a hot cache for the most-recently-downloaded bytes; reads that
// fall below it are served from the disk fd. Peak RAM is roughly
// (concurrent in-flight packs) * RingCap regardless of pack size.
const RingCap = 4 << 20 // 4 MiB

var errNegativeOffset = errors.New("packcache: negative offset")

// IsPackCacheable reports whether key names an immutable pack-directory file
// that benefits from the local temp-file cache. These files are content-
// addressed (pack-<sha>.{pack,idx,rev}) and re-read with random access many
// times while serving a clone.
func IsPackCacheable(key string) bool {
	return strings.HasSuffix(key, ".pack") ||
		strings.HasSuffix(key, ".idx") ||
		strings.HasSuffix(key, ".rev")
}

// FetchFn fetches a remote object by key. It returns the body, the total size
// (-1 if unknown), and any error. Callers should return errors wrapping
// fs.ErrNotExist for missing objects so the cache can convert them to a
// *os.PathError for callers.
type FetchFn func(ctx context.Context, key string) (body io.ReadCloser, size int64, err error)

// Cache materialises immutable pack-directory objects to local temp files
// and serves their reads from disk. The cache is safe for concurrent use and
// may be shared by pointer across Chroot children.
type Cache struct {
	dir      string
	maxBytes int64

	mu       sync.Mutex
	entries  map[string]*entry
	curBytes int64
	seq      uint64 // monotonic open counter; entry.used orders the LRU
}

// entry is one cached object, possibly still downloading. once guards the
// launch of the pump goroutine; the pump then fills the temp file and the RAM
// window concurrently with readers.
type entry struct {
	cache *Cache
	key   string
	once  sync.Once

	mu   sync.Mutex
	cond *sync.Cond

	wfd  *os.File // write side: the pump appends sequentially
	rfd  *os.File // shared read side: serves offsets < n; survives unlink
	path string

	win      []byte // trailing RAM window covering [winStart, n)
	winStart int64
	n        int64 // bytes downloaded and written so far (monotonic watermark)
	size     int64 // total size from Content-Length; -1 until known
	done     bool  // body fully drained successfully
	err      error // terminal error (header or body)

	used     uint64 // seq of the most recent open, for LRU ordering
	refs     int    // live reader handles
	reserved int64  // bytes this entry has added to Cache.curBytes
	evicted  bool   // path unlinked; close fds once refs hits 0

	closeOnce sync.Once // guards closing rfd exactly once
}

// New creates a cache writing temp files under a fresh directory inside parent
// (os.TempDir() when empty). maxBytes bounds the total size of cached files;
// opens past the budget evict the least-recently-opened entries. A maxBytes <=
// 0 disables the budget (no eviction). Call Cleanup to remove the temp
// directory.
func New(parent string, maxBytes int64) (*Cache, error) {
	if parent == "" {
		parent = os.TempDir()
	}
	dir, err := os.MkdirTemp(parent, "objgit-packs-")
	if err != nil {
		return nil, fmt.Errorf("packcache: create dir: %w", err)
	}
	return &Cache{
		dir:      dir,
		maxBytes: maxBytes,
		entries:  make(map[string]*entry),
	}, nil
}

// Cleanup removes the cache's temp directory and all files in it, closing any
// open read/write handles first. Readers that still hold a *cachedFile keep
// their entry pointer but will see closed fds; new opens after Cleanup fail.
func (c *Cache) Cleanup() error {
	c.mu.Lock()
	dir := c.dir
	entries := c.entries
	c.entries = map[string]*entry{}
	c.curBytes = 0
	c.mu.Unlock()
	for _, e := range entries {
		e.closeRead()
		e.mu.Lock()
		if e.wfd != nil {
			e.wfd.Close()
		}
		e.mu.Unlock()
	}
	return os.RemoveAll(dir)
}

// Open returns a billy.File for key. On first use it fetches the object and
// launches a pump that streams the body to a temp file; the returned reader
// serves bytes as they arrive without waiting for the whole download. Each
// call returns an independent handle with its own cursor over the shared entry.
// fetch is called at most once per key (guarded by once).
func (c *Cache) Open(ctx context.Context, fetch FetchFn, key, name string) (billy.File, error) {
	c.mu.Lock()
	e := c.entries[key]
	if e == nil {
		e = &entry{cache: c, key: key, size: -1}
		e.cond = sync.NewCond(&e.mu)
		c.entries[key] = e
	}
	// Reserve a reference before releasing the lock so a concurrent open of
	// another key can't evict-and-close this entry out from under us.
	e.refs++
	c.seq++
	e.used = c.seq
	c.mu.Unlock()

	e.once.Do(func() { c.start(ctx, fetch, key, e) })

	e.mu.Lock()
	startErr := e.err
	e.mu.Unlock()
	if startErr != nil {
		c.release(e)
		return nil, startErr
	}

	return &cachedFile{e: e, name: name}, nil
}

// start fetches the object and launches the background pump. It runs once per
// entry (guarded by entry.once) and outside c.mu, so concurrent opens of
// different keys don't serialise on the network call.
func (c *Cache) start(ctx context.Context, fetch FetchFn, key string, e *entry) {
	body, size, err := fetch(ctx, key)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			err = &os.PathError{Op: "open", Path: key, Err: fs.ErrNotExist}
		} else {
			err = fmt.Errorf("packcache open %q: %w", key, err)
		}
		c.dropFailed(e, err)
		return
	}

	tmp, terr := os.CreateTemp(c.dir, "obj-")
	if terr != nil {
		body.Close()
		c.dropFailed(e, fmt.Errorf("packcache temp file: %w", terr))
		return
	}
	rfd, rerr := os.Open(tmp.Name())
	if rerr != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		body.Close()
		c.dropFailed(e, fmt.Errorf("packcache reopen %q: %w", tmp.Name(), rerr))
		return
	}

	e.mu.Lock()
	e.wfd, e.rfd, e.path, e.size = tmp, rfd, tmp.Name(), size
	e.mu.Unlock()

	if size > 0 {
		c.mu.Lock()
		e.reserved = size
		c.curBytes += size
		c.evictLocked(key)
		c.mu.Unlock()
	}

	go c.pump(e, body)
}

// dropFailed records a terminal error on the entry, wakes any waiters, and
// removes it from the map so a later open re-fetches.
func (c *Cache) dropFailed(e *entry, err error) {
	c.mu.Lock()
	if c.entries[e.key] == e {
		delete(c.entries, e.key)
	}
	c.mu.Unlock()
	e.mu.Lock()
	e.err = err
	e.cond.Broadcast()
	e.mu.Unlock()
}

// pump streams body into the entry's temp file, advancing the watermark and
// the trailing RAM window as bytes arrive, and broadcasting so blocked readers
// wake.
func (c *Cache) pump(e *entry, body io.ReadCloser) {
	defer body.Close()
	chunk := make([]byte, 256<<10)
	for {
		m, rerr := body.Read(chunk)
		if m > 0 {
			if _, werr := e.wfd.Write(chunk[:m]); werr != nil {
				c.failStream(e, fmt.Errorf("packcache write %q: %w", e.key, werr))
				return
			}
			e.mu.Lock()
			e.win = append(e.win, chunk[:m]...)
			e.n += int64(m)
			if int64(len(e.win)) > RingCap {
				drop := int64(len(e.win)) - RingCap
				e.win = e.win[drop:]
				e.winStart += drop
			}
			e.cond.Broadcast()
			e.mu.Unlock()
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			c.failStream(e, fmt.Errorf("packcache download %q: %w", e.key, rerr))
			return
		}
	}

	if cerr := e.wfd.Close(); cerr != nil {
		c.failStream(e, fmt.Errorf("packcache flush %q: %w", e.key, cerr))
		return
	}

	e.mu.Lock()
	e.wfd = nil
	e.done = true
	e.size = e.n
	e.win = nil
	e.winStart = e.n
	e.cond.Broadcast()
	e.mu.Unlock()

	// Reconcile the budget if we under-reserved.
	c.mu.Lock()
	if e.reserved != e.n {
		c.curBytes += e.n - e.reserved
		e.reserved = e.n
		c.evictLocked(e.key)
	}
	c.mu.Unlock()

	c.maybeCloseEvicted(e)
}

// failStream records a mid-stream download error, discards the partial temp
// file, and drops the entry.
func (c *Cache) failStream(e *entry, err error) {
	c.mu.Lock()
	if c.entries[e.key] == e {
		delete(c.entries, e.key)
	}
	c.mu.Unlock()

	e.mu.Lock()
	if e.wfd != nil {
		e.wfd.Close()
		e.wfd = nil
	}
	path := e.path
	reserved := e.reserved
	e.reserved = 0
	e.err = err
	e.cond.Broadcast()
	e.mu.Unlock()

	e.closeRead()
	if path != "" {
		os.Remove(path)
	}

	c.mu.Lock()
	c.curBytes -= reserved
	c.mu.Unlock()
}

// release drops one reader reference. When the last reader of an evicted entry
// closes, its shared read fd is closed.
func (c *Cache) release(e *entry) {
	c.mu.Lock()
	e.refs--
	closeNow := e.refs == 0 && e.evicted
	c.mu.Unlock()
	if closeNow {
		e.closeRead()
	}
}

// maybeCloseEvicted closes an evicted entry's read fd if no readers remain.
func (c *Cache) maybeCloseEvicted(e *entry) {
	c.mu.Lock()
	closeNow := e.refs == 0 && e.evicted
	c.mu.Unlock()
	if closeNow {
		e.closeRead()
	}
}

// closeRead closes the shared read fd exactly once.
func (e *entry) closeRead() {
	e.closeOnce.Do(func() {
		e.mu.Lock()
		rfd := e.rfd
		e.mu.Unlock()
		if rfd != nil {
			rfd.Close()
		}
	})
}

// evictLocked removes least-recently-opened entries until the cache is within
// budget. keep is never evicted. Callers hold c.mu.
func (c *Cache) evictLocked(keep string) {
	if c.maxBytes <= 0 {
		return
	}
	for c.curBytes > c.maxBytes {
		var victim *entry
		for _, e := range c.entries {
			if e.key == keep || e.path == "" {
				continue
			}
			if victim == nil || e.used < victim.used {
				victim = e
			}
		}
		if victim == nil {
			return
		}
		os.Remove(victim.path)
		victim.mu.Lock()
		victim.evicted = true
		refs := victim.refs
		victim.mu.Unlock()
		c.curBytes -= victim.reserved
		delete(c.entries, victim.key)
		if refs == 0 {
			victim.closeRead()
		}
	}
}

// readAt fills p from the entry, blocking until the full requested range has
// been downloaded (or the download finishes or fails).
func (e *entry) readAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errNegativeOffset
	}
	if len(p) == 0 {
		return 0, nil
	}
	e.mu.Lock()
	for {
		if e.err != nil {
			err := e.err
			e.mu.Unlock()
			return 0, err
		}
		if e.size >= 0 && off >= e.size {
			e.mu.Unlock()
			return 0, io.EOF
		}
		if off+int64(len(p)) <= e.n {
			if off >= e.winStart {
				n := copy(p, e.win[off-e.winStart:])
				e.mu.Unlock()
				return n, nil
			}
			rfd := e.rfd
			e.mu.Unlock()
			return rfd.ReadAt(p, off)
		}
		if e.done {
			rfd := e.rfd
			e.mu.Unlock()
			return rfd.ReadAt(p, off)
		}
		e.cond.Wait()
	}
}

// readSome fills p with whatever is available at off without waiting for the
// full buffer. It backs the sequential Read path.
func (e *entry) readSome(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errNegativeOffset
	}
	if len(p) == 0 {
		return 0, nil
	}
	e.mu.Lock()
	for {
		if e.err != nil {
			err := e.err
			e.mu.Unlock()
			return 0, err
		}
		if e.size >= 0 && off >= e.size {
			e.mu.Unlock()
			return 0, io.EOF
		}
		if off < e.n {
			if off >= e.winStart {
				n := copy(p, e.win[off-e.winStart:])
				e.mu.Unlock()
				return n, nil
			}
			rfd := e.rfd
			avail := e.n - off
			e.mu.Unlock()
			if int64(len(p)) > avail {
				p = p[:avail]
			}
			return rfd.ReadAt(p, off)
		}
		if e.done {
			e.mu.Unlock()
			return 0, io.EOF
		}
		e.cond.Wait()
	}
}

// sizeOrWait returns the total size, waiting for the download to finish if the
// size was not advertised in the object header.
func (e *entry) sizeOrWait() (int64, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for {
		if e.size >= 0 {
			return e.size, nil
		}
		if e.err != nil {
			return 0, e.err
		}
		if e.done {
			return e.n, nil
		}
		e.cond.Wait()
	}
}

// cachedFile is a read-only billy.File backed by a (possibly still
// downloading) cache entry. Each handle carries its own cursor.
type cachedFile struct {
	e      *entry
	name   string
	pos    int64
	closed bool
}

func (f *cachedFile) Name() string { return f.name }

func (f *cachedFile) Read(p []byte) (int, error) {
	if f.closed {
		return 0, os.ErrClosed
	}
	n, err := f.e.readSome(p, f.pos)
	f.pos += int64(n)
	return n, err
}

func (f *cachedFile) ReadAt(p []byte, off int64) (int, error) {
	if f.closed {
		return 0, os.ErrClosed
	}
	return f.e.readAt(p, off)
}

func (f *cachedFile) Seek(offset int64, whence int) (int64, error) {
	if f.closed {
		return 0, os.ErrClosed
	}
	switch whence {
	case io.SeekStart:
		f.pos = offset
	case io.SeekCurrent:
		f.pos += offset
	case io.SeekEnd:
		size, err := f.e.sizeOrWait()
		if err != nil {
			return 0, err
		}
		f.pos = size + offset
	default:
		return 0, fmt.Errorf("packcache: invalid whence %d", whence)
	}
	return f.pos, nil
}

func (f *cachedFile) Stat() (fs.FileInfo, error) {
	if f.closed {
		return nil, os.ErrClosed
	}
	f.e.mu.Lock()
	size := f.e.size
	if size < 0 {
		size = f.e.n
	}
	f.e.mu.Unlock()
	return &fileInfo{name: f.name, size: size}, nil
}

func (f *cachedFile) Close() error {
	if f.closed {
		return os.ErrClosed
	}
	f.closed = true
	f.e.cache.release(f.e)
	return nil
}

var (
	errCantWrite    = errors.New("packcache: can't write to read-only file")
	errLock         = errors.New("packcache: lock not supported")
	errTruncate     = errors.New("packcache: truncate not supported")
)

func (f *cachedFile) Write(p []byte) (int, error)              { return 0, errCantWrite }
func (f *cachedFile) WriteAt(p []byte, off int64) (int, error) { return 0, errCantWrite }
func (f *cachedFile) Truncate(size int64) error                { return errTruncate }
func (f *cachedFile) Lock() error                              { return errLock }
func (f *cachedFile) Unlock() error                            { return errLock }

// fileInfo is a minimal os.FileInfo for a cached pack file.
type fileInfo struct {
	name string
	size int64
}

func (fi *fileInfo) Name() string      { return fi.name }
func (fi *fileInfo) Size() int64       { return fi.size }
func (fi *fileInfo) Mode() fs.FileMode { return 0444 }
func (fi *fileInfo) ModTime() time.Time { return time.Time{} }
func (fi *fileInfo) IsDir() bool       { return false }
func (fi *fileInfo) Sys() any          { return nil }

// Compile-time assertion.
var _ billy.File = (*cachedFile)(nil)
