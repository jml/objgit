// Package gcsbilly implements go-git's billy.Filesystem directly against Google
// Cloud Storage, so objgitd can store repositories in a GCS bucket the same way
// internal/s3fs stores them in Tigris. It is GCS-native: it talks to
// cloud.google.com/go/storage directly rather than translating through an
// S3-compatible shim, and shares the storage-neutral primitives
// (internal/tempbuf, internal/packcache, internal/listingcache) with s3fs.
//
// A bare git repository has no symlinks and go-git handles locking at a higher
// level, so Symlink/Readlink and File.Lock/Unlock are stubs; everything else go-
// git needs on a bare repo (Basic, TempFile, Dir, Chroot, Capable) is real.
package gcsbilly

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/storage"
	"github.com/go-git/go-billy/v6"
	"github.com/tigrisdata/objgit/internal/listingcache"
	"github.com/tigrisdata/objgit/internal/packcache"
	"github.com/tigrisdata/objgit/internal/tempbuf"
)

// DefaultSeparator is the path separator GCS object keys use.
const DefaultSeparator = "/"

// Error values shared by the GCS file handles.
var (
	ErrNotImplemented        = errors.New("gcsbilly: not implemented")
	ErrLockNotSupported      = errors.New("gcsbilly: lock not supported")
	ErrTruncateNotSupported  = errors.New("gcsbilly: truncate not supported")
	ErrFileClosed            = errors.New("gcsbilly: file is closed")
	ErrCantWriteToReadOnly   = errors.New("gcsbilly: can't write to read-only file")
	ErrCantReadFromWriteOnly = errors.New("gcsbilly: can't read from write-only file")
	ErrSymLinkNotSupported   = errors.New("gcsbilly: symlink not supported")
)

// FS implements billy.Filesystem against a single GCS bucket. The same client,
// bucket, and shared caches are carried into every Chroot child; only root (and
// the per-view temp registry) differ.
type FS struct {
	client    *storage.Client
	bucket    string
	root      string
	separator string

	// cache, when non-nil, memoises directory listings so Stat/Open of a path
	// whose parent folder has been listed skips the GCS round-trip. Shared by
	// pointer across this filesystem and all of its Chroot children.
	cache *listingcache.Cache

	// packCache, when non-nil, serves reads of immutable pack-directory files
	// (.pack/.idx/.rev) from a local temp file downloaded once. Shared by pointer
	// across Chroot children.
	packCache *packcache.PackCache

	// temps holds TempFile-backed buffers keyed by canonical key, so a subsequent
	// Open of the same path returns a reader over the same bytes the writer is
	// still appending to. See tempfile.go.
	tempMu sync.Mutex
	temps  map[string]*tempbuf.Buffer
}

// Option configures an FS at construction time.
type Option func(*FS)

// WithListingCache attaches a directory-listing cache, carried into every Chroot
// child so the whole tree shares one cache keyed by full-canonical prefix.
// Construct it with NewListingCache.
func WithListingCache(c *listingcache.Cache) Option {
	return func(f *FS) { f.cache = c }
}

// WithPackCache attaches a local temp-file cache for immutable pack-directory
// files, carried into every Chroot child. Construct it with packcache.NewPackCache
// and defer its Cleanup.
func WithPackCache(c *packcache.PackCache) Option {
	return func(f *FS) { f.packCache = c }
}

// New creates a GCS-backed billy.Filesystem, building a storage client from the
// ambient Application Default Credentials. The caller owns the bucket's
// existence; New does not create it.
func New(ctx context.Context, bucket string, opts ...Option) (billy.Filesystem, error) {
	if bucket == "" {
		return nil, errors.New("gcsbilly: bucket cannot be empty")
	}
	client, err := storage.NewClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("gcsbilly: create storage client: %w", err)
	}
	return NewWithClient(client, bucket, opts...)
}

// NewWithClient creates a GCS-backed billy.Filesystem from an existing storage
// client. Tests inject a client pointing at fake-gcs-server; production may pass
// a pre-configured client. The client is shared across Chroot children and is
// not closed by the filesystem.
func NewWithClient(client *storage.Client, bucket string, opts ...Option) (billy.Filesystem, error) {
	if client == nil {
		return nil, errors.New("gcsbilly: storage client cannot be nil")
	}
	if bucket == "" {
		return nil, errors.New("gcsbilly: bucket cannot be empty")
	}
	return newFS(client, bucket, opts...), nil
}

func newFS(client *storage.Client, bucket string, opts ...Option) *FS {
	f := &FS{
		client:    client,
		bucket:    bucket,
		separator: DefaultSeparator,
		temps:     make(map[string]*tempbuf.Buffer),
	}
	for _, opt := range opts {
		opt(f)
	}
	return f
}

// Capabilities reports the implemented billy sub-interfaces.
func (f *FS) Capabilities() billy.Capability {
	return billy.ReadCapability | billy.WriteCapability
}

// Chroot returns a filesystem rooted at path within this one. Files outside the
// designated subtree cannot be accessed.
func (f *FS) Chroot(p string) (billy.Filesystem, error) {
	root := f.Join(f.root, p)
	nfs := &FS{
		client:    f.client,
		bucket:    f.bucket,
		root:      root,
		separator: f.separator,
		cache:     f.cache,
		packCache: f.packCache,
		temps:     make(map[string]*tempbuf.Buffer),
	}
	// A chroot is one repository: register its root as a recursive subtree prefix
	// so the whole repo is answered from one delimiter-less scan (collapsing git's
	// per-object loose lookups and per-folder refs enumeration into one).
	if f.cache != nil && root != "" && root != "." {
		f.cache.RegisterRoot(root)
	}
	return nfs, nil
}

// Root returns the root path of the filesystem.
func (f *FS) Root() string { return f.root }

// Join joins any number of path elements into a single cleaned path.
func (f *FS) Join(elem ...string) string {
	return path.Clean(path.Join(elem...))
}

// cleanPath joins the elements, cleans them, and re-roots the result under the
// filesystem root.
func (f *FS) cleanPath(p ...string) string {
	j := path.Join(p...)
	c := path.Clean(j)
	return path.Clean(path.Join(f.root, c))
}

// key turns a root-relative billy path into the canonical GCS object key:
// root-joined, cleaned, and stripped of the leading slash GCS keys never carry.
// All GCS operations must funnel through here so reads and writes agree on the
// same key regardless of chroot depth.
func (f *FS) key(name string) string {
	return strings.TrimPrefix(f.cleanPath(name), "/")
}

// bkt returns the bucket handle.
func (f *FS) bkt() *storage.BucketHandle { return f.client.Bucket(f.bucket) }

// obj returns the object handle for a canonical key.
func (f *FS) obj(key string) *storage.ObjectHandle { return f.bkt().Object(key) }

// metricsObserver, when non-nil, is invoked after every GCS API round-trip with
// the operation name, its wall-clock duration, and any error. It is process-
// global because the storage client and the Prometheus registry it feeds both
// are; SetMetricsObserver wires it from main. This keeps gcsbilly free of any
// Prometheus import — the observer is an opaque callback, mirroring s3fs.
var metricsObserver func(operation string, dur time.Duration, err error)

// SetMetricsObserver installs a process-wide observer invoked after each GCS API
// call. Pass nil to disable. Call it during startup, before the filesystem is in
// use; it is not safe to change concurrently with active operations.
func SetMetricsObserver(fn func(operation string, dur time.Duration, err error)) {
	metricsObserver = fn
}

// observeGCS reports one GCS API call to the metrics observer if one is
// installed. operation is the API name (e.g. "NewReader"); start is taken
// immediately before the call.
func observeGCS(operation string, start time.Time, err error) {
	if metricsObserver != nil {
		metricsObserver(operation, time.Since(start), err)
	}
}

// Compile-time assertion: *FS satisfies the full billy.Filesystem interface.
var _ billy.Filesystem = (*FS)(nil)
