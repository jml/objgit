// Package gcsbilly implements billy.Filesystem against Google Cloud Storage.
//
// It is a native GCS implementation: no S3 translation layer, no smithy error
// types. The billy.Filesystem interface maps naturally onto GCS primitives —
// objects as files, implicit prefix hierarchy as directories — with the same
// shared helpers (tempbuf, packcache, listingcache) that the S3 backend uses.
//
// # Transport hardening
//
// The GCS SDK manages its own HTTP transport; no additional hardening is needed
// for the initial implementation. Revisit if production load reveals
// connection-stall symptoms.
//
// # Metrics
//
// SetMetricsObserver wires a process-wide observer that records every GCS API
// call; main.go calls it during startup.
package gcsbilly

import (
	"context"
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

const DefaultSeparator = "/"

// metricsObserver, when non-nil, is invoked after every GCS API round-trip.
var metricsObserver func(operation string, dur time.Duration, err error)

// SetMetricsObserver installs a process-wide observer invoked after each GCS
// API call. Pass nil to disable. Call it during startup, before the filesystem
// is in use; it is not safe to change concurrently with active operations.
func SetMetricsObserver(fn func(operation string, dur time.Duration, err error)) {
	metricsObserver = fn
}

func observeGCS(op string, start time.Time, err error) {
	if metricsObserver != nil {
		metricsObserver(op, time.Since(start), err)
	}
}

// FS implements billy.Filesystem against a GCS bucket.
type FS struct {
	client    *storage.Client
	bucket    string
	root      string
	separator string

	// cache memoises directory listings; shared by pointer across Chroot children.
	cache *listingcache.Cache

	// packCache caches immutable pack files on local disk; shared across Chroot.
	packCache *packcache.Cache

	// temps holds TempFile-backed buffers keyed by canonical GCS key.
	tempMu sync.Mutex
	temps  map[string]*tempbuf.Buffer
}

// Option configures an FS at construction time.
type Option func(*FS)

// WithListingCache attaches a directory-listing cache. Construct it with
// NewListingCache.
func WithListingCache(c *listingcache.Cache) Option {
	return func(fs *FS) { fs.cache = c }
}

// WithPackCache attaches a local temp-file cache for immutable pack files.
// Construct it with packcache.New and defer its Cleanup.
func WithPackCache(c *packcache.Cache) Option {
	return func(fs *FS) { fs.packCache = c }
}

// NewGCSClient creates a GCS storage client from Application Default
// Credentials. Exported so callers that need to share a single client across
// multiple GCS-backed objects (filesystem, listing cache) can create it once.
func NewGCSClient(ctx context.Context) (*storage.Client, error) {
	return storage.NewClient(ctx)
}

// New creates a new FS. It constructs a GCS client from Application Default
// Credentials. Call NewWithClient to supply a pre-built client (e.g. for
// testing against fake-gcs-server).
func New(ctx context.Context, bucket string, opts ...Option) (billy.Filesystem, error) {
	client, err := storage.NewClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("gcsbilly: create client: %w", err)
	}
	return NewWithClient(client, bucket, opts...)
}

// NewWithClient creates a new FS using the provided GCS client. bucket is the
// GCS bucket name. Useful for tests that point the client at fake-gcs-server.
func NewWithClient(client *storage.Client, bucket string, opts ...Option) (billy.Filesystem, error) {
	if client == nil {
		return nil, fmt.Errorf("gcsbilly: client cannot be nil")
	}
	fs := &FS{
		client:    client,
		bucket:    bucket,
		root:      "",
		separator: DefaultSeparator,
		temps:     make(map[string]*tempbuf.Buffer),
	}
	for _, opt := range opts {
		opt(fs)
	}
	return fs, nil
}

// Capabilities returns the filesystem capabilities.
func (fs *FS) Capabilities() billy.Capability {
	return billy.ReadCapability | billy.WriteCapability
}

// cleanPath joins path elements onto the current root, cleans the result, and
// returns it without a leading slash.
func (fs *FS) cleanPath(p ...string) string {
	j := path.Join(p...)
	c := path.Clean(j)
	f := path.Join(fs.root, c)
	return path.Clean(f)
}

// key converts a root-relative billy path into the canonical GCS object key.
func (fs *FS) key(name string) string {
	return strings.TrimPrefix(fs.cleanPath(name), "/")
}

// bkt returns the BucketHandle for the filesystem's bucket.
func (fs *FS) bkt() *storage.BucketHandle {
	return fs.client.Bucket(fs.bucket)
}

// obj returns the ObjectHandle for the given key.
func (fs *FS) obj(key string) *storage.ObjectHandle {
	return fs.bkt().Object(key)
}

// lookupTemp returns the tempbuf.Buffer for a path if currently registered.
func (fs *FS) lookupTemp(name string) (*tempbuf.Buffer, bool) {
	fs.tempMu.Lock()
	defer fs.tempMu.Unlock()
	buf, ok := fs.temps[fs.key(name)]
	return buf, ok
}

// registerTemp installs buf at the canonical key for name.
func (fs *FS) registerTemp(name string, buf *tempbuf.Buffer) {
	fs.tempMu.Lock()
	if fs.temps == nil {
		fs.temps = make(map[string]*tempbuf.Buffer)
	}
	fs.temps[fs.key(name)] = buf
	fs.tempMu.Unlock()
}

// detachTemp removes a path from the registry and returns its buffer, if any.
func (fs *FS) detachTemp(name string) (*tempbuf.Buffer, bool) {
	fs.tempMu.Lock()
	defer fs.tempMu.Unlock()
	k := fs.key(name)
	buf, ok := fs.temps[k]
	if ok {
		delete(fs.temps, k)
	}
	return buf, ok
}

// Compile-time assertion: FS implements billy.Filesystem.
var _ billy.Filesystem = (*FS)(nil)
