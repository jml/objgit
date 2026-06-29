// Package listingcache caches directory listings so that Stat/Open of a path
// whose parent folder has been listed can be answered without a network
// round-trip: an absent child returns "not found" for free, a sub-directory is
// recognised for free, and a present file is served from the head cache —
// seeded with each file's size/mtime straight from the same listing response —
// so it too is free unless the caller needs user metadata a listing can't carry.
//
// Everything is held in process-local sync.Maps with a conventional per-entry
// TTL. There is no cross-process sharing: it is a plain in-memory cache. Two
// mechanisms keep it correct:
//
//   - per-entry expiry (expires = now + TTL): a stale entry is ignored once
//     its TTL passes.
//   - a per-prefix local generation, bumped on every local write under the
//     prefix (and its ancestors): an entry whose stored generation no longer
//     matches is ignored, so the next read re-lists and sees a local write
//     immediately (read-after-write correctness).
//
// Subtree caching. For namespaces that are bounded and listed folder-by-folder
// by callers — refs/ above all — a delimited listing per folder is wasteful:
// one delimiter-less scan over refs/ returns the whole subtree, from which
// every descendant folder's listing is synthesised in memory.
package listingcache

import (
	"context"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"
)

// EntryKind distinguishes the two things a listing can report under a prefix.
type EntryKind uint8

const (
	EntryFile EntryKind = iota
	EntryDir
)

// Entry is one immediate child of a listed prefix. Name is the child's base
// name (no separator). Size/Mtime are populated for files only.
type Entry struct {
	Name  string
	Kind  EntryKind
	Size  int64
	Mtime int64 // unix nanoseconds
}

// HeadResult is the metadata returned by a head request.
type HeadResult struct {
	Size  int64
	Mtime time.Time
	Meta  map[string]string // user metadata; nil when listing-seeded
}

// ListFn is a callback that lists the immediate children of prefix. delimiter
// is the separator character (typically "/"). It must return an entry for each
// child: files and directory common-prefixes.
type ListFn func(ctx context.Context, prefix, delimiter string) ([]Entry, error)

// ListSubtreeFn is a callback that lists all objects under root without any
// delimiter. It returns the full list (possibly truncated) and whether it was
// truncated at maxKeys.
type ListSubtreeFn func(ctx context.Context, root string, maxKeys int) (objs []SubtreeObject, truncated bool, err error)

// HeadFn is a callback that fetches an object's head metadata by key. It
// should return HeadResult with Meta populated (needMeta=true callers require
// it). When needMeta is false a listing-seeded entry is acceptable.
type HeadFn func(ctx context.Context, key string, needMeta bool) (HeadResult, error)

// SubtreeObject is one object in a recursive subtree scan.
type SubtreeObject struct {
	Key   string
	Size  int64
	Mtime int64 // unix nanoseconds
}

// headData is the internal form of cached head metadata.
type headData struct {
	Size  int64
	Mtime int64             // unix nanoseconds
	Meta  map[string]string // nil when listing-seeded
}

// headCacheEntry is one object's cached head metadata.
type headCacheEntry struct {
	data    headData
	gen     uint64
	expires time.Time
	hasMeta bool
}

// listingEntry is one folder's cached children.
type listingEntry struct {
	entries []Entry
	gen     uint64
	expires time.Time
}

// subtreeData is a recursive listing of a root prefix.
type subtreeData struct {
	Objects   []SubtreeObject
	Truncated bool
}

// subtreeEntry is a cached subtreeData.
type subtreeEntry struct {
	data    subtreeData
	gen     uint64
	expires time.Time
}

// CacheConfig configures a Cache. TTL must be > 0.
type CacheConfig struct {
	TTL             time.Duration
	RefreshInterval time.Duration
	IdleTTL         time.Duration

	DisableHeadPrefetch bool

	// RecursivePrefixes are namespaces served from one delimiter-less subtree
	// scan rather than a delimited listing per folder. Each is normalised to
	// end in "/". A nil slice defaults to {"refs/"}; an explicit empty non-nil
	// slice disables subtree caching entirely.
	RecursivePrefixes []string
	// MaxSubtreeKeys caps a subtree scan (<=0 → 50000).
	MaxSubtreeKeys int
}

// CacheStats is a snapshot of the cache's counters.
type CacheStats struct {
	Hits, Misses                          int64
	ListingItems, SubtreeItems, HeadItems int64
}

// Cache is a process-local cache of directory listings, recursive subtrees,
// and per-object head metadata, with per-entry TTL and per-prefix generation
// invalidation. It is safe for concurrent use and may be shared by pointer
// across Chroot children.
type Cache struct {
	ttl       time.Duration
	cfg       CacheConfig
	separator string

	listFn    ListFn
	subtreeFn ListSubtreeFn
	headFn    HeadFn

	roots atomic.Pointer[[]string]
	clock func() time.Time

	listings sync.Map
	subtrees sync.Map
	heads    sync.Map
	sf       singleflight.Group
	headSF   singleflight.Group

	hits, misses atomic.Int64

	mu   sync.Mutex
	gens map[string]uint64
	seen map[string]time.Time
}

// New builds a process-local cache. separator is the key separator (typically
// "/"). listFn and headFn are called on cache misses.
func New(cfg CacheConfig, separator string, listFn ListFn, subtreeFn ListSubtreeFn, headFn HeadFn) *Cache {
	if cfg.MaxSubtreeKeys <= 0 {
		cfg.MaxSubtreeKeys = 50000
	}
	if cfg.RecursivePrefixes == nil {
		cfg.RecursivePrefixes = []string{"refs/"}
	}
	c := &Cache{
		ttl:       cfg.TTL,
		cfg:       cfg,
		separator: separator,
		listFn:    listFn,
		subtreeFn: subtreeFn,
		headFn:    headFn,
		clock:     time.Now,
		gens:      map[string]uint64{},
		seen:      map[string]time.Time{},
	}
	roots := normalizeRoots(cfg.RecursivePrefixes)
	c.roots.Store(&roots)
	return c
}

// RegisterRoot adds root to the recursive subtree prefixes. It is a no-op for
// an empty root or one already registered, and is safe for concurrent callers.
func (c *Cache) RegisterRoot(root string) {
	if c == nil || root == "" {
		return
	}
	if !strings.HasSuffix(root, c.separator) {
		root += c.separator
	}
	for {
		cur := c.roots.Load()
		var existing []string
		if cur != nil {
			existing = *cur
			for _, r := range existing {
				if r == root {
					return
				}
			}
		}
		next := make([]string, len(existing), len(existing)+1)
		copy(next, existing)
		next = append(next, root)
		sort.Slice(next, func(i, j int) bool { return len(next[i]) > len(next[j]) })
		if c.roots.CompareAndSwap(cur, &next) {
			return
		}
	}
}

// List returns the immediate children of prefix. prefix is a full-canonical
// key prefix: "" for the bucket root, otherwise ending in the separator. A
// prefix at or under a recursive root is synthesised from one cached subtree
// scan; otherwise it is a delimited per-folder listing.
func (c *Cache) List(ctx context.Context, prefix string) ([]Entry, error) {
	c.touch(prefix)

	if root, ok := c.recursiveRoot(prefix); ok {
		st, err := c.subtree(ctx, root)
		if err == nil && !st.Truncated {
			return synthesizeListing(st.Objects, prefix), nil
		}
	}

	return c.listFolder(ctx, prefix)
}

// HeadInfo returns the object's head metadata, served from the head cache.
// needMeta reports whether the caller requires user metadata: when true a
// listing-seeded entry (size/mtime only) is insufficient.
func (c *Cache) HeadInfo(ctx context.Context, objKey string, needMeta bool) (HeadResult, error) {
	d, err := c.headLoad(ctx, objKey, needMeta)
	if err != nil {
		return HeadResult{}, err
	}
	return HeadResult{
		Size:  d.Size,
		Mtime: time.Unix(0, d.Mtime),
		Meta:  d.Meta,
	}, nil
}

// Invalidate bumps the local generation of prefix and every ancestor so the
// next read re-lists. Call it after any write under prefix.
func (c *Cache) Invalidate(prefix string) {
	if c == nil {
		return
	}
	now := c.clock()
	c.mu.Lock()
	for _, p := range ancestorPrefixes(prefix) {
		c.gens[p]++
		c.seen[p] = now
	}
	c.mu.Unlock()
}

// Stats snapshots hit/miss counters and resident item counts.
func (c *Cache) Stats() CacheStats {
	if c == nil {
		return CacheStats{}
	}
	return CacheStats{
		Hits:         c.hits.Load(),
		Misses:       c.misses.Load(),
		ListingItems: syncMapLen(&c.listings),
		SubtreeItems: syncMapLen(&c.subtrees),
		HeadItems:    syncMapLen(&c.heads),
	}
}

// RunWarmer refreshes every recently-accessed prefix on each tick — re-listing
// it so a hot entry never lapses into a client-visible miss — then sweeps
// expired entries from all three caches. It returns when ctx is cancelled; it
// is a no-op when the refresh interval is non-positive.
func (c *Cache) RunWarmer(ctx context.Context) {
	if c == nil || c.cfg.RefreshInterval <= 0 {
		<-ctx.Done()
		return
	}
	t := time.NewTicker(c.cfg.RefreshInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.warmOnce(ctx)
		}
	}
}

func (c *Cache) warmOnce(ctx context.Context) {
	now := c.clock()
	c.mu.Lock()
	prefixes := make([]string, 0, len(c.seen))
	for p, last := range c.seen {
		if c.cfg.IdleTTL > 0 && now.Sub(last) > c.cfg.IdleTTL {
			delete(c.seen, p)
			continue
		}
		prefixes = append(prefixes, p)
	}
	c.mu.Unlock()

	roots := map[string]bool{}
	for _, p := range prefixes {
		if root, ok := c.recursiveRoot(p); ok {
			roots[root] = true
			continue
		}
		if _, err := c.fillFolder(ctx, p, c.gen(p)); err != nil {
			slog.Debug("listing-cache warm failed", "prefix", p, "err", err)
		}
	}
	for root := range roots {
		if _, err := c.fillSubtree(ctx, root, c.gen(root)); err != nil {
			slog.Debug("subtree-cache warm failed", "root", root, "err", err)
		}
	}

	c.sweepExpired(now)
}

func (c *Cache) sweepExpired(now time.Time) {
	c.listings.Range(func(k, v any) bool {
		if !now.Before(v.(listingEntry).expires) {
			c.listings.Delete(k)
		}
		return true
	})
	c.subtrees.Range(func(k, v any) bool {
		if !now.Before(v.(subtreeEntry).expires) {
			c.subtrees.Delete(k)
		}
		return true
	})
	c.heads.Range(func(k, v any) bool {
		if !now.Before(v.(headCacheEntry).expires) {
			c.heads.Delete(k)
		}
		return true
	})
}

func (c *Cache) listFolder(ctx context.Context, prefix string) ([]Entry, error) {
	gen := c.gen(prefix)
	if v, ok := c.listings.Load(prefix); ok {
		e := v.(listingEntry)
		if e.gen == gen && c.clock().Before(e.expires) {
			c.hits.Add(1)
			return e.entries, nil
		}
	}
	c.misses.Add(1)
	return c.fillFolder(ctx, prefix, gen)
}

func (c *Cache) fillFolder(ctx context.Context, prefix string, gen uint64) ([]Entry, error) {
	v, err, _ := c.sf.Do("L\x00"+prefix, func() (any, error) {
		entries, err := c.listFn(ctx, prefix, c.separator)
		if err != nil {
			return nil, err
		}
		c.listings.Store(prefix, listingEntry{entries: entries, gen: gen, expires: c.clock().Add(c.ttl)})
		c.seedHeads(prefix, entries)
		return entries, nil
	})
	if err != nil {
		return nil, err
	}
	return v.([]Entry), nil
}

func (c *Cache) subtree(ctx context.Context, root string) (subtreeData, error) {
	gen := c.gen(root)
	if v, ok := c.subtrees.Load(root); ok {
		e := v.(subtreeEntry)
		if e.gen == gen && c.clock().Before(e.expires) {
			c.hits.Add(1)
			return e.data, nil
		}
	}
	c.misses.Add(1)
	return c.fillSubtree(ctx, root, gen)
}

func (c *Cache) fillSubtree(ctx context.Context, root string, gen uint64) (subtreeData, error) {
	v, err, _ := c.sf.Do("S\x00"+root, func() (any, error) {
		objs, truncated, err := c.subtreeFn(ctx, root, c.cfg.MaxSubtreeKeys)
		if err != nil {
			return subtreeData{}, err
		}
		data := subtreeData{Objects: objs, Truncated: truncated}
		c.subtrees.Store(root, subtreeEntry{data: data, gen: gen, expires: c.clock().Add(c.ttl)})
		if !truncated {
			c.seedSubtreeHeads(objs)
		}
		return data, nil
	})
	if err != nil {
		return subtreeData{}, err
	}
	return v.(subtreeData), nil
}

func (c *Cache) recursiveRoot(prefix string) (string, bool) {
	rp := c.roots.Load()
	if rp == nil {
		return "", false
	}
	for _, r := range *rp {
		if prefix == r || strings.HasPrefix(prefix, r) {
			return r, true
		}
	}
	return "", false
}

// synthesizeListing builds the immediate children of prefix from a subtree's
// flat object set.
func synthesizeListing(objs []SubtreeObject, prefix string) []Entry {
	seenDir := map[string]bool{}
	var dirs, files []Entry
	for _, o := range objs {
		if !strings.HasPrefix(o.Key, prefix) {
			continue
		}
		rest := o.Key[len(prefix):]
		if rest == "" {
			continue
		}
		if i := strings.IndexByte(rest, '/'); i >= 0 {
			name := rest[:i]
			if name == "" || seenDir[name] {
				continue
			}
			seenDir[name] = true
			dirs = append(dirs, Entry{Name: name, Kind: EntryDir})
			continue
		}
		files = append(files, Entry{Name: rest, Kind: EntryFile, Size: o.Size, Mtime: o.Mtime})
	}
	return append(dirs, files...)
}

func normalizeRoots(prefixes []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, p := range prefixes {
		if p == "" {
			continue
		}
		if !strings.HasSuffix(p, "/") {
			p += "/"
		}
		if seen[p] {
			continue
		}
		seen[p] = true
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return len(out[i]) > len(out[j]) })
	return out
}

func (c *Cache) headLoad(ctx context.Context, objKey string, needMeta bool) (headData, error) {
	prefix, _ := SplitKey(objKey)
	gen := c.gen(prefix)
	if v, ok := c.heads.Load(objKey); ok {
		e := v.(headCacheEntry)
		if e.gen == gen && c.clock().Before(e.expires) && (e.hasMeta || !needMeta) {
			return e.data, nil
		}
	}

	v, err, _ := c.headSF.Do(objKey, func() (any, error) {
		res, err := c.headFn(ctx, objKey, needMeta)
		if err != nil {
			return headData{}, err
		}
		d := headData{
			Size:  res.Size,
			Mtime: res.Mtime.UnixNano(),
			Meta:  res.Meta,
		}
		c.heads.Store(objKey, headCacheEntry{
			data:    d,
			gen:     gen,
			expires: c.clock().Add(c.ttl),
			hasMeta: true,
		})
		return d, nil
	})
	if err != nil {
		return headData{}, err
	}
	return v.(headData), nil
}

func (c *Cache) seedHeads(prefix string, entries []Entry) {
	if c.cfg.DisableHeadPrefetch {
		return
	}
	gen := c.gen(prefix)
	exp := c.clock().Add(c.ttl)
	for _, e := range entries {
		if e.Kind != EntryFile {
			continue
		}
		c.heads.Store(prefix+e.Name, headCacheEntry{
			data:    headData{Size: e.Size, Mtime: e.Mtime},
			gen:     gen,
			expires: exp,
		})
	}
}

func (c *Cache) seedSubtreeHeads(objs []SubtreeObject) {
	if c.cfg.DisableHeadPrefetch {
		return
	}
	exp := c.clock().Add(c.ttl)
	for _, o := range objs {
		prefix, base := SplitKey(o.Key)
		if base == "" {
			continue
		}
		c.heads.Store(o.Key, headCacheEntry{
			data:    headData{Size: o.Size, Mtime: o.Mtime},
			gen:     c.gen(prefix),
			expires: exp,
		})
	}
}

func (c *Cache) gen(prefix string) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.gens[prefix]
}

func ancestorPrefixes(prefix string) []string {
	out := []string{prefix}
	for prefix != "" {
		p := strings.TrimSuffix(prefix, "/")
		if i := strings.LastIndex(p, "/"); i >= 0 {
			prefix = p[:i+1]
		} else {
			prefix = ""
		}
		out = append(out, prefix)
	}
	return out
}

func (c *Cache) touch(prefix string) {
	c.mu.Lock()
	c.seen[prefix] = c.clock()
	c.mu.Unlock()
}

// SetClockForTesting replaces the cache's clock with fn so tests can control
// time-dependent behaviour (TTL expiry, warmer idle eviction) without real
// sleeping.
func (c *Cache) SetClockForTesting(fn func() time.Time) { c.clock = fn }

// Touch marks prefix as recently accessed (the same as an internal list call
// would). Exposed for warmer unit tests.
func (c *Cache) Touch(prefix string) { c.touch(prefix) }

// WarmOnce runs one warmer pass synchronously. Exposed for unit tests.
func (c *Cache) WarmOnce(ctx context.Context) { c.warmOnce(ctx) }

// SeenLen returns the number of prefixes currently in the warmer working set.
// Exposed for unit tests.
func (c *Cache) SeenLen() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.seen)
}

// SetRefreshIntervalForTesting sets cfg.RefreshInterval. Exposed for tests.
func (c *Cache) SetRefreshIntervalForTesting(d time.Duration) { c.cfg.RefreshInterval = d }

// SetIdleTTLForTesting sets cfg.IdleTTL. Exposed for tests.
func (c *Cache) SetIdleTTLForTesting(d time.Duration) { c.cfg.IdleTTL = d }

// SplitKey splits a canonical key into its parent prefix and base name. The
// prefix matches ReadDir's convention: "" for a root-level key, otherwise it
// ends in "/".
func SplitKey(key string) (prefix, base string) {
	if i := strings.LastIndex(key, "/"); i >= 0 {
		return key[:i+1], key[i+1:]
	}
	return "", key
}

func syncMapLen(m *sync.Map) int64 {
	var n int64
	m.Range(func(_, _ any) bool { n++; return true })
	return n
}
