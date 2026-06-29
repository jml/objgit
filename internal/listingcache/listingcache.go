// Package listingcache caches directory listings so that Stat/Open of a path
// whose parent folder has been listed can be answered without an object-store
// round-trip: an absent child returns "not found" for free, a sub-directory is
// recognised for free, and a present file is served from the head cache — seeded
// with each file's size/mtime straight from the same listing — so it too is free
// unless the caller needs user metadata a listing can't carry.
//
// The cache is storage-neutral. The two storage-specific operations it needs —
// listing a prefix and heading a single object — are supplied by the caller as a
// ListFn and a HeadFn, so the S3 and GCS billy backends share one cache. The
// ListFn returns full canonical keys (a directory common-prefix has a Key ending
// in the separator); the cache derives immediate children, recursive subtrees,
// and negative lookups from those keys.
//
// Everything is held in process-local sync.Maps with a conventional per-entry
// TTL. There is no cross-process sharing. Two mechanisms keep it correct:
//
//   - per-entry expiry (expires = now + TTL): a stale entry is ignored once its
//     TTL passes, bounding how long a write this process can't see stays hidden.
//   - a per-prefix local generation, bumped on every local write under the
//     prefix (and its ancestors): an entry whose stored generation no longer
//     matches is ignored, so the next read re-lists and sees a local write
//     immediately (read-after-write correctness).
//
// Subtree caching (RecursivePrefixes). For namespaces that are bounded and
// listed folder-by-folder by callers — refs/ above all — a delimited listing per
// folder is wasteful: one delimiter-less listing over refs/ returns the whole
// subtree, from which every descendant folder's listing (and every negative
// lookup beneath it) is synthesised in memory. So a prefix at or under a
// recursive root is served from a single cached subtree scan instead of a listing
// per folder. The trade-offs: a subtree write must invalidate every ancestor
// (invalidate walks up), and a subtree larger than MaxSubtreeKeys is abandoned —
// the cache records that and falls back to delimited per-folder listing.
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

// Child is one immediate child of a listed prefix: a base name (no separator)
// plus, for files, the size/mtime taken from the listing. A directory carries
// zero Size/Mtime.
type Child struct {
	Name  string
	IsDir bool
	Size  int64
	Mtime int64 // unix nanoseconds
}

// Entry is one object returned by a ListFn: its full canonical key plus the
// size/mtime the listing carries. A directory (a delimiter common-prefix) is
// reported with Key ending in the separator and zero Size/Mtime.
type Entry struct {
	Key   string
	Size  int64
	Mtime int64 // unix nanoseconds
}

// HeadData is the per-object metadata the head cache holds. Size and Mtime can
// be seeded straight from a listing; Meta (user metadata) only comes from an
// actual HeadFn call, so a listing-seeded entry leaves it nil — see needMeta.
type HeadData struct {
	Size  int64
	Mtime int64             // unix nanoseconds
	Meta  map[string]string // user metadata; nil when listing-seeded
}

// ListFn lists the objects under prefix. When delimiter is non-empty the listing
// is delimited (immediate children only: file objects plus common-prefix
// directories, whose Key ends in the separator). When delimiter is empty the
// listing is recursive (every object under prefix, no directories). prefix is a
// full canonical key prefix: "" for the bucket root, otherwise ending in the
// separator. The ListFn owns pagination and any metrics observation.
type ListFn func(ctx context.Context, prefix, delimiter string) ([]Entry, error)

// HeadFn returns a single object's metadata. A missing object returns an error,
// which the cache propagates unchanged so the caller can classify it.
type HeadFn func(ctx context.Context, key string) (HeadData, error)

// headCacheEntry is one object's cached head metadata. A read is a hit only when
// the entry is unexpired and its gen still matches the parent prefix's current
// generation — so a local write under the prefix (which bumps that generation)
// invalidates every cached head beneath it without a map scan. hasMeta is false
// for entries seeded from a listing (size/mtime only); a caller that needs the
// user metadata treats those as a miss and fills via a real HeadFn.
type headCacheEntry struct {
	data    HeadData
	gen     uint64
	expires time.Time
	hasMeta bool
}

// listingEntry is one folder's cached children, tagged with the prefix's
// generation at fill time and an expiry.
type listingEntry struct {
	entries []Child
	gen     uint64
	expires time.Time
}

// subtreeData is a recursive listing of a root prefix. When Truncated it hit
// MaxSubtreeKeys and is unsafe for negative lookups, so callers fall back to
// delimited per-folder listing for that root.
type subtreeData struct {
	Objects   []Entry
	Truncated bool
}

// subtreeEntry is a cached subtreeData, tagged with the root's generation and an
// expiry.
type subtreeEntry struct {
	data    subtreeData
	gen     uint64
	expires time.Time
}

// Config configures a Cache. TTL must be > 0 (callers gate the whole feature on
// it). The remaining fields have sane zero-value behaviour.
type Config struct {
	TTL             time.Duration // per-entry lifetime; bounds negative staleness
	RefreshInterval time.Duration // warmer tick; <=0 disables the warmer
	IdleTTL         time.Duration // drop un-accessed prefixes from the warmer

	// DisableHeadPrefetch turns off seeding the head cache from listings (the
	// size/mtime of every file in a folder, taken straight from the listing).
	// The zero value keeps seeding enabled.
	DisableHeadPrefetch bool

	// RecursivePrefixes are namespaces served from one delimiter-less subtree
	// scan rather than a delimited listing per folder (see the package comment).
	// Each is normalised to end in "/". A nil slice defaults to {"refs/"}; an
	// explicit empty non-nil slice disables subtree caching entirely.
	RecursivePrefixes []string
	// MaxSubtreeKeys caps a subtree scan: past it the subtree is abandoned and
	// that root falls back to delimited per-folder listing (<=0 → 50000).
	MaxSubtreeKeys int
}

// Cache is a process-local cache of directory listings, recursive subtrees, and
// per-object head metadata, with per-entry TTL and per-prefix generation
// invalidation. It is safe for concurrent use and is shared by pointer across a
// filesystem and all of its Chroot children.
type Cache struct {
	ttl       time.Duration
	cfg       Config
	list      ListFn
	head      HeadFn
	separator string

	// roots is the set of recursive subtree prefixes (normalised, longest
	// first), held behind an atomic so Chroot can register a repo's root at
	// runtime without locking the hot recursiveRoot read path. See RegisterRoot.
	roots atomic.Pointer[[]string]

	clock func() time.Time // overridable in tests

	// The three caches. Each value is the *Entry type above; reads honour the
	// entry's generation and expiry. sf dedupes concurrent listing/subtree fills,
	// headSF the head fills, so a fan-out of identical lookups lists once.
	listings sync.Map // prefix → listingEntry
	subtrees sync.Map // root   → subtreeEntry
	heads    sync.Map // object key → headCacheEntry
	sf       singleflight.Group
	headSF   singleflight.Group

	hits, misses atomic.Int64 // listing + subtree cache outcomes, for metrics

	mu   sync.Mutex
	gens map[string]uint64    // per-prefix local generation
	seen map[string]time.Time // prefixes accessed → driven by the warmer
}

// New builds a process-local cache. separator is the filesystem's path
// separator (typically "/"); list and head are the storage-specific leaf
// operations. Prefixes are full-canonical keys that every Chroot view agrees on.
func New(cfg Config, separator string, list ListFn, head HeadFn) *Cache {
	if cfg.MaxSubtreeKeys <= 0 {
		cfg.MaxSubtreeKeys = 50000
	}
	if cfg.RecursivePrefixes == nil {
		cfg.RecursivePrefixes = []string{"refs/"}
	}
	c := &Cache{
		ttl:       cfg.TTL,
		cfg:       cfg,
		list:      list,
		head:      head,
		separator: separator,
		clock:     time.Now,
		gens:      map[string]uint64{},
		seen:      map[string]time.Time{},
	}
	roots := normalizeRoots(cfg.RecursivePrefixes)
	c.roots.Store(&roots)
	return c
}

// SetClock overrides the cache's clock. It exists for deterministic tests of
// TTL expiry and the warmer; call it before the cache is in use.
func (c *Cache) SetClock(fn func() time.Time) { c.clock = fn }

// RegisterRoot adds root — a chroot repo root, normalised to a trailing
// separator — to the recursive subtree prefixes, so the whole repo is served
// from one delimiter-less scan instead of a delimited listing per folder (which
// is what collapses git's per-object loose lookups under objects/<xx>/ and its
// per-folder refs enumeration into a single listing). It is a no-op for an empty
// root or one already registered, and is safe for concurrent callers: Chroot
// calls it the first time each repo's storer is built.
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
		// Lost a race with another registrar; reload and retry.
	}
}

// List returns the immediate children of prefix. prefix is a full-canonical key
// prefix: "" for the bucket root, otherwise ending in the separator. A prefix at
// or under a recursive root is synthesised from one cached subtree scan;
// otherwise it is a delimited per-folder listing.
func (c *Cache) List(ctx context.Context, prefix string) ([]Child, error) {
	c.touch(prefix)

	if root, ok := c.recursiveRoot(prefix); ok {
		st, err := c.subtree(ctx, root)
		// A complete subtree answers the folder in memory. On error or a
		// truncated (oversized) subtree, fall through to delimited listing.
		if err == nil && !st.Truncated {
			return Synthesize(st.Objects, prefix), nil
		}
	}

	return c.listFolder(ctx, prefix)
}

// listFolder serves a single delimited folder listing from the cache, filling it
// from the ListFn on a miss (deduped via singleflight).
func (c *Cache) listFolder(ctx context.Context, prefix string) ([]Child, error) {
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

// fillFolder lists prefix via the ListFn, stores the synthesised children, and
// seeds the head cache. Concurrent fills for the same prefix are coalesced; the
// warmer also calls it to force a refresh.
func (c *Cache) fillFolder(ctx context.Context, prefix string, gen uint64) ([]Child, error) {
	v, err, _ := c.sf.Do("L\x00"+prefix, func() (any, error) {
		raw, err := c.list(ctx, prefix, c.separator)
		if err != nil {
			return nil, err
		}
		entries := Synthesize(raw, prefix)
		c.listings.Store(prefix, listingEntry{entries: entries, gen: gen, expires: c.clock().Add(c.ttl)})
		// The listing already carries every file's size and mtime, so warm the
		// head cache from it without a single extra HeadFn call.
		c.seedHeads(prefix, gen, raw)
		return entries, nil
	})
	if err != nil {
		return nil, err
	}
	return v.([]Child), nil
}

// subtree returns the recursive listing of root from the cache, filling it via
// one delimiter-less ListFn scan on a miss (deduped via singleflight).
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

// fillSubtree scans root recursively, stores the result, and (when complete)
// seeds the head cache for every file under it. A scan returning more than
// MaxSubtreeKeys objects is marked truncated and is unsafe for negative lookups.
func (c *Cache) fillSubtree(ctx context.Context, root string, gen uint64) (subtreeData, error) {
	v, err, _ := c.sf.Do("S\x00"+root, func() (any, error) {
		objs, err := c.list(ctx, root, "")
		if err != nil {
			return subtreeData{}, err
		}
		truncated := c.cfg.MaxSubtreeKeys > 0 && len(objs) > c.cfg.MaxSubtreeKeys
		data := subtreeData{Objects: objs, Truncated: truncated}
		c.subtrees.Store(root, subtreeEntry{data: data, gen: gen, expires: c.clock().Add(c.ttl)})
		// A complete subtree seeds the head cache for every file under the root
		// in one shot; a truncated one is untrustworthy, so leave heads to the
		// per-folder fallback path.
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

// recursiveRoot reports the longest configured recursive root at or above prefix.
func (c *Cache) recursiveRoot(prefix string) (string, bool) {
	rp := c.roots.Load()
	if rp == nil {
		return "", false
	}
	for _, r := range *rp { // longest first
		if prefix == r || strings.HasPrefix(prefix, r) {
			return r, true
		}
	}
	return "", false
}

// Synthesize builds the immediate children of prefix from a flat object set: a
// key whose remainder after prefix contains a separator is a child directory
// (deduped), otherwise a child file. Order follows the objects' (lexicographic)
// listing order, dirs reported before files. It works on both a delimited
// listing (common-prefix dirs already carry a trailing separator) and a
// recursive subtree scan (dirs inferred from deeper keys).
func Synthesize(objs []Entry, prefix string) []Child {
	seenDir := map[string]bool{}
	var dirs, files []Child
	for _, o := range objs {
		if !strings.HasPrefix(o.Key, prefix) {
			continue
		}
		rest := o.Key[len(prefix):]
		if rest == "" {
			continue // the prefix's own placeholder object
		}
		if i := strings.IndexByte(rest, '/'); i >= 0 {
			name := rest[:i]
			if name == "" || seenDir[name] {
				continue
			}
			seenDir[name] = true
			dirs = append(dirs, Child{Name: name, IsDir: true})
			continue
		}
		files = append(files, Child{Name: rest, Size: o.Size, Mtime: o.Mtime})
	}
	return append(dirs, files...)
}

// normalizeRoots cleans recursive-prefix config: drops blanks, ensures a
// trailing separator, dedupes, and sorts longest-first so recursiveRoot returns
// the most specific match.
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

// Head returns the object's head metadata, served from the head cache (seeded
// from listings, or filled on demand via the HeadFn). needMeta reports whether
// the caller requires user metadata: when true a listing-seeded entry (size/
// mtime only) is insufficient and a real HeadFn call is issued.
func (c *Cache) Head(ctx context.Context, objKey string, needMeta bool) (HeadData, error) {
	prefix, _ := splitKey(objKey)
	gen := c.gen(prefix)
	if v, ok := c.heads.Load(objKey); ok {
		e := v.(headCacheEntry)
		if e.gen == gen && c.clock().Before(e.expires) && (e.hasMeta || !needMeta) {
			return e.data, nil
		}
	}

	// Miss: dedupe concurrent fills for the same key so only one HeadFn call goes
	// to the backend.
	v, err, _ := c.headSF.Do(objKey, func() (any, error) {
		d, err := c.head(ctx, objKey)
		if err != nil {
			return HeadData{}, err
		}
		c.heads.Store(objKey, headCacheEntry{data: d, gen: gen, expires: c.clock().Add(c.ttl), hasMeta: true})
		return d, nil
	})
	if err != nil {
		return HeadData{}, err
	}
	return v.(HeadData), nil
}

// seedHeads warms the head cache for every file in a freshly-listed folder
// directly from the listing's size/mtime — no HeadFn round-trips. The entries
// are marked metadata-less (hasMeta=false), so a later read that needs user
// metadata still triggers a real HeadFn; a read that doesn't (the common case)
// is served entirely from this seed. raw is the ListFn output; directory
// common-prefixes (Key ending in the separator) are skipped.
func (c *Cache) seedHeads(prefix string, gen uint64, raw []Entry) {
	if c.cfg.DisableHeadPrefetch {
		return
	}
	exp := c.clock().Add(c.ttl)
	for _, e := range raw {
		if e.Key == prefix || strings.HasSuffix(e.Key, c.separator) {
			continue // the prefix placeholder, or a common-prefix directory
		}
		c.heads.Store(e.Key, headCacheEntry{
			data:    HeadData{Size: e.Size, Mtime: e.Mtime},
			gen:     gen,
			expires: exp,
		})
	}
}

// seedSubtreeHeads seeds the head cache for every file in a complete subtree
// scan, the recursive analogue of seedHeads. Each entry is tagged with its own
// parent prefix's generation so per-folder invalidation still applies.
func (c *Cache) seedSubtreeHeads(objs []Entry) {
	if c.cfg.DisableHeadPrefetch {
		return
	}
	exp := c.clock().Add(c.ttl)
	for _, o := range objs {
		prefix, base := splitKey(o.Key)
		if base == "" {
			continue // directory placeholder
		}
		c.heads.Store(o.Key, headCacheEntry{
			data:    HeadData{Size: o.Size, Mtime: o.Mtime},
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

// Invalidate bumps the local generation of prefix and every ancestor up to the
// bucket root, so the next read re-lists. Entries under the old generation are
// simply ignored (and swept at expiry). The ancestor walk is what lets a subtree
// entry (cached under a coarse root) notice a write to any descendant folder — at
// the cost of a broader blast radius: a write also re-lists the coarser folders
// above it on their next read.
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

// ancestorPrefixes returns prefix and every parent prefix up to and including
// the bucket root (""). Each non-root element ends in "/".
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

// RunWarmer refreshes every recently-accessed prefix on each tick — re-listing
// it so a hot entry never lapses into a client-visible miss — then sweeps expired
// entries from all three caches (there is no LRU, so the warmer is what bounds
// their growth). It evicts prefixes unused for longer than IdleTTL. It returns
// when ctx is cancelled; it is a no-op when the refresh interval is non-positive.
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

	// Refresh via the same routing as the read path: prefixes under a recursive
	// root refresh that root's subtree (deduped across siblings), the rest their
	// delimited folder listing.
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

// sweepExpired drops expired entries from all three caches. Stale-generation
// entries that have not yet expired are left; they are never read (generation
// mismatch) and age out here once their TTL passes.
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

// Stats is a snapshot of the cache's counters for export to metrics.
type Stats struct {
	Hits, Misses                          int64
	ListingItems, SubtreeItems, HeadItems int64
}

// Stats snapshots hit/miss counters and resident item counts.
func (c *Cache) Stats() Stats {
	if c == nil {
		return Stats{}
	}
	return Stats{
		Hits:         c.hits.Load(),
		Misses:       c.misses.Load(),
		ListingItems: syncMapLen(&c.listings),
		SubtreeItems: syncMapLen(&c.subtrees),
		HeadItems:    syncMapLen(&c.heads),
	}
}

func syncMapLen(m *sync.Map) int64 {
	var n int64
	m.Range(func(_, _ any) bool { n++; return true })
	return n
}

// splitKey splits a canonical key into its parent prefix and base name. The
// prefix matches the listing convention: "" for a root-level key, otherwise it
// ends in "/".
func splitKey(key string) (prefix, base string) {
	if i := strings.LastIndex(key, "/"); i >= 0 {
		return key[:i+1], key[i+1:]
	}
	return "", key
}
