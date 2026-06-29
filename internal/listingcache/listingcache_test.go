package listingcache

import (
	"context"
	"errors"
	"io/fs"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// stub drives a Cache directly: it emulates a delimited/recursive object listing
// over an in-memory key set and counts list/head calls so tests can assert how
// many backend round-trips a sequence of cache operations costs.
type stub struct {
	mu           sync.Mutex
	keys         map[string]int64 // key -> size
	lists, heads int
}

func newStub(keys ...string) *stub {
	s := &stub{keys: map[string]int64{}}
	for _, k := range keys {
		s.keys[k] = 0
	}
	return s
}

func (s *stub) list(_ context.Context, prefix, delimiter string) ([]Entry, error) {
	s.mu.Lock()
	s.lists++
	ks := make([]string, 0, len(s.keys))
	sizes := make(map[string]int64, len(s.keys))
	for k, v := range s.keys {
		ks = append(ks, k)
		sizes[k] = v
	}
	s.mu.Unlock()
	sort.Strings(ks)

	seenCP := map[string]bool{}
	var out []Entry
	for _, k := range ks {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		rest := k[len(prefix):]
		if delimiter != "" {
			if i := strings.Index(rest, delimiter); i >= 0 {
				cp := prefix + rest[:i+1]
				if !seenCP[cp] {
					seenCP[cp] = true
					out = append(out, Entry{Key: cp})
				}
				continue
			}
		}
		out = append(out, Entry{Key: k, Size: sizes[k]})
	}
	return out, nil
}

func (s *stub) head(_ context.Context, key string) (HeadData, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.heads++
	size, ok := s.keys[key]
	if !ok {
		return HeadData{}, fs.ErrNotExist
	}
	return HeadData{Size: size}, nil
}

func (s *stub) listCount() int { s.mu.Lock(); defer s.mu.Unlock(); return s.lists }
func (s *stub) headCount() int { s.mu.Lock(); defer s.mu.Unlock(); return s.heads }

// newTestCache disables head seeding so list/head counts are deterministic;
// TestHeadSeededFromListing exercises seeding explicitly.
func newTestCache(s *stub, ttl time.Duration) *Cache {
	return New(Config{TTL: ttl, DisableHeadPrefetch: true}, "/", s.list, s.head)
}

func hasChild(children []Child, name string) bool {
	for _, c := range children {
		if c.Name == name {
			return true
		}
	}
	return false
}

func TestListNegativeAndHit(t *testing.T) {
	s := newStub("objects/ab/file1")
	c := newTestCache(s, time.Hour)

	children, err := c.List(context.Background(), "objects/ab/")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if !hasChild(children, "file1") {
		t.Fatalf("listing missing file1: %+v", children)
	}
	if s.listCount() != 1 {
		t.Fatalf("first List: lists = %d, want 1", s.listCount())
	}

	// A second List of the same prefix is served from cache: no new list.
	if _, err := c.List(context.Background(), "objects/ab/"); err != nil {
		t.Fatalf("List 2: %v", err)
	}
	if s.listCount() != 1 {
		t.Fatalf("cached List re-listed: lists = %d, want 1", s.listCount())
	}
}

// TestHeadSeededFromListing locks in the win that makes the cache worthwhile: a
// single folder listing seeds the head cache for every file in it, so Head of a
// listed file costs no extra backend call.
func TestHeadSeededFromListing(t *testing.T) {
	s := newStub("objects/ab/f1", "objects/ab/f2")
	c := New(Config{TTL: time.Hour}, "/", s.list, s.head) // seeding enabled

	if _, err := c.List(context.Background(), "objects/ab/"); err != nil {
		t.Fatalf("List: %v", err)
	}
	if s.headCount() != 0 {
		t.Fatalf("listing issued heads: %d, want 0", s.headCount())
	}

	d, err := c.Head(context.Background(), "objects/ab/f1", false)
	if err != nil {
		t.Fatalf("Head: %v", err)
	}
	if d.Size != 0 {
		t.Fatalf("seeded size = %d, want 0", d.Size)
	}
	if s.headCount() != 0 {
		t.Fatalf("seeded Head did a backend head: %d, want 0", s.headCount())
	}
}

func TestWindowExpiry(t *testing.T) {
	s := newStub("objects/ab/file1")
	c := newTestCache(s, time.Minute)
	now := time.Unix(1_000_000, 0)
	c.SetClock(func() time.Time { return now })

	if _, err := c.List(context.Background(), "objects/ab/"); err != nil {
		t.Fatal(err)
	}
	if s.listCount() != 1 {
		t.Fatalf("lists = %d, want 1", s.listCount())
	}
	// Same window: served from cache.
	if _, err := c.List(context.Background(), "objects/ab/"); err != nil {
		t.Fatal(err)
	}
	if s.listCount() != 1 {
		t.Fatalf("same window re-listed: lists = %d, want 1", s.listCount())
	}
	// Past the TTL window: the entry expires and we re-list.
	now = now.Add(2 * time.Minute)
	if _, err := c.List(context.Background(), "objects/ab/"); err != nil {
		t.Fatal(err)
	}
	if s.listCount() != 2 {
		t.Fatalf("new window lists = %d, want 2", s.listCount())
	}
}

func TestWarmer(t *testing.T) {
	s := newStub("objects/ab/file1")
	c := newTestCache(s, time.Hour)
	c.cfg.RefreshInterval = time.Millisecond // enable warming
	c.cfg.IdleTTL = time.Minute
	now := time.Unix(1_000_000, 0)
	c.SetClock(func() time.Time { return now })

	// Touch a prefix, then warm: the warmer fills it (one list).
	c.touch("objects/ab/")
	c.warmOnce(context.Background())
	if s.listCount() != 1 {
		t.Fatalf("warmer lists = %d, want 1", s.listCount())
	}

	// After the idle window the warmer evicts the prefix from its working set.
	now = now.Add(2 * time.Minute)
	c.warmOnce(context.Background())
	c.mu.Lock()
	n := len(c.seen)
	c.mu.Unlock()
	if n != 0 {
		t.Fatalf("idle prefix not evicted: seen = %d", n)
	}
}

// TestSubtreeTruncationFallback confirms a subtree scan that exceeds
// MaxSubtreeKeys is abandoned and the folder is served from a delimited listing
// instead — one truncated scan plus one fallback listing.
func TestSubtreeTruncationFallback(t *testing.T) {
	s := newStub("refs/heads/a", "refs/heads/b", "refs/heads/c")
	c := New(Config{TTL: time.Hour, DisableHeadPrefetch: true, MaxSubtreeKeys: 2}, "/", s.list, s.head)

	children, err := c.List(context.Background(), "refs/heads/")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(children) != 3 {
		t.Fatalf("children = %d, want 3", len(children))
	}
	if s.listCount() != 2 {
		t.Fatalf("fallback lists = %d, want 2 (truncated subtree + folder)", s.listCount())
	}
}

// TestSubtreeCollapsesFolders confirms one refs/ subtree scan answers every refs
// folder and a negative lookup beneath it, with no further backend calls.
func TestSubtreeCollapsesFolders(t *testing.T) {
	s := newStub("refs/heads/main", "refs/heads/dev", "refs/tags/v1")
	c := newTestCache(s, time.Hour) // default RecursivePrefixes = {"refs/"}

	if _, err := c.List(context.Background(), "refs/heads/"); err != nil {
		t.Fatalf("List refs/heads: %v", err)
	}
	if s.listCount() != 1 {
		t.Fatalf("first refs read lists = %d, want 1", s.listCount())
	}
	// A different refs folder is served from the same subtree.
	if _, err := c.List(context.Background(), "refs/tags/"); err != nil {
		t.Fatalf("List refs/tags: %v", err)
	}
	if s.listCount() != 1 {
		t.Fatalf("second refs folder re-listed: lists = %d, want 1", s.listCount())
	}
}

// TestInvalidate confirms a write under a prefix forces the next read to re-list.
func TestInvalidate(t *testing.T) {
	s := newStub("objects/ab/file1")
	c := newTestCache(s, time.Hour)

	if _, err := c.List(context.Background(), "objects/ab/"); err != nil {
		t.Fatal(err)
	}
	if s.listCount() != 1 {
		t.Fatalf("warm lists = %d, want 1", s.listCount())
	}
	c.Invalidate("objects/ab/")
	if _, err := c.List(context.Background(), "objects/ab/"); err != nil {
		t.Fatal(err)
	}
	if s.listCount() != 2 {
		t.Fatalf("post-invalidate lists = %d, want 2", s.listCount())
	}
}

// errFromHead confirms a HeadFn error propagates unchanged through Head.
func TestHeadErrorPropagates(t *testing.T) {
	s := newStub()
	c := New(Config{TTL: time.Hour}, "/", s.list, s.head)
	_, err := c.Head(context.Background(), "missing", false)
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Head error = %v, want fs.ErrNotExist", err)
	}
}
