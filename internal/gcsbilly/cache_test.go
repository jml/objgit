package gcsbilly_test

import (
	"bytes"
	"sync"
	"testing"
	"time"

	"github.com/tigrisdata/objgit/internal/gcsbilly"
	"github.com/tigrisdata/objgit/internal/packcache"
)

// opCounter counts GCS operations seen through the package metrics observer, so a
// test can assert how many backend round-trips a sequence of operations costs.
type opCounter struct {
	mu     sync.Mutex
	counts map[string]int
}

func installCounter(t *testing.T) *opCounter {
	t.Helper()
	c := &opCounter{counts: map[string]int{}}
	gcsbilly.SetMetricsObserver(func(op string, _ time.Duration, _ error) {
		c.mu.Lock()
		c.counts[op]++
		c.mu.Unlock()
	})
	t.Cleanup(func() { gcsbilly.SetMetricsObserver(nil) })
	return c
}

func (c *opCounter) get(op string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.counts[op]
}

func (c *opCounter) total() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, v := range c.counts {
		n += v
	}
	return n
}

// TestMetricsObserver confirms the observer hook fires for the GCS API calls a
// write+read makes, so main.go can route them into Prometheus.
func TestMetricsObserver(t *testing.T) {
	counter := installCounter(t)
	fsys := newTestFS(t)

	writeFile(t, fsys, "file", []byte("data"))
	if counter.get("Write") == 0 {
		t.Errorf("no Write observed: %v", counter.counts)
	}
	readFile(t, fsys, "file")
	if counter.total() < 2 {
		t.Errorf("observer saw %d ops, want at least 2", counter.total())
	}
}

// TestPackCacheServesFromDisk confirms a .pack file opened twice is downloaded
// from GCS exactly once: the second open is served from the local cache.
func TestPackCacheServesFromDisk(t *testing.T) {
	pc, err := packcache.NewPackCache(t.TempDir(), 0)
	if err != nil {
		t.Fatalf("NewPackCache: %v", err)
	}
	t.Cleanup(func() { pc.Cleanup() })

	counter := installCounter(t)
	fsys := newTestFS(t, gcsbilly.WithPackCache(pc))

	want := bytes.Repeat([]byte("PACK"), 4096)
	writeFile(t, fsys, "objects/pack/pack-abc.pack", want)

	for i := 0; i < 3; i++ {
		got := readFile(t, fsys, "objects/pack/pack-abc.pack")
		if !bytes.Equal(got, want) {
			t.Fatalf("open %d: bytes mismatch", i)
		}
	}
	// The pack body is fetched (NewReader) exactly once across the three opens.
	if n := counter.get("NewReader"); n != 1 {
		t.Errorf("NewReader called %d times across 3 opens, want 1", n)
	}
}

// TestListingCacheServesFromMemory confirms a second ReadDir of the same prefix
// within the TTL issues no new GCS list.
func TestListingCacheServesFromMemory(t *testing.T) {
	server := newServer(t)
	cache := gcsbilly.NewListingCache(gcsbilly.CacheConfig{TTL: time.Hour}, server.Client(), testBucket, "/")
	counter := installCounter(t)
	fsys, err := gcsbilly.NewWithClient(server.Client(), testBucket, gcsbilly.WithListingCache(cache))
	if err != nil {
		t.Fatalf("NewWithClient: %v", err)
	}

	writeFile(t, fsys, "objects/ab/file1", []byte("x"))

	if _, err := fsys.ReadDir("objects/ab"); err != nil {
		t.Fatalf("ReadDir 1: %v", err)
	}
	lists := counter.get("List")
	if lists == 0 {
		t.Fatal("first ReadDir issued no List")
	}

	if _, err := fsys.ReadDir("objects/ab"); err != nil {
		t.Fatalf("ReadDir 2: %v", err)
	}
	if got := counter.get("List"); got != lists {
		t.Errorf("second ReadDir re-listed: List %d -> %d, want unchanged", lists, got)
	}
}
