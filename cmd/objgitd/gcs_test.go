package main

import (
	"context"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/fsouza/fake-gcs-server/fakestorage"
	"github.com/go-git/go-billy/v6"
	"github.com/go-git/go-git/v6/plumbing/transport"
	"github.com/tigrisdata/objgit/internal/auth"
	"github.com/tigrisdata/objgit/internal/gcsbilly"
	"github.com/tigrisdata/objgit/internal/packcache"
)

// newGCSFilesystem returns a production-like GCS-backed filesystem (listing cache
// + pack cache) over an in-process fake-gcs-server. This exercises the full
// gcsbilly stack — TempFile/Rename pack promotion, lazy reads, listing/pack
// caches — under real go-git pack flows, which fake unit tests can't reach.
func newGCSFilesystem(t *testing.T) billy.Filesystem {
	t.Helper()
	server, err := fakestorage.NewServerWithOptions(fakestorage.Options{
		Scheme: "http",
		Host:   "127.0.0.1",
		Port:   0,
	})
	if err != nil {
		t.Fatalf("fake-gcs-server: %v", err)
	}
	t.Cleanup(server.Stop)
	const bucket = "objgit-e2e"
	server.CreateBucketWithOpts(fakestorage.CreateBucketOpts{Name: bucket})

	pc, err := packcache.NewPackCache(t.TempDir(), 0)
	if err != nil {
		t.Fatalf("NewPackCache: %v", err)
	}
	t.Cleanup(func() { pc.Cleanup() })

	cache := gcsbilly.NewListingCache(gcsbilly.CacheConfig{TTL: time.Hour}, server.Client(), bucket, "/")
	fs, err := gcsbilly.NewWithClient(server.Client(), bucket,
		gcsbilly.WithListingCache(cache),
		gcsbilly.WithPackCache(pc),
	)
	if err != nil {
		t.Fatalf("gcsbilly.NewWithClient: %v", err)
	}
	return fs
}

// TestSmartHTTP_GCS drives a real git client through the smart-HTTP handler
// backed by GCS (fake-gcs-server): push creates the repo on demand, and a clone
// round-trips the same content. This is the integration test that proves the GCS
// backend handles real pack writes and reads end to end.
func TestSmartHTTP_GCS(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not installed")
	}

	fs := newGCSFilesystem(t)
	ts := httptest.NewServer(&daemon{
		fs:     fs,
		loader: transport.NewFilesystemLoader(fs, false),
		authz:  auth.AllowAnonymous{AllowWrite: true},
	})
	t.Cleanup(ts.Close)
	remote := ts.URL + "/test.git"

	// Seed a repo with real content (a blob, tree, and commit) so the push
	// produces a non-trivial pack.
	work := t.TempDir()
	runGit(t, work, "init", "-b", "main")
	runGit(t, work, "config", "user.email", "test@example.com")
	runGit(t, work, "config", "user.name", "Test")
	writeFile(t, filepath.Join(work, "README.md"), "hello from gcs\n")
	runGit(t, work, "add", ".")
	runGit(t, work, "commit", "-m", "initial")
	srcHead := strings.TrimSpace(runGit(t, work, "rev-parse", "HEAD"))

	if out, err := tryGit(work, "push", remote, "main"); err != nil {
		t.Fatalf("push failed: %v\n%s", err, out)
	}

	// The bare repo must now exist in the bucket.
	if _, err := fs.Stat("/test.git/config"); err != nil {
		t.Fatalf("repo not created on push: %v", err)
	}

	dst := t.TempDir()
	if out, err := tryGit(dst, "clone", remote, "cloned"); err != nil {
		t.Fatalf("clone failed: %v\n%s", err, out)
	}
	cloned := filepath.Join(dst, "cloned")
	gotHead := strings.TrimSpace(runGit(t, cloned, "rev-parse", "HEAD"))
	if gotHead != srcHead {
		t.Errorf("cloned HEAD %q != pushed HEAD %q", gotHead, srcHead)
	}
	if got := readWorktreeFile(t, filepath.Join(cloned, "README.md")); got != "hello from gcs\n" {
		t.Errorf("cloned README.md = %q, want %q", got, "hello from gcs\n")
	}

	// A second push of a new commit must also land and clone.
	writeFile(t, filepath.Join(work, "second.txt"), "more content\n")
	runGit(t, work, "add", ".")
	runGit(t, work, "commit", "-m", "second")
	head2 := strings.TrimSpace(runGit(t, work, "rev-parse", "HEAD"))
	if out, err := tryGit(work, "push", remote, "main"); err != nil {
		t.Fatalf("second push failed: %v\n%s", err, out)
	}
	dst2 := t.TempDir()
	if out, err := tryGit(dst2, "clone", remote, "cloned2"); err != nil {
		t.Fatalf("second clone failed: %v\n%s", err, out)
	}
	if got := strings.TrimSpace(runGit(t, filepath.Join(dst2, "cloned2"), "rev-parse", "HEAD")); got != head2 {
		t.Errorf("second clone HEAD %q != %q", got, head2)
	}
}

// TestSmartHTTP_GCSRealBucket runs the same push/clone round-trip against a real
// GCS bucket, exercising the real network, auth (Application Default
// Credentials), and pack format that fake-gcs-server can't. It is gated on
// OBJGIT_GCS_TEST_BUCKET and skipped otherwise. The test writes under a unique
// prefix but does not clean the bucket; point it at a scratch bucket.
func TestSmartHTTP_GCSRealBucket(t *testing.T) {
	bucket := os.Getenv("OBJGIT_GCS_TEST_BUCKET")
	if bucket == "" {
		t.Skip("set OBJGIT_GCS_TEST_BUCKET to run the real-GCS integration test")
	}
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not installed")
	}

	fs, err := gcsbilly.New(context.Background(), bucket)
	if err != nil {
		t.Fatalf("gcsbilly.New: %v", err)
	}
	ts := httptest.NewServer(&daemon{
		fs:     fs,
		loader: transport.NewFilesystemLoader(fs, false),
		authz:  auth.AllowAnonymous{AllowWrite: true},
	})
	t.Cleanup(ts.Close)

	// A unique repo name so repeat runs don't collide.
	repo := "objgit-realtest-" + strings.ReplaceAll(t.Name(), "/", "-")
	remote := ts.URL + "/" + repo + ".git"

	work := seedRepo(t)
	srcHead := strings.TrimSpace(runGit(t, work, "rev-parse", "HEAD"))
	if out, err := tryGit(work, "push", remote, "main"); err != nil {
		t.Fatalf("push failed: %v\n%s", err, out)
	}
	dst := t.TempDir()
	if out, err := tryGit(dst, "clone", remote, "cloned"); err != nil {
		t.Fatalf("clone failed: %v\n%s", err, out)
	}
	if got := strings.TrimSpace(runGit(t, filepath.Join(dst, "cloned"), "rev-parse", "HEAD")); got != srcHead {
		t.Errorf("cloned HEAD %q != pushed HEAD %q", got, srcHead)
	}
}

// readWorktreeFile reads a file from the local filesystem (a cloned worktree),
// distinct from the billy writeFile helper used elsewhere in these tests.
func readWorktreeFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %q: %v", path, err)
	}
	return string(b)
}
