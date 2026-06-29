package gcsbilly_test

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"testing"

	"github.com/fsouza/fake-gcs-server/fakestorage"
	"github.com/go-git/go-billy/v6"
	"github.com/tigrisdata/objgit/internal/gcsbilly"
)

const testBucket = "test-bucket"

// newServer spins up an in-process fake-gcs-server with the test bucket created.
// The server is torn down when the test ends.
func newServer(t *testing.T) *fakestorage.Server {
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
	server.CreateBucketWithOpts(fakestorage.CreateBucketOpts{Name: testBucket})
	return server
}

// newTestFS returns a GCS-backed billy.Filesystem pointed at a fresh fake server.
func newTestFS(t *testing.T, opts ...gcsbilly.Option) billy.Filesystem {
	t.Helper()
	fsys, err := gcsbilly.NewWithClient(newServer(t).Client(), testBucket, opts...)
	if err != nil {
		t.Fatalf("NewWithClient: %v", err)
	}
	return fsys
}

func writeFile(t *testing.T, fsys billy.Filesystem, name string, data []byte) {
	t.Helper()
	f, err := fsys.Create(name)
	if err != nil {
		t.Fatalf("Create(%q): %v", name, err)
	}
	if _, err := f.Write(data); err != nil {
		t.Fatalf("Write(%q): %v", name, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close(%q): %v", name, err)
	}
}

func readFile(t *testing.T, fsys billy.Filesystem, name string) []byte {
	t.Helper()
	f, err := fsys.Open(name)
	if err != nil {
		t.Fatalf("Open(%q): %v", name, err)
	}
	defer f.Close()
	b, err := io.ReadAll(f)
	if err != nil {
		t.Fatalf("ReadAll(%q): %v", name, err)
	}
	return b
}

// TestNewSmoke establishes the fake-gcs-server harness and the basic FS shape.
func TestNewSmoke(t *testing.T) {
	fsys := newTestFS(t)
	if got := billy.Capabilities(fsys); got&billy.WriteCapability == 0 || got&billy.ReadCapability == 0 {
		t.Errorf("Capabilities = %b, want read+write", got)
	}
	if got := fsys.Join("a", "b", "c"); got != "a/b/c" {
		t.Errorf("Join = %q, want a/b/c", got)
	}
	if _, ok := fsys.(billy.Filesystem); !ok {
		t.Fatal("FS does not satisfy billy.Filesystem")
	}
}

// TestWriteThenRead is the core round-trip: a file written through Create is
// readable through Open with the same bytes.
func TestWriteThenRead(t *testing.T) {
	fsys := newTestFS(t)
	want := []byte("hello, gcs\n")
	writeFile(t, fsys, "refs/heads/main", want)
	if got := readFile(t, fsys, "refs/heads/main"); !bytes.Equal(got, want) {
		t.Errorf("read %q, want %q", got, want)
	}
}

// TestOpenMissing confirms a missing object reports fs.ErrNotExist so go-git can
// distinguish absence from a hard failure.
func TestOpenMissing(t *testing.T) {
	fsys := newTestFS(t)
	if _, err := fsys.Open("does/not/exist"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("Open missing: err = %v, want fs.ErrNotExist", err)
	}
}

func TestStat(t *testing.T) {
	fsys := newTestFS(t)
	writeFile(t, fsys, "objects/ab/file", bytes.Repeat([]byte("x"), 42))

	fi, err := fsys.Stat("objects/ab/file")
	if err != nil {
		t.Fatalf("Stat file: %v", err)
	}
	if fi.IsDir() {
		t.Error("Stat file: reported a directory")
	}
	if fi.Size() != 42 {
		t.Errorf("Stat size = %d, want 42", fi.Size())
	}

	// A prefix with objects beneath it stats as a directory.
	di, err := fsys.Stat("objects/ab")
	if err != nil {
		t.Fatalf("Stat dir: %v", err)
	}
	if !di.IsDir() {
		t.Error("Stat dir: not a directory")
	}

	if _, err := fsys.Stat("objects/ab/missing"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("Stat missing: err = %v, want fs.ErrNotExist", err)
	}
}

func TestReadDir(t *testing.T) {
	fsys := newTestFS(t)
	writeFile(t, fsys, "refs/heads/main", []byte("a"))
	writeFile(t, fsys, "refs/heads/dev", []byte("b"))
	writeFile(t, fsys, "refs/tags/v1", []byte("c"))

	entries, err := fsys.ReadDir("refs")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	names := map[string]bool{}
	for _, e := range entries {
		names[e.Name()] = e.IsDir()
	}
	if !names["heads"] || !names["tags"] {
		t.Fatalf("ReadDir refs = %v, want dirs heads and tags", names)
	}

	heads, err := fsys.ReadDir("refs/heads")
	if err != nil {
		t.Fatalf("ReadDir heads: %v", err)
	}
	if len(heads) != 2 {
		t.Errorf("refs/heads entries = %d, want 2", len(heads))
	}
}

// TestReadAt covers the random-access path go-git uses to seek around files.
func TestReadAt(t *testing.T) {
	fsys := newTestFS(t)
	data := []byte("0123456789abcdef")
	writeFile(t, fsys, "blob", data)

	f, err := fsys.Open("blob")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()

	buf := make([]byte, 4)
	if _, err := f.ReadAt(buf, 3); err != nil && err != io.EOF {
		t.Fatalf("ReadAt: %v", err)
	}
	if string(buf) != "3456" {
		t.Errorf("ReadAt = %q, want 3456", buf)
	}
	if n, err := f.ReadAt(make([]byte, 4), 100); !errors.Is(err, io.EOF) || n != 0 {
		t.Errorf("ReadAt past end: n=%d err=%v, want (0, io.EOF)", n, err)
	}
}

// TestSeekEnd confirms SeekEnd resolves the object size.
func TestSeekEnd(t *testing.T) {
	fsys := newTestFS(t)
	data := []byte("abcdefghij")
	writeFile(t, fsys, "blob", data)

	f, err := fsys.Open("blob")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()
	pos, err := f.Seek(-3, io.SeekEnd)
	if err != nil {
		t.Fatalf("Seek: %v", err)
	}
	if pos != int64(len(data)-3) {
		t.Fatalf("Seek pos = %d, want %d", pos, len(data)-3)
	}
	rest, err := io.ReadAll(f)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(rest) != "hij" {
		t.Errorf("read after SeekEnd = %q, want hij", rest)
	}
}

func TestRemove(t *testing.T) {
	fsys := newTestFS(t)
	writeFile(t, fsys, "doomed", []byte("bye"))
	if err := fsys.Remove("doomed"); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if _, err := fsys.Stat("doomed"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("Stat after Remove: err = %v, want fs.ErrNotExist", err)
	}
	// Removing a missing object is idempotent.
	if err := fsys.Remove("never-existed"); err != nil {
		t.Errorf("Remove missing: %v", err)
	}
}

// TestRenameObject exercises the move path. fake-gcs-server panics on the atomic
// Move, so this also validates the copy+delete fallback (with recover()).
func TestRenameObject(t *testing.T) {
	fsys := newTestFS(t)
	writeFile(t, fsys, "src", []byte("payload"))
	if err := fsys.Rename("src", "dst"); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if got := readFile(t, fsys, "dst"); string(got) != "payload" {
		t.Errorf("dst = %q, want payload", got)
	}
	if _, err := fsys.Stat("src"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("src after rename: err = %v, want fs.ErrNotExist", err)
	}
}

// TestTempFileReadWhileWrite locks in the read-while-write semantics go-git's
// streaming PackWriter relies on, then promotes the temp to a final object via
// Rename — the pack upload path.
func TestTempFileReadWhileWrite(t *testing.T) {
	fsys := newTestFS(t)
	fw, err := fsys.TempFile("objects/pack", "tmp_pack_")
	if err != nil {
		t.Fatalf("TempFile: %v", err)
	}
	fr, err := fsys.Open(fw.Name())
	if err != nil {
		t.Fatalf("Open temp: %v", err)
	}

	if _, err := fw.Write([]byte("part1")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	buf := make([]byte, 5)
	if n, err := fr.Read(buf); err != nil || n != 5 {
		t.Fatalf("Read: n=%d err=%v", n, err)
	}
	if string(buf) != "part1" {
		t.Errorf("read %q, want part1", buf)
	}
	// At the current end, Read returns io.EOF (not "not found").
	if n, err := fr.Read(buf); !errors.Is(err, io.EOF) || n != 0 {
		t.Fatalf("Read at end: n=%d err=%v, want (0, io.EOF)", n, err)
	}
	fr.Close()

	// Rename promotes the buffer to a final object.
	if err := fsys.Rename(fw.Name(), "objects/pack/pack-deadbeef.pack"); err != nil {
		t.Fatalf("Rename temp: %v", err)
	}
	if got := readFile(t, fsys, "objects/pack/pack-deadbeef.pack"); string(got) != "part1" {
		t.Errorf("promoted pack = %q, want part1", got)
	}
}

func TestChroot(t *testing.T) {
	fsys := newTestFS(t)
	repo, err := fsys.Chroot("myrepo.git")
	if err != nil {
		t.Fatalf("Chroot: %v", err)
	}
	if repo.Root() != "myrepo.git" {
		t.Errorf("Root = %q, want myrepo.git", repo.Root())
	}

	writeFile(t, repo, "HEAD", []byte("ref: refs/heads/main\n"))
	// The same bytes are visible through the root view at the prefixed path.
	if got := readFile(t, fsys, "myrepo.git/HEAD"); string(got) != "ref: refs/heads/main\n" {
		t.Errorf("root view HEAD = %q", got)
	}
}

func TestMkdirAll(t *testing.T) {
	fsys := newTestFS(t)
	if err := fsys.MkdirAll("objects/pack", 0755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	fi, err := fsys.Stat("objects/pack")
	if err != nil {
		t.Fatalf("Stat after MkdirAll: %v", err)
	}
	if !fi.IsDir() {
		t.Error("MkdirAll target is not a directory")
	}
}
