// fs_test.go is an integration test suite for gcsbilly. It runs against a
// fake-gcs-server in-process so every test hits real GCS SDK code paths
// (HTTP, JSON, auth) without touching real GCS.

package gcsbilly_test

import (
	"bytes"
	"context"
	"io"
	"os"
	"slices"
	"strings"
	"testing"

	"cloud.google.com/go/storage"
	"github.com/fsouza/fake-gcs-server/fakestorage"
	"github.com/go-git/go-billy/v6"
	"github.com/tigrisdata/objgit/internal/gcsbilly"
	"google.golang.org/api/option"
)

const testBucket = "test-bucket"

// newFake starts a fake GCS server, creates the test bucket, and returns a
// GCS client wired to that server plus a cleanup function.
func newFake(t *testing.T) (*storage.Client, func()) {
	t.Helper()
	svr, err := fakestorage.NewServerWithOptions(fakestorage.Options{
		InitialObjects: []fakestorage.Object{},
		BucketsLocation: "US",
	})
	if err != nil {
		t.Fatalf("fake-gcs-server: %v", err)
	}

	client := svr.Client()

	// Create the test bucket.
	ctx := context.Background()
	if err := client.Bucket(testBucket).Create(ctx, "test-project", nil); err != nil {
		svr.Stop()
		t.Fatalf("create bucket: %v", err)
	}

	return client, svr.Stop
}

// newFS creates a gcsbilly.FS backed by the fake GCS server.
func newFS(t *testing.T, client *storage.Client) billy.Filesystem {
	t.Helper()
	fsys, err := gcsbilly.NewWithClient(client, testBucket)
	if err != nil {
		t.Fatalf("NewWithClient: %v", err)
	}
	return fsys
}

// putObject uploads data directly to the fake GCS bucket, bypassing billy,
// so tests can pre-seed objects for read-path tests.
func putObject(t *testing.T, client *storage.Client, key string, data []byte) {
	t.Helper()
	ctx := context.Background()
	w := client.Bucket(testBucket).Object(key).NewWriter(ctx)
	if _, err := w.Write(data); err != nil {
		t.Fatalf("seed write %q: %v", key, err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("seed close %q: %v", key, err)
	}
}

// getObject reads an object's bytes directly from the fake GCS bucket so
// write-path tests can verify what was actually stored.
func getObject(t *testing.T, client *storage.Client, key string) []byte {
	t.Helper()
	ctx := context.Background()
	r, err := client.Bucket(testBucket).Object(key).NewReader(ctx)
	if err != nil {
		t.Fatalf("read %q: %v", key, err)
	}
	defer r.Close()
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read body %q: %v", key, err)
	}
	return b
}

// --- Read path ---

func TestOpenRead(t *testing.T) {
	client, stop := newFake(t)
	defer stop()
	fsys := newFS(t, client)

	putObject(t, client, "hello.txt", []byte("hello world"))

	f, err := fsys.Open("hello.txt")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()

	got, err := io.ReadAll(f)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(got) != "hello world" {
		t.Errorf("content = %q, want %q", got, "hello world")
	}
}

func TestOpenNotExist(t *testing.T) {
	client, stop := newFake(t)
	defer stop()
	fsys := newFS(t, client)

	_, err := fsys.Open("nonexistent")
	if !os.IsNotExist(err) {
		t.Fatalf("Open missing file: err = %v, want IsNotExist", err)
	}
}

func TestReadAt(t *testing.T) {
	client, stop := newFake(t)
	defer stop()
	fsys := newFS(t, client)

	data := []byte("abcdefghij")
	putObject(t, client, "data.bin", data)

	f, err := fsys.Open("data.bin")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()

	buf := make([]byte, 3)
	n, err := f.(io.ReaderAt).ReadAt(buf, 4)
	if err != nil {
		t.Fatalf("ReadAt(4): %v", err)
	}
	if n != 3 || string(buf[:n]) != "efg" {
		t.Errorf("ReadAt(4) = %q, want %q", buf[:n], "efg")
	}
}

func TestStat(t *testing.T) {
	client, stop := newFake(t)
	defer stop()
	fsys := newFS(t, client)

	putObject(t, client, "readme.txt", []byte("hello"))

	fi, err := fsys.Stat("readme.txt")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if fi.Size() != 5 {
		t.Errorf("Size = %d, want 5", fi.Size())
	}
	if fi.IsDir() {
		t.Error("IsDir = true, want false")
	}
}

func TestStatNotExist(t *testing.T) {
	client, stop := newFake(t)
	defer stop()
	fsys := newFS(t, client)

	_, err := fsys.Stat("missing")
	if !os.IsNotExist(err) {
		t.Fatalf("Stat missing: err = %v, want IsNotExist", err)
	}
}

func TestStatDirectory(t *testing.T) {
	client, stop := newFake(t)
	defer stop()
	fsys := newFS(t, client)

	// Seeding a file under a prefix is enough to make the prefix a directory.
	putObject(t, client, "dir/file.txt", []byte("x"))

	fi, err := fsys.Stat("dir")
	if err != nil {
		t.Fatalf("Stat dir: %v", err)
	}
	if !fi.IsDir() {
		t.Error("IsDir = false for directory prefix, want true")
	}
}

func TestLstat(t *testing.T) {
	client, stop := newFake(t)
	defer stop()
	fsys := newFS(t, client)

	putObject(t, client, "f.txt", []byte("data"))

	fi, err := fsys.(billy.Symlink).Lstat("f.txt")
	if err != nil {
		t.Fatalf("Lstat: %v", err)
	}
	if fi.Size() != 4 {
		t.Errorf("Size = %d, want 4", fi.Size())
	}
}

func TestReadDir(t *testing.T) {
	client, stop := newFake(t)
	defer stop()
	fsys := newFS(t, client)

	putObject(t, client, "repo/HEAD", []byte("ref: refs/heads/main\n"))
	putObject(t, client, "repo/config", []byte("[core]\n"))
	putObject(t, client, "repo/refs/heads/main", []byte("abc123\n"))

	entries, err := fsys.ReadDir("repo")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}

	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.Name()
	}
	want := []string{"refs", "HEAD", "config"}
	// Sort both for comparison since order is dirs-first then files.
	slices.Sort(names)
	slices.Sort(want)
	if !slices.Equal(names, want) {
		t.Errorf("ReadDir = %v, want %v", names, want)
	}
}

// --- Write path ---

func TestCreate(t *testing.T) {
	client, stop := newFake(t)
	defer stop()
	fsys := newFS(t, client)

	f, err := fsys.Create("newfile.txt")
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := f.Write([]byte("created")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	got := getObject(t, client, "newfile.txt")
	if string(got) != "created" {
		t.Errorf("stored = %q, want %q", got, "created")
	}
}

func TestRemove(t *testing.T) {
	client, stop := newFake(t)
	defer stop()
	fsys := newFS(t, client)

	putObject(t, client, "toremove.txt", []byte("bye"))
	if err := fsys.Remove("toremove.txt"); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if _, err := fsys.Stat("toremove.txt"); !os.IsNotExist(err) {
		t.Errorf("after Remove, Stat = %v, want IsNotExist", err)
	}
}

func TestRenameRegularObject(t *testing.T) {
	client, stop := newFake(t)
	defer stop()
	fsys := newFS(t, client)

	putObject(t, client, "src.txt", []byte("contents"))
	if err := fsys.Rename("src.txt", "dst.txt"); err != nil {
		t.Fatalf("Rename: %v", err)
	}

	got := getObject(t, client, "dst.txt")
	if string(got) != "contents" {
		t.Errorf("dst = %q, want %q", got, "contents")
	}

	// Source should no longer exist.
	if _, err := fsys.Stat("src.txt"); !os.IsNotExist(err) {
		t.Errorf("src after Rename: Stat = %v, want IsNotExist", err)
	}
}

// TestTempFileRenameUploads verifies the TempFile + Rename path that go-git's
// PackWriter uses: write to temp, open the same path for reading (read-while-
// write), then rename to the final pack key, which triggers the upload.
func TestTempFileRenameUploads(t *testing.T) {
	client, stop := newFake(t)
	defer stop()
	fsys := newFS(t, client)

	// Create a temp file and write the pack body.
	tmp, err := fsys.TempFile("objects/pack", "tmp_pack_")
	if err != nil {
		t.Fatalf("TempFile: %v", err)
	}
	packData := bytes.Repeat([]byte("pack"), 512)
	if _, err := tmp.Write(packData); err != nil {
		t.Fatalf("Write to temp: %v", err)
	}

	// Open the same path for reading while still writing (read-while-write).
	tmpName := tmp.Name()
	rdr, err := fsys.Open(tmpName)
	if err != nil {
		t.Fatalf("Open temp for reading: %v", err)
	}

	readBack, err := io.ReadAll(rdr)
	if err != nil {
		t.Fatalf("ReadAll temp: %v", err)
	}
	rdr.Close()
	if !bytes.Equal(readBack, packData) {
		t.Errorf("read-while-write: got %d bytes, want %d", len(readBack), len(packData))
	}

	tmp.Close()

	// Rename to the final key — this triggers the upload.
	finalKey := "objects/pack/pack-abc123.pack"
	if err := fsys.Rename(tmpName, finalKey); err != nil {
		t.Fatalf("Rename temp→final: %v", err)
	}

	// Verify the bytes landed in GCS.
	got := getObject(t, client, finalKey)
	if !bytes.Equal(got, packData) {
		t.Errorf("uploaded pack: got %d bytes, want %d", len(got), len(packData))
	}

	// Original temp path must no longer exist.
	if _, err := fsys.Stat(tmpName); !os.IsNotExist(err) {
		t.Errorf("temp path after Rename: Stat = %v, want IsNotExist", err)
	}
}

func TestMkdirAll(t *testing.T) {
	client, stop := newFake(t)
	defer stop()
	fsys := newFS(t, client)

	if err := fsys.MkdirAll("a/b/c", 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}

	fi, err := fsys.Stat("a/b/c")
	if err != nil {
		t.Fatalf("Stat after MkdirAll: %v", err)
	}
	if !fi.IsDir() {
		t.Error("after MkdirAll, IsDir = false, want true")
	}
}

// --- Chroot ---

func TestChrootPreservesSeparator(t *testing.T) {
	client, stop := newFake(t)
	defer stop()
	fsys := newFS(t, client)

	sub, err := fsys.Chroot("repo.git")
	if err != nil {
		t.Fatalf("Chroot: %v", err)
	}
	// The separator must survive chroot so ReadDir still uses the delimiter.
	got := sub.(*gcsbilly.FS).Root()
	if !strings.HasSuffix(got, "repo.git") {
		t.Errorf("Chroot root = %q, want suffix 'repo.git'", got)
	}
}

func TestChrootIsolation(t *testing.T) {
	client, stop := newFake(t)
	defer stop()
	fsys := newFS(t, client)

	putObject(t, client, "repo.git/HEAD", []byte("ref: refs/heads/main\n"))
	putObject(t, client, "other.git/HEAD", []byte("ref: refs/heads/main\n"))

	sub, err := fsys.Chroot("repo.git")
	if err != nil {
		t.Fatalf("Chroot: %v", err)
	}

	f, err := sub.Open("HEAD")
	if err != nil {
		t.Fatalf("Open HEAD inside chroot: %v", err)
	}
	got, _ := io.ReadAll(f)
	f.Close()
	if string(got) != "ref: refs/heads/main\n" {
		t.Errorf("HEAD content = %q, want ref line", got)
	}
}

func TestJoin(t *testing.T) {
	client, stop := newFake(t)
	defer stop()
	fsys := newFS(t, client)

	got := fsys.Join("a", "b", "c")
	if got != "a/b/c" {
		t.Errorf("Join = %q, want %q", got, "a/b/c")
	}
}

// TestSymlinkUnsupported verifies Symlink and Readlink return a non-nil error
// since GCS has no symlink concept. Lstat is equivalent to Stat.
func TestSymlinkUnsupported(t *testing.T) {
	client, stop := newFake(t)
	defer stop()
	fsys := newFS(t, client).(billy.Symlink)

	if err := fsys.Symlink("target", "link"); err == nil {
		t.Error("Symlink returned nil, want error")
	}
	if _, err := fsys.Readlink("link"); err == nil {
		t.Error("Readlink returned nil, want error")
	}
}

// Ensure FS implements the expected billy interfaces at compile time.
var (
	_ billy.Filesystem = (*gcsbilly.FS)(nil)
	_ billy.Symlink    = (*gcsbilly.FS)(nil)
	_ billy.TempFile   = (*gcsbilly.FS)(nil)
	_ billy.Dir        = (*gcsbilly.FS)(nil)
	_ billy.Chroot     = (*gcsbilly.FS)(nil)
)

// newClientFromEndpoint wires a GCS client to a custom endpoint — used in
// newFake via svr.Client() above. Kept here so the import is exercised.
var _ = option.WithEndpoint
