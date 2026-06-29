// chroot.go implements billy.Chroot for GCS.

package gcsbilly

import (
	"github.com/go-git/go-billy/v6"
	"github.com/tigrisdata/objgit/internal/tempbuf"
)

// Chroot returns a new FS rooted at path within the current filesystem.
// All shared caches (listing, pack) are shared across the chroot boundary
// so a chroot root is registered as a recursive subtree prefix to engage
// subtree caching for the whole repository at once.
func (g *FS) Chroot(p string) (billy.Filesystem, error) {
	newRoot := g.Join(g.root, p)

	child := &FS{
		client:    g.client,
		bucket:    g.bucket,
		root:      newRoot,
		separator: g.separator,
		cache:     g.cache,
		packCache: g.packCache,
		temps:     make(map[string]*tempbuf.Buffer),
	}

	// Register the repo root as a subtree prefix so a single delimiter-less
	// scan populates all descendant folder listings in one shot.
	if g.cache != nil && newRoot != "" && newRoot != "." {
		g.cache.RegisterRoot(newRoot)
	}

	return child, nil
}

// Root returns the root path of this filesystem.
func (g *FS) Root() string {
	return g.root
}
