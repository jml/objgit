// symlink.go implements billy.Symlink. GCS has no symlinks.

package gcsbilly

import (
	"errors"
	"os"
)

// ErrSymlinkNotSupported is returned by Symlink and Readlink.
var ErrSymlinkNotSupported = errors.New("symlink not supported by gcsbilly")

// Lstat is equivalent to Stat; GCS has no symlinks.
func (g *FS) Lstat(filename string) (os.FileInfo, error) {
	return g.Stat(filename)
}

// Symlink always returns ErrSymlinkNotSupported.
func (g *FS) Symlink(target, link string) error {
	return ErrSymlinkNotSupported
}

// Readlink always returns ErrSymlinkNotSupported.
func (g *FS) Readlink(link string) (string, error) {
	return "", ErrSymlinkNotSupported
}
