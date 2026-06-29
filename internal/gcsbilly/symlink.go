// symlink.go implements the interface billy.Symlink

package gcsbilly

import "os"

// Lstat returns a FileInfo describing the named file. GCS has no symlinks, so
// Lstat is equivalent to Stat. We still implement it so callers that type-assert
// billy.Symlink get a usable FileInfo instead of an error.
func (f *FS) Lstat(filename string) (os.FileInfo, error) {
	return f.Stat(filename)
}

// Symlink is not supported by GCS and always returns an error.
func (f *FS) Symlink(target, link string) error {
	return ErrSymLinkNotSupported
}

// Readlink is not supported by GCS and always returns an error.
func (f *FS) Readlink(link string) (string, error) {
	return "", ErrSymLinkNotSupported
}
