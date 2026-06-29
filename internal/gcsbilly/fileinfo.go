package gcsbilly

import (
	"io/fs"
	"os"
	"time"
)

// simpleFileInfo implements os.FileInfo for a GCS object or a synthetic
// directory. GCS has no POSIX attributes, so files report a fixed 0666 mode and
// directories report fs.ModeDir.
type simpleFileInfo struct {
	name    string
	size    int64
	mode    os.FileMode
	modTime time.Time
}

func newFileInfo(name string, size int64, modTime time.Time) os.FileInfo {
	return simpleFileInfo{name: name, size: size, mode: 0666, modTime: modTime}
}

func newDirInfo(name string) os.FileInfo {
	return simpleFileInfo{name: name, mode: fs.ModeDir, modTime: time.Now()}
}

func (fi simpleFileInfo) Name() string       { return fi.name }
func (fi simpleFileInfo) Size() int64        { return fi.size }
func (fi simpleFileInfo) Mode() os.FileMode  { return fi.mode }
func (fi simpleFileInfo) IsDir() bool        { return fi.mode.IsDir() }
func (fi simpleFileInfo) ModTime() time.Time { return fi.modTime }
func (fi simpleFileInfo) Sys() any           { return nil }
