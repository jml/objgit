package gcsbilly

import (
	"io/fs"
	"time"
)

// simpleFileInfo is a minimal os.FileInfo.
type simpleFileInfo struct {
	name    string
	size    int64
	mode    fs.FileMode
	modTime time.Time
}

func newFileInfo(name string, size int64, modTime time.Time) *simpleFileInfo {
	return &simpleFileInfo{
		name:    name,
		size:    size,
		mode:    0444,
		modTime: modTime,
	}
}

func newDirInfo(name string) *simpleFileInfo {
	return &simpleFileInfo{
		name:    name,
		mode:    fs.ModeDir | 0555,
		modTime: time.Time{},
	}
}

func (fi *simpleFileInfo) Name() string      { return fi.name }
func (fi *simpleFileInfo) Size() int64       { return fi.size }
func (fi *simpleFileInfo) Mode() fs.FileMode { return fi.mode }
func (fi *simpleFileInfo) ModTime() time.Time { return fi.modTime }
func (fi *simpleFileInfo) IsDir() bool       { return fi.mode.IsDir() }
func (fi *simpleFileInfo) Sys() any          { return nil }
