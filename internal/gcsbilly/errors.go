package gcsbilly

import (
	"errors"

	"cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
)

var (
	errFileClosed = errors.New("gcsbilly: file is closed")
	errReadOnly   = errors.New("gcsbilly: file is read-only")
	errWriteOnly  = errors.New("gcsbilly: file is write-only")
	errTruncate   = errors.New("gcsbilly: Truncate not supported")
	errLock       = errors.New("gcsbilly: Lock not supported")
	errNotImpl    = errors.New("gcsbilly: not implemented")
)

// isNotExist reports whether err means "object does not exist" in GCS.
func isNotExist(err error) bool {
	if errors.Is(err, storage.ErrObjectNotExist) {
		return true
	}
	var apiErr *googleapi.Error
	if errors.As(err, &apiErr) {
		return apiErr.Code == 404
	}
	return false
}
