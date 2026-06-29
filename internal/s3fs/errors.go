package s3fs

import (
	"errors"

	"github.com/aws/smithy-go"
)

// isNotFound reports whether err is an S3 "object does not exist" error.
func isNotFound(err error) bool {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "NotFound", "NoSuchKey":
			return true
		}
	}
	return false
}
