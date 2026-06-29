// dir.go implements the interface billy.Dir

package s3fs

import (
	"bytes"
	"context"
	"io/fs"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/tigrisdata/objgit/internal/listingcache"
)

// s3ListRaw lists the objects under prefix via ListObjectsV2, returning each as
// a listingcache.Entry carrying its full canonical key (common-prefix
// directories included, with Key ending in the separator). When delimiter is
// non-empty the listing is delimited (immediate children); when empty it is a
// recursive subtree scan. limit > 0 stops the scan once more than limit entries
// accumulate, so the caller can treat the result as truncated; limit <= 0 lists
// to completion. It is the leaf operation the listing cache's ListFn wraps, and
// the no-cache ReadDir path calls it directly.
func s3ListRaw(ctx context.Context, client s3Client, bucket, prefix, delimiter string, limit int) ([]listingcache.Entry, error) {
	var delimPtr *string
	if delimiter != "" {
		delimPtr = &delimiter
	}
	var ct *string
	var out []listingcache.Entry
	for {
		start := time.Now()
		res, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
			Bucket:            &bucket,
			Prefix:            &prefix,
			ContinuationToken: ct,
			Delimiter:         delimPtr,
		})
		observeS3("ListObjectsV2", start, err)
		if err != nil {
			return nil, err
		}

		for _, d := range res.CommonPrefixes {
			out = append(out, listingcache.Entry{Key: aws.ToString(d.Prefix)})
		}
		for _, f := range res.Contents {
			out = append(out, listingcache.Entry{
				Key:   aws.ToString(f.Key),
				Size:  aws.ToInt64(f.Size),
				Mtime: aws.ToTime(f.LastModified).UnixNano(),
			})
		}

		if limit > 0 && len(out) > limit {
			return out, nil // oversized; the cache detects truncation via len > limit
		}
		if !aws.ToBool(res.IsTruncated) {
			return out, nil
		}
		ct = res.NextContinuationToken
	}
}

// ReadDir reads the directory named by dirname and returns a list of
// directory entries. When a listing cache is attached the listing is served
// through it (and reused by later Stat/Open of siblings).
func (fs3 *S3FS) ReadDir(dir string) ([]fs.DirEntry, error) {
	key := strings.TrimPrefix(fs3.cleanPath(dir), "/")
	var prefix string
	if key != "" && key != "." {
		prefix = key + "/"
	}

	ctx := context.TODO()

	var children []listingcache.Child
	var err error
	if fs3.cache != nil {
		children, err = fs3.cache.List(ctx, prefix)
	} else {
		var raw []listingcache.Entry
		raw, err = s3ListRaw(ctx, fs3.client, fs3.bucket, prefix, fs3.separator, 0)
		if err == nil {
			children = listingcache.Synthesize(raw, prefix)
		}
	}
	if err != nil {
		return nil, err
	}

	out := make([]fs.DirEntry, 0, len(children))
	for _, e := range children {
		if e.IsDir {
			out = append(out, fs.FileInfoToDirEntry(newDirInfo(e.Name)))
			continue
		}
		out = append(out, fs.FileInfoToDirEntry(newFileInfo(e.Name, e.Size, time.Unix(0, e.Mtime))))
	}

	return out, nil
}

// MkdirAll creates a directory named path, along with any necessary
// parents, and returns nil, or else returns an error. The permission bits
// perm are used for all directories that MkdirAll creates. If path is/
// already a directory, MkdirAll does nothing and returns nil.
func (fs3 *S3FS) MkdirAll(filename string, perm os.FileMode) error {
	start := time.Now()
	_, err := fs3.client.PutObject(context.TODO(), &s3.PutObjectInput{
		Bucket: new(fs3.bucket),
		Key:    new(filename),
		Body:   bytes.NewBuffer(nil),
	})
	observeS3("PutObject", start, err)
	if err == nil && fs3.cache != nil {
		prefix, _ := splitKey(fs3.key(filename))
		fs3.cache.Invalidate(prefix)
	}

	return err
}
