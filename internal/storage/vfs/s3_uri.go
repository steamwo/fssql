package vfs

import (
	"errors"
	"net/url"
	"strings"
)

var s3EscapeGlob = strings.NewReplacer("*", "%2A", "?", "%3F", "[", "%5B")

// S3ObjectURI constructs a literal address from a decoded object key, such as
// a key returned by a listing. It does not treat the key as a glob or URL text.
func S3ObjectURI(bucket, key string) (URI, error) {
	if bucket == "" || strings.ContainsAny(bucket, "/\\?#@ \t\r\n") {
		return URI{}, errors.New("vfs: S3 URI requires a bucket name")
	}
	u := URI{Scheme: "s3", Host: strings.ToLower(bucket), Path: "/" + key}
	u.Raw = u.String()
	return u, nil
}

// SplitS3ObjectKey returns a literal prefix (including the last delimiter)
// and its final component. JoinRelativePath reconstructs the exact key.
func (u URI) SplitS3ObjectKey() (URI, string, error) {
	at := strings.LastIndexByte(u.Path, '/')
	if u.Scheme != "s3" || u.HasGlob() || at < 0 || at == len(u.Path)-1 {
		return URI{}, "", errors.New("vfs: expected a literal S3 object with a file name")
	}
	name := u.Path[at+1:]
	u.Path = u.Path[:at+1]
	u.Raw = u.String()
	return u, name, nil
}

func parseS3URI(rest string) (URI, error) {
	bucket, rawKey, _ := strings.Cut(rest, "/")
	if strings.Contains(rawKey, "#") {
		return URI{}, errors.New("vfs: escape a literal S3 object-key # as %23")
	}
	key, err := url.PathUnescape(rawKey)
	if err != nil {
		return URI{}, errors.New("vfs: invalid escape in S3 object key")
	}
	u, err := S3ObjectURI(bucket, key)
	if err != nil {
		return URI{}, err
	}
	first := strings.IndexAny(rawKey, "*?[")
	if first < 0 {
		return u, nil
	}
	// Preserve raw glob syntax but quote URI-escaped literals for path.Match.
	// Escaped slashes still delimit components of the decoded object key.
	var glob strings.Builder
	glob.Grow(len(rawKey))
	for i := 0; i < len(rawKey); i++ {
		b := rawKey[i]
		if b == '%' {
			decoded, _ := url.PathUnescape(rawKey[i : i+3]) // validated above
			b = decoded[0]
			i += 2
			if strings.IndexByte("*?[]-\\", b) >= 0 {
				glob.WriteByte('\\')
			}
		} else if b == '\\' {
			glob.WriteByte('\\')
		}
		glob.WriteByte(b)
	}
	u.s3RawGlob, u.s3Glob = rawKey, glob.String()
	u.s3Prefix, _ = url.PathUnescape(rawKey[:first])
	u.Raw = u.String()
	return u, nil
}

// S3Glob returns an S3 key pattern in path.Match syntax and the exact object
// key prefix suitable for ListObjectsV2.
func (u URI) S3Glob() (pattern, prefix string, ok bool) {
	return u.s3Glob, u.s3Prefix, u.s3Glob != ""
}
