package s3uri

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"strings"
)

const Scheme = "s3"

var bucketNamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)

// URI is a parsed S3 URI in the form s3://bucket/key.
// It intentionally stores only bucket and key; credentials, query parameters and fragments
// are not accepted because they make transfer jobs ambiguous and easy to log unsafely.
type URI struct {
	Bucket string
	Key    string
}

// ParseObject parses and validates an S3 object URI such as s3://my-bucket/path/file.bin.
func ParseObject(raw string) (URI, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return URI{}, errors.New("S3 URI cannot be empty")
	}

	parsed, err := url.Parse(trimmed)
	if err != nil {
		return URI{}, fmt.Errorf("parse S3 URI: %w", err)
	}
	if parsed.Scheme != Scheme {
		return URI{}, fmt.Errorf("S3 URI must use s3:// scheme, got %q", parsed.Scheme)
	}
	if parsed.User != nil {
		return URI{}, errors.New("S3 URI must not include user info")
	}
	if parsed.RawQuery != "" {
		return URI{}, errors.New("S3 URI must not include query parameters")
	}
	if parsed.Fragment != "" {
		return URI{}, errors.New("S3 URI must not include fragments")
	}

	bucket := parsed.Host
	key := strings.TrimPrefix(parsed.EscapedPath(), "/")
	decodedKey, err := url.PathUnescape(key)
	if err != nil {
		return URI{}, fmt.Errorf("decode S3 key: %w", err)
	}

	object := URI{Bucket: bucket, Key: decodedKey}
	if err := object.ValidateObject(); err != nil {
		return URI{}, err
	}
	return object, nil
}

// String returns the canonical s3://bucket/key representation.
func (u URI) String() string {
	return Scheme + "://" + u.Bucket + "/" + escapeKey(u.Key)
}

// ValidateObject validates both bucket and object key.
func (u URI) ValidateObject() error {
	if err := ValidateBucket(u.Bucket); err != nil {
		return fmt.Errorf("bucket: %w", err)
	}
	if err := ValidateKey(u.Key); err != nil {
		return fmt.Errorf("key: %w", err)
	}
	return nil
}

// ValidateBucket applies conservative AWS S3 general purpose bucket naming rules.
// This intentionally avoids accepting names that are valid only for special endpoint forms.
func ValidateBucket(bucket string) error {
	name := strings.TrimSpace(bucket)
	if name == "" {
		return errors.New("bucket cannot be empty")
	}
	if name != bucket {
		return errors.New("bucket cannot contain surrounding whitespace")
	}
	if len(name) < 3 || len(name) > 63 {
		return errors.New("bucket length must be between 3 and 63 characters")
	}
	if !bucketNamePattern.MatchString(name) {
		return errors.New("bucket must contain only lowercase letters, numbers, dots and hyphens, and must start and end with a letter or number")
	}
	if strings.Contains(name, "..") {
		return errors.New("bucket cannot contain adjacent dots")
	}
	if strings.Contains(name, ".-") || strings.Contains(name, "-.") {
		return errors.New("bucket cannot contain dots next to hyphens")
	}
	if net.ParseIP(name) != nil {
		return errors.New("bucket cannot be formatted as an IP address")
	}
	return nil
}

// ValidateKey validates an object key. S3 allows many characters, so this function only
// rejects ambiguous or dangerous local representations.
func ValidateKey(key string) error {
	if key == "" {
		return errors.New("key cannot be empty")
	}
	if strings.HasPrefix(key, "/") {
		return errors.New("key cannot start with slash")
	}
	if strings.ContainsRune(key, '\x00') {
		return errors.New("key cannot contain NUL byte")
	}
	return nil
}

func escapeKey(key string) string {
	parts := strings.Split(key, "/")
	for index, part := range parts {
		parts[index] = url.PathEscape(part)
	}
	return strings.Join(parts, "/")
}
