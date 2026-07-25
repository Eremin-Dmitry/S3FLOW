package download

import (
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"hash"
	"hash/crc32"
	"io"
	"os"

	"github.com/Eremin-Dmitry/s3flow/internal/objectstore"
)

func newChecksumHash(algorithm objectstore.ChecksumAlgorithm) (hash.Hash, error) {
	switch algorithm {
	case objectstore.ChecksumNone:
		return nil, nil
	case objectstore.ChecksumCRC32:
		return crc32.NewIEEE(), nil
	case objectstore.ChecksumCRC32C:
		return crc32.New(crc32.MakeTable(crc32.Castagnoli)), nil
	case objectstore.ChecksumSHA1:
		return sha1.New(), nil
	case objectstore.ChecksumSHA256:
		return sha256.New(), nil
	default:
		return nil, errors.New("unsupported download checksum algorithm")
	}
}

func encodedChecksum(
	algorithm objectstore.ChecksumAlgorithm,
	value hash.Hash,
) objectstore.Checksum {
	if algorithm == objectstore.ChecksumNone {
		return objectstore.Checksum{}
	}
	sum := value.Sum(nil)
	if algorithm == objectstore.ChecksumCRC32 || algorithm == objectstore.ChecksumCRC32C {
		encoded := make([]byte, 4)
		binary.BigEndian.PutUint32(encoded, value.(hash.Hash32).Sum32())
		sum = encoded
	}
	return objectstore.Checksum{
		Algorithm: algorithm,
		Value:     base64.StdEncoding.EncodeToString(sum),
	}
}

func checksumFileRange(
	file *os.File,
	offset int64,
	size int64,
	algorithm objectstore.ChecksumAlgorithm,
) (objectstore.Checksum, error) {
	value, err := newChecksumHash(algorithm)
	if err != nil {
		return objectstore.Checksum{}, err
	}
	if value == nil {
		return objectstore.Checksum{}, nil
	}
	written, err := io.Copy(value, io.NewSectionReader(file, offset, size))
	if err != nil {
		return objectstore.Checksum{}, err
	}
	if written != size {
		return objectstore.Checksum{}, io.ErrUnexpectedEOF
	}
	return encodedChecksum(algorithm, value), nil
}
