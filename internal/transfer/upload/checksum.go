package upload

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

	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
	"github.com/Eremin-Dmitry/s3flow/internal/objectstore"
)

type sourceDigests struct {
	fullSHA256 string
	parts      map[int]objectstore.Checksum
}

func calculateSourceDigests(
	file *os.File,
	parts []jobs.TransferPart,
	algorithm objectstore.ChecksumAlgorithm,
) (sourceDigests, error) {
	if file == nil {
		return sourceDigests{}, errors.New("upload source file is nil")
	}
	full := sha256.New()
	result := sourceDigests{
		parts: make(map[int]objectstore.Checksum, len(parts)),
	}
	for _, part := range parts {
		partHash, err := checksumHash(algorithm)
		if err != nil {
			return sourceDigests{}, err
		}
		reader := io.NewSectionReader(file, part.OffsetBytes, part.SizeBytes)
		writers := []io.Writer{full}
		if partHash != nil {
			writers = append(writers, partHash)
		}
		written, err := io.Copy(io.MultiWriter(writers...), reader)
		if err != nil {
			return sourceDigests{}, err
		}
		if written != part.SizeBytes {
			return sourceDigests{}, io.ErrUnexpectedEOF
		}
		result.parts[part.Number] = checksumValue(algorithm, partHash)
	}
	result.fullSHA256 = base64.StdEncoding.EncodeToString(full.Sum(nil))
	return result, nil
}

func checksumHash(algorithm objectstore.ChecksumAlgorithm) (hash.Hash, error) {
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
		return nil, errors.New("unsupported upload checksum algorithm")
	}
}

func checksumValue(algorithm objectstore.ChecksumAlgorithm, value hash.Hash) objectstore.Checksum {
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
