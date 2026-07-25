package download

import "errors"

var (
	ErrSourceChanged      = errors.New("download source changed after planning")
	ErrDestinationChanged = errors.New("download destination changed after planning")
	ErrTemporaryFile      = errors.New("download temporary file is unsafe or inconsistent")
	ErrChecksumMismatch   = errors.New("download checksum mismatch")
)
