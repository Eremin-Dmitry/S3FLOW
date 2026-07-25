package upload

import "errors"

var (
	ErrSourceChanged      = errors.New("upload source changed after planning")
	ErrDestinationChanged = errors.New("upload destination changed after planning")
	ErrRemoteState        = errors.New("remote multipart state conflicts with durable state")
)
