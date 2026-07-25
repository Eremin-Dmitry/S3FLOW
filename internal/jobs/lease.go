package jobs

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
)

type JobLease struct {
	JobID      ID
	Owner      string
	Token      string
	AcquiredAt time.Time
	ExpiresAt  time.Time
}

func NewLeaseToken() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generate lease token: %w", err)
	}
	return "lease_" + hex.EncodeToString(raw[:]), nil
}

func (l JobLease) Validate() error {
	if strings.TrimSpace(string(l.JobID)) == "" {
		return errors.New("lease job id cannot be empty")
	}
	if strings.TrimSpace(l.Owner) == "" || strings.TrimSpace(l.Owner) != l.Owner {
		return errors.New("lease owner cannot be empty or contain surrounding whitespace")
	}
	if strings.TrimSpace(l.Token) == "" || strings.TrimSpace(l.Token) != l.Token {
		return errors.New("lease token cannot be empty or contain surrounding whitespace")
	}
	if l.AcquiredAt.IsZero() || l.ExpiresAt.IsZero() {
		return errors.New("lease timestamps cannot be zero")
	}
	if !l.ExpiresAt.After(l.AcquiredAt) {
		return errors.New("lease expiration must follow acquisition")
	}
	return nil
}

func (l JobLease) ActiveAt(now time.Time) bool {
	return !now.IsZero() && (now.Equal(l.AcquiredAt) || now.After(l.AcquiredAt)) && now.Before(l.ExpiresAt)
}
