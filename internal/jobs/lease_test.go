package jobs

import (
	"strings"
	"testing"
	"time"
)

func TestNewLeaseTokenIsUniqueAndPrefixed(t *testing.T) {
	first, err := NewLeaseToken()
	if err != nil {
		t.Fatalf("NewLeaseToken returned error: %v", err)
	}
	second, err := NewLeaseToken()
	if err != nil {
		t.Fatalf("NewLeaseToken returned error: %v", err)
	}
	if !strings.HasPrefix(first, "lease_") || first == second {
		t.Fatalf("unexpected lease tokens %q and %q", first, second)
	}
}

func TestJobLeaseValidationAndActivity(t *testing.T) {
	now := time.Date(2026, 7, 25, 12, 0, 0, 0, time.UTC)
	lease := JobLease{
		JobID:      "job_lease",
		Owner:      "worker-1",
		Token:      "lease_token",
		AcquiredAt: now,
		ExpiresAt:  now.Add(time.Minute),
	}
	if err := lease.Validate(); err != nil {
		t.Fatalf("expected lease to be valid: %v", err)
	}
	if !lease.ActiveAt(now.Add(30 * time.Second)) {
		t.Fatal("expected lease to be active before expiration")
	}
	if lease.ActiveAt(lease.ExpiresAt) {
		t.Fatal("expected lease to be inactive at expiration")
	}
}
