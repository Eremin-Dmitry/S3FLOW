package upload

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/objectstore"
)

func TestRetryPolicyUsesExponentialBackoffAndStops(t *testing.T) {
	var delays []time.Duration
	policy := RetryPolicy{
		MaxAttempts: 4,
		BaseDelay:   10 * time.Millisecond,
		MaxDelay:    25 * time.Millisecond,
		Jitter: func(delay time.Duration) time.Duration {
			return delay
		},
		Sleep: func(_ context.Context, delay time.Duration) error {
			delays = append(delays, delay)
			return nil
		},
	}
	policy, err := normalizeRetryPolicy(policy)
	if err != nil {
		t.Fatalf("normalized returned error: %v", err)
	}
	attempts := 0
	err = policy.Do(context.Background(), func() error {
		attempts++
		return backendError("test", objectstore.ErrorTemporary)
	})
	if err == nil {
		t.Fatal("expected retry exhaustion error")
	}
	if attempts != 4 {
		t.Fatalf("expected four attempts, got %d", attempts)
	}
	want := []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 25 * time.Millisecond}
	if !reflect.DeepEqual(delays, want) {
		t.Fatalf("unexpected retry delays: want %v, got %v", want, delays)
	}
}

func TestRetryPolicyDoesNotRetryPermanentOrCancelledErrors(t *testing.T) {
	policy := RetryPolicy{
		MaxAttempts: 3,
		BaseDelay:   time.Nanosecond,
		MaxDelay:    time.Nanosecond,
		Sleep: func(context.Context, time.Duration) error {
			t.Fatal("unexpected sleep")
			return nil
		},
		Jitter: func(time.Duration) time.Duration { return 0 },
	}
	policy, err := normalizeRetryPolicy(policy)
	if err != nil {
		t.Fatalf("normalized returned error: %v", err)
	}
	attempts := 0
	permanent := backendError("test", objectstore.ErrorPermissionDenied)
	if err := policy.Do(context.Background(), func() error {
		attempts++
		return permanent
	}); !errors.Is(err, permanent) {
		t.Fatalf("expected permanent error, got %v", err)
	}
	if attempts != 1 {
		t.Fatalf("permanent error was retried %d times", attempts)
	}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	attempts = 0
	if err := policy.Do(cancelled, func() error {
		attempts++
		return nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context cancellation, got %v", err)
	}
	if attempts != 0 {
		t.Fatalf("cancelled context executed operation %d times", attempts)
	}
}
