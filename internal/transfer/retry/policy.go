package retry

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/objectstore"
)

const (
	defaultMaxAttempts = 5
	defaultBaseDelay   = 200 * time.Millisecond
	defaultMaxDelay    = 5 * time.Second
)

type SleepFunc func(context.Context, time.Duration) error
type JitterFunc func(time.Duration) time.Duration

// Policy controls provider request retries. MaxAttempts includes the initial
// request.
type Policy struct {
	MaxAttempts int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
	Sleep       SleepFunc
	Jitter      JitterFunc
}

func DefaultPolicy() Policy {
	return Policy{
		MaxAttempts: defaultMaxAttempts,
		BaseDelay:   defaultBaseDelay,
		MaxDelay:    defaultMaxDelay,
		Sleep:       sleepContext,
		Jitter:      fullJitter,
	}
}

func Normalize(policy Policy) (Policy, error) {
	defaults := DefaultPolicy()
	if policy.MaxAttempts == 0 {
		policy.MaxAttempts = defaults.MaxAttempts
	}
	if policy.BaseDelay == 0 {
		policy.BaseDelay = defaults.BaseDelay
	}
	if policy.MaxDelay == 0 {
		policy.MaxDelay = defaults.MaxDelay
	}
	if policy.Sleep == nil {
		policy.Sleep = defaults.Sleep
	}
	if policy.Jitter == nil {
		policy.Jitter = defaults.Jitter
	}
	if policy.MaxAttempts < 1 {
		return Policy{}, errors.New("retry max attempts must be positive")
	}
	if policy.BaseDelay < 0 {
		return Policy{}, errors.New("retry base delay cannot be negative")
	}
	if policy.MaxDelay < 0 {
		return Policy{}, errors.New("retry max delay cannot be negative")
	}
	if policy.MaxDelay < policy.BaseDelay {
		return Policy{}, errors.New("retry max delay cannot be below base delay")
	}
	return policy, nil
}

func (p Policy) Do(ctx context.Context, operation func() error) error {
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := operation()
		if err == nil {
			return nil
		}
		if attempt >= p.MaxAttempts || !Retryable(err) {
			return err
		}
		if err := p.Wait(ctx, attempt); err != nil {
			return err
		}
	}
}

func (p Policy) Wait(ctx context.Context, failedAttempt int) error {
	delay := p.backoff(failedAttempt)
	delay = p.Jitter(delay)
	if delay < 0 {
		return errors.New("retry jitter returned a negative delay")
	}
	if delay > p.MaxDelay {
		delay = p.MaxDelay
	}
	return p.Sleep(ctx, delay)
}

func (p Policy) backoff(failedAttempt int) time.Duration {
	if p.BaseDelay == 0 {
		return 0
	}
	delay := p.BaseDelay
	for step := 1; step < failedAttempt; step++ {
		if delay >= p.MaxDelay || delay > p.MaxDelay/2 {
			return p.MaxDelay
		}
		delay *= 2
	}
	if delay > p.MaxDelay {
		return p.MaxDelay
	}
	return delay
}

func Retryable(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var backendErr *objectstore.BackendError
	return errors.As(err, &backendErr) && backendErr.Retryable()
}

func sleepContext(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func fullJitter(max time.Duration) time.Duration {
	if max <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(max)))
}
