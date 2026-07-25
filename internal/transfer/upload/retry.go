package upload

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

// RetryPolicy controls provider request retries. MaxAttempts includes the
// initial request.
type RetryPolicy struct {
	MaxAttempts int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
	Sleep       SleepFunc
	Jitter      JitterFunc
}

func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		MaxAttempts: defaultMaxAttempts,
		BaseDelay:   defaultBaseDelay,
		MaxDelay:    defaultMaxDelay,
		Sleep:       sleepContext,
		Jitter:      fullJitter,
	}
}

func (p RetryPolicy) normalized() (RetryPolicy, error) {
	defaults := DefaultRetryPolicy()
	if p.MaxAttempts == 0 {
		p.MaxAttempts = defaults.MaxAttempts
	}
	if p.BaseDelay == 0 {
		p.BaseDelay = defaults.BaseDelay
	}
	if p.MaxDelay == 0 {
		p.MaxDelay = defaults.MaxDelay
	}
	if p.Sleep == nil {
		p.Sleep = defaults.Sleep
	}
	if p.Jitter == nil {
		p.Jitter = defaults.Jitter
	}
	if p.MaxAttempts < 1 {
		return RetryPolicy{}, errors.New("upload retry max attempts must be positive")
	}
	if p.BaseDelay < 0 {
		return RetryPolicy{}, errors.New("upload retry base delay cannot be negative")
	}
	if p.MaxDelay < 0 {
		return RetryPolicy{}, errors.New("upload retry max delay cannot be negative")
	}
	if p.MaxDelay < p.BaseDelay {
		return RetryPolicy{}, errors.New("upload retry max delay cannot be below base delay")
	}
	return p, nil
}

func (p RetryPolicy) do(ctx context.Context, operation func() error) error {
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := operation()
		if err == nil {
			return nil
		}
		if attempt >= p.MaxAttempts || !retryable(err) {
			return err
		}
		if err := p.wait(ctx, attempt); err != nil {
			return err
		}
	}
}

func (p RetryPolicy) wait(ctx context.Context, failedAttempt int) error {
	delay := p.backoff(failedAttempt)
	delay = p.Jitter(delay)
	if delay < 0 {
		return errors.New("upload retry jitter returned a negative delay")
	}
	if delay > p.MaxDelay {
		delay = p.MaxDelay
	}
	return p.Sleep(ctx, delay)
}

func (p RetryPolicy) backoff(failedAttempt int) time.Duration {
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

func retryable(err error) bool {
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
