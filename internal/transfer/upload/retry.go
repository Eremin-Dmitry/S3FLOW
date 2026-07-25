package upload

import (
	"github.com/Eremin-Dmitry/s3flow/internal/transfer/retry"
)

type SleepFunc = retry.SleepFunc
type JitterFunc = retry.JitterFunc
type RetryPolicy = retry.Policy

func DefaultRetryPolicy() RetryPolicy {
	return retry.DefaultPolicy()
}

func normalizeRetryPolicy(policy RetryPolicy) (RetryPolicy, error) {
	return retry.Normalize(policy)
}

func retryable(err error) bool {
	return retry.Retryable(err)
}
