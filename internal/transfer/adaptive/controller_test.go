package adaptive

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestControllerUsesAdditiveIncreaseAndMultiplicativeDecrease(t *testing.T) {
	now := time.Date(2026, 7, 26, 10, 0, 0, 0, time.UTC)
	var observed []Snapshot
	controller, err := New(Config{
		TransferID: "job_adaptive",
		Min:        1,
		Initial:    2,
		Max:        8,
		Tuning: Tuning{
			IncreaseAfter: 2,
			DecreaseRatio: 0.5,
		},
		Now: func() time.Time { return now },
		Observer: func(snapshot Snapshot) {
			observed = append(observed, snapshot)
		},
	})
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}
	controller.ObserveSuccess(100, time.Second)
	increased := controller.ObserveSuccess(100, time.Second)
	if increased.Current != 3 || increased.LastAdjustment != "additive_increase" {
		t.Fatalf("unexpected increase snapshot: %+v", increased)
	}
	decreased := controller.ObserveFailure(true)
	if decreased.Current != 1 || decreased.LastAdjustment != "multiplicative_decrease" {
		t.Fatalf("unexpected decrease snapshot: %+v", decreased)
	}
	unchanged := controller.ObserveFailure(false)
	if unchanged.Current != 1 || unchanged.FailedAttempts != 2 {
		t.Fatalf("unexpected non-retryable failure snapshot: %+v", unchanged)
	}
	if len(observed) != 4 {
		t.Fatalf("observer calls = %d, want 4", len(observed))
	}
}

func TestPoolRaisesLiveConcurrencyWithinBounds(t *testing.T) {
	controller, err := New(Config{
		TransferID: "job_pool",
		Min:        1,
		Initial:    1,
		Max:        4,
		Tuning: Tuning{
			IncreaseAfter: 1,
			DecreaseRatio: 0.5,
		},
	})
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}
	tasks := make([]Task, 12)
	for index := range tasks {
		tasks[index] = Task{ID: index + 1, SizeBytes: 10}
	}
	var mu sync.Mutex
	active := 0
	maxActive := 0
	err = Run(context.Background(), tasks, controller, func(context.Context, Task) error {
		mu.Lock()
		active++
		if active > maxActive {
			maxActive = active
		}
		mu.Unlock()
		time.Sleep(5 * time.Millisecond)
		mu.Lock()
		active--
		mu.Unlock()
		return nil
	})
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
	if maxActive != 4 {
		t.Fatalf("maximum active tasks = %d, want 4", maxActive)
	}
	snapshot := controller.Snapshot()
	if snapshot.Current != 4 || snapshot.SuccessfulTasks != int64(len(tasks)) {
		t.Fatalf("unexpected final controller state: %+v", snapshot)
	}
}

func TestPoolCancelsRemainingWorkAfterError(t *testing.T) {
	controller, err := New(Config{
		TransferID: "job_error",
		Min:        2,
		Initial:    2,
		Max:        2,
	})
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}
	expected := errors.New("injected failure")
	tasks := []Task{{ID: 1}, {ID: 2}, {ID: 3}}
	err = Run(context.Background(), tasks, controller, func(ctx context.Context, task Task) error {
		if task.ID == 1 {
			return expected
		}
		<-ctx.Done()
		return ctx.Err()
	})
	if !errors.Is(err, expected) {
		t.Fatalf("Run error = %v, want injected failure", err)
	}
}

func TestControllerRejectsInvalidBoundsAndTuning(t *testing.T) {
	cases := []Config{
		{Min: 0, Initial: 1, Max: 1},
		{Min: 2, Initial: 1, Max: 3},
		{Min: 1, Initial: 4, Max: 3},
		{Min: 1, Initial: 1, Max: 2, Tuning: Tuning{IncreaseAfter: -1}},
		{Min: 1, Initial: 1, Max: 2, Tuning: Tuning{DecreaseRatio: 1}},
	}
	for _, config := range cases {
		if _, err := New(config); err == nil {
			t.Fatalf("New(%+v) unexpectedly succeeded", config)
		}
	}
}
