package adaptive

import (
	"context"
	"errors"
	"fmt"
	"time"
)

type Task struct {
	ID        int
	SizeBytes int64
}

func Run(
	ctx context.Context,
	tasks []Task,
	controller *Controller,
	execute func(context.Context, Task) error,
) error {
	if ctx == nil {
		return errors.New("adaptive pool context is nil")
	}
	if controller == nil {
		return errors.New("adaptive pool controller is nil")
	}
	if execute == nil {
		return errors.New("adaptive pool executor is nil")
	}
	seen := make(map[int]struct{}, len(tasks))
	for _, task := range tasks {
		if task.ID < 1 {
			return errors.New("adaptive task ID must be positive")
		}
		if task.SizeBytes < 0 {
			return errors.New("adaptive task size cannot be negative")
		}
		if _, exists := seen[task.ID]; exists {
			return fmt.Errorf("duplicate adaptive task ID %d", task.ID)
		}
		seen[task.ID] = struct{}{}
	}
	if len(tasks) == 0 {
		return ctx.Err()
	}

	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	type result struct {
		task     Task
		duration time.Duration
		err      error
	}
	results := make(chan result, len(tasks))
	next := 0
	active := 0
	var resultErr error
	for next < len(tasks) || active > 0 {
		for resultErr == nil &&
			next < len(tasks) &&
			active < controller.Current() {
			task := tasks[next]
			next++
			active++
			go func() {
				startedAt := time.Now()
				err := execute(workCtx, task)
				results <- result{
					task:     task,
					duration: time.Since(startedAt),
					err:      err,
				}
			}()
		}
		if active == 0 {
			break
		}
		completed := <-results
		active--
		if completed.err == nil {
			controller.ObserveSuccess(completed.task.SizeBytes, completed.duration)
			continue
		}
		if resultErr == nil {
			resultErr = completed.err
			cancel()
		} else {
			resultErr = errors.Join(resultErr, completed.err)
		}
	}
	if resultErr != nil {
		return resultErr
	}
	return ctx.Err()
}
