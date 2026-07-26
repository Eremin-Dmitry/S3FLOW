package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/config"
	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
	"github.com/Eremin-Dmitry/s3flow/internal/objectstore"
	"github.com/Eremin-Dmitry/s3flow/internal/objectstore/awss3"
	"github.com/Eremin-Dmitry/s3flow/internal/scheduler"
	"github.com/Eremin-Dmitry/s3flow/internal/session"
	"github.com/Eremin-Dmitry/s3flow/internal/storage/sqlite"
	"github.com/Eremin-Dmitry/s3flow/internal/transfer/adaptive"
	"github.com/Eremin-Dmitry/s3flow/internal/transfer/download"
	"github.com/Eremin-Dmitry/s3flow/internal/transfer/planner"
	"github.com/Eremin-Dmitry/s3flow/internal/transfer/upload"
)

type backendLoader func(context.Context, config.Config) (objectstore.Backend, error)

type runtime struct {
	store            *sqlite.Store
	planner          *planner.Planner
	scheduler        *scheduler.Scheduler
	logger           *slog.Logger
	launchBackground func(context.Context, jobs.ID) (session.Record, error)
}

func openStore(ctx context.Context, cfg config.Config) (*sqlite.Store, error) {
	if err := cfg.EnsureStateDir(); err != nil {
		return nil, fmt.Errorf("prepare state directory: %w", err)
	}
	store, err := sqlite.Open(cfg.StateDBPath())
	if err != nil {
		return nil, fmt.Errorf("open state database: %w", err)
	}
	if err := store.Init(ctx); err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("initialize state database: %w", err)
	}
	return store, nil
}

func newRuntime(
	ctx context.Context,
	cfg config.Config,
	store *sqlite.Store,
	load backendLoader,
	logger *slog.Logger,
	onProgress func(jobs.Job),
	onAdaptive func(adaptive.Snapshot),
) (*runtime, error) {
	if logger == nil {
		logger = slog.Default()
	}
	backend, err := load(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("initialize S3 backend: %w", err)
	}
	transferPlanner, err := planner.New(store, backend, planner.DefaultOptions())
	if err != nil {
		return nil, err
	}
	uploadOptions := upload.DefaultOptions()
	uploadOptions.OnConcurrencyChange = onAdaptive
	uploadEngine, err := upload.New(store, backend, uploadOptions)
	if err != nil {
		return nil, err
	}
	downloadOptions := download.DefaultOptions()
	downloadOptions.OnConcurrencyChange = onAdaptive
	downloadEngine, err := download.New(store, backend, downloadOptions)
	if err != nil {
		return nil, err
	}
	schedulerOptions := scheduler.DefaultOptions()
	schedulerOptions.OnProgress = func(job jobs.Job) {
		logger.Debug(
			"durable transfer progress",
			"job_id", job.ID,
			"direction", job.Direction,
			"status", job.Status,
			"transferred_bytes", job.Progress.TransferredBytes,
			"total_bytes", job.Progress.TotalBytes,
			"completed_parts", job.Progress.CompletedParts,
			"failed_parts", job.Progress.FailedParts,
		)
		if onProgress != nil {
			onProgress(job)
		}
	}
	jobScheduler, err := scheduler.New(
		store,
		map[jobs.Direction]scheduler.Executor{
			jobs.DirectionUpload:   uploadEngine,
			jobs.DirectionDownload: downloadEngine,
		},
		schedulerOptions,
	)
	if err != nil {
		return nil, err
	}
	return &runtime{
		store:     store,
		planner:   transferPlanner,
		scheduler: jobScheduler,
		logger:    logger,
		launchBackground: func(launchCtx context.Context, jobID jobs.ID) (session.Record, error) {
			registry, err := session.NewRegistry(cfg.StateDir)
			if err != nil {
				return session.Record{}, err
			}
			executable, err := os.Executable()
			if err != nil {
				return session.Record{}, fmt.Errorf("resolve s3flow executable: %w", err)
			}
			return session.Launch(
				launchCtx,
				registry,
				jobID,
				executable,
				os.Environ(),
				time.Now().UTC(),
			)
		},
	}, nil
}

func adaptiveLogObserver(
	logger *slog.Logger,
	next func(adaptive.Snapshot),
) func(adaptive.Snapshot) {
	var mu sync.Mutex
	lastAdjustment := make(map[string]time.Time)
	return func(snapshot adaptive.Snapshot) {
		if next != nil {
			next(snapshot)
		}
		if logger == nil {
			return
		}
		logger.Debug(
			"adaptive transfer telemetry",
			"job_id", snapshot.TransferID,
			"concurrency", snapshot.Current,
			"ewma_bytes_per_second", snapshot.EWMABytesPerSecond,
			"ewma_latency", snapshot.EWMALatency,
		)
		if snapshot.LastAdjustment == "" || snapshot.LastAdjustmentAt.IsZero() {
			return
		}
		mu.Lock()
		previous := lastAdjustment[snapshot.TransferID]
		if !snapshot.LastAdjustmentAt.After(previous) {
			mu.Unlock()
			return
		}
		lastAdjustment[snapshot.TransferID] = snapshot.LastAdjustmentAt
		mu.Unlock()
		logger.Info(
			"transfer concurrency adjusted",
			"job_id", snapshot.TransferID,
			"concurrency", snapshot.Current,
			"reason", snapshot.LastAdjustment,
		)
	}
}

func loadAWSBackend(ctx context.Context, cfg config.Config) (objectstore.Backend, error) {
	return awss3.Load(ctx, awss3.ClientOptions{
		Region:       cfg.AWSRegion,
		BaseEndpoint: cfg.S3Endpoint,
		UsePathStyle: cfg.S3PathStyle,
	})
}

func recoverJobs(ctx context.Context, logger *slog.Logger, jobScheduler *scheduler.Scheduler) {
	if err := jobScheduler.Recover(ctx, 0); err != nil &&
		!errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded) {
		logger.Warn("one or more abandoned jobs could not be recovered")
	}
}

func operationTime(now time.Time, updatedAt time.Time) time.Time {
	if now.Before(updatedAt) {
		return updatedAt
	}
	return now
}
