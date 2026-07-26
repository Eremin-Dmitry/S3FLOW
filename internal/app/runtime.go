package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/config"
	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
	"github.com/Eremin-Dmitry/s3flow/internal/objectstore"
	"github.com/Eremin-Dmitry/s3flow/internal/objectstore/awss3"
	"github.com/Eremin-Dmitry/s3flow/internal/scheduler"
	"github.com/Eremin-Dmitry/s3flow/internal/session"
	"github.com/Eremin-Dmitry/s3flow/internal/storage/sqlite"
	"github.com/Eremin-Dmitry/s3flow/internal/transfer/download"
	"github.com/Eremin-Dmitry/s3flow/internal/transfer/planner"
	"github.com/Eremin-Dmitry/s3flow/internal/transfer/upload"
)

type backendLoader func(context.Context, config.Config) (objectstore.Backend, error)

type runtime struct {
	store            *sqlite.Store
	planner          *planner.Planner
	scheduler        *scheduler.Scheduler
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
	onProgress func(jobs.Job),
) (*runtime, error) {
	backend, err := load(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("initialize S3 backend: %w", err)
	}
	transferPlanner, err := planner.New(store, backend, planner.DefaultOptions())
	if err != nil {
		return nil, err
	}
	uploadEngine, err := upload.New(store, backend, upload.DefaultOptions())
	if err != nil {
		return nil, err
	}
	downloadEngine, err := download.New(store, backend, download.DefaultOptions())
	if err != nil {
		return nil, err
	}
	schedulerOptions := scheduler.DefaultOptions()
	schedulerOptions.OnProgress = onProgress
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
