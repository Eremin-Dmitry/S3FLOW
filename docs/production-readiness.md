# Production readiness

This document is the durable definition of done for `s3flow`. Passing unit tests and compiling the CLI are necessary but do not make the transfer client production-ready.

## Release levels

### Working CLI MVP

The MVP is complete when a user can:

- upload and download empty, small and multipart-sized objects;
- inspect, pause, resume, cancel and retry durable jobs;
- interrupt or crash the process and resume without corrupting local or remote data;
- verify transferred data with supported checksums;
- receive stable exit codes and actionable, secret-safe errors.

The MVP must include AWS SDK integration, durable part state, bounded concurrency, retry with jitter, safe local-file replacement, integration tests and release documentation.

### Full project vision

The complete product additionally includes:

- background sessions with attach/detach;
- a terminal UI with live progress;
- adaptive concurrency;
- metrics and operational diagnostics;
- tested, reproducible releases for supported platforms.

## Correctness requirements

- A completed job has transferred and verified every byte.
- Durable part state is committed before aggregate progress is reported.
- A resumed download proves that the remote object is the same version or ETag.
- A resumed upload reconciles local state with the remote multipart upload.
- Concurrent workers cannot overwrite newer job state.
- Destination files are written through temporary files and atomically promoted.
- Cancellation cannot leave an untracked multipart upload or a corrupt destination.

## Recovery requirements

- Startup detects abandoned running jobs and moves them through an explicit recovery state.
- Workers use persisted ownership leases or an equivalent compare-and-swap mechanism.
- Recovery is covered at process boundaries, not only by repository reopen tests.
- Failed cleanup is visible and can be retried safely.

## Quality gates

- formatting, `go vet`, race-enabled unit tests and builds run in CI;
- integration tests cover an S3-compatible service;
- release candidates pass AWS smoke tests;
- fault-injection tests cover timeouts, throttling, short reads/writes and process termination;
- supported platform binaries are reproducible and have published checksums;
- dependency and vulnerability scanning is part of the release pipeline.

## Current known constraints

- The SQLite layer links to system `libsqlite3` through CGO.
- Windows and static builds are not currently supported.
- Release archives are built natively for Linux AMD64, macOS Intel and macOS
  Apple silicon.
- Real AWS smoke testing requires the protected GitHub environment documented in
  the operations guide and must pass before a release candidate is tagged.
- Background worker sessions and attach/detach are supported on the currently
  supported Unix platforms.
- Adaptive concurrency is supported for multipart uploads and ranged downloads.
- Metrics are exposed by a separate local server process and are not pushed to
  a remote monitoring service.
