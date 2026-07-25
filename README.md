# s3flow

`s3flow` is an in-development, production-oriented S3 transfer client focused on reliable large-object uploads and downloads.

The project is intentionally built around transfer jobs rather than one-off CRUD commands. The target feature set includes:

- adaptive upload/download concurrency;
- retry with exponential backoff and jitter;
- resumable multipart upload/download;
- persistent jobs with crash recovery;
- terminal TUI with sessions, attach/detach, live progress and metrics;
- observability, metrics and safe logging;
- AWS S3 support first, with room for S3-compatible backends later.

## Current status

The repository currently contains the hardened domain and persistence foundation, durable transfer planning, an AWS SDK v2 backend and reliable upload and download engines. Transfer execution is not connected to the CLI or scheduler yet. The next milestone is scheduler and operational CLI wiring.

Implemented now:

- Go module layout;
- build metadata;
- config loading;
- structured logging with redaction;
- basic CLI shell;
- Linux and macOS CI pipeline;
- project documentation;
- durable transfer job domain model;
- upload/download location validation;
- lifecycle state machine with atomic validation;
- revisioned job updates with optimistic concurrency control;
- progress and transfer policy validation;
- SQLite-backed job persistence with transactional versioned migrations;
- durable upload/download plans with source and destination identity snapshots;
- deterministic part layouts and atomic part/progress persistence;
- fenced worker leases and abandoned-job recovery queries;
- S3 URI parser;
- provider-neutral object store backend interface;
- AWS SDK v2 implementation for object metadata, ranged reads, puts and multipart lifecycle operations;
- provider-neutral AWS error classification and paginated multipart reconciliation;
- single-request and concurrent multipart upload execution;
- SHA-256 verification, conditional destination writes and source identity revalidation;
- exponential backoff with jitter and durable per-attempt state;
- multipart resume, lost-response reconciliation and explicit cancellation/abort;
- bounded parallel ranged downloads into resumable temporary files;
- remote identity revalidation, per-range checksums and full-object checksum verification;
- atomic local-file promotion, interrupted-promotion recovery and explicit download cancellation.

Not implemented yet:

- CLI/scheduler wiring, lease renewal and process-boundary recovery orchestration;
- S3-compatible integration tests and real AWS smoke tests;
- TUI, adaptive concurrency and metrics.

See the [roadmap](docs/roadmap.md) and [production-readiness definition](docs/production-readiness.md) for the planned work and completion criteria.

## Requirements

- Go 1.24+.
- A C toolchain and SQLite development library. The current storage implementation uses CGO and links to the system `libsqlite3`.

## Build

```bash
make build
./bin/s3flow version
```

## Test

```bash
make check
```

`make check` verifies formatting, runs `go vet`, executes race-enabled tests and builds the CLI.

## First commands

```bash
s3flow help
s3flow version
s3flow doctor
s3flow config show
```

## Configuration

Environment variables:

| Variable | Description | Default |
| --- | --- | --- |
| `S3FLOW_PROFILE` | Logical profile name | `default` |
| `S3FLOW_STATE_DIR` | Local state directory | OS config dir + `/s3flow` |
| `S3FLOW_LOG_LEVEL` | `debug`, `info`, `warn`, `error` | `info` |
| `AWS_REGION` | AWS region used by the SDK | SDK resolution |
| `S3FLOW_S3_ENDPOINT` | Optional S3-compatible base endpoint | empty |
| `S3FLOW_S3_PATH_STYLE` | Use path-style S3 addressing | `false` |

Secrets must not be stored in `s3flow` config. AWS credentials are resolved through the AWS SDK credential chain.


## Job lifecycle

Transfer operations are modeled as durable jobs. The current domain layer supports these states:

```text
pending -> running -> completed
pending -> running -> paused -> running
running -> failed -> recovering -> running
running|paused|failed|recovering -> cancelled
```

`completed` and `cancelled` are terminal states. Progress and state timestamps cannot move backwards, and progress cannot be applied to terminal jobs. Persisted jobs, plans and parts use revisions to reject stale writers; worker leases fence concurrent execution and expose abandoned running jobs for recovery.

## S3 object addressing

S3 objects are represented with project-owned types instead of AWS SDK structs. The parser accepts object URIs in this form:

```bash
s3://my-bucket/path/to/object.bin
```

The current parser intentionally rejects embedded user info, query parameters and fragments so transfer jobs remain durable and safe to log. AWS S3 support is the first backend target.
