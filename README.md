# s3flow

`s3flow` is a production-oriented S3 transfer CLI focused on reliable
large-object uploads and downloads. Foreground and background transfers,
attach/detach, the terminal dashboard and adaptive concurrency are implemented;
the local Prometheus endpoint completes the planned operational surface.

The project is intentionally built around transfer jobs rather than one-off CRUD commands. Its feature set includes:

- adaptive upload/download concurrency;
- retry with exponential backoff and jitter;
- resumable multipart upload/download;
- persistent jobs with crash recovery;
- terminal TUI with sessions, attach/detach, live progress and metrics;
- observability, metrics and safe logging;
- AWS S3 support first, with room for S3-compatible backends later.

## Current status

The repository contains the durable transfer foundation, AWS SDK v2 backend,
reliable upload/download engines, a lease-renewing scheduler, an operational
CLI with detachable worker sessions, a terminal dashboard and its
production-verification, metrics and release automation.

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
- atomic local-file promotion, interrupted-promotion recovery and explicit download cancellation;
- upload/download planning and execution from the CLI;
- lease renewal, abandoned-job recovery and durable cancellation cleanup;
- job inspection, pause, resume, cancel and retry commands;
- progress output, signal-aware pausing and stable exit codes;
- process-boundary crash/restart verification with durable partial recovery;
- multipart end-to-end testing against a pinned S3-compatible service;
- an OIDC-based real AWS S3 smoke workflow;
- module verification, `govulncheck`, dependency review and CodeQL gates;
- reproducible native Linux/macOS archives and published SHA-256 checksums;
- installation, operations and security documentation;
- detached upload/download workers with private session records and logs;
- live `attach` streaming over a local Unix socket with durable-state fallback;
- full-screen terminal dashboard with live jobs, session state and lifecycle
  controls;
- additive-increase/multiplicative-decrease concurrency control for multipart
  uploads and ranged downloads, bounded by each job's durable transfer policy;
- a loopback-by-default Prometheus endpoint with health checks, durable
  per-job progress, session state and adaptive transfer telemetry;
- structured lifecycle, durable-progress and concurrency-adjustment logs that
  omit transfer locations and credentials.

See the [installation guide](docs/installation.md), [operations
guide](docs/operations.md), [roadmap](docs/roadmap.md) and
[production-readiness definition](docs/production-readiness.md).

## Requirements

- Go 1.26.5+.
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

Additional gates:

```bash
make integration   # requires the documented live S3 test environment
make security      # requires govulncheck
make reproducible  # builds twice and compares binaries and archives
make checksums VERSION=dev
```

## First commands

```bash
s3flow help
s3flow version
s3flow doctor
s3flow config show
s3flow upload ./archive.tar s3://my-bucket/backups/archive.tar
s3flow upload --background ./archive.tar s3://my-bucket/backups/archive.tar
s3flow download s3://my-bucket/backups/archive.tar ./archive.tar
s3flow sessions
s3flow attach <job-id>
s3flow tui
s3flow metrics serve
s3flow jobs list
s3flow jobs show <job-id>
s3flow pause <job-id>
s3flow resume <job-id>
s3flow cancel <job-id>
s3flow retry <job-id>
s3flow jobs recover
```

Transfers run in the foreground unless `--background` is supplied. A
background worker owns the same fenced lease and durable state as a foreground
worker; `attach` follows its live snapshots and detaches without cancelling the
job when interrupted. `Ctrl-C` on a foreground transfer pauses it without
discarding resumable state. Starting a new transfer first attempts recovery of
abandoned `running`, `recovering` and `cancelling` jobs; recovery can also be
requested explicitly with `jobs recover`.

`s3flow tui` opens the live terminal dashboard. Use the arrow keys or `j`/`k`
to select a job, `p` to pause, `r` to resume or retry, `c` to cancel and `q` to
detach. `s3flow tui --once --no-color` renders a plain, script-friendly snapshot.

Stable process exit codes:

| Code | Meaning |
| ---: | --- |
| `0` | Success, including a completed pause/cancel request |
| `1` | Internal or configuration failure |
| `2` | Invalid command or arguments |
| `3` | Job not found |
| `4` | Revision or worker-lease conflict |
| `5` | Transfer or cleanup failure |
| `130` | Interrupted by signal or cancelled context |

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
pending|running|paused|failed|recovering -> cancelling -> cancelled
```

`cancelling` remains recoverable until remote multipart or local temporary-file cleanup succeeds. `completed` and `cancelled` are terminal states. Progress and state timestamps cannot move backwards, and progress cannot be applied to terminal jobs. Persisted jobs, plans and parts use revisions to reject stale writers; worker leases fence concurrent execution and expose abandoned work for recovery.

## S3 object addressing

S3 objects are represented with project-owned types instead of AWS SDK structs. The parser accepts object URIs in this form:

```bash
s3://my-bucket/path/to/object.bin
```

The current parser intentionally rejects embedded user info, query parameters and fragments so transfer jobs remain durable and safe to log. AWS S3 support is the first backend target.
