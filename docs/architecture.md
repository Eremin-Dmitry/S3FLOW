# s3flow architecture

## Goal

`s3flow` is not a thin S3 CRUD wrapper. It is a transfer engine with persistent jobs, adaptive concurrency, resumability, observability and a terminal-first workflow.

The current implementation covers the job domain, revisioned job and part
persistence, durable transfer planning, worker leases, recovery queries, the
object-store contract, its AWS SDK v2 implementation, reliable upload/download
engines, a lease-renewing scheduler and an operational CLI with detachable
worker sessions, a terminal dashboard, adaptive transfer control and a local
metrics endpoint.

## High-level components

```text
CLI / TUI
  -> App services
  -> Session manager
  -> Job manager and scheduler
  -> Transfer engine
  -> S3 backend abstraction
  -> AWS S3
```

## Design principles

1. **Jobs over commands**

   Uploads and downloads are represented as durable jobs. A job can be queued, paused, resumed, cancelled, recovered after a crash and inspected from the TUI.

2. **Backend isolation**

   AWS SDK types should stay inside the S3 backend package. Core transfer logic should use project-owned request/result types and interfaces.

3. **Cancellation everywhere**

   Network and disk operations accept `context.Context`. Execution cancellation preserves resumable transfer state; explicit job cancellation aborts a multipart upload or removes a download temporary file.

4. **Persistence first**

   Transfer part state must be stored before the system claims progress. This allows recovery after process crashes.

5. **Safe observability**

   Logs and metrics should help debugging without leaking credentials, tokens, signed URLs or sensitive headers.


## Job domain

The domain model deliberately does not import AWS SDK types. A transfer job owns:

- direction: upload or download;
- source and destination locations;
- lifecycle status;
- durable aggregate progress derived from part records;
- transfer policy bounds for adaptive concurrency.

Valid upload jobs use a local source and an S3 destination. Valid download jobs use an S3 source and a local destination. This keeps invalid transfer plans out of the scheduler and transfer engine.


## Persistence

The local state layer stores jobs, immutable endpoint identity snapshots, transfer plans, byte-range parts and worker leases in SQLite. The domain package owns the repository contract, while `internal/storage/sqlite` owns schema creation and SQL mapping. Schema changes are applied as ordered, transactional migrations. This keeps the scheduler and transfer engines testable through fake repositories and prevents storage details from leaking into transfer logic.

Jobs, plans and parts use monotonically increasing revisions for compare-and-swap updates. Part state and aggregate job progress are committed in one transaction, so visible progress cannot get ahead of durable execution state. A lease token fences each active worker; expired or missing leases make running and recovering jobs discoverable through a deterministic recovery query.

Transfer plans freeze the source and destination identities before execution. Upload plans record local file size and modification time; the upload engine verifies them before and after checksum calculation and once more before completion. Download plans record the remote object ETag and optional version ID. Downloads also reserve a temporary local path distinct from the final destination.

## S3 backend contract

The object store contract lives in `internal/objectstore`. It uses project-owned request and result types for object metadata, ranged reads, conditional single-object puts and multipart upload lifecycle operations. This keeps AWS SDK types isolated from transfer engines and allows failure-injection tests through fake backends.

S3 URIs are parsed by `pkg/s3uri`. The parser accepts canonical object addresses such as `s3://bucket/key`, rejects credentials/query/fragment data and applies conservative AWS bucket validation.

## Upload engine

`internal/transfer/upload` executes a persisted upload plan. A single planned part uses `PutObject`; larger plans use multipart upload with concurrency capped by the job policy. Every provider request carries a precomputed checksum, while reserved object metadata records the job ID and full source SHA-256 for completion reconciliation.

Each network attempt transitions its durable part through `running` and either `completed` or `failed`. Part state and aggregate progress remain atomic in SQLite. Job transitions use a lease-fenced compare-and-swap transaction, so an expired worker cannot mark a newer worker's job failed.

On resume, the engine lists remote multipart parts and adopts only parts proven by size and checksum. Completed local parts must still match the remote upload. `If-Match` or `If-None-Match` protects final destination replacement. A successfully completed object can be recognized by its reserved metadata after a lost response. Context cancellation leaves a known upload resumable; explicit cancellation aborts it and clears the durable upload ID.

Lease acquisition and renewal are owned by the scheduler. The engine validates the supplied token around durable and destructive operations.

## Download engine

`internal/transfer/download` executes a persisted download plan as bounded concurrent ranged reads. Each range is written at its planned offset in a mode-`0600` temporary regular file located beside the destination, which keeps final promotion on the same filesystem. Ranged requests use the planned object version and `If-Match` ETag, and the source identity is checked with `HeadObject` both before and after data transfer.

A part becomes durable only after its exact byte count and checksum have been written. Resume verifies every completed range in the temporary file, reuses matching data and repairs a corrupted or missing range from the immutable remote identity. Short reads, retryable provider failures and interrupted `running` parts are handled without publishing partial data. A provider full-object checksum, when available, is verified before promotion.

The engine fsyncs the temporary file, rechecks the source, destination and worker lease, and atomically renames the file over the destination. It also recognizes a fully verified destination after a crash between rename and the final job-state transaction. Context cancellation preserves resumable data; explicit job cancellation removes only a verified regular temporary path. Lease acquisition and renewal are scheduler responsibilities.

## Adaptive transfer control

`internal/transfer/adaptive` dispatches multipart upload parts and ranged
download parts against the concurrency bounds persisted in each job. Successful
parts use additive increase; retryable provider failures use multiplicative
decrease. Non-retryable errors stop the transfer without being mistaken for
capacity signals.

The controller records completed tasks, failed attempts, transferred bytes and
exponentially weighted latency and throughput. Engines expose every snapshot
through an observer hook so operational surfaces can consume telemetry without
coupling transfer correctness to metrics delivery. Explicit engine concurrency
in tests or embedded use fixes all three bounds to preserve deterministic
execution.

## Metrics and observability

`internal/metrics` exposes Prometheus text metrics and a health check through
`s3flow metrics serve`. Every scrape reads the SQLite repository and session
registry, so the endpoint has no second source of truth and continues to report
finished jobs after workers exit. It exports job counts, durable byte and part
progress, worker-session state and the latest adaptive concurrency, latency and
throughput snapshots.

The server listens on loopback by default, permits only `GET` and `HEAD`, sets
no-store and MIME-sniffing protections and does not export local paths, S3
bucket/key values, failure text or credentials. Structured lifecycle logs use
random job IDs for correlation and leave transfer locations out of events.

## Scheduler and recovery

`internal/scheduler` acquires a unique fenced lease before dispatching a persisted plan to its direction-specific engine. A heartbeat extends that lease while a separate poll observes durable pause and cancellation requests. Losing the lease cancels the worker, and every engine mutation still checks the token transactionally.

An interrupted foreground process leaves resumable transfer state and records the job as `paused`. A stale `running` job is moved through `recovering` after a new worker acquires its expired lease. Cancellation first enters the recoverable `cancelling` state; only successful multipart abort or temporary-file removal makes it terminal `cancelled`. This prevents a crash during cleanup from hiding an orphaned resource. `jobs recover` processes abandoned execution and cancellation work, and new transfer commands perform the same recovery scan before planning another job.

## Operational CLI

`internal/app` wires the planner, scheduler and engines into foreground `upload` and `download` commands. The planner freezes local and remote endpoint identities before persisting deterministic parts. `jobs list` and `jobs show` read durable progress, while `pause`, `resume`, `cancel` and `retry` perform validated compare-and-swap lifecycle changes.

SIGINT and SIGTERM cancel active network and disk work, preserve resumable state and produce a stable interrupted exit code. Usage, missing-job, ownership-conflict and transfer failures also have distinct process codes. Progress is emitted from durable job snapshots rather than optimistic byte counters.

## Background sessions

`--background` starts the planned job in a new process session and immediately
returns control to the caller. The worker reopens the same SQLite database,
acquires the normal fenced job lease and uses the same scheduler and transfer
engines as foreground execution.

Session metadata and logs live in a mode-`0700` directory beneath the configured
state directory. Records are written atomically under a cross-process file lock.
Live snapshots are broadcast over a mode-`0600` Unix socket whose short,
profile-specific name is derived with SHA-256. `attach` follows that socket
without taking job ownership. If a fast job has already exited, it falls back
to the final durable SQLite and session snapshots. Adaptive telemetry is
persisted in the session record and streamed on the same socket. A stopped
record remains available for diagnosis and a new session may be created for a
valid resume or retry.

## Terminal dashboard

`internal/tui` is a terminal renderer and event loop over the same repository
and session registry used by the CLI. It does not cache authoritative progress:
each refresh reads durable job snapshots and correlates them with session
records. Selection follows the job ID when result ordering changes.

Interactive mode uses a private alternate screen and raw input, restoring the
terminal on every normal, error and signal exit. Arrow keys or `j`/`k` move the
selection. Lifecycle keys call the existing pause, background resume/retry and
cancel application paths, so TUI actions keep the same validation, leases and
exit semantics as CLI commands. One-shot rendering is available without a TTY
for diagnostics and automation.
