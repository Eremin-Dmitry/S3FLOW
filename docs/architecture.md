# Architecture

## Status and intent

`s3flow` is an advanced pet project that explores the architecture of a
durable S3 transfer client. The implementation is broad enough to exercise
realistic failure modes, but some trust-boundary and publication invariants are
still incomplete. This document describes both the implemented design and its
known limits.

## High-level components

```text
CLI / TUI
  -> application services
  -> session manager
  -> job scheduler and worker leases
  -> upload/download engines
  -> provider-neutral object-store interface
  -> AWS SDK v2 S3 backend

SQLite
  <- jobs, plans, parts, leases and progress
```

The implementation uses project-owned domain and backend types so that AWS SDK
types stay inside `internal/objectstore/awss3`.

## Design goals

1. **Jobs instead of one-off commands**

   A transfer is represented by a durable job that can be inspected, paused,
   resumed, cancelled and recovered.

2. **Durable progress**

   Part state is committed before aggregate progress is reported. A restart
   should be able to distinguish verified work from an interrupted attempt.

3. **Fenced ownership**

   Workers acquire expiring leases with random tokens. Leased mutations verify
   the token and job revision in the same SQLite transaction.

4. **Backend isolation**

   Transfer engines depend on a provider-neutral interface rather than AWS SDK
   request and response structures.

5. **Cancellation-aware I/O**

   Network operations, retry waits and scheduler control paths accept
   `context.Context`.

6. **Observable without a second source of truth**

   CLI, TUI and metrics read the same durable repository used by workers.

These are implemented design goals. They are not a complete threat model or a
guarantee against unrelated local processes and configuration changes.

## Job domain and lifecycle

A job stores:

- direction;
- local and S3 locations;
- lifecycle status;
- durable byte and part progress;
- transfer-policy bounds;
- timestamps and an optimistic-concurrency revision.

Valid uploads have a local source and S3 destination. Valid downloads have an
S3 source and local destination.

```text
pending -> running -> completed
pending -> running -> paused -> running
running -> failed -> recovering -> running
pending|running|paused|failed|recovering -> cancelling -> cancelled
```

`cancelling` remains recoverable until cleanup succeeds. `completed` and
`cancelled` are terminal.

## Persistence

The SQLite layer stores:

- jobs;
- source and destination identity snapshots;
- transfer plans;
- deterministic byte-range parts;
- multipart upload IDs;
- worker leases.

Migrations are ordered and transactional. Jobs, plans and parts use
monotonically increasing revisions. Saving a part and recomputing aggregate
progress happen in one transaction.

The store is serialized inside each process and uses SQLite WAL mode for
cross-process access.

### Persistence boundary that is still missing

The plan stores an S3 bucket, key, ETag and optional version ID, but it does not
store a durable backend binding. Endpoint, region, AWS account or credential
identity are resolved again from the process environment.

Consequences:

- a resumed job can connect to a different endpoint or account;
- a background worker is safe only while it inherits the original environment;
- automatic recovery after an environment change can act on the wrong backend;
- `S3FLOW_PROFILE` does not currently isolate state.

A production design should persist a non-secret backend identity and reject
resume/recovery when the current backend does not match it.

## Upload engine

The upload engine:

- opens and validates the planned regular source file;
- calculates per-part checksums and a full SHA-256 digest;
- uses `PutObject` for a single part;
- creates and reconciles multipart uploads for larger objects;
- persists every attempt and completed part;
- uses destination `If-Match` or `If-None-Match` preconditions;
- recognizes its own completed object through reserved metadata;
- aborts known multipart uploads during explicit cancellation.

The source identity currently relies on size and modification time around the
open file and checksum pass. This is useful accidental-change detection, not a
hostile-filesystem guarantee.

## Download engine

The download engine:

- freezes remote size, ETag and optional version ID;
- performs bounded concurrent ranged reads;
- writes each range at its planned offset in a mode-`0600` temporary file;
- verifies completed temporary ranges before reuse;
- repairs corrupt or missing ranges;
- verifies a provider full-object checksum when available;
- fsyncs and renames the complete temporary file beside the destination.

The adjacent temporary file ensures that the final rename is on the same
filesystem. This prevents a partial file from being published.

### Publication boundary that is still missing

The final destination check and `rename` are separate operations. An unrelated
process can change the destination between them, and the rename can overwrite
that change. Existing destination identity also uses size and modification
time, which are not a cryptographic or inode-stable identity.

A production design needs explicit overwrite semantics and a platform-specific
conditional publication strategy. Until then, evaluation should use a new,
uncontended destination path.

## Adaptive concurrency

Multipart uploads and ranged downloads run through a shared adaptive pool.
Successful tasks use additive increase; retryable failures use multiplicative
decrease. The controller remains inside bounds stored with the job.

Snapshots contain:

- active concurrency and bounds;
- successful tasks and failed attempts;
- transferred bytes;
- EWMA latency and throughput;
- the most recent adjustment reason.

The controller affects scheduling efficiency, not the correctness of durable
part state.

## Scheduler and recovery

The scheduler:

- acquires an expiring job lease;
- marks abandoned running work as recovering;
- renews the lease on a heartbeat;
- polls for pause and cancellation requests;
- cancels the executor if the lease is lost;
- dispatches direction-specific cleanup for cancelling jobs.

Process-crash tests exercise recovery of partial downloads. Recovery is still
subject to the missing backend binding described above.

## Background sessions

Detached workers reuse the same repository, scheduler and engines as foreground
transfers. Session records and logs live beneath the state directory. Registry
updates use a cross-process file lock and atomic rename. Live snapshots are sent
over a mode-`0600` Unix socket with a short hashed path.

This is designed for a single local user on supported Unix platforms. It is not
a multi-user daemon or an authenticated IPC service.

## TUI and metrics

The TUI rereads durable state on each refresh and delegates actions to the same
application commands used by the CLI.

The metrics server exports durable job state, session state and adaptive
telemetry. It excludes transfer locations and failure text from metric labels.
It binds to loopback by default, but has no authentication or TLS.

## Security boundaries

Current defensive measures include:

- AWS SDK credential-chain use instead of storing credentials;
- rejection of credentials, queries and fragments in S3 URIs;
- parameterized SQLite statements;
- private session files and sockets;
- structured logging with key-based redaction;
- conditional S3 destination writes;
- checksums and lease-fenced durable mutations.

Known gaps include:

- backend/account identity is not durable;
- existing state-directory permissions are not enforced;
- local destination publication is not conditional;
- valid whitespace at path/key boundaries can be normalized;
- log redaction is conservative but not a formal data-loss-prevention system.

See [Production-readiness target](production-readiness.md) for the required
hardening work.
