# s3flow architecture

## Goal

`s3flow` is not a thin S3 CRUD wrapper. It is a transfer engine with persistent jobs, adaptive concurrency, resumability, observability and a terminal-first workflow.

The current implementation covers the job domain, revisioned job and part persistence, durable transfer planning, worker leases, recovery queries, the object-store contract and its AWS SDK v2 implementation. The transfer engine, scheduler and interactive layers remain planned work.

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

   All network and disk operations must accept `context.Context` once the transfer engine is implemented.

4. **Persistence first**

   Multipart transfer state must be stored before the system claims progress. This allows recovery after process crashes.

5. **Safe observability**

   Logs and metrics should help debugging without leaking credentials, tokens, signed URLs or sensitive headers.


## Job domain

The domain model deliberately does not import AWS SDK types. A transfer job owns:

- direction: upload or download;
- source and destination locations;
- lifecycle status;
- durable aggregate progress derived from part records;
- transfer policy bounds for future adaptive concurrency.

Valid upload jobs use a local source and an S3 destination. Valid download jobs use an S3 source and a local destination. This keeps invalid transfer plans out of the scheduler and transfer engine.


## Persistence

The local state layer stores jobs, immutable endpoint identity snapshots, transfer plans, byte-range parts and worker leases in SQLite. The domain package owns the repository contract, while `internal/storage/sqlite` owns schema creation and SQL mapping. Schema changes are applied as ordered, transactional migrations. This keeps the future scheduler and transfer engine testable through fake repositories and prevents storage details from leaking into transfer logic.

Jobs, plans and parts use monotonically increasing revisions for compare-and-swap updates. Part state and aggregate job progress are committed in one transaction, so visible progress cannot get ahead of durable execution state. A lease token fences each active worker; expired or missing leases make running and recovering jobs discoverable through a deterministic recovery query.

Transfer plans freeze the source and destination identities before execution. Upload plans record local file size and modification time; download plans record the remote object ETag and optional version ID. Downloads also reserve a temporary local path distinct from the final destination. Resume logic in the transfer engines must revalidate these snapshots before moving bytes.

## S3 backend contract

The object store contract lives in `internal/objectstore`. It uses project-owned request and result types for object metadata, ranged reads, single-object puts and multipart upload lifecycle operations. This keeps AWS SDK types isolated from the future transfer engine and allows failure-injection tests through fake backends.

S3 URIs are parsed by `pkg/s3uri`. The parser accepts canonical object addresses such as `s3://bucket/key`, rejects credentials/query/fragment data and applies conservative AWS bucket validation.
