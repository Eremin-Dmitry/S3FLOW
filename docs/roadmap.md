# Roadmap

## PR 1: Repository foundation

Commit:

```text
chore: initialize s3flow repository foundation
```

Scope:

- Go module;
- CLI shell;
- config loading;
- structured logging;
- CI;
- README;
- architecture docs.

Out of scope:

- S3 operations;
- job persistence;
- TUI;
- metrics server.

## PR 2: Job domain model and state machine

Commit:

```text
feat: add transfer job domain model and state machine
```

Scope:

- transfer job domain model;
- upload/download source and destination validation;
- lifecycle state machine;
- progress validation;
- transfer policy bounds for future adaptive concurrency;
- unit tests.

Out of scope:

- SQLite persistence;
- real S3 operations;
- scheduler;
- TUI.

## PR 3: Job persistence

Commit:

```text
feat: add persistent job repository with SQLite
```

Scope:

- repository contract in the job domain package;
- SQLite-backed job storage;
- schema initialization and migration table;
- job save/find/list/delete operations;
- persistence survival after process restart;
- `s3flow doctor` initializes the local state database;
- unit tests for persistence and recovery-style queries.

Out of scope:

- multipart part-level persistence;
- S3 operations;
- scheduler;
- TUI.

## PR 4: S3 backend interface and URI parser

Commit:

```text
feat: add S3 backend interface and URI parser
```

Scope:

- canonical `s3://bucket/key` parser;
- conservative AWS bucket and object key validation;
- provider-neutral object store backend interface;
- request/result types for HeadObject, ranged GetObject, PutObject and multipart lifecycle operations;
- checksum and server-side encryption value types;
- unit tests for URI parsing and backend request validation.

Out of scope:

- AWS SDK v2 implementation;
- real network calls;
- multipart transfer planner;
- retry and adaptive concurrency.

## PR 5: Foundation hardening

Scope:

- atomic job state and progress mutations;
- stronger completed/failed job invariants;
- transactional, ordered SQLite migrations;
- repository hygiene and generated-file ignores;
- Linux and macOS CI;
- a single local and CI verification command.

## PR 6: AWS S3 backend

Status: complete, including the S3-compatible integration workflow.

Scope:

- AWS SDK v2 client construction and credential chain;
- region, profile and endpoint configuration;
- provider error classification;
- implementation of the object-store backend contract;
- integration tests against an S3-compatible test service.

## PR 7: Transfer planning and durable parts

Status: complete.

Scope:

- upload and download planners;
- durable multipart upload and ranged-download part records;
- source and destination identity snapshots;
- atomic repository operations, worker leases and recovery queries.

## PR 8: Reliable upload engine

Status: complete.

Scope:

- single-request and multipart upload execution;
- bounded concurrency;
- retry with exponential backoff and jitter;
- checksums, cancellation, multipart abort and resume.

## PR 9: Reliable download engine

Status: complete.

Scope:

- ranged parallel downloads;
- temporary files and atomic destination replacement;
- remote object identity checks;
- checksums, cancellation and resume.

## PR 10: Scheduler and operational CLI

Status: complete.

Scope:

- job scheduler and worker lifecycle;
- crash recovery;
- `upload`, `download`, `jobs list`, `jobs show`, `pause`, `resume`, `cancel` and `retry`;
- progress output, signals and stable exit codes.

## PR 11: Production verification and releases

Status: complete.

Scope:

- failure-injection, crash/restart and end-to-end tests;
- real AWS smoke tests;
- security and vulnerability checks;
- reproducible cross-platform release artifacts and checksums;
- installation and operations documentation.

## PR 12: Background sessions

Status: complete.

Scope:

- background sessions and attach/detach protocol;
- background resume and retry.

## PR 13: Terminal dashboard

Status: complete.

Scope:

- full-screen live TUI;
- keyboard navigation and lifecycle controls;
- non-interactive one-shot rendering.

## PR 14: Adaptive transfer control

Status: complete.

Scope:

- bounded additive-increase/multiplicative-decrease concurrency;
- live adjustment telemetry and engine-level integration tests.

## PR 15: Metrics and observability

Status: complete.

Scope:

- loopback-by-default Prometheus metrics and health endpoints;
- durable job, session and adaptive-controller telemetry;
- structured, secret-safe lifecycle and adjustment logging.
