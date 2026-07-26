# Roadmap

## Project direction

`s3flow` has reached the stage of a feature-rich pet-project prototype. The
next phase is not adding more user-facing features. It is reducing the gap
between an impressive demonstration and a transfer client that can make strong
data-safety claims.

## Implemented prototype milestones

### Foundation

- Go module and CLI structure;
- configuration and structured logging;
- Linux and macOS CI;
- architecture, installation and operations documentation.

### Durable domain and persistence

- transfer job state machine;
- validated source and destination locations;
- SQLite jobs, plans, parts and leases;
- transactional migrations;
- optimistic-concurrency revisions;
- atomic part/progress persistence.

### S3 backend

- provider-neutral object-store contract;
- AWS SDK v2 implementation;
- HeadObject, ranged reads, PutObject and multipart lifecycle operations;
- provider error classification;
- checksums and conditional destination requests;
- MinIO and optional real-AWS integration workflows.

### Transfer engines

- single-request and multipart uploads;
- bounded concurrent ranged downloads;
- resumable part reconciliation;
- retry with exponential backoff and jitter;
- temporary-file verification and final rename;
- explicit cancellation and cleanup;
- process-crash recovery tests.

### Operational interfaces

- job inspection and lifecycle commands;
- foreground signal handling;
- detached worker sessions;
- attach/detach over Unix sockets;
- terminal dashboard;
- adaptive concurrency;
- Prometheus-compatible metrics;
- native archive and checksum generation.

## Pre-production blockers

### P0: Bind jobs to a backend identity

Deliverables:

- add a durable backend-binding model;
- persist provider, canonical endpoint, region and an appropriate non-secret
  account/environment identity;
- reject resume, recovery and cleanup when binding validation fails;
- make `S3FLOW_PROFILE` meaningful or remove it;
- prevent automatic recovery from acting across configuration changes;
- add changed-account, changed-region and changed-endpoint tests.

### P0: Preserve resource identifiers exactly

Deliverables:

- remove silent `TrimSpace` normalization from local paths and S3 keys;
- retain validation for empty and unsupported values;
- add parser/domain/backend round-trip tests;
- cover percent-encoded leading and trailing spaces;
- cover valid Unix filenames containing boundary whitespace.

### P0: Define safe download publication

Deliverables:

- expose explicit overwrite policy;
- implement atomic no-replace publication on supported platforms;
- define behavior for a destination that existed at planning time;
- strengthen destination identity beyond size and mtime;
- add deterministic races immediately before rename;
- preserve recoverable data on every publication conflict.

### P1: Enforce private local state

Deliverables:

- validate state-directory ownership, type and permissions;
- reject symlinked or shared state roots;
- verify database/WAL/SHM exposure;
- add tests for pre-existing mode-`0755` directories and common umasks;
- document backup and corruption-recovery behavior.

## Further hardening

### Filesystem and process safety

- inject failures into truncate, write, fsync, close, rename and directory sync;
- audit temporary-file and Unix-socket path races;
- test lease renewal under SQLite contention;
- define behavior after machine suspend and significant clock changes;
- fuzz persisted JSON and SQLite mapping boundaries.

### Provider correctness

- validate AWS object and multipart limits before network transfer;
- test versioned, unversioned, SSE-S3 and SSE-KMS objects;
- test more S3-compatible providers;
- expand lost-response tests around create, upload, complete and abort;
- document which conditional operations each provider must support.

### Security and observability

- write a formal threat model;
- review error and terminal-output sanitization;
- add metrics authentication guidance or optional protection;
- pin third-party CI actions to immutable revisions;
- define a private vulnerability-response process for stable releases.

### Release engineering

- compare reproducible artifacts across independent hosts;
- document toolchain and native-library provenance;
- publish an SBOM;
- sign release artifacts and checksums;
- define supported-version and migration policies.

## Release plan

- `v0.x`: experimental pet-project releases for evaluation;
- `v0.x` release notes must include the known limitations;
- no stable or production-ready label while a P0 blocker remains;
- a future `v1.0` requires independent review and passing the
  [production-readiness target](production-readiness.md).
