# Production-readiness target

## Current classification

`s3flow` is a feature-rich pet project, not a production-ready transfer client.

The current implementation is suitable for:

- learning and architecture discussion;
- portfolio review;
- experiments with disposable local and S3 data;
- fault-injection and recovery research.

It is not suitable for:

- the only copy of important data;
- unattended production transfers;
- recovery across changing accounts or endpoints;
- destinations modified by unrelated processes;
- multi-user state directories;
- environments that require a formal support or security SLA.

## What is already implemented

- durable jobs, plans and parts in SQLite;
- optimistic-concurrency revisions;
- fenced and renewable worker leases;
- single and multipart uploads;
- ranged resumable downloads;
- retries with exponential backoff and jitter;
- part checksums and supported full-object verification;
- multipart and temporary-file reconciliation;
- cancellation cleanup;
- foreground and detached workers;
- attach/detach and terminal dashboard;
- adaptive concurrency and metrics;
- race-enabled tests and process-crash coverage;
- MinIO integration and optional AWS smoke workflows;
- vulnerability scanning and deterministic archive tooling.

This is a strong prototype foundation. The remaining blockers are primarily
about trust boundaries and exact publication semantics rather than feature
count.

## Blocking issues

### 1. Durable backend identity

Problem:

- plans do not persist endpoint, region, provider/account identity or a binding
  to the credential environment;
- resume and recovery rebuild the backend from current environment variables;
- automatic recovery can therefore act on a different S3 environment.

Required before production:

- persist a non-secret backend binding with every job;
- define which configuration changes are compatible;
- verify the current backend before any remote read, write, abort or recovery;
- isolate state by profile or make profile ownership explicit;
- add cross-account and changed-endpoint negative tests.

### 2. Exact resource-name preservation

Problem:

- local paths and S3 keys are normalized with `strings.TrimSpace`;
- distinct valid resources can collapse into the same internal identifier.

Required before production:

- preserve paths and keys exactly after parsing;
- validate emptiness without modifying the value;
- add round-trip tests for encoded spaces and whitespace-bearing filenames;
- document intentionally unsupported key forms without silently rewriting them.

### 3. Conditional local publication

Problem:

- the completed temporary file is published with a normal rename;
- destination validation and rename are separate operations;
- destination identity is based on size and modification time;
- a concurrent writer can be overwritten after the final check.

Required before production:

- define explicit overwrite and no-overwrite modes;
- use platform-specific no-replace publication where appropriate;
- design safe semantics for replacing a previously inspected file;
- test with a synchronization barrier immediately before publication;
- test replacement by a same-size, same-mtime file.

### 4. State ownership and permissions

Problem:

- mode `0700` is used only when a directory is created;
- existing permissive directories are accepted;
- SQLite files can inherit broadly readable modes.

Required before production:

- reject symlinked, incorrectly owned or overly permissive state directories;
- enforce or validate a private state root;
- ensure the database, WAL and SHM files are not exposed through parent
  permissions;
- cover existing-directory and custom-umask cases in tests.

## Additional hardening

- formalize a threat model for local files, IPC, logs and metrics;
- sanitize terminal-facing untrusted text;
- add filesystem fault injection around fsync, close and rename;
- validate provider limits such as object and multipart-part sizes;
- test more S3-compatible implementations;
- exercise long-running lease renewal under database contention;
- test cleanup after failures at every remote multipart boundary;
- pin CI actions to reviewed immutable revisions;
- verify release reproducibility across independent hosts;
- define schema backup, downgrade and corruption-recovery procedures;
- add fuzzing for URI parsing, persisted-record decoding and state transitions.

## Quality gates

Current gates:

- formatting;
- `go vet`;
- race-enabled unit tests;
- process-crash tests;
- build verification;
- MinIO integration in CI;
- optional AWS smoke testing;
- module verification and `govulncheck`;
- dependency review and CodeQL;
- same-host reproducibility comparison;
- release archive checksums.

Required release policy:

- `v0.x` releases must be labelled experimental;
- release notes must link to the known limitations;
- production-readiness claims must not be made while any blocking issue above
  remains open;
- a future stable release requires independent review of recovery, local
  publication and backend-binding semantics.

## Definition of done for a future stable release

A stable release should be able to demonstrate:

- every resumed job proves that it is using the intended backend;
- resource identifiers are preserved exactly;
- completed downloads cannot silently overwrite a destination changed after
  planning;
- state and session data are private by construction;
- completed jobs have verified every planned byte;
- stale workers cannot mutate newer state;
- failed cleanup remains visible and retryable;
- crash recovery is covered at real process boundaries;
- supported provider and platform behavior is documented and tested;
- release artifacts and their provenance can be independently verified.
