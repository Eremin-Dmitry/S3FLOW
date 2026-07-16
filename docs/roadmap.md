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
