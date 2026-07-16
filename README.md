# s3flow

`s3flow` is a production-oriented S3 transfer client focused on reliable large-object uploads and downloads.

The project is intentionally built around transfer jobs rather than one-off CRUD commands. The target feature set includes:

- adaptive upload/download concurrency;
- retry with exponential backoff and jitter;
- resumable multipart upload/download;
- persistent jobs with crash recovery;
- terminal TUI with sessions, attach/detach, live progress and metrics;
- observability, metrics and safe logging;
- AWS S3 support first, with room for S3-compatible backends later.

## Current milestone

Milestone 1: transfer job domain model and storage contracts.

Implemented now:

- Go module layout;
- build metadata;
- config loading;
- structured logging with redaction;
- basic CLI shell;
- CI pipeline;
- project documentation;
- durable transfer job domain model;
- upload/download location validation;
- lifecycle state machine;
- progress and transfer policy validation;
- SQLite-backed job persistence;
- S3 URI parser;
- provider-neutral object store backend interface for future AWS SDK integration.

## Requirements

- Go 1.23+.

## Build

```bash
make build
./bin/s3flow version
```

## Test

```bash
make test
```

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
| `AWS_REGION` | AWS region for future S3 operations | empty |

Secrets must not be stored in `s3flow` config. AWS credentials will be resolved through the AWS SDK credential chain in the S3 milestone.


## Job lifecycle

Transfer operations are modeled as durable jobs. The current domain layer supports these states:

```text
pending -> running -> completed
pending -> running -> paused -> running
running -> failed -> recovering -> running
running|paused|failed|recovering -> cancelled
```

`completed` and `cancelled` are terminal states. Progress updates cannot move backwards and cannot be applied to terminal jobs.

## S3 object addressing

S3 objects are represented with project-owned types instead of AWS SDK structs. The parser accepts object URIs in this form:

```bash
s3://my-bucket/path/to/object.bin
```

The current parser intentionally rejects embedded user info, query parameters and fragments so transfer jobs remain durable and safe to log. AWS S3 support is the first backend target.
