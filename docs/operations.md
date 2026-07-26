# Safe evaluation and operations

## Scope

This guide describes how to evaluate the current pet-project implementation
with reduced risk. It is not a production runbook.

Use:

- disposable local files;
- a dedicated test bucket or prefix;
- short-lived credentials without production access;
- a private state directory;
- destination paths that no other process modifies.

## Credentials and endpoints

`s3flow` uses the AWS SDK default credential chain.

For a test AWS account:

```bash
export AWS_REGION=eu-central-1
export AWS_PROFILE=s3flow-test
```

For a disposable S3-compatible service:

```bash
export AWS_REGION=us-east-1
export S3FLOW_S3_ENDPOINT=https://object-storage.test.example
export S3FLOW_S3_PATH_STYLE=true
```

Use HTTPS for non-loopback endpoints. Do not put access keys in command
arguments, repository files or the state directory.

Run:

```bash
s3flow config show
s3flow doctor
```

`S3FLOW_PROFILE` is currently only a display label. It does not select
`AWS_PROFILE`, partition the database or bind jobs to one account.

## State-directory safety

The database is `<S3FLOW_STATE_DIR>/s3flow.db`. Create its parent directory
yourself and verify the permissions:

```bash
mkdir -p "$HOME/.config/s3flow-demo"
chmod 700 "$HOME/.config/s3flow-demo"
export S3FLOW_STATE_DIR="$HOME/.config/s3flow-demo"
```

Do not point `S3FLOW_STATE_DIR` at a shared or mode-`0755` directory. The
current implementation does not correct permissions of an existing directory,
and SQLite file modes depend on the process umask.

Session records and logs are stored under
`<S3FLOW_STATE_DIR>/sessions`. Treat the whole state tree as sensitive: it can
contain local paths, bucket/key names and error details.

To back up state, stop all `s3flow` processes and copy the entire directory,
including `-wal` and `-shm` files.

## Stable-environment rule

Keep these values unchanged for the complete lifetime of a job:

- AWS account and credentials;
- `AWS_PROFILE`;
- `AWS_REGION`;
- `S3FLOW_S3_ENDPOINT`;
- `S3FLOW_S3_PATH_STYLE`;
- `S3FLOW_STATE_DIR`.

The durable plan does not currently record enough information to detect an
account or endpoint change. If any value changes, do not resume or recover old
jobs. Use a new private state directory and create new jobs.

This rule is especially important because starting a new upload or download
attempts to recover abandoned running jobs first.

## File and object naming

Until identifier handling is hardened:

- do not use local paths with leading or trailing whitespace;
- do not use S3 keys with leading or trailing whitespace;
- do not download over a valuable existing file;
- do not let another program modify a download destination while a job runs.

Downloads use a hidden `*.s3flow-*.part` file beside the destination. The final
rename prevents partial publication, but it is not an atomic compare-and-swap
against unrelated writers.

Do not delete temporary part files for active or recoverable jobs.

## Basic evaluation workflow

```bash
s3flow upload ./sample.bin s3://test-bucket/s3flow-demo/sample.bin
s3flow download s3://test-bucket/s3flow-demo/sample.bin ./sample.downloaded.bin
s3flow jobs list
s3flow jobs show <job-id>
```

Compare the source and destination independently after the command completes.

Foreground `Ctrl-C` requests a pause while preserving resumable state:

```bash
s3flow resume <job-id>
```

Only resume if the S3 environment has not changed.

## Detached workers

```bash
s3flow upload --background ./sample.bin s3://test-bucket/s3flow-demo/sample.bin
s3flow sessions
s3flow attach <job-id>
```

Interrupting `attach` detaches the viewer; it does not stop the worker.

A paused or failed job can be launched in another detached worker:

```bash
s3flow resume --background <job-id>
s3flow retry --background <job-id>
```

Background sessions are implemented for the supported Unix platforms and are
not an authenticated multi-user service.

## TUI

```bash
s3flow tui
```

Controls:

- arrow keys or `j`/`k`: select;
- `p`: pause;
- `r`: resume or retry;
- `c`: cancel;
- `q`: detach.

For non-interactive output:

```bash
s3flow tui --once --no-color
```

## Cancellation

```bash
s3flow cancel <job-id>
```

Upload cancellation attempts to abort a known multipart upload. Download
cancellation removes the planned temporary file. Failed cleanup remains visible
through the `cancelling` state and may be retried.

This behavior has automated tests, but orphan detection should still be checked
independently when evaluating failure scenarios.

## Crash recovery

After confirming that the original process has stopped and the S3 environment
has not changed:

```bash
s3flow jobs recover
```

Recovery:

- waits for or takes over an expired lease;
- validates persisted source metadata;
- reconciles multipart parts or temporary download ranges;
- resumes incomplete work.

It cannot currently prove that the current endpoint and account are the same
ones used during planning.

## Metrics

```bash
s3flow metrics serve
curl --fail http://127.0.0.1:9090/healthz
curl --fail http://127.0.0.1:9090/metrics
```

The default bind address is loopback. The endpoint has no authentication or
TLS. Binding to a non-loopback address requires external network access
controls.

Metrics intentionally exclude transfer paths, S3 bucket/key values, failure
messages and credentials. They include job status, byte/part progress, session
state and adaptive-transfer telemetry.

## Troubleshooting

- `doctor` fails: verify ownership, permissions, free space and SQLite support.
- authentication fails: verify the SDK credential source and system clock.
- source changed: create a new job after confirming the intended source.
- destination changed: preserve both files and investigate; do not repeatedly
  force the same destination.
- checksum mismatch: preserve temporary state for diagnosis and verify the
  provider behavior.
- exit code `4`: another worker or stale revision won a state update.
- exit code `5`: transfer or cleanup failed.
- exit code `130`: the process was interrupted.

Debug logs are operationally sensitive even though attributes with
secret-looking keys are redacted:

```bash
export S3FLOW_LOG_LEVEL=debug
```

## CI and external verification

The repository defines:

- Linux and macOS race-enabled unit tests;
- a pinned MinIO integration workflow;
- a manually dispatched real AWS round-trip workflow;
- `govulncheck`, dependency review and CodeQL;
- native archive and checksum generation.

These gates improve confidence in the prototype. They do not cover the known
production blockers or every provider, filesystem and crash boundary.
