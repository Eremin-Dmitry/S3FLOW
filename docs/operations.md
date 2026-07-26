# Operations

## Credentials and endpoints

`s3flow` uses the AWS SDK default credential chain. Prefer short-lived
credentials from an AWS profile, workload identity or role. Do not put access
keys in command arguments, repository files or the `s3flow` state directory.

For AWS S3:

```bash
export AWS_REGION=eu-central-1
export AWS_PROFILE=production
```

For an S3-compatible service:

```bash
export AWS_REGION=us-east-1
export S3FLOW_S3_ENDPOINT=https://object-storage.example.com
export S3FLOW_S3_PATH_STYLE=true
```

Run `s3flow config show` to inspect non-secret effective settings and
`s3flow doctor` to verify local state initialization.

## State and file safety

The state database is `<S3FLOW_STATE_DIR>/s3flow.db`; the default state
directory is the operating system's user configuration directory plus
`s3flow`. Restrict the directory to the account running transfers.

Downloads write a hidden temporary file beside the destination and only replace
the destination after all ranges and checksums pass. Make sure that filesystem
has enough free space for the complete object. Do not delete hidden
`*.s3flow-*.part` files while their jobs are active or recoverable.

To back up state, stop active `s3flow` processes and copy the entire state
directory, including any SQLite `-wal` and `-shm` files that are present. A
database copied independently from its WAL is not a valid backup.

## Normal transfer workflow

```bash
s3flow upload ./archive.tar s3://my-bucket/backups/archive.tar
s3flow download s3://my-bucket/backups/archive.tar ./archive.tar
s3flow jobs list
s3flow jobs show <job-id>
```

Transfers run in the foreground by default. Pressing `Ctrl-C` pauses an active
foreground job after durable state has been written. Resume it with:

```bash
s3flow resume <job-id>
```

For a detached worker:

```bash
s3flow upload --background ./archive.tar s3://my-bucket/archive.tar
s3flow sessions
s3flow attach <job-id>
```

Interrupting `attach` only detaches the viewer; it does not signal the worker.
Session records and logs are stored under `<S3FLOW_STATE_DIR>/sessions`. Use
the `log_path` from `s3flow sessions --json` when a worker fails before it can
publish a live snapshot. A paused or failed job can be restarted in another
detached worker with `resume --background` or `retry --background`.

Multipart uploads and ranged downloads adapt their active concurrency between
the minimum and maximum stored in the job's transfer policy. Successful parts
increase concurrency gradually; retryable provider errors reduce it quickly.
The policy is persisted with the job, so resume and recovery retain the same
bounds.

The terminal dashboard combines durable jobs and worker sessions:

```bash
s3flow tui
```

Controls are shown on screen: arrow keys or `j`/`k` select, `p` pauses, `r`
resumes or retries in a new background worker, `c` cancels and `q` detaches.
Terminal state is restored when the dashboard exits. For logs, pipes or a quick
support snapshot, use:

```bash
s3flow tui --once --no-color
```

Use `retry` only for a job in `failed` state. Use `cancel` when remote multipart
state or a local temporary file should be cleaned up:

```bash
s3flow retry <job-id>
s3flow cancel <job-id>
```

## Crash recovery

A process killed without graceful shutdown can leave a short-lived worker lease
and a job in `running` state. Wait for the prior process to exit, then run:

```bash
s3flow jobs recover
```

Recovery fences out the former worker, validates the persisted source identity
and resumes incomplete parts. It does not redownload a completed part whose
durable checksum still matches its temporary-file range.

If recovery reports that a lease is held, first confirm that no other `s3flow`
process is working on that profile. Retry after the lease expires. Never run
multiple state directories against the same job and assume their progress can
be merged.

## Troubleshooting

- `s3flow doctor` fails: check state-directory ownership, free disk space and
  SQLite availability.
- authentication fails: verify the SDK credential source and system clock;
  credentials are not stored by `s3flow`.
- source changed: restart as a new job after confirming the intended object or
  local file.
- destination changed: inspect the destination before retrying; the client will
  not silently overwrite data that differs from the plan snapshot.
- checksum mismatch: preserve the failed job and temporary data for diagnosis,
  verify the endpoint and retry only after the cause is understood.
- exit code `4`: another worker or stale revision won a state update.
- exit code `5`: the transfer or its cleanup failed.
- exit code `130`: the process was interrupted.

Use `S3FLOW_LOG_LEVEL=debug` for diagnosis. Logs redact attributes whose names
look secret, but they should still be handled as operationally sensitive data.

## Metrics and health

Start the Prometheus-compatible endpoint in a separate process:

```bash
s3flow metrics serve
curl --fail http://127.0.0.1:9090/healthz
curl --fail http://127.0.0.1:9090/metrics
```

The default address is `127.0.0.1:9090`. Change it with
`S3FLOW_METRICS_LISTEN` or `--listen`; binding to a non-loopback address should
only be done behind host-level access controls. The endpoint has no built-in
authentication or TLS.

Metrics include durable job state and progress, session counts and the latest
adaptive concurrency, EWMA throughput and latency written by background
workers. Transfer paths, S3 bucket/key values, failure messages and credentials
are intentionally excluded. Prometheus should scrape `/metrics`; process
health checks should use `/healthz`.

## Release and service verification

Pull requests and pushes run the regular test suite, a multipart round trip
against a pinned MinIO source release, vulnerability scanning and CodeQL. Tag
builds repeat the release gates, build twice on each native runner and compare
the results before publishing archives and `SHA256SUMS`.

The manually dispatched `AWS Smoke` workflow performs the same multipart
upload/download round trip against real AWS S3. Configure a protected GitHub
environment named `aws-smoke` with:

- environment variable `AWS_REGION`;
- environment variable `S3FLOW_SMOKE_BUCKET` naming an existing test bucket;
- secret `AWS_ROLE_ARN` for a least-privilege OIDC role.

The role needs object read/write/delete access only under the
`s3flow-integration/` prefix in that bucket. The test deletes its object. Run
this workflow for every release candidate before creating its version tag.
