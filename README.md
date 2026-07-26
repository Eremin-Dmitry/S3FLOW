# s3flow

> **Project status:** `s3flow` is an advanced pet project and portfolio
> project. It explores how a durable S3 transfer client can be designed, but it
> is not production-ready and should not be trusted with the only copy of
> important data.

`s3flow` is a Go CLI for resumable uploads and downloads. Instead of treating
each command as a one-off request, it models a transfer as a persistent job with
parts, progress, lifecycle state and a worker lease.

The repository is intended to demonstrate backend design, concurrency,
durability, failure recovery, testing and operational tooling. It contains a
large working implementation, while deliberately documenting the gaps that
still separate a feature-rich prototype from a production transfer client.

## What the project demonstrates

- a domain model with validated job and part state transitions;
- SQLite persistence with transactional migrations and optimistic concurrency;
- fenced worker leases that prevent stale workers from committing newer state;
- single-request and multipart S3 uploads;
- concurrent ranged downloads into resumable temporary files;
- retries with exponential backoff and jitter;
- per-part checksums and supported full-object checksum verification;
- crash recovery and multipart reconciliation;
- foreground and detached workers with attach/detach;
- an interactive terminal dashboard;
- adaptive transfer concurrency;
- Prometheus-compatible metrics and structured logging;
- unit, race, process-crash and S3 integration tests;
- native Linux and macOS release packaging.

These are engineering exercises and implemented features, not a claim that all
production failure modes have been solved.

## Important limitations

The following issues are known and must be addressed before the project can be
described as production-ready:

1. **A durable job is not bound to one S3 environment.**

   Region, endpoint, credential identity and account identity are not persisted
   with the transfer plan. Resuming or automatically recovering a job after
   changing `AWS_PROFILE`, credentials, `AWS_REGION` or
   `S3FLOW_S3_ENDPOINT` can address a different backend. This is particularly
   dangerous for uploads to a key that did not exist when the job was planned.

2. **Some resource names are normalized with `strings.TrimSpace`.**

   Local paths and S3 object keys with leading or trailing whitespace can be
   changed into a different path or key. Avoid such names when evaluating the
   project.

3. **Download publication is atomic, but not a conditional compare-and-swap.**

   Renaming the completed temporary file prevents publication of a partial
   download. It does not prevent another process from changing the destination
   between the last identity check and the final rename. Do not download over a
   valuable file or a path that another process may modify.

4. **Existing state-directory permissions are not fully enforced.**

   A newly created state directory uses mode `0700`, but an existing directory
   with broader permissions is not rejected or tightened. SQLite files may be
   created with permissions such as `0644`, depending on the process umask.
   Always use a dedicated private state directory.

Additional constraints:

- only Unix-like platforms currently support background sessions;
- SQLite is linked through CGO and the system `libsqlite3`;
- Windows and static builds are not supported;
- the metrics endpoint has no authentication or TLS;
- compatibility with every S3-compatible provider is not guaranteed;
- passing the included test suite does not replace independent security,
  durability and interoperability testing.

See [Production-readiness target](docs/production-readiness.md) for the
hardening work that remains.

## Safe evaluation

Use disposable local files, a dedicated test bucket or prefix, and credentials
that cannot access production data. Keep the same S3 endpoint, region and
credential environment for the entire lifetime of a job.

Create a private state directory explicitly:

```bash
mkdir -p "$HOME/.config/s3flow-demo"
chmod 700 "$HOME/.config/s3flow-demo"
export S3FLOW_STATE_DIR="$HOME/.config/s3flow-demo"
```

Do not resume old jobs after changing AWS credentials, account, region or
endpoint. Create a new state directory instead.

## Requirements

- Go 1.26.5 or newer;
- a C compiler;
- SQLite development headers and library;
- `make`.

## Build and test

```bash
make build
./bin/s3flow version
```

Run the local quality gates:

```bash
make check
```

`make check` checks formatting, runs `go vet`, executes race-enabled tests and
builds the CLI.

Additional developer checks:

```bash
make integration   # requires the documented disposable S3 test environment
make security      # requires govulncheck and network access to its database
make reproducible  # compares two builds made on the same host
make checksums VERSION=dev
```

The reproducibility check is useful for detecting nondeterminism on one build
host. It is not yet proof of reproducibility across independent toolchains and
machines.

## Example commands

```bash
s3flow help
s3flow version
s3flow doctor
s3flow config show

s3flow upload ./archive.tar s3://test-bucket/demo/archive.tar
s3flow download s3://test-bucket/demo/archive.tar ./downloaded-archive.tar

s3flow upload --background ./archive.tar s3://test-bucket/demo/archive.tar
s3flow sessions
s3flow attach <job-id>
s3flow tui

s3flow jobs list
s3flow jobs show <job-id>
s3flow pause <job-id>
s3flow resume <job-id>
s3flow cancel <job-id>
s3flow retry <job-id>
s3flow jobs recover

s3flow metrics serve
```

Foreground `Ctrl-C` pauses a transfer and preserves its resumable state.
Interrupting `attach` detaches the viewer without cancelling the worker.

## Configuration

| Variable | Description | Default |
| --- | --- | --- |
| `S3FLOW_PROFILE` | Display-only logical profile label | `default` |
| `S3FLOW_STATE_DIR` | Local SQLite and session state directory | OS config dir + `/s3flow` |
| `S3FLOW_LOG_LEVEL` | `debug`, `info`, `warn`, `error` | `info` |
| `AWS_REGION` | Region resolved by the AWS SDK | SDK resolution |
| `AWS_PROFILE` | AWS SDK shared-config profile | SDK resolution |
| `S3FLOW_S3_ENDPOINT` | Optional S3-compatible base endpoint | empty |
| `S3FLOW_S3_PATH_STYLE` | Use path-style S3 addressing | `false` |
| `S3FLOW_METRICS_LISTEN` | Metrics listen address | `127.0.0.1:9090` |

`S3FLOW_PROFILE` currently labels output only. It does not select
`AWS_PROFILE`, isolate the state database or protect recovery from configuration
changes.

Credentials are resolved through the AWS SDK credential chain and are not
intentionally stored in the job database.

## Job lifecycle

```text
pending -> running -> completed
pending -> running -> paused -> running
running -> failed -> recovering -> running
pending|running|paused|failed|recovering -> cancelling -> cancelled
```

Jobs, plans and parts use revisions to reject stale writes. Active workers hold
leases with random fencing tokens. Part completion and aggregate progress are
committed together in SQLite.

Those mechanisms protect local durable state from cooperating `s3flow`
workers. They do not bind a job to an AWS account and do not coordinate with
unrelated programs modifying the same local or remote destination.

## S3 object addressing

Object URIs use the form:

```text
s3://bucket/path/to/object.bin
```

The parser rejects embedded credentials, queries, fragments and several
ambiguous forms. Until the known normalization issue is fixed, do not use
object keys with leading or trailing whitespace.

## Documentation

- [Architecture](docs/architecture.md)
- [Installation](docs/installation.md)
- [Safe evaluation and operations](docs/operations.md)
- [Production-readiness target](docs/production-readiness.md)
- [Roadmap](docs/roadmap.md)
- [Security policy](SECURITY.md)
