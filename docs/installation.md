# Installation for evaluation

## Before installing

`s3flow` is an experimental pet project. Installation instructions make the
prototype easy to evaluate; they do not imply support, stability or suitability
for production data.

Use a disposable bucket or test prefix and keep important data backed up
independently.

## Supported development systems

The current build and packaging setup targets:

- Linux on AMD64;
- macOS on Intel;
- macOS on Apple silicon.

Windows and static binaries are not supported. The SQLite implementation uses
CGO and links to the system `libsqlite3`.

## Build from source

Requirements:

- Go 1.26.5 or newer;
- a C compiler;
- SQLite development headers and library;
- `make`.

On Debian or Ubuntu:

```bash
sudo apt-get update
sudo apt-get install --yes build-essential libsqlite3-dev
```

On macOS, the Command Line Tools provide the compiler and system SQLite used by
the project.

Build and verify:

```bash
make check
make build
./bin/s3flow version
```

Create an isolated private state directory:

```bash
mkdir -p "$HOME/.config/s3flow-demo"
chmod 700 "$HOME/.config/s3flow-demo"
export S3FLOW_STATE_DIR="$HOME/.config/s3flow-demo"
```

Then run:

```bash
./bin/s3flow doctor
./bin/s3flow config show
```

## Installing an experimental archive

If a tagged archive is available, download it together with `SHA256SUMS`.
Verify the archive before extraction:

```bash
grep 's3flow_v0.1.0_linux_amd64.tar.gz$' SHA256SUMS \
  | shasum -a 256 -c -
tar -xzf s3flow_v0.1.0_linux_amd64.tar.gz
./s3flow version
```

A checksum verifies download integrity. It does not make the program
production-ready or establish provenance beyond the place from which the
checksum was obtained.

For local evaluation, install the binary on `PATH`:

```bash
sudo install -m 0755 ./s3flow /usr/local/bin/s3flow
s3flow doctor
```

## Developer packaging

Create deterministic archives twice on the current host:

```bash
make reproducible
make checksums VERSION=dev
```

Artifacts are written to `dist/`. The current reproducibility gate compares
builds made on the same runner; cross-machine reproducibility is future
hardening work.

## Updating the prototype

Stop foreground and background workers before replacing the binary. Back up the
entire state directory, including SQLite WAL and SHM files.

Do not downgrade after a schema migration. Do not resume an existing job after
changing AWS credentials, account, region or S3 endpoint. Because backend
identity is not persisted yet, create a fresh state directory after such a
change.

After updating:

```bash
s3flow version
s3flow doctor
s3flow jobs list
```

Run `s3flow jobs recover` only when the current AWS environment is known to
match the one used to create every recoverable job in that state directory.
