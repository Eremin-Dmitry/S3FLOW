# Installation

## Supported systems

The release pipeline builds native archives for:

- Linux on AMD64;
- macOS on Intel;
- macOS on Apple silicon.

Windows and static binaries are not currently supported. `s3flow` uses CGO and
links to the system SQLite library.

## Install a release archive

Download the archive for your operating system and architecture together with
`SHA256SUMS` from the matching GitHub release. Verify the archive before
extracting it:

```bash
grep 's3flow_v1.2.3_linux_amd64.tar.gz$' SHA256SUMS \
  | shasum -a 256 -c -
tar -xzf s3flow_v1.2.3_linux_amd64.tar.gz
./s3flow version
```

Move the verified binary to a directory on `PATH`, for example:

```bash
sudo install -m 0755 ./s3flow /usr/local/bin/s3flow
s3flow doctor
```

Replace the sample version and platform in the commands with the downloaded
artifact name.

## Build from source

Requirements:

- Go 1.26.5 or newer;
- a C compiler;
- SQLite development headers and library;
- `make`.

On Debian or Ubuntu, install the native dependencies with:

```bash
sudo apt-get update
sudo apt-get install --yes build-essential libsqlite3-dev
```

On macOS, the Command Line Tools provide the compiler and system SQLite needed
by the current build.

Build and verify:

```bash
make check
make build
./bin/s3flow version
```

To produce the same deterministic archive format used by releases:

```bash
make reproducible
make checksums VERSION=dev
```

The artifacts are written to `dist/`.

## Upgrade

Stop active transfers before replacing the executable. Existing job state is
stored separately from the binary and is migrated when a newer version opens
the database. Keep a backup of the state directory before an upgrade and do not
downgrade after a schema migration unless the release notes explicitly permit
it.

After installing the new binary, run:

```bash
s3flow version
s3flow doctor
s3flow jobs recover
```
