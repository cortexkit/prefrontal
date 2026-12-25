# Prefrontal

> **Alpha.** Agent Coordination is part of the CortexKit alpha, which is open to everybody.
> It works, but expect rough edges and changes between versions.

Prefrontal coordinates Fonsos: coding agents that stay with a project for months, remember it, and hand work to other agents. It decides what each agent's prompt and tool list contain, delivers what arrives for an agent, and keeps the lasting record of delegated work, questions to you, notices, boards and rooms. The [user page](docs/module/prefrontal.md) explains what you can do with it.

Prefrontal is one module of [CortexKit](https://github.com/cortexkit). It runs under the CortexKit daemon, [Subconscious](https://github.com/cortexkit/subconscious) (`subc` in the code), and doesn't work alone.

## Installation

It comes with CortexKit, under the name Agent Coordination. On macOS and Linux:

```sh
curl -fsSL https://cortexkit.io/install | bash
```

On Windows, in PowerShell:

```powershell
irm https://cortexkit.io/install/win | iex
```

You can also build and test this repository on its own.

## Build and test from a fresh clone

A full build and test run takes about 45 GB of free disk space, and about an hour on
8 cores.

Clone this repository and run the commands below from its root. Install Git, Bash,
Python 3.9 or later, rustup, and a native C toolchain (for example `build-essential` on Ubuntu
or `xcode-select --install` on macOS). Rustup selects the Rust version and
components in [`rust-toolchain.toml`](rust-toolchain.toml). Two tests run Cargo outside
the repository, so rustup also needs a default toolchain (`rustup default stable`). Install Bun at the
`BUN_VERSION` in [`tests/docker/versions.env`](tests/docker/versions.env).

For the bus tests, install the `NATS_SERVER_VERSION` from that same file and set
`CK_NATS_SERVER_BIN` to the absolute path to `nats-server`. On Linux, the
[CI installer](scripts/ci/install-nats-server.sh) downloads and verifies the pinned
binary. It needs curl 7.71 or later, `sha256sum`, `tar` and `install`. To use it outside Actions, run:

```sh
export RUNNER_TEMP="$(mktemp -d)"
export GITHUB_ENV="$RUNNER_TEMP/env"
bash scripts/ci/install-nats-server.sh
export CK_NATS_SERVER_BIN="$(cut -d= -f2- "$GITHUB_ENV")"
```

Set `TMPDIR` to a writable directory on a filesystem that supports copy-on-write
clones: on Linux, use a reflink-enabled filesystem (CI mounts a sparse 64 GiB XFS
image made with `mkfs.xfs -m reflink=1`, from the `xfsprogs` package; see the [mount commands](.github/workflows/ci.yml)),
not an ordinary `/tmp`. On macOS, use an APFS directory for `TMPDIR` and the
[matching macOS release asset](https://github.com/nats-io/nats-server/releases) for
the pinned NATS version (verify it against the release's checksum list).

```sh
python3 scripts/check-public-tree.py
cargo fetch --locked
cargo install cargo-nextest --locked --version '=0.9.138'
bun install --frozen-lockfile
cargo build --locked -p prefrontal-core-module --bins
public_filter=$(python3 scripts/ci/public-tests.py filter)
cargo nextest run --locked --workspace --profile default --no-fail-fast -E "$public_filter"
cargo test --locked --workspace --doc
cargo fmt --all -- --check
bun run typecheck
bun test
```

The [public CI workflow](.github/workflows/ci.yml) runs on Linux. It uses the same
filter but compiles once with `cargo nextest archive --locked --workspace --archive-file "$RUNNER_TEMP/ci-rust-tests.tar.zst"`,
runs eight `--partition hash:N/8` shards from the archive, verifies their combined
test inventory, and runs repository invariants and native `--check-config`
startup tests in the workflow's `rust-checks` job. The local command builds
native test binaries and runs the selection unsharded. Neither lane requires
sibling checkouts.

**Runtime and optional integrations.** The program is `ck-prefrontal`; the daemon
starts it, and it stops with an error when you start it by hand. A working agent
stack needs the
[Subconscious](https://github.com/cortexkit/subconscious) daemon,
[Striatum](https://github.com/cortexkit/striatum) routing,
[Entorhinal](https://github.com/cortexkit/entorhinal) identity, and a configured
runner such as [Broca](https://github.com/cortexkit/broca). Session history is
served separately by [Occipital](https://github.com/cortexkit/occipital); other
providers depend on the features you enable. [Commons](https://github.com/cortexkit/commons)
is a pinned Cargo source, fetched automatically, not a daemon to run. Local
checkouts of Subconscious, Commons, Broca and [Insula](https://github.com/cortexkit/insula)
are used for opt-in integration tests that start a real daemon and companion
modules, not the public build or tests.

## Release lane

A `v<version>` tag must match the `prefrontal-core-module` crate version and
point to a commit on `main` with passing push CI. The release manifest's
`requires_core` comes from `package.metadata.release.requires_core` in
[prefrontal-core-module's Cargo.toml](crates/prefrontal-core-module/Cargo.toml),
the oldest core release prefrontal supports. Raise it when prefrontal starts relying on a
newer core; the release check refuses a value that isn't `MAJOR.MINOR.PATCH`, and one that
no public core reaches yet.

The [release workflow](.github/workflows/release.yml) packages macOS arm64, Linux
x64 and arm64, and Windows x64 and arm64. A manual run makes a candidate: it
builds and verifies all five archives without publishing. A tag run builds
nothing. It publishes the files of the candidate that was made from its commit, so
people get exactly what was tested. The macOS archive holds `CortexKit.app` with
the program inside, because macOS names an app, and not a plain program, in its
permission windows. The shared `macos-module-app` step of
[commons](https://github.com/cortexkit/commons) makes, signs and notarizes it. A
manual run without Apple credentials, such as in a fork, signs the app ad hoc and
skips the notarization, and a tag refuses it. The Windows programs aren't signed.
Tag runs download and compare the uploaded draft assets and recheck the tag before
making the release public.

Tag runs need a Developer ID Application certificate and password and an App
Store Connect key, key ID and issuer ID. Configure these as secrets of the
repository's `release` environment, using the names in the release workflow. The
final check accepts only a signature of the Apple team whose ID the workflow names.

## Further reading

- [ARCHITECTURE.md](ARCHITECTURE.md): how prefrontal is built and where authority lives.
- [STRUCTURE.md](STRUCTURE.md): where the code is, where new code goes, and the repository's gates.
- [CONTRIBUTING.md](CONTRIBUTING.md): how to report a problem or an idea, and how to build and test.
- [SECURITY.md](SECURITY.md): how to report a vulnerability, and what prefrontal protects.
- [docs/module/prefrontal.md](docs/module/prefrontal.md): the user page: what prefrontal does, its security, and its settings.
- [docs/README.md](docs/README.md): specifications and the settings reference.
