# Real-daemon gate lanes

The [Real service workflow](../../.github/workflows/service.yml) checks out the
pinned CortexKit service and AI Model Routing and runs the core end-to-end binary
with four test threads, including ignored tests. The only exclusions are the two
tests that build a pinned Model Runner from a third repository. The CI
workflow (`ci.yml`) checks out this repository alone and does not run this binary. [Build and test
from a fresh clone](../../README.md#build-and-test-from-a-fresh-clone) lists the
commands that work in a public clone.

`scripts/e2e-runner-config.py` generates the target runner for Cargo's `--config`
option. For a path without spaces it uses a string so Cargo can merge it with
the repository's string runner. A path with whitespace needs an argument array;
the regression suite exercises that case through real Cargo.

When the gate offloads the main e2e lane from macOS, only
`common::host_rig::lifetime_tests::dropping_host_rig_mid_run_reaps_real_daemon`
stays in the e2e lane. It is the sole macOS cfg in the core e2e tree; the gate's
lane tests assert that inventory so a new platform-only module needs an explicit
lane decision. The local lane uses `nice -n 10` and one test process. The
offloaded Linux lane can run 16 at once. `GATE_LOCAL=1` runs all lanes locally
for serial e2e reproduction; macOS otherwise defaults to offloading.

## Ambient resource inventory

Nextest runs each test in a separate process. The Cargo target runner
`scripts/e2e-test-runner.sh` gives that process a private root, cleans it after
the child exits, and propagates its failure status. The daemon command applies
a second, cleared-environment fence inside each rig. This distinction matters:
fencing only the daemon leaves test-side subprocesses using the operator's HOME.

Cleanup preserves the test process's exit status. Read-only hook directories are
made writable through directory file descriptors without following symlinks;
files are never chmodded, so hardlinks cannot change external cached binaries.
Deletion failures produce a warning naming the private root, not a failed test.

| Ambient default | Fence / assertion |
| --- | --- |
| HOME | Private `home` directory for each test; daemon HOME under its rig |
| XDG_DATA_HOME | Private `data`; each rig has its own SQLite databases, attachment spool and daemon logs |
| XDG_CONFIG_HOME | Private `config`; each rig writes its own `cortexkit/subc.jsonc` |
| XDG_STATE_HOME | Private `state`, even though the current daemon does not read it |
| XDG_CACHE_HOME | Private `cache`; no operator runtime/update cache |
| XDG_RUNTIME_DIR | Private `runtime`; fixed `subc-connection.json` is beneath each rig |
| TMPDIR / Rust temp_dir / shared scratch root | Private `tmp`; scratch sweeping cannot see another test's files |
| PREFRONTAL_WORKTREE_ROOT | Private `worktrees` for tasks, pools and hydrated state |
| SUBC_MODULE_ID, SUBC_LAUNCH_NONCE, SUBC_LAUNCH_NONCE_FD | Unset before prebuild, list and run; removed again by the per-test runner and daemon env fence |
| Daemon TCP listener | Daemon binds port 0; consumers read the actual connection file, with no probe/rebind window |
| NATS default TCP port 4222 | NATS binds `-p -1` itself and retains the listener; its per-rig ports file supplies the actual URL |
| NATS account, streams, durables and JetStream storage | One owned NATS child per rig, store and ports directories beneath the rig; eight simultaneous buses assert distinct live listeners and independent empty ROOM streams |
| PID files, daemon stderr and sockets | Beneath private rig config/runtime/data roots; children are owned by TestDaemon and reaped on drop |
| Test process env writes | Nextest's one-test-per-process execution; no shared libtest process in these lanes |
| Setup-bind profiling file | Local-lane append-only diagnostic, not state used by assertions |
| Prefrontal stable executable fixtures (`prefrontal-exec`) | `$TMPDIR/prefrontal-exec/<sha256>/` when TMPDIR is set outside `/var/folders`, otherwise `/tmp/prefrontal-exec/<sha256>/`; content-addressed copies are never swept while in use |
| Cargo test executables launched as independent children or directly supervised by a module daemon | The shared test-support helper copies them out of Cargo's build tree under `ckdev-*`; prefrontal runs the returned copy once to complete macOS first-launch assessment before daemon startup |
| CARGO_HOME / RUSTUP_HOME | Build inputs retained explicitly before HOME changes; no test daemon inherits them through the cleared env fence |
| Literal `/tmp/spec-draft.md` | Stored as a string in a test database; the test does not write that host file |

`test_every_ambient_default_is_private_and_cleaned` explicitly enumerates all
eight path defaults independently of the runner and asserts distinct roots for
two processes. `daemon_env_fence_e2e` supplies the real-daemon positive control
for data-home/log placement. `parallel_buses_own_listeners_and_stores` exercises
eight actual NATS servers rather than comparing two free-port probes.

## Snapshot ownership and results

Git reads of a checked-out snapshot use a per-invocation `safe.directory` scoped
to that snapshot’s canonical path. The helper never changes Git configuration
or trusts every repository. Test-owned scratch repositories retain Git’s normal
ownership checks.

Both lanes write nextest JUnit plus a nextest selected-test manifest to the gate
log directory. The Linux job transports them in explicit base64 frames in its
streamed output. `e2e-report.py` checks the exact selected/result set, writes a
per-test JSON duration list and prints the twenty slowest. Missing or incomplete
artifacts fail the lane. A remote timeout, unknown/lost outcome, cancellation or
nonzero exit fails even with a green Summary; success also requires the last
Summary to report nonzero `N tests run: N passed` with no failed or timed-out
tests. Old JUnit is removed before each run.
