# Test fleet executable placement and lifetime

Only production installation paths use the `ck-*` executable names.
Cargo targets and build inputs retain their published names. Test/dev execution
uses copies named `ckdev-*`; process names therefore identify the runtime, not
just the source package.

## Test launch sites

| Site | Decision / executable actually run |
| --- | --- |
| `crates/prefrontal-test-support/src/lib.rs`: `SubcDaemonBinary::command`, `fenced_command`, `warm_exec_fenced` | Stage built `ck-*` under the shared `cortexkit-ckdev-<uid>/<hash>/` temp directory before any exec, including warm exec. Spawned daemons have an owning lifetime guard. |
| `crates/prefrontal-test-support/src/sibling_cache.rs`: `cached_sibling_binary` | Keep the Cargo artifact's name in the cache and execute only a staged `ckdev-*` copy, such as `ckdev-subc` or `ckdev-insula`. |
| `crates/prefrontal-core-module/tests/e2e/common/mod.rs`: `core_module_binary` | Return the staged `ckdev-prefrontal`; downstream module configs use that path. |
| `crates/prefrontal-core-module/tests/e2e/common/host_rig.rs`: `start_real_daemon_with_options` | Owned `ckdev-subc` watcher/guard, supervising staged core. Drop stops/reaps before deleting rig files. |
| `crates/prefrontal-core-module/tests/e2e/common/test_bus.rs` | Non-fleet `nats-server` keeps its name, but now uses the same pipe watcher, kill-on-drop and owning process-group guard. |
| `crates/prefrontal-core-module/tests/e2e/real_daemon_e2e.rs` | Owned `ckdev-subc` and shared staged core. |
| `crates/prefrontal-core-module/tests/e2e/persona_lifecycle_e2e.rs` | Owned `ckdev-subc` and shared staged core. |
| `crates/prefrontal-core-module/tests/e2e/manager_restart_e2e.rs` | Initial spawn and every restart use the same owned `ckdev-subc` guard; staged core. |
| `crates/prefrontal-core-module/tests/e2e/manager_llm_runner_acceptance_e2e.rs` | Owned `ckdev-subc`, staged core; pinned sibling build results also pass through shared scratch staging when their names start `ck-`. |
| `crates/prefrontal-core-module/tests/e2e/manager_worktree_e2e.rs`: `mason_launch_creates_worktree_and_runs_session_there` | Owned `ckdev-subc` and shared staged core. |
| `crates/prefrontal-core-module/tests/e2e/flow_packages.rs` | Owned `ckdev-subc`, shared staged core; libtest identity helper retains its non-fleet executable name. |
| `crates/prefrontal-core-module/tests/e2e/daemon_env_fence_e2e.rs` | Owned `ckdev-subc`; the existing ambient-root assertions are unchanged. |
| `crates/prefrontal-core-module/tests/e2e/routing_v1_link_e2e.rs` | Owned `ckdev-subc` supervises staged core and the separately built Striatum routing module. |
| `crates/prefrontal-bus-rig/tests/it/a1_supervised_lifecycle.rs` | Owned `ckdev-subc`; non-fleet NATS/sleep fixture executable names stay unchanged. |
| `script/module-signing.sh`, `script/test-module-signing.py` | Signing test placements are named `ckdev-*`. Final production destination verification is still at the real destination. |
| `script/deploy-module.sh` | **Keep** `ck-*`: warm exec is after signing/placement at the final install destination, not a smoke exec of a staged artifact. Documented inline. |
| Build metadata, census/deploy process matching | **Keep** production/build names: signing or naming an artifact does not execute it; production process matching must not be renamed. |
| `crates/prefrontal-core-module/tests/fixtures/comment-flows-rig.sh` | **Keep**: comment fixture already places/runs `ckdev-*`; not an executable launch site in this repository. |

## Lifetime protocol

Rust's `TestDaemonCommand` privately owns a Tokio command with
`kill_on_drop(true)` and a fresh process group. `TestDaemon` closes its parent
pipe and signals the group on stop/Drop (including panic unwinding), waits up
to five seconds to reap, and escalates if necessary. A Python watcher owns the
daemon's stdin reader; the daemon sees `/dev/null`, so descendants cannot hold
the harness pipe open. EOF also occurs when a harness is killed without Drop.
The watcher stops the daemon before killing descendant groups/PIDs and reaps
the daemon. Python 3 and POSIX process groups are prerequisites of the
real-daemon rigs; Windows uses direct kill-on-drop.

## Guards and evidence

`python3 scripts/test-dev-binaries.py` scans launch/config/Cargo-artifact use
sites, includes untracked source, and contains planted violations for each
recognized launch form. It runs in the normal Rust gate. The watcher also
rejects a production filename at runtime. Rust tests prove
live daemon teardown on Drop, panic and parent-pipe EOF. A macOS ignored host-rig
smoke test drops a full live rig mid-run and checks the actual daemon PID, not
the watcher. `scripts/tests/test_daemon_watch.py` kills an out-of-process harness
with SIGKILL and checks both its daemon and a separately grouped module.
