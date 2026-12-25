# Structure

A Rust workspace (`crates/`) with TypeScript operator scripts (`script/`).

## Layout

```text
crates/
  prefrontal-core/           pure domain types and store traits (no SQL, no wire)
  prefrontal-core-store/     core's SQLite store and its migrations
  prefrontal-ground/         worktrees, bus, settings, knowhow
  prefrontal-runners/        runner client, plans, inbox, routing
  prefrontal-base/           work service, head tools
  prefrontal-campaign/       Athena consults, spec campaigns, evidence gathering
  prefrontal-core-module/    ManagerRuntime and the ck-prefrontal binary with its wire ops
  prefrontal-test-support/   shared test scratch and helpers
  prefrontal-bus-rig/        NATS acceptance rig
  ...                        small helpers
test-vectors/                published wire samples, pinned by tests
docs/                        specifications and configuration reference
assets/, licenses/           example settings; licences of copied code
script/                      deploy, signing and operator scripts
scripts/                     repository gates, CI, release
rigs/broca/                  test of the Broca runner
rigs/word-guard/             a small module to try a plugin's checks with
test-fixtures/               samples for scripts/census-drift.py
tests/{bus,docker,grants}/   bus tests, CI tool versions, bus grants
```

## Entry points

- `crates/prefrontal-core-module/src/main.rs` registers the wire ops. `ManagerRuntime` in `manager_runtime.rs` holds the store and core's outbound connections, and dispatches the manager ops. Both files are very large; search them.
- `prefrontal-core-module` re-exports the lower crates' modules, so `crate::<module>` paths read the same everywhere. The work and campaign services reach the runtime only through their ports (`task_lifecycle/ports.rs`, `campaign/ports.rs`).

## Where to add new code

- **Wire op:** a dispatch arm in `ManagerRuntime::dispatch()`, its name in `ManagerRuntime::handles()`, and a manifest entry in `manager_manifest_operations()` in `main.rs`. An op the apps call also gets real-handler samples in `test-vectors/`.
- **Head tool:** in Rust, listed in `runner_head_tools.rs`.
- **Prompt text:** heads use personas installed from the catalog. Worker roles are in `crates/prefrontal-core-module/role_base` with a row in `crates/prefrontal-runners/src/persona/role/inventory/rows`, and code-owned worker contract sections are in `contract/sections` beside `inventory`.
- **Migration:** the next free number in `crates/prefrontal-core-store/migrations`, tested with a representative fixture database first.
- **New code:** in the lowest crate that can hold it, from `prefrontal-ground` up: campaign code in `prefrontal-campaign`, and only runtime wiring in `prefrontal-core-module`.
- **A test that needs the whole runtime** (the `runtime()` fixture): `crates/prefrontal-core-module/src/runtime_tests/`, under its area's group. A base test that follows one behaviour through several modules goes in `crates/prefrontal-base/src/cross_module_tests/`. Every other unit test stays beside its code.
- **Integration test:** a file in the crate's shared `it` test binary (for core, `crates/prefrontal-core-module/tests/it`) with a `mod` line in its `main.rs`. `scripts/test-binary-fold.py` refuses new standalone test binaries.
- **Specification:** a page in `docs/specs`, linked from `docs/README.md`.

## Conventions

- Rust modules are snake_case; other files and directories are kebab-case.
- Unit tests sit in the owning module or a sibling `*_tests.rs`.
- In core, only `prefrontal-core-store` runs SQL; the other crates use `rusqlite` in tests only.
- Tests never touch live stores or `$HOME`: scratch paths come from `prefrontal-test-support`.

## Build and tests

- [Build and test from a fresh clone](README.md#build-and-test-from-a-fresh-clone) lists tools and commands; [the CI workflow](.github/workflows/ci.yml) runs the same tests and checks.
- `QUICK_GATE_PUBLIC_TREE_ONLY=1 python3 scripts/quick-gate.py --local-checks` runs the repository checks without a server.
- `bash scripts/rust-test-gate.sh` runs the public Rust tests and doctests. One run per checkout.
- `script/deploy-module.sh core` builds, signs and installs the module on a Mac and restarts it.
