---
name: Running prefrontal Rust tests
description: How to run the right Rust tests in the prefrontal workspace from a mason worktree (targeted filters, serialized module lib, the consolidated e2e binary, fmt and census gates) and what never to run locally.
keywords: rust test gate, cargo test, nextest, test-threads, e2e, census-drift, fmt, prefrontal-ground, prefrontal-runners, prefrontal-base, prefrontal-campaign, prefrontal-core-module, prefrontal-core-store
---

# Running prefrontal Rust tests

Use this when a brief asks for "tests green" in this repo. Run the tests of what you changed; CI runs the whole suite. `README.md` lists the commands that work in a public clone and says which tests need more than that.

## Running tests

Use the workspace toolchain and a checkout-local target directory. Keep Cargo invocations serial.

## What to run

Targeted, always serialized for the module crate (its lib tests share storage):

```
cargo test -q -p prefrontal-core-module --lib <filter> -- --test-threads=1
cargo test -q -p prefrontal-core-store --lib <filter>
cargo test -q -p prefrontal-core --lib <filter>
cargo test -q -p prefrontal-ground --lib <filter>
cargo test -q -p prefrontal-runners --lib <filter>
cargo test -q -p prefrontal-base --lib <filter>
cargo test -q -p prefrontal-campaign --lib <filter>
```

Whole module lib when your change is wide (about 5 minutes):

```
cargo test -q -p prefrontal-core-module --lib -- --test-threads=1
```

Integration tests use `tests/it/main.rs`, with a module per former binary. Select a
former suite by its module prefix rather than passing its old name to `--test`:

```
cargo nextest run -p prefrontal-core-module --test it -E 'test(/^role_migration_host_prompts::/)'
```

The module's real-daemon suite remains `e2e`; HOME-mutating persona and role suites
also retain separate binaries for process isolation. Run a daemon scenario by name:

```
cargo test -q -p prefrontal-core-module --test e2e <name> -- --ignored --test-threads=1
```

Before declaring, also:

```
cargo fmt --all --check
python3 scripts/census-drift.py
```

## Reading results

Gate on the `test result:` line text, not on a pipe exit code (`cargo test | grep` exits 0
under `set -e` even when tests fail). A filter that matches zero tests prints
`0 passed; 0 failed`: that is not green, it is a wrong filter. Filter by function name or by
part of the module path; tests that need the whole runtime live under `runtime_tests::<group>::`.

## Test stores

Test helpers open SQLite through `open_migrated_for_tests` (per-binary migrated template,
copied per test). Never call bare `AlfonsoCoreStore::open` in a test helper; it runs the
full migration ladder (about 500 ms) per test.

## Wire ops

A new module wire op needs three registrations or the dispatcher answers `unknown_method`:
the dispatch match arm, `manifest_operations` in `main.rs`, and the `ManagerRuntime::handles()`
allowlist for manager-domain ops.
