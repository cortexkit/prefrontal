---
name: Running prefrontal Rust tests
description: How to run the right Rust tests in the prefrontal workspace from a mason worktree (which package holds a test, nextest filters, the end-to-end tests, format and census checks), and how to read the result.
keywords: rust test gate, cargo test, nextest, runtime tests, prefrontal-runtime-tests, e2e, census-drift, fmt, prefrontal-ground, prefrontal-runners, prefrontal-base, prefrontal-campaign, prefrontal-core-module, prefrontal-core-store
---

# Running prefrontal Rust tests

Run the tests of what you changed; CI runs the whole suite. `README.md` lists the commands that work in a public clone and says which tests need more than that.

## Always `cargo nextest run`

It starts a process per test, as CI does. With `cargo test` all tests of a program share one process, and some then fail each other over a shared folder or variable: failures that CI never sees. Run one Cargo command at a time.

```
cargo nextest run -p prefrontal-core-store --lib -E 'test(/inbox::/)'
```

A name in the filter is a part of the test's path; `test(/^a::b::/)` anchors it.

## Which package holds the test

| You changed | Run |
|---|---|
| `prefrontal-core`, `-core-store`, `-ground`, `-runners`, `-base` or `-campaign` | `-p <that crate> --lib` |
| `prefrontal-core-module`, code beside its test | `-p prefrontal-core-module --lib` |
| the program (`main.rs` and what only it holds) | `-p prefrontal-core-module --features fault-seams,test-support --bin ck-prefrontal` |
| anything that a test drives through a whole `ManagerRuntime` | `-p prefrontal-runtime-tests --test <group>` |
| an operation as another program calls it | `-p prefrontal-runtime-tests --test it` |
| a test that starts `ck-prefrontal` itself | `-p prefrontal-core-module --features fault-seams,test-support --test it` |

**The runtime tests are a package of their own,** `crates/prefrontal-runtime-tests`, with one program per group: `runner`, `lifecycle`, `spec_campaign`, `consult_worktree`, `others`, and `it` for the integration tests. Name the group, and only that one is built:

```
cargo nextest run -p prefrontal-runtime-tests --test lifecycle -E 'test(/task_lifecycle/)'
```

In them `crate::` means the library's own module tree (`tests/library/mod.rs` explains it), so a test reads as if it stood inside `prefrontal-core-module`. A fixture that such a test shares belongs in the library's `test_runtime`. A new test goes there only if it needs the whole runtime; every other test stands beside its code.

`tests/it` has a module per former test program: select it by its path, `--test it -E 'test(/^role_migration_host_prompts::/)'`.

**The two features** `fault-seams,test-support` go with every command that builds the tests of `prefrontal-core-module` for `--bins`, `--test it` or `--test e2e`. Without them the build stops and says so. `--lib` alone and every other package need none.

The end-to-end tests start a real service. Run one by name:

```
cargo nextest run -p prefrontal-core-module --features fault-seams,test-support --test e2e --run-ignored all -E 'test(<name>)'
```

Before you declare the work done, also:

```
cargo fmt --all --check
python3 scripts/census-drift.py
```

## Reading results

Green is the line `Summary [...] N tests run: N passed` with N above 0 and neither `failed` nor `timed out`. Don't judge by the exit code of a pipe. A filter that matches nothing ran nothing.

## Test stores

Test helpers open SQLite through `open_migrated_for_tests`, which copies a ready store. Never call bare `AlfonsoCoreStore::open` in a test helper: it runs every migration, about half a second per test.

## New operations

A new operation is a variant of `Op` with a row in `crates/prefrontal-core-module/src/operations/<area>.rs`; the compiler asks for its arm in `management_request/serve.rs` or `manager.rs`, and the manifest is made from the rows. `every_operations_wire_reply` compares each operation's answer to every kind of caller with `tests/fixtures/management/replies.tsv`. After adding one, record that file again with `PREFRONTAL_RECORD_MANAGEMENT_REPLIES=<path>` and check that only its own rows are new.
