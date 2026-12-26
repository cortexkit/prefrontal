# Worker guide

This guide is for the coding agents that work on this repository in their own git worktree. People start with [CONTRIBUTING.md](../CONTRIBUTING.md).

Run every command from the worktree root. On your own computer, run one cargo command at a time, never in parallel. Jobs on a build server run in separate copies, so a `cargo check` there doesn't have to wait for a test job.

## What to run before you deliver

Run only the tests for what you changed, plus format and typecheck. The head runs the full suites once over several merged deliveries.

- Rust: filter by test name, for example `cargo nextest run -p prefrontal-core-module --features fault-seams,test-support --lib --bins -E 'test(/inbox::/)'`. That package needs the two features for `--bins`, `--all-targets`, `--test it` and `--test e2e`; without them its build stops and says so. Never `cargo test`: its tests share one process and fail each other in ways that CI never sees.
- **The runtime tests are a package of their own,** `prefrontal-runtime-tests`, with six programs: `runner`, `lifecycle`, `spec_campaign`, `consult_worktree`, `others`, and `it` for the integration tests. Build only the one you need: `cargo nextest run -p prefrontal-runtime-tests --test lifecycle -E 'test(/task_lifecycle/)'`. The skill `prefrontal-rust-tests` says which test lives where.
- TypeScript: `bun test <path of the test file you touched>`. The only TypeScript left is the operator scripts under `script/` and the test-vector drivers.
- A bug fix needs one test that would fail without the fix. Don't run it against the unfixed code to prove that unless your brief asks; name in your report the assertion that fails without the fix, and why.
- A failure that looks unrelated: rerun that one test by its full name on the base commit. Never rerun a whole suite to show it.
- Never run a whole package, the whole Rust gate, or the E2E suite unless your brief asks for it. A filtered run that takes more than about 15 minutes means the filter is too broad.
- Keep the normal target directory. A separate `CARGO_TARGET_DIR` per run starts a cold build every time.

## Which tests to write

On 25 December 2026 we removed 130 tests that proved nothing. These rules keep new ones out:

- **Before you add a test, name the change to our code that would make it fail.** If only a deliberate rewording does, don't write it.
- **When you remove a feature, remove its tests, too.** Don't add one that proves it's gone: the tests of the declared operations and settings refuse every unknown name already.
- **A new set of recorded samples gets a `SHA256SUMS` file beside it, and no checksum test of its own.** One shared test checks every such file.
- **When another program announces a new capability, add a row to the test that compares them.** Don't copy every reader's test for it.
- **Take the smallest input that still exceeds the limit under test,** and fill the store in one transaction. A test over 5 seconds needs a reason.
- **Timings and rehearsals on a copy of a real store are scripts,** never ignored tests.
- **Each test runs in a process of its own,** so a static variable shares nothing between them. Put the checks on one expensive setup into one test.
- **Pause the clock only when nothing in the test uses a real socket or process.**

## Few build servers until 22 January 2027

From 26 December 2026 the build servers can do less than half of what this team asked of them on a busy day. Every job you save shortens everyone's wait.

- Run `cargo check --locked --workspace --all-targets` on a build server before the first test job. It finds every compile error of the tests, and a test job that ends at one is the most common waste.
- Then run one test job with one filter that covers everything you changed. Don't split it by crate, and don't add clippy or a release build that the change doesn't need.
- Run it again only after you changed something. If it was red, fix every failure first and run once.
- Never run something twice to be sure, and start no job whose result nobody waits for. Cancel your own jobs that a newer change made pointless.

## Remote jobs can't change tracked files

A command you run on a remote Linux build server can't write, delete or rename any file git tracks; it fails with "Operation not permitted". Its edits would never reach your worktree anyway.

- Format locally: run `cargo fmt --all` in your worktree, not in a remote job. A remote job may run `cargo fmt --all --check`.
- Regenerate samples, goldens and test vectors either locally or in a remote job that names each changed file in `return_paths`, so the new bytes come back. Then check them into your worktree.
- You may compile locally for that regeneration without asking. Build into `$HOME/.cache/ck-worker-target-<your task id>` on the internal disk, never into the checkout's `target/`: it may link to an external drive, where macOS raises a permission prompt for each newly built test program and the build stalls. Run only the tests that regenerate those samples locally; every other build and test stays on remote jobs. Delete that folder once the samples are regenerated: it holds several gigabytes, and nothing else removes it.
- Remote cargo commands use the committed `Cargo.lock`; add `--locked` if a command would otherwise update it.

## Size remote Rust jobs by memory

Build servers give a job 2 GiB of memory per vCPU unless it asks for more. Size each job by what it builds:

- A job that builds the tests of `prefrontal-core-module` or `prefrontal-runtime-tests` needs up to 20 GiB, because its compilers run side by side. Use `runon: "linux,6c,22gb"` and filter to the tests you need. With 12 GiB such a build runs out of memory, stands still, and is stopped by its time limit before the first test.
- Tests of only `prefrontal-core-store`, `prefrontal-ground`, `prefrontal-runners`, `prefrontal-base` or `prefrontal-campaign`: `runon: "linux,6c,16gb"`, all of them in one job if you changed several. Add them to a `prefrontal-core-module` job only if you need that one anyway.
- Give every job that compiles Rust `timeout: 7200000`. A job with 12 GiB or less and a limit of an hour or less may be sent to a small overflow machine, where our builds hit the memory limit and crawl for hours.
- Everything else (scripts, TypeScript, the small crates) fits in `runon: "linux,4c,12gb"`.
- `cargo check` and `cargo clippy` don't generate code. Checking the whole `ck-prefrontal` binary peaks at about 3.6 GiB, and clippy on `prefrontal-core-module` with `--all-targets` at about 6.2 GiB, so use `runon: "linux,4c"` with no memory size.
- If a job is stopped for memory, rerun it with the size the error names.
- For a `prefrontal-core-module` job, pass a tool timeout of at least two hours. A cold build of the module's test programs takes about 30 minutes on 6 vCPUs, and the default deadline stops it before a test runs.
- Small jobs that don't compile those crates, such as Python or TypeScript checks, can stay at 2c.
- **Leave a queued job queued, however long it takes, and don't ask about the wait.** Cancelling it loses its place, so cancel only a job whose code no longer matches what you'll deliver, and queue the final code instead. Meanwhile commit what is ready and write your report. If the servers refuse the job after its queue time, queue the same job once more. If that is refused too, deliver, and name the tests and samples that didn't run: the head runs them on the merged branch. Don't fall back to a local build.

## Gates

The head's batch gates. Run one only when your brief names it.

- Rust unit tests: `cargo nextest run -p prefrontal-core-module --features fault-seams,test-support --lib --bins`, `cargo nextest run -p prefrontal-runtime-tests` and `cargo nextest run -p prefrontal-core-store`. Ran when: the last line is `Summary [...] N tests run: N passed` with N > 0 and no `failed` or `timed out`.
- Persona: `cargo nextest run -p prefrontal-runtime-tests --test it -E 'test(/^(persona_material_contract|role_migration_host_prompts)::/)'`. Ran when: a `Summary` line with N > 0 passed and none failed.
- Core E2E (slow): `cargo nextest run -p prefrontal-core-module --features fault-seams,test-support --test e2e --run-ignored all --no-fail-fast`. Tests run in parallel by default; `.config/nextest.toml` keeps the few timing- and process-sensitive files serial, so don't add `-j 1`. Ran when: a `Summary` line with N > 0 passed and no `failed` or `timed out`.
- Whole Rust gate: `bash scripts/rust-test-gate.sh` (holds a lock; one at a time). Ran when: it exits 0 and prints `gate summary: phases run=N memoized=M failed=0` with N + M > 0.
- Format: `cargo fmt --all --check`. Ran when: exit 0 and no diff printed (this one is silent on success; confirm with `cargo fmt --version`).
- TypeScript typecheck: `bun run typecheck` (checks `script/` against `script/tsconfig.json`). Ran when: exit 0 and no `error TS` in the output.
- TypeScript tests: `bun test`. Ran when: it prints `N pass` with N > 0 and `0 fail`.
- Census: `python3 -m unittest scripts/tests/test_census_drift.py` then `python3 scripts/census-drift.py`. The census is computed in memory; do not regenerate or commit a snapshot. New SQL `*_directory` spellings need a decision in `scripts/census-drift.py`: add the spelling to `SQL_IDENTITY_COLUMNS` as identity, or to `SQL_RETAINED_PATH_COLUMNS` with a one-line reason. Ordinary Rust/TypeScript tokens and file moves require no policy edit. Optional diagnostic artifact: `python3 scripts/census/generate_cutover_census.py --output /tmp/cutover-census.json` (never a gate input). Ran when: unittest prints `Ran N tests` with N > 0 and `OK`, and the last gate line starts with `census-drift: ok`.
- Harness boundary: `python3 scripts/harness-boundary.py`. It compiles the core crate, so run it on the build server like any other build, never on the Mac. Ran when: the last line reports `0 failed checks`.
- Test scratch: `python3 scripts/test-scratch.py`. Ran when: it prints `test scratch root: all test constructors use the shared root`.
- Orientation docs: `python3 scripts/orientation-docs.py`. Ran when: unittest prints `Ran N tests` with N > 0 and `OK`.

## Commands to avoid

- Bare package runners (`npx biome`, `bunx <tool>`): they can fetch an unrelated package of that name, print nothing and exit 0. Use the scripts above.
- `cargo test --workspace` or several cargo commands at once: parallel cargo commands fight over the same target directory lock.
- `rm -rf target/`: use `cargo sweep --time 7` to reclaim space.
- `git push` from a worker worktree: the head merges and pushes.
