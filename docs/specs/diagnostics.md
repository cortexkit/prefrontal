# Diagnostics

## Disk-write census

`diagnostics.writes_census` is a query operation that shows which part of core writes to disk:

```json
{"window_minutes": 10, "scope_id": "optional-project-or-task-id", "live_seconds": 5}
```

- `window_minutes` is 1 to 10080 (seven days), 10 by default.
- `scope_id` limits the rows to one project or task.
- `live_seconds`, 1 to 60, takes two censuses that far apart and returns the difference. It holds no store connection while it waits.

A wrong parameter returns `invalid_request`. (`crates/prefrontal-ground/src/diagnostics_writes.rs`)

The reply has one row per `domain` and `scope_id`, with `logical_bytes` (what was submitted), `physical_bytes` (what was written to files) and `read_bytes`. It also has the process's own totals from the operating system, and `unattributed_physical_bytes`: process writes minus the attributed ones. That number is signed, because filesystem accounting and sampling times differ. The process totals always include every scope. They are `null` where the operating system doesn't provide them. `pending_rows` holds what the last fold hasn't stored yet. (`crates/prefrontal-core/src/write_ledger.rs`, `Census`)

| Domain | What it counts |
|---|---|
| `store`, `store:<label>` | Pages and WAL checkpoint copies of core's SQLite store. Payloads of other domains that are stored there have no physical bytes of their own, so pages aren't counted twice. |
| `effect_outbox`, `bus_outbox` | Queued effects and bus messages. |
| `worktree_hydration`, `node_modules_clone`, `node_modules_install`, `build_output_seed`, `build_output_purge` | Files copied into, installed in or removed from worker checkouts. Clones and installs count as logical bytes only. |
| `preservation_git` | Git objects and patches that preserve a worker's leftover changes. |
| `evidence_freeze` | Evidence files frozen for consults and campaigns. |
| `sidekick_traces`, `artifacts`, `delivery_review`, `last_good_caches`, `logs` | Research traces, artifact files, delivery snapshots, kept role and search images, and the core log. |
| `other` | Files that record startup state or mark a checkout for cleanup. |

Writes by child processes, such as `git`, package managers and compilers, are outside the process totals. Writers without a counter appear only in the unattributed remainder.

Every 60 seconds a background pass stores the counters in the table `write_ledger_minutes` and removes rows older than seven days. If the store is busy, it keeps the counters for the next pass. What isn't stored yet is lost when the process ends. Core's health metrics show the three domains with the most physical bytes as `writesTopDomains`. (`crates/prefrontal-core-store/src/write_ledger.rs`)

### Store labels

A label names the wire method, or the background pass that opened the transaction: `manager.status_sweep`, `rooms.deliver`, `bus.outbox_publish`, `agent.placement_refresh`, `boot.migrate`, `diagnostics.fold`. A transaction without a label counts as `store`.

The label that is active when the transaction opens owns all of it, including writes by triggers. A checkpoint is charged to the transaction that causes it, not to the ones whose pages it copies. A rolled-back transaction still counts the pages it wrote. WAL frame headers, fsyncs and other processes' writes aren't measured.

Labels follow a Tokio task across awaits, but newly spawned tasks and `spawn_blocking` closures don't inherit them, so a background entry point sets its own. (`crates/prefrontal-core/src/write_ledger.rs`, `with_store_label`)

## Memory report

`diagnostics.memory` is a query operation without parameters that shows what core's memory consists of. Programs on the same computer can call it. An agent's session, a phone and a paired computer get `not_permitted`. It is computed only when asked, writes nothing and calls no other module. (`crates/prefrontal-core-module/src/manager_runtime/memory_report.rs`)

All sizes in the reply are bytes:

| Field | What it holds |
|---|---|
| `process` | `resident`, `footprint` (macOS only), `heap_in_use` and `heap_reserved`, from the operating system and the allocator. A number the platform doesn't have is `null`. |
| `sqlite.connections` | One row per open connection of `store.db` and `archive.db`: `page_cache`, `schema`, `statements`, and the number of `cached_statements`. A connection in use has `busy: true` and no numbers. |
| `sqlite.connections_total` | The sum of page cache, schema and statements over the connections that weren't busy. |
| `sqlite.busy_connections` | How many connections were skipped. Above zero, `connections_total` is too small. |
| `held` | One row per structure that keeps data between calls, largest first, with its `entries` and estimated `bytes`. If its lock isn't free within 50 ms, the row has `busy: true` and no numbers. |
| `unexplained` | `heap_in_use` minus `connections_total` and all `held` rows. SQLite memory outside those three categories, and all memory of busy connections and busy rows, falls into it. It is negative when the estimates add up to more than the allocator counted, and `null` without `heap_in_use`. |

The owner of a structure registers its row, so a new cache is added where it is built. (`crates/prefrontal-core/src/held_memory.rs`)

## On-demand CPU profiling

Run `script/profile-core.sh [--seconds N] [--self] [--json] [--raw]` from a checkout.
The default capture is four seconds (valid range: 1–3600 seconds). The script
asks `ck module status prefrontal --json` for a PID. If the answer has none, it
looks for a process with exactly that executable name and refuses to choose
among several. The report records how it found the
PID. It never restarts core or changes its configuration.

macOS uses `/usr/bin/sample`. Linux uses `perf record -g` and `perf script`,
falling back to one observation per second of `/proc/<pid>/task` states and
kernel stacks when perf is absent or denied. The fallback is **not a user-space
CPU profile**: kernel stack access may also be denied, and the report labels its
limitations. Waiting versus running is a stack-leaf heuristic for sample/perf,
and the kernel thread state for the `/proc` fallback. Perf normally records only
on-CPU events, so a zero waiting count is not proof that a thread never waits.

Output includes the five threads with most running samples, their waiting counts,
the ten symbols with most inclusive **running** samples, and prefrontal module
paths such as `prefrontal_core_module::worktree::*`. Recursive symbols and each
module path count at most once per sampled stack. Module totals overlap across
subsystems on a stack; they are not percentages that sum to 100. Inconsistent
trees are flagged and excluded from inclusive totals.

`--self` replaces the inclusive text rollup with deepest prefrontal frames ranked
by **self running samples**. Each running stack is charged exactly once to its
deepest resolved prefrontal-owned frame, including work in external callees below
that frame. This is attribution to the deepest prefrontal caller, not strictly
leaf-only CPU time. Generic runtime wrappers that merely mention a prefrontal
type do not own samples. Parent residual samples are preserved and recursive
frames do not double-count. JSON includes `self_frames` (symbol and self_samples)
alongside the existing inclusive fields; `view` identifies the selected text view.

Idle leaves are excluded from both self and inclusive totals, including
`semaphore_timedwait_trap`, `__psynch_cvwait`, `kevent`, `__semwait_signal`,
`__workq_kernreturn`, `mach_msg2_trap`, pipe `read`, `wait4`, `nanosleep`, and
`__ulock_wait`. A sample cannot identify the file descriptor of `read`, so any
stack ending in that leaf is treated as waiting. This remains a heuristic, not
a scheduler measurement of on-CPU time.

Rust symbols are demangled with `rustfilt` when installed, otherwise with the
tiny, separately locked Rust helper under `script/profile-core-demangle` (requires
Cargo and initial access to crates.io). The helper is compiled for the profiling
host, not for a remote build machine. `--raw` includes the original sampler text
alongside the demangled report, including in JSON. To re-report a saved macOS
capture, use `--input <sample.txt>`; that mode explicitly cannot verify a live
image's identity.

To investigate an automatic macOS watchdog capture, run:

```sh
script/profile-core.sh --input '/path/to/diagnostics/cpu-<ts>-<pid>.txt' --self
```

Replace the example filename with the actual path (and quote paths as needed).
The command prints a readable report and atomically writes the same text to
`cpu-<ts>-<pid>.report.txt` next to the unchanged capture, with mode 0600. With
`--json` stdout is JSON, but the sibling remains readable text and its path is
returned as `report_path`. The same command accepts stall captures. Reports are
generated offline by the script, not by the installed core binary, which does
not require a checkout or Python. `--input` accepts macOS sample call graphs;
the watchdog's Linux `/proc` snapshots remain raw kernel/thread-state evidence,
not user-space profiles for this parser.

The symbol source defaults to the running executable's sibling dSYM/debug file,
if present, or the executable itself. Set `PROFILE_CORE_SYMBOL_SOURCE` to an
explicit DWARF/debug file when needed. The report compares the live sample's
Mach-O UUID (macOS) or `/proc/<pid>/exe` ELF build-id (Linux) with that source.
It says **match**, **mismatch**, or **unverified**, including both IDs. macOS
unresolved addresses are passed to `atos` only on a match, using the capture's
load address and architecture. Linux perf uses its own DSO/build-id symbol
resolution; the override is identity verification, not a perf symbol-directory
override. A replaced image or wrong debug source must not silently claim a match.

## Dispatch stall and CPU watchdog

Core runs an independent OS watchdog thread. Every second it reads atomic
markers for core-owned request and serving futures. A marker owes work while
being polled, or after its waker fires and before its next poll. Returning
`Pending` without a wake means an ordinary asynchronous wait, not a stall: long
asks and LLM calls do not trigger captures just because they remain open.
Completion and cancellation retire markers. Repeated wakeups without a poll
do not refresh progress.

After 15 seconds of runnable work without progress, the watchdog starts a child
sampler for three seconds. macOS uses `sample`; Linux captures `/proc` thread
state, wait channels, and kernel stacks for three seconds in a shell child.
Capture I/O and child creation never run on Tokio. Samplers use core's
`prefrontal_process::Command` responsibility-disclaiming wrapper and an empty
environment with only a minimal PATH; all `DAEMON_CREDENTIAL_ENV` variables are
explicitly removed. Children are reaped by the watchdog and killed after a
30-second capture timeout, or when core serving ends. The watchdog does not
restart or terminate core.

Evidence is written to
`~/.local/share/cortexkit/prefrontal/diagnostics/stall-<ts>-<pid>.txt`.
`<ts>` is a zero-padded, 20-digit Unix millisecond timestamp so filenames sort
chronologically. The directory is private (0700) and captures are 0600. At most
one capture is attempted per ten minutes per core process, including failed
attempts. The newest five matching capture files are kept; unrelated diagnostics
(including write-ledger files) are never pruned. Spawn/exit failures are appended
to the capture when possible. No watchdog join delays runtime shutdown.

The same OS thread also measures the process's own accumulated user plus system
CPU time with `getrusage(RUSAGE_SELF)` every second, summing all threads. CPU use
is relative to **one core** (and may exceed 100%). A capture requires a full
ten-second rolling window averaging **at least 80%** CPU, and the latest
one-second observation must also be at least 80%. Load can fluctuate below the
threshold within the window: alternating 60% and 150% qualifies while still hot.
A short burst followed by idle cannot trigger a late capture that only samples
waiting threads, even if that burst dominates the window's average. The oldest
interval is interpolated if tick timing does not align with the window boundary.
A failed CPU read, counter reset, or scheduling gap over two seconds restarts
the observation window. This check is independent of dispatch stalls and still
works when requests are making progress.

Sustained CPU starts a five-second sample into
`~/.local/share/cortexkit/prefrontal/diagnostics/cpu-<ts>-<pid>.txt`.
CPU attempts have their own ten-minute cooldown, including failed attempts, and
retain the newest ten captures. Stall captures retain their separate newest-five
policy and cooldown. Pruning also removes a matching `.report.txt` sibling when
its raw capture is removed, but never removes captures of the other kind or
unrelated diagnostics. Permissions, child environment, timeout and shutdown
behavior are the same for both triggers.

The cached health report exposes `metrics.cpu_watchdog_latest_capture`: `null`
before a CPU sampler is successfully spawned in the current core process, then
an object with `path` and `captured_at_ms` (Unix milliseconds). It names the
latest started capture, not a guarantee that the sampler finished successfully;
inspect the file for sampler errors. The metric is refreshed with the normal
health cache, without filesystem scanning on the health probe path.

The watchdog sees only core's own futures. `subc-client-rs`, the Rust SDK that
receives supervisor requests, limits concurrent dispatch with a semaphore. When
every permit is taken, further requests wait in the SDK's queue before
`CoreHandler::handle` runs. The watchdog doesn't see those requests or detached
background tasks.

### Tests

- `python3 script/tests/profile-core/test_profile_core.py` checks the profiler against a synthetic `sample` text: top threads, symbols and module totals, malformed trees, recursion, Linux perf parsing, and a symbol source that doesn't match.
- `cargo nextest run -p prefrontal-core-module --features fault-seams,test-support --lib --bins -E 'test(/stall_watchdog::/)'` checks the watchdog: waiting, waking and cancelled requests, the removed credentials, both cooldowns, how many captures are kept, and the CPU threshold.
