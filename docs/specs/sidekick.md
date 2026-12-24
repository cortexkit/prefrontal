# Sidekick

Status: shipped. Source of truth is the code; the paths below name where each behaviour lives.

## Purpose

Sidekick runs one to six independent read-only tasks from a head or a worker and returns the answers in task order. It cannot edit files, run commands, builds or tests, or inspect live state. (`crates/prefrontal-runners/src/worker_tools.rs`, `crates/prefrontal-runners/src/sidekick/lanes/`)

## Call contract

- `sidekick` takes required `tasks` with one to six entries, plus an optional `title` and an optional `background` flag. Each entry names exactly one lane: `review`, `map`, or `explore`. A review names a change and an optional files filter. A map or explore entry holds the question and an optional root. A foreground call waits up to 100 seconds; if the work takes longer, it returns a request id and the combined answer arrives later as a notice. A background call returns the id at once. (`crates/prefrontal-core-module/src/sidekick_tool.rs`, `crates/prefrontal-core-module/src/sidekick_detach.rs`)
- The call is checked before anything runs. A call with the wrong shape is refused and nothing starts. A call from the filesystem root or the home folder is refused before any session opens.
- Tasks run in parallel and stay independent. Each answer appears under `## <position>. <kind>` in task order with one blank line between tasks. A refused task reports `Refused (<code>): <reason>` and a failed task reports `Failed (<code>): <reason>` in its own position.
- Work status is `answered` when every task is answered, `failed` when no task is answered, and `timed_out` when any task or review file ends past the ceiling.

## Module-owned sessions

- Under a module-owned worker scope, `tool.catalog` serves only `sidekick`. If the request includes a `system_text` item, the catalog includes `system_text` with the Sidekick instructions in `text` and `tool_names: ["sidekick"]`; otherwise it omits that field. The module session waits for the answer in the same call and cannot request background delivery. (`crates/prefrontal-runners/src/forwarding_provider/mod.rs`, `crates/prefrontal-core-module/src/sidekick_module_call.rs`)
- The module can set `params.default_root` on the `sidekick` preset in its plan. The catalog refuses it unless it is an absolute path to an approved registered checkout of the project assigned to the session scope, or a linked worktree of one. For that scope, a task with no `root` uses the configured checkout; an explicit `root` takes precedence and must pass the same checks. If no default is configured, a root-less task still resolves the session folder to a checkout. Prefrontal head and worker sessions cannot set `default_root`. (`crates/prefrontal-core-module/src/sidekick_route.rs`, `crates/prefrontal-core-module/src/sidekick_lanes_runtime/roots.rs`)

## Lanes

Every lane runs its own session with read-only tools, a step guard, and up to three route attempts. There is no lead session and no task starts another task.

- Review checks the comments and prose in a change for an outside reader. Core captures the change itself and sends the kept comment spans to reviewers. Example: `{tasks: [{review: "uncommitted"}]}` or `{tasks: [{review: "staged", files: ["src/**"]}]}`. The answer lists each captured file as reviewed, not reviewed, or incomplete, then the flags and notes. (`crates/prefrontal-core-module/role_base/sidekick.reviewer/`)
- Map collects code excerpts to act from. It returns the context of about ten read calls, not a prose answer. Example: `{tasks: [{map: "Show where retries are bounded"}]}`. The run ends with a submit of file ranges in importance order, and the reply inlines excerpts within a per-task token budget and lists the rest as one line per range. (`crates/prefrontal-core-module/role_base/sidekick.map/`)
- Explore answers a question with citations. Example: `{tasks: [{explore: "How are retries bounded?"}]}`. The run ends with a submit holding the answer. Core checks each citation against lines the task read in its own run, reports failures back in the same run, and accepts the second submit with a caller note for lines that still fail. (`crates/prefrontal-core-module/role_base/sidekick.explore/`)

## Binding

- Each task binds to exactly one root. By default that is the caller checkout. A `root` is admitted only when it names a registered checkout of the caller workspace or a linked worktree of one, or the task worktree of the calling worker. Anything else is refused before the task runs and no session starts for it. A checkout named in task prose rebinds nothing. A review task resolves its revisions (`HEAD`, branch names, `staged`, `uncommitted`) and reads its diff in its root. (`crates/prefrontal-runners/src/sidekick/lanes/`)
- Inside a session, history reads stay in the bound root. A read that names another checkout is refused.

## Answers file

- Every admitted call that returns combined text also writes that text once to `<caller checkout>/.cortexkit/sidekick-answers/<request id>.md`. The caller checkout is the git toplevel of the caller directory, or the caller directory itself outside git. (`crates/prefrontal-core-module/src/sidekick_detach.rs`)
- The folder ignores itself so the file never shows in git status, and review capture never captures it even when files name it.
- At or under the inline limit, the reply equals the file. Over the limit, the reply carries the leading portion plus the path. A call refused before admission and a transport error with no combined text write no file. A failed write leaves no file and is not an error reply.

## Sessions and codemode

- Map and explore sessions get codemode with an allowlist of reader tools plus history and JSON reads. Program reads through the relay count for the citation check of the task that ran them. A direct worker open is granted only when the worker plan carries the codemode grant; the mason plan carries it and other workers do not. (`crates/prefrontal-base/src/codemode_scope.rs`)
- Paid web searches by the call explore tasks share one allowance per call.
- Each call runs at most 30 minutes across all tasks. When the ceiling is reached, finished tasks keep their answers and unfinished work reports past the deadline, and every session and codemode scope of the call is stopped.

## State

- Each call writes a trace beside core store with the outcome, routes, coverage, citation failures, web-search counts, and every session with its task position, role, root, route, and start and end times. Traces are kept 14 days. (`crates/prefrontal-core-module/src/sidekick_lanes_runtime.rs`, `crates/prefrontal-core-module/src/sidekick_detach.rs`)
- A request moved to the background is recorded so its answer reaches the caller as a notice; one still running when core restarts is reported to its caller as lost. (`crates/prefrontal-core-module/src/sidekick_detach.rs`)

## Out of scope

- Sidekick does not author or commit wakes; see [wakes.md](wakes.md).
