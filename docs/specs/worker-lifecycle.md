# Worker lifecycle

Status: shipped. (`crates/prefrontal-core/src/manager/task_state.rs`)

## Purpose

The worker lifecycle gives the daemon a durable state machine for launching, observing, reviving, completing, canceling, and rehoming background tasks without trusting one transport event as final truth. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`, `crates/prefrontal-base/src/worker_liveness/runtime.rs`)

## Vocabulary

- Manager task: the durable `manager_task` row identified by a `bg_...` background task ID. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- Candidacy: in-memory per-session observation state used to correlate canonical events, transcript probes, provider ownership, and liveness. (`crates/prefrontal-base/src/task_lifecycle/worker_visibility.rs`)
- Completion arm: one named evidence path, `declared|commitless_report|completed-undeclared|terminal-output|declared-uncommitted`, that explains how a run reached or refused terminal delivery. (`crates/prefrontal-base/src/worker_liveness/runtime.rs`)
- Effect intent: a durable host mutation with an idempotent effect ID and bounded reconcile state. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `effect_intent`)

## Surfaces

### Subc operations

`manager_manifest_operations` registers these lifecycle spellings and kinds. (`crates/prefrontal-core-module/src/main.rs`)

These are management-surface operations rather than direct agent verbs. The Rust `work` tool supplies the authenticated head's scope and routes lifecycle actions to the manager. (`crates/prefrontal-core-module/src/work_tool_runtime/mod.rs`, `execute`; `crates/prefrontal-core-module/src/work_tool_runtime/control.rs`)

| Operation | Kind | Contract |
|---|---|---|
| `manager.launch` | Mutate | Records launch input and starts or queues a task; returns task identity and state. (`crates/prefrontal-core-module/src/main.rs`, `crates/prefrontal-base/src/task_lifecycle/runtime.rs`) |
| `manager.status` | Query | Returns manager health, counts, provider facts, cadence state, and recovery projections. (`crates/prefrontal-core-module/src/main.rs`, `crates/prefrontal-core-module/src/manager_runtime.rs`) |
| `manager.run_sweep` | Mutate | Runs one status sweep, worktree pool maintenance, room deadlines, and lifecycle drains. (`crates/prefrontal-core-module/src/main.rs`, `crates/prefrontal-base/src/task_lifecycle/runtime.rs`) |
| `manager.get_task` | Query | Reads one task by `backgroundTaskId`; returns `found=false` when absent. (`crates/prefrontal-core-module/src/manager_runtime.rs`, `get_task_op`) |
| `manager.list_tasks_for_parent` | Query | Lists parent-owned tasks with active or terminal filtering. (`crates/prefrontal-core-module/src/manager_runtime.rs`, `list_tasks_for_parent_op`) |
| `manager.get_result` | Query | Reads the current-run result snapshot. (`crates/prefrontal-core-module/src/main.rs`, `crates/prefrontal-core/src/manager/task_record.rs`) |
| `manager.prompt` | Mutate | Steers, resumes, requeues, or follows up according to durable task state; returns action and state or a typed refusal. (`crates/prefrontal-core-module/src/main.rs`, `crates/prefrontal-base/src/task_lifecycle/runtime.rs`) |
| `manager.pause` | Mutate | Records the owning head's hold before stopping a Broca mason, retaining its session and worktree. |
| `manager.resume` | Mutate | Explicitly continues an owner-paused mason in the same session, carrying queued instructions and ask answers in one durable turn. |
| `manager.finalize` | Mutate | Finalizes an eligible terminal execution with an evaluation and reclaim request. (`crates/prefrontal-core-module/src/main.rs`) |
| `manager.discard` | Mutate | Records rejected or discarded evaluation and force-cleans the execution worktree according to outcome. (`crates/prefrontal-core-module/src/main.rs`, `crates/prefrontal-core-module/src/work_tool_runtime/review.rs`, `discard`) |
| `manager.cancel` | Mutate | Cancels one execution or campaign target with a terminal reason. (`crates/prefrontal-core-module/src/main.rs`, `crates/prefrontal-core-module/src/work_tool_runtime/control.rs`, `cancel`) |
| `manager.task_state` | Query | Returns the canonical and public task-state projection. (`crates/prefrontal-core-module/src/main.rs`, `crates/prefrontal-core/src/manager/task_record.rs`) |
| `manager.gate_eval` | Mutate | Evaluates fresh completion signals and may claim the completing transition before returning the gate decision. (`crates/prefrontal-core-module/src/main.rs`, `crates/prefrontal-base/src/task_lifecycle/runtime.rs`) |
| `manager.adopt_operator_launch` | Query | Looks up an unfinalized launch by transport-scoped retry identity. (`crates/prefrontal-core-module/src/main.rs`, `crates/prefrontal-core-store/src/manager.rs`) |
| `manager.retry_queued_launch` | Mutate | The launching owner retries routing for a never-started queued work item, using `workItemId`, `parentSessionId`, and `callerDirectory`. Returns `retried=false` when no queued execution exists; otherwise preserves the execution and reports that it was admitted to start or is still queued, naming its current model and position. `work(action="run", id=...)` with no other arguments uses this path for both standalone leaves and slices belonging to a campaign. |
| `manager.get_intent` | Query | Requires `effectId` and returns the durable intent or `{found:false}`. (`crates/prefrontal-core-module/src/main.rs`, `crates/prefrontal-core-module/src/manager_runtime.rs`) |
| `manager.force_state` | Mutate | Diagnostic-only `backgroundTaskId` and non-terminal `taskState` write; terminal tokens are refused so they cannot bypass finalization effects. (`crates/prefrontal-core-module/src/main.rs`, `crates/prefrontal-base/src/task_lifecycle/runtime.rs`) |

- Invalid task IDs, illegal prompt-state transitions, active blocking asks, and host prompt refusals return explicit errors or refusal codes rather than inferred success. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)

### Configuration

- Manager config controls concurrency, worktree policy, liveness probe cadence, stall thresholds, retry windows, retention, and nudge limits through the runtime configuration snapshot. (`crates/prefrontal-core-module/src/manager_runtime.rs`, `crates/prefrontal-base/src/worker_liveness/runtime.rs`)
- `worktrees.pool.size` prepares checkouts in advance, so a launch is ready sooner; it doesn't change the task states. (`crates/prefrontal-ground/src/worktree.rs`, `crates/prefrontal-core/src/manager/task_state.rs`)
- Cross-reference: [worker stall watchdog](../configuration.md#worker-stall-watchdog).

### Events and wakes

- A task becomes a candidate for the completion check through session events: core reads `session_activity`, `session_status`, `turn_ended`, `session_compacted`, `session_error`, `todo_updated`, and `tool_call`; `session_deleted` skips the check and cancels the task. (`crates/prefrontal-core/src/manager/canonical.rs`)
- Terminalization records `abort_session` and `notify_parent` effect intents before dispatch, and pending parent questions produce durable prompt intents rather than unrecorded direct messages. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)

## State

### Durable task state machine

- `manager_task` is the authority for one background execution and stores launch context, parent context, provider ownership, session binding, task and recovery state, worktree data, timing, retention, and optimistic row versions. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `crates/prefrontal-core/src/manager/task_record.rs`)
- The canonical task states are `pending`, `starting`, `running`, `detached_pending`, `detached_running`, `completing`, `completed`, `error`, `cancelled`, and `interrupt`. (`crates/prefrontal-core/src/manager/task_state.rs`)
- The public status reports `stalled_suspect` when the durable state is still `running` but the watchdog has raised the status snapshot. (`crates/prefrontal-core/src/manager/task_record.rs`)

| Durable state | Allowed state-machine events and results |
|---|---|
| `pending` | `SCHEDULER_ACQUIRED_SLOT -> starting`; crash or clean detach -> `detached_pending`; abort, cancel, delete, or stale timeout -> `cancelled`; session, missing-session, or snapshot failure -> `error`. (`crates/prefrontal-core/src/manager/task_state.rs`)
| `starting` | Session created and prompted -> `running`; completion -> `completing`; create-not-sent -> `pending`; crash or detach -> `detached_pending`; abort, cancellation, deletion, or failure -> a terminal state. (`crates/prefrontal-core/src/manager/task_state.rs`)
| `running` | Completion -> `completing`; fallback -> `starting`; session failure or breaker -> `error`; timeout, cancel, or delete -> `cancelled`; interruption or abort -> `interrupt`; crash or detach -> `detached_running`. (`crates/prefrontal-core/src/manager/task_state.rs`)
| `completing` | Snapshot success -> `completed`; snapshot failure -> `error`; session deletion -> `cancelled`; deliberate manager abort -> `interrupt`; clean detach -> `detached_running`; crash remains `completing`. (`crates/prefrontal-core/src/manager/task_state.rs`)
| `detached_pending` | Explicit resume with `Requeue` -> `pending`; explicit resume with `Promptable` -> `running`; abort, cancel, or delete -> `cancelled`. (`crates/prefrontal-core/src/manager/task_state.rs`)
| `detached_running` | Explicit resume maps `Promptable|AlreadyFinished|Terminal|Missing` to `running|completing|interrupt|error`; abort, cancel, or delete -> `cancelled`. (`crates/prefrontal-core/src/manager/task_state.rs`)
| terminal | `completed|error|cancelled|interrupt` accept no transition event. (`crates/prefrontal-core/src/manager/task_state.rs`) |

- `manager_task` stores the lifecycle ledger row; `manager_task_result` stores declarations; `manager_task_evaluation` stores review outcome and holistic work quality. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `effect_intent` stores effect ownership, epochs, status, retry schedule, deadlines, and terminal outcomes. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `initial_prompt_json` is opaque provider-agnostic prompt material recorded on the task and replayed after session binding. (`crates/prefrontal-core/src/manager/task_record.rs`)
- `row_version` protects lifecycle writes, while `worktree_version` protects worktree fields from unrelated lifecycle increments. (`crates/prefrontal-core/src/manager/task_record.rs`)

## Lifecycle

### Launch and candidacy

1. Launch records the task before any host effect, then claims `pending -> starting`, creates or binds the session, records the initial prompt intent, and moves the row to running only through compare-and-set transitions. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
   Routing selects the worker runner and harness. The resulting placement is stored with the task; see [worker placement](harness-substrates.md).
   Hydration copies the git-ignored files a repository lists in its root `.worktreeinclude` (`.gitignore` syntax, selected by the shared `cortexkit-worktree-include` crate, the same selector the build server uses) into the worker's checkout at the same paths. The list and the files are read from the project's registered checkout at launch, never from a worker's checkout, so a worker can't widen what later workers get. Prefrontal applies no file or byte cap and keeps credential files such as `.env`. A file is copied only if git also ignores it in the worker's checkout, links are never followed, and existing files are left unchanged. A broken list or a failed copy never refuses a launch: the worker's first message and the launch reply to the agent that started the worker name the problem, and a failure found after that reply reaches that agent as one notice. The list's digest is part of the pooled-checkout identity, so a changed list retires pooled checkouts. (`crates/prefrontal-ground/src/worktree_include.rs`)
2. Candidate state is keyed by session and tracks last status, activity, completion epoch, idle deferral, missed polls, pending errors, awaiting-parent state, soft gates, and stall-nudge counters. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
3. Canonical events update candidacy, while completion decisions read fresh transcript and todo state rather than treating the event as the answer. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
4. An idle candidate is debounced, activity clears idle deferral, and completion is blocked while a pending tool is still current to this host boot. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`, `crates/prefrontal-core-module/src/manager_runtime.rs`)

### Canonical observation

Runner events enter through the runner consumer and become canonical manager observations. (`ingest_llm_runner_display`)

### Completion arms

1. **Declared:** a contract-bearing worker must emit a final `<alfonso_background_result>` JSON object; a completed Mason with changed files must report a commit matching worktree HEAD and committed declared paths. (`crates/prefrontal-base/src/finalization_contract.rs`)
2. **`commitless_report`:** a completed declaration with no commit SHA is accepted only when no authored source changes remain; the persisted delivery is annotated with `completion_arm=commitless_report`. (`crates/prefrontal-base/src/finalization_contract.rs`, `crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
3. **`declared-uncommitted`:** an empty commit SHA with real authored dirt terminalizes with reason `declared_uncommitted` instead of being accepted as a report-only task. (`crates/prefrontal-base/src/finalization_contract.rs`)
4. **`completed-undeclared`:** committed but undeclared work follows the finalization-contract ladder; contract nudges do not themselves prove a valid delivery. (`crates/prefrontal-base/src/finalization_contract.rs`, `crates/prefrontal-base/src/worker_liveness/runtime.rs`)
5. **`terminal-output`:** plain workers complete from valid terminal assistant output, while tasks requiring a delivery contract are re-harvested from transcript or synthesized commit evidence before their snapshot can become terminal. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
6. The completion claim atomically checks candidacy epoch and row version, transitions to `completing`, writes the current run's result once, then finalizes only after the result exists. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
7. Contract failures soft-gate the task and send at most three contract nudges no faster than once per minute. An open blocking parent ask or an in-flight/queued prompt defers the ladder; a newer parent prompt resets the old reminder budget. Exhaustion parks a blocking ask to the parent naming the stall, preserving the worker session and uncommitted work instead of cancelling as `output_contract_missing`. Workers waiting on parent approval must file or keep an ask open, including a follow-up ask after a hold answer. (`crates/prefrontal-base/src/finalization_contract.rs`, `crates/prefrontal-base/src/worker_liveness/runtime.rs`)

### Liveness ladder

1. The liveness sweep begins from durable running tasks, skips rows already owned by an active finalization, and probes the task's bound provider and session. (`crates/prefrontal-base/src/worker_liveness/runtime.rs`)
2. Provider-unavailable or session-unconfirmed probes preserve the task and feed suspicion rather than proving death. (`crates/prefrontal-base/src/worker_liveness/runtime.rs`)
3. Fresh task output, active host status, pending tools, or advancing transcript watermarks reset or defer the stall ladder. (`crates/prefrontal-base/src/worker_liveness/runtime.rs`, `crates/prefrontal-core-module/src/manager_runtime.rs`)
4. The first sustained silence marks `status_snapshot=stalled_suspect` while leaving `task_state=running`, so observability changes before ownership or execution does. (`crates/prefrontal-core/src/manager/task_record.rs`, `crates/prefrontal-base/src/worker_liveness/runtime.rs`)
5. Later probes can open the dead state only after host evidence and configured deadlines satisfy the detector; a pending current-boot tool suppresses the dead-open arm. (`crates/prefrontal-base/src/worker_liveness/runtime.rs`)
6. A successful resume or observed new assistant generation clears recovered error state and records a revival outcome. (`crates/prefrontal-base/src/worker_liveness/runtime.rs`)
7. Capacity and allowlisted transient transport errors schedule bounded automatic continuation; unclassified session errors terminalize immediately. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
8. Broca-substrate completion is derived from its run status and committed transcript mapping. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`, `crates/prefrontal-core-store/migrations/000_baseline.sql`, `manager_task`)

### Nudges and quiet rules

1. Finalize nudges are contract-specific and use durable intent delivery rather than direct unrecorded prompting. (`crates/prefrontal-base/src/finalization_contract.rs`, `crates/prefrontal-base/src/worker_liveness/runtime.rs`)
2. Pending parent questions are grouped by parent, dead-child asks are canceled, detached children are left untouched, and live children are reminded subject to age and attempt caps. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
3. A question reminder can fire early only after a busy-to-idle parent transition, and a continuously busy parent does not receive stacked unread reminders. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
4. An unsettled prior reminder suppresses creation of another reminder intent for the same target. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)

### Prompt routing, resume, and follow-up revival

1. `manager.prompt` routes by durable task state and refuses finalized, awaiting-answer, pending, starting, completing, cancelled, and interrupt cases with distinct codes. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
2. A running task is steered without acquiring a new slot; a detached task resumes its bound session or safely requeues only after a stale session is proven gone. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
3. A terminal `completed|error` task with an unfinalized bound session can be revived by `claim_follow_up`, which atomically resets run-local terminal fields, deletes the old result snapshot, records the prompt intent, and returns the row to running. (`crates/prefrontal-core-store/src/manager.rs`)
4. The follow-up transaction resets `started_at`, and current-run delivery checks compare declarations and commits to that boundary. (`crates/prefrontal-core-store/src/manager.rs`, `crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
5. Finalization effect IDs include the run's `started_at` discriminator, so a prior run's effect does not satisfy a follow-up run. (`crates/prefrontal-base/src/task_lifecycle/settlement_items.rs`, `run_scoped_finalization_ids`)

### Owner pause and explicit resume

`work(action="pause", id, reason?)` lets a head—the parent engineering agent
that launched a mason—hold one of its own Broca-run masons, retaining its session, checkout, branch and delivery. The pause is an
orthogonal durable ledger entry, not a task failure or terminal outcome. It is
recorded before the stop request; a lost stop reply leaves the hold in place.
Pause never kills background shell or remote jobs. It keeps the worker's existing
hold while the stop is unresolved. A confirmed stop releases capacity. Resume
reacquires model/project capacity and may queue; it does not reroute the worker.
Restart does not autonomously continue a paused task.
(`crates/prefrontal-base/src/worker_pause.rs`)

Broca, the worker's language-model runner, advertises cancellation modes in the
optional top-level `role.describe.run_cancel.at` capability. Core reads this list.
When it lists `step_boundary`, core sends `run.cancel {run_id, at:"step_boundary"}`
so the current model step and its tool batch finish. Older runners receive only
`{run_id}`: they finish an in-flight tool batch and record its results, but discard
a partial model step. This compatibility path does **not** finish that model
step. A natural completed terminal that wins the cancellation race clears the
hold and follows ordinary completion; a cancelled terminal leaves the task held.

Paused tasks are excluded from completion, stall/nudge, revival, retry and idle
cleanup paths. After a restart, core retries a held worker's stop request; it
never starts a continue turn on the worker's behalf.
`work(action="resume", id, prompt?)` sends one continue turn into the same
session, including queued steers and recorded parent-ask answers. Its send ID and
text are durable, so retrying an ambiguous delivery reuses the same turn. Pausing
an open ask leaves it open. Delivered work stays reviewable while held; cancel,
discard, reject and settlement retain their explicit owner-controlled paths.
Workers on `thalamus-opencode` lack the same safe-stop contract and therefore refuse
`pause_unsupported_harness`; resume on a worker
without an owner hold refuses `task_not_paused`.

### Terminal child cascade

1. The shared terminal core is the sole path to a terminal task and atomically inserts finalization effects with the terminal compare-and-set. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
2. Terminalization records an `abort_session` intent for a bound child and a `notify_parent` intent for a parent, dispatches abort before slot release, then serializes the parent notification. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
3. Descendant rows rooted beneath a terminal child are selected by lineage, terminal descendants are skipped, and live descendants are canceled through the same terminal core. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
4. Pending asks owned by a terminal child are canceled so the parent-renudge sweep cannot remind forever about an unanswerable question. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)

### Effect intents and reconcile

1. Every host-side mutation is recorded in `effect_intent` before dispatch, with effect ID, type, target session, owner provider, epoch, transport, payload, and optional reconcile deadline. (`crates/prefrontal-base/src/effect_dispatch.rs`)
2. Dispatch outcomes distinguish completed, not-sent, outcome-unknown, and terminal refusal; only completed or explicit terminal outcomes settle the intent immediately. (`crates/prefrontal-base/src/effect_dispatch.rs`)
3. The reconcile loop claims due intents, checks provider epoch and liveness, redrives safe not-sent effects, and preserves ambiguous outcome semantics. (`crates/prefrontal-core-module/src/manager_runtime.rs`)
4. Terminal state and its abort and notify intents are committed together, so a crash after the task transition leaves effects available for reconcile. (`crates/prefrontal-core/src/manager/task_record.rs`, `crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
5. Prompt, resume, and follow-up claims insert their prompt intent in the same transaction as the lifecycle transition. (`crates/prefrontal-core-store/src/manager.rs`)

### Parent and worker providers

1. Rehoming updates a task's owner only after a compatible provider is selected and the store compare-and-set wins; live work cannot be double-owned by two providers. (`crates/prefrontal-core-module/src/manager_runtime.rs`)
2. Parent notifications use the recorded parent provider rather than the worker provider, allowing child and parent sessions to live on different providers. (`crates/prefrontal-core/src/manager/task_record.rs`, `crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
3. `substrate` defaults historical rows to OpenCode, while Broca tasks persist substrate-private active and queued run state for idempotent cancellation and recovery. (`crates/prefrontal-core/src/manager/task_record.rs`, `crates/prefrontal-core-store/migrations/000_baseline.sql`, `manager_task`)

## Invariants

- A task is recorded before a create-session effect is dispatched. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
- Events establish candidacy but do not replace fresh transcript and todo reads at completion time. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
- A task cannot become completed before the current run's result snapshot is durably written. Pinned by `models_the_happy_path_through_completion_snapshot` and `specimen_a_carried_artifacts_complete_commitless_report_mutation_proof`. (`crates/prefrontal-core/src/manager/task_state.rs`, `crates/prefrontal-core-module/src/runtime_tests/runner/worker_liveness.rs`)
- A follow-up run cannot reuse a prior run's result, finalize nudge, or declaration as current-run evidence. Pinned by `claim_follow_up_clears_terminal_fields_and_preserves_delivery_history` and `prior_run_cascade_is_fenced_from_follow_up_children`. (`crates/prefrontal-core-store/tests/it/manager_store.rs`)
- Terminalization and terminal effects are one atomic store decision, and host dispatch occurs only after that decision. Pinned by `terminalize_with_intents_commits_terminal_and_intents_atomically` and `terminalize_with_intents_lost_cas_writes_no_intents`. (`crates/prefrontal-core-store/tests/it/manager_store.rs`)

### Test pins

- `models_the_happy_path_through_completion_snapshot` checks pending through completed transitions, and `distinguishes_detached_pending_from_detached_running_during_recovery` checks crash states. (`crates/prefrontal-core/src/manager/task_state.rs`)
- `dead_open_revival_remains_single_shot_per_stall_cycle` checks that a resume attempt is single-shot before terminalization. (`crates/prefrontal-core-module/src/runtime_tests/runner/worker_liveness.rs`)
- `bg_fa4e0005_completed_undeclared_shape_gets_finalize_nudge_mutation_proof` checks the committed but undeclared nudge arm. (`crates/prefrontal-core-module/src/runtime_tests/runner/worker_liveness.rs`)
- `committed_undeclared_holds_the_nudge_while_the_declaration_streams` checks sustained quiet before finalization nudging. (`crates/prefrontal-core-module/src/runtime_tests/runner/worker_liveness.rs`)
- `specimen_a_carried_artifacts_complete_commitless_report_mutation_proof` checks commitless completion for changes under settlement-carried roots. (`crates/prefrontal-core-module/src/runtime_tests/runner/worker_liveness.rs`)
- `carried_artifacts_with_tracked_dirt_still_require_a_commit` checks that carried artifacts combined with tracked source dirt still require a commit. (`crates/prefrontal-base/src/finalization_contract.rs`)
- `specimen_b_explore_terminal_output_observed_completes_with_final_text_mutation_proof` checks terminal-output completion for an explore worker. (`crates/prefrontal-core-module/src/runtime_tests/runner/worker_liveness.rs`)
- `renudge_groups_by_parent_and_debounces` checks parent-question reminder grouping. `renudge_keeps_the_stored_parent_worker_pending_until_receipt` checks durable delivery tracking until receipt. (`crates/prefrontal-core-module/src/runtime_tests/lifecycle/task_lifecycle.rs`, named tests)
- `websocket_1006_session_error_auto_resumes_in_place` and `transport_errors_exhaust_after_two_resumes_and_wake_honestly` check transport auto-resume and its bound. (`crates/prefrontal-core-module/src/runtime_tests/lifecycle/task_lifecycle.rs`)
- `claim_follow_up_clears_terminal_fields_and_preserves_delivery_history` checks terminal revival, and `prior_run_cascade_is_fenced_from_follow_up_children` checks run-scoped child ownership. (`crates/prefrontal-core-store/tests/it/manager_store.rs`)
- `terminalize_with_intents_commits_terminal_and_intents_atomically` and `terminalize_with_intents_lost_cas_writes_no_intents` check the terminal effect-intent transaction. (`crates/prefrontal-core-store/tests/it/manager_store.rs`)

## Failure modes and recovery

- A start failure leaves durable task and intent state for the start-recovery sweep instead of losing launch ownership. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
- A result snapshot store error leaves the task in `completing`, and another recovery pass can retry without overwriting a successful snapshot. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
- A provider outage does not by itself prove a worker dead; the liveness ladder requires bounded host and transcript evidence before terminal action. (`crates/prefrontal-base/src/worker_liveness/runtime.rs`)
- Effect intents with safe not-sent outcomes redrive, ambiguous sent outcomes remain explicit, and deadline-exhausted best-effort reminders can be terminalized without weakening finalization effects. (`crates/prefrontal-base/src/effect_dispatch.rs`, `crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
- Detached pending work can requeue, detached running work can resume its verified session, and an absent session is never assumed recoverable without a host check. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
- Completed undeclared work is preserved and either nudged toward declaration or synthesized from a clean committed candidate after the bounded ladder. (`crates/prefrontal-base/src/worker_liveness/runtime.rs`)

## Out of scope

- Work-item settlement and graph acceptance are specified in [work-graph.md](work-graph.md); manager completion creates a reviewable delivery but does not accept it. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`, `crates/prefrontal-core-store/src/work_graph.rs`)
- Sidekick research and its handles are specified in [sidekick.md](sidekick.md). (`crates/prefrontal-base/src/worker_tools.rs`, `sidekick_declaration`)
- Athena campaign round state is not a manager task state. (`crates/prefrontal-core/src/manager/task_state.rs`, `crates/prefrontal-core-module/src/dispatch.rs`)
