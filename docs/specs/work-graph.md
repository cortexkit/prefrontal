# Work graph and delivery plane

Status: shipped. (`crates/prefrontal-base/src/runner_head_tools.rs`, `catalog_tools`)

## Purpose

The work plane gives a head one durable surface for graph planning, worker control, delivery review, and acceptance while keeping task execution and git effects recoverable across process failure. Core serves the tool and owns its action handlers. (`crates/prefrontal-core-module/src/work_tool_runtime/mod.rs`)

## Vocabulary

- Work item: a `work_items` row of type `epic|task|decision`, identified by `wi_...` or a campaign-derived `wi:ct_...` ID. (`crates/prefrontal-core/src/work_graph/types.rs`, `crates/prefrontal-core-store/migrations/000_baseline.sql`)
- Execution: a `work_item_executions` link from a work item to a manager background task `bg_...`. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- Research handle: a non-graph `wi_sk_...` spelling that wraps a sidekick request ID; raw `sk_...` IDs are also recognized. Research handles support show, cancel, and wait rather than graph mutation. (`crates/prefrontal-core-module/src/work_tool_runtime/mod.rs`)
- Settlement: reviewed acceptance through `work.settle`, including a score and a `verify_only|provenance_merge` git policy. (`crates/prefrontal-core-module/src/manager_runtime.rs`)
- Stamp: acceptance of a verify leaf without an execution through `work.stamp_merged`; restamp is an audited correction. (`crates/prefrontal-core-module/src/dispatch.rs`, `crates/prefrontal-core-module/src/manager_runtime.rs`)
- Worktree marker: the payload in `.cortexkit/prefrontal/worktree.json`, with a reclaimed sibling marker stored outside the removable checkout. (`crates/prefrontal-ground/src/worktree.rs`)

## Surfaces

### Authority and route binding

- The unified `work` tool is core's public surface for graph mutation, worker launch and control, delivery review, and settlement. (`crates/prefrontal-core-module/src/work_tool_runtime/mod.rs`)
- Runner-head calls execute as the authenticated head bound to the route. Arguments cannot select another head's identity. (`crates/prefrontal-core-module/src/codemode_head_runtime.rs`, `route_as_head`)
- The Rust executor takes its session and project directory from that route and supplies them to manager and graph operations. (`crates/prefrontal-core-module/src/work_tool_runtime/mod.rs`)
- Graph identifiers resolve through the module before dispatch; aliases that match more than one item refuse with `ambiguous_alias` and candidate IDs. (`crates/prefrontal-core-module/src/dispatch.rs`)
- The `wi_sk_` namespace is reserved for synthetic research handles and is refused by graph alias resolution. (`crates/prefrontal-core-module/src/dispatch.rs`)

### Agent-facing `work` tool

The module owns the served schema and validates action-specific parameters before dispatch. The table below describes the graph and lifecycle actions. (`crates/prefrontal-base/src/runner_head_tools.rs`, `input_schema`; `crates/prefrontal-core-module/src/work_tool_runtime/mod.rs`, `action_parameters`, `validate`)

| Action | Request, result, and refusal behavior |
|---|---|
| `run` | Inline `prompt` and integer `iq` (0-100) mint a standalone leaf; `eq` defaults to 0. Optional `title` is mint-only; `base`, absolute `root`, and `file_fence` select the checkout. With an open standalone leaf `id`, retries its original brief, appending any `prompt` as an addendum; an id-only retry resends an undelivered brief unchanged. The retry continuity rules and the run reply's continue-or-fresh decision are described below. With a campaign slice `id`, only the campaign owner re-arms an owner-cancelled, strike-cancelled or infrastructure-failed slice; optional `model`, `iq` and `eq` set that slice's next dispatch. The reply names restored slices and their original dependencies remain. Other campaign items, epics, terminal standalone leaves and raw execution/research IDs refuse. A definite launcher refusal saves the brief under `.cortexkit/prefrontal/prompts/` and names its path; validation and uncertain transport failures do not. |
| `prompt` | Requires `id` (item, alias, `bg_`, `ct_`, a worker's question `ask_tool_`, or permission ask `acc_`). The id decides what the text is. Sent to a worker's question, it is the answer, but only after the question reached the head; otherwise nothing is recorded or sent. Sent to the worker or its item, it is a message, and the reply says that an open question stays open and names its id. The one exception is text that starts with an option the question offers: it answers from the worker's id too. A form takes `answers` under any of these ids. A worker/item prompt never answers a permission ask: it steers and names the still-open `acc_` ID. Permission decisions require the `acc_` ID. Omit text for a nudge. An item targets its newest execution; a raw execution ID targets that execution, including an older ask. |
| `wait` | Optional `id` is one item, alias, execution or research handle, or a list; returns one block per supplied ID. Optional non-negative `timeout_ms` bounds the wait. Without IDs, a primary caller waits on its live children. |
| `cancel` | Takes only `id`. Stops an execution or a standalone item's workers; campaign item cancellation cascades dependencies and stops their workers. A `ct_` also stops the controller. Completed, unfinalized deliveries are preserved for review, not discarded. |
| `show` | Requires `id` (item, alias, execution, campaign or research handle). Renders a readable header; `delivery="files"` or `"full"` adds a review package, with optional `range` and `paths` selectors. Integer `transcript` counts messages (0 means absent), rendered as A/T/N lines with stable stored message indices. `transcript_message=K` reads exactly one listed index in full, without a header or delivery package; it cannot be combined with `transcript` or delivery selectors. Pages contain at most 48,000 Unicode characters of message content; follow the explicit continuation with `work(action="show", id="wi_...", transcript_message=K, offset=N)`. A truncated listing links to the full read, and an open ask's header links to the last assistant text before the ask. An unknown message index refuses with `transcript_message_out_of_range`. Campaigns render readiness and have no transcript; research handles retain their visibility authorization. |
| `list` | Without `id`, shows scoped active work and asks with item/campaign IDs that `prompt` accepts. With a `ct_` ID, shows campaign readiness, including ready, blocked on dependencies, running, delivered, rejected, failed, cancelled and strike-cancelled (an id-only `run` re-arms it). |
| `settle` | Requires `id` and `score` (integer 0-100, digit strings accepted). Default requires `merged_ref` and verifies containment without merging; `notes` is normally optional. A cancelled campaign slice can be settled only by the owner with required notes naming outside work. Optional `replaced_by` names another work item whose captured delivery must be contained at `merged_ref`; without it, manual work is recorded as "owner attested; no captured delivery". The merged ref must be contained on the campaign integration branch, and the cancelled worker receives no score or invented execution. `unintegrated=true` instead requires `notes` and no merge ref. Non-empty `left_out` and/or `merged_with_changes` selects partial integration for standalone items or campaign slices, requiring `notes` and `merged_ref`. Paths in `left_out` acknowledge omitted work; paths in `merged_with_changes` acknowledge hand-merged work. Every other delivered path must be contained. A refusal over these paths can give a `comparison` id (`cmp_` and 16 hex digits); passing it back with `merged_ref` and `notes` accepts exactly the differences that refusal counted, instead of the two lists. It is refused as `comparison_changed` once the item, the commit behind `merged_ref` or a compared file differs. `restamp` takes the same id. For campaigns, the landing walk applies the same partial-containment rules at each candidate commit, and `merged_ref` must still be on the integration branch. Modes cannot mix. Score the initial delivery, not the revised result. |
| `reject` | Requires `id`, `score` 0-49 and `notes`; discards the newest execution as rejected without settling. No execution refuses. |
| `discard` | Requires item, alias or `bg_` `id`; optional `notes`. Discards the delivery without a score; research handles refuse. |
| `restamp` | Requires `id`, new `merged_ref` and `notes`. Audits the stamp read inside the transaction, then verifies and records the correction. |
| `spec` | An absolute `draft` path fires fresh work; a campaign `id` refires. A refire may also carry an edited draft. Refire-only optional `prompt` holds rulings; its front matter accepts rounds, integration_ref, one-line evidence: { include: [...] } (adds to the inherited list; `replace: true` inside it replaces the list), mint, withdraw, read_only: [path, dir/] (paths campaign slices may read but not edit), fence_units (1-32, default 4: how many crates, packages or top-level trees one slice may span), and model, iq and eq. A draft's front matter may also set model, iq and eq, which apply to every implementation slice. Zero rounds skips panel review. A fresh draft cannot be combined with prompt. |
| `stamp` | Requires verify-leaf `id` and `merged_ref`, recording acceptance without an execution. |
| `pause` / `resume` | Holds an owned Broca worker or explicitly continues its retained session. Resume may queue for capacity. See [worker-lifecycle.md](worker-lifecycle.md#owner-pause-and-explicit-resume). |
| `rescore` | Corrects an existing scored settlement with new score and required notes, preserving its review history. |
| `integrate` | Sets or changes a campaign's integration branch after validating already-settled slices. |
| `unblock` | Requires `id` and calls the module's `work.unblock` operation. |

The first page of `work(action="list")`, with or without `all`, also shows open spec campaigns owned by the Fonso making the call that are still in review or waiting for their owner before work items appear. This includes campaigns started from a previous session. The section shows up to 20 campaigns, newest first, tells you when older campaigns aren't shown, and is omitted for `waiting=true`, a campaign `id`, or a continuation page. Read a campaign with `work(action="show", id="ct_…")`.

Action implementations: `crates/prefrontal-core-module/src/work_tool_runtime/run.rs` (`run`), `crates/prefrontal-core-module/src/work_tool_runtime/control.rs` (`prompt`, `wait`, `cancel`, `worker_control`), and `crates/prefrontal-core-module/src/work_tool_runtime/review.rs` (review and campaign controls).

Examples: `work({action: "run", prompt: "fix the parser", iq: 70})`, `work(action="settle", id="wi_1234abcd", score=88, merged_ref="main")`, `work(show, id="wi_1234abcd", delivery="files", paths=["crates/prefrontal-core/src/campaign/spec.rs"])`. Refire front matter belongs inside the prompt, not in tool arguments:

```text
work(action="spec", id="ct_...", prompt="---\nrounds: 0\nintegration_ref: main\nevidence: { include: [crates/prefrontal-core/src/, docs/contracts/fleet-two-call.md] }\n---\nR1 Keep the public contract unchanged.")
```

### Campaign cancellation recovery

An owner can cancel a slice to wait for a prerequisite, then use
`work(action="run", id="<slice>")` to re-arm it once that prerequisite lands,
optionally with `prompt` and `continue_from` (see below). This does not refire the campaign or mint a new slice.
The re-arm event is durable and idempotent, and the reply lists restored item IDs.
Slices cancelled by that same cascade return to pending; paired verifiers return
to their pre-acceptance blocked state. Original dependency edges are unchanged,
so downstream work dispatches only after predecessors settle. An independently
cancelled descendant stays cancelled. Older cancellation cascades without a
recorded reason are recovered using their shared cancellation timestamp.

A closed campaign cannot be re-armed: refire it with `work spec` to create a
successor. A non-owner must ask the campaign owner to re-arm the slice. A pending
slice needs no re-arm; inspect `work show` and settle its missing dependencies.

When equivalent work has already landed outside the graph, the owner can instead
settle a cancelled slice with `merged_ref` and notes naming that outside work.
`replaced_by="<outside work item>"` requires a current captured delivery whose
content is contained at the merged ref under the normal settlement rules. A
replacement that is not contained refuses with `replacement_not_integrated` and
a merge-and-retry remedy. Omit `replaced_by` only for manual work: the durable
record explicitly says "owner attested; no captured delivery". Both paths require
the merged ref to be on the campaign integration branch, unblock the paired
verifier, and never evaluate a cancelled slice's worker. The regular settlement
path for a standalone cancelled execution still requires captured provenance.

### Standalone retry continuity

For an **open, unsettled standalone item**, the latest execution determines the retry:

| Previous outcome | Preserve previous branch and dirty files | New checkout |
|---|---|---|
| Manager `error`, `failed`, or `interrupt` | Yes | Continue from preserved tip |
| Manager `completed`; latest declaration `status=blocked`, empty `commit_sha`, and `completion_arm` and `delivery_source` both `commitless_report` | Yes | Continue from preserved tip |
| Manager-initiated `cancelled` for missing delivery, quota exhaustion or stalled work: terminal reason `output_contract_missing`, `declared_uncommitted`, `provider_quota_exhausted`, or `stalled` | Yes | Continue from preserved tip; these stops do not indicate an owner chose to discard the work |
| Owner-cancelled or unknown cancellation | Yes | Fresh dispatch base; recovery bytes are not carried |
| Ordinary successful `completed` delivery, or settled/rejected execution | No retry snapshot | Fresh dispatch base |

A continued retry checks out the preserved tip even if `base` names another commit,
but retains the **original dispatch base as its review base** so carried commits
and dirty files remain visible in review. Preservation runs before launch under
the worktree-operation guard. It updates the previous branch and
`refs/alfonso/reclaimed/<previous-execution>` to the preserved tip, retaining both
committed ancestry and eligible dirty files for recovery.
Failure while preserving an existing checkout or a blocked commitless attempt
refuses with `retry_preservation_failed`; it does not silently restart from main.
Existing failure/interrupt attempts whose checkout and refs were already lost can
still start fresh with an explicit unavailable-preservation warning.

The run reply names the decision in one line: previous execution, runner state and
latest declared disposition, **continue or fresh**, preserved tip and ref, review
base, and skipped paths. Preservation still in progress returns a queued receipt
instead of claiming that a new execution exists. Preserved work is unreviewed and
must be inspected and reverified by the new worker. Callers cannot ask to discard eligible carried work.

Every retry starts a new model session. Its brief therefore repeats, after the
original brief, what all earlier executions of the item were sent after theirs:
the head's prompts that core accepted (`worker_prompt`, without nudges, refused
texts and texts that never arrived) and the answered questions. They are dated,
in order and at most 16,000 bytes together; older ones are left out first, and the
section says how many. When `retry_refused_provider: true` allows a provider again
that refused the item, the new prompt replaces all of it. The prompts are deleted together with the execution's initial instructions.
(`crates/prefrontal-base/src/task_lifecycle/retry_messages.rs`,
`crates/prefrontal-core-store/src/worker_prompt.rs`)

### Continuing a chosen execution (`continue_from`)

The table above starts fresh after an owner cancellation. When the owner wants
that work back, `continue_from="<bg_ id>"` names the execution to continue:

- On a standalone retry, `run` with the item `id` and `continue_from`. Any
  `prompt` is appended as a retry addendum.
- On a campaign slice re-arm, the owner runs the slice `id`, optionally
  with `prompt` (a retry addendum), `continue_from`, and `model`, `iq` or `eq`
  for the slice's next dispatch. The re-arm records `prompt` and `continue_from`,
  and the slice's next dispatch continues from that execution.

The named execution must belong to the same item, and its saved work must still
exist: its task branch, or the `refs/alfonso/reclaimed/<execution>` ref that
keeps it after its checkout is removed. A continued run checks out that saved tip and
keeps the execution's original review base, so `base` cannot be combined with
`continue_from`. Core checks the name before it records anything, and again when
the queued retry or the slice dispatch launches. If the saved work is gone by
then, the launch refuses with `continue_from_refused`; it never falls back to a
fresh start. A queued retry whose item gained a newer execution while it waited
is refused (`retry_previous_attempt_changed`) instead of launching.

### Subc operations

`dispatch::manifest_operations` composes the work-domain list below, while the manager manifest adds the asynchronous settlement operations and launch-adoption query. (`crates/prefrontal-core-module/src/dispatch.rs`, `crates/prefrontal-core-module/src/main.rs`)

The agent-facing tool supplies the route-bound head's identity before these calls. List, show, alias, and adoption operations retain their project or parent scope checks. (`crates/prefrontal-core-module/src/work_tool_runtime/mod.rs`, `crates/prefrontal-core-module/src/codemode_head_runtime.rs`, `route_as_head`)

| Operation | Kind | Parameters and reply |
|---|---|---|
| `work.create` | Mutate | Decodes `CreateWorkItemInput`, validates an optional parent, and returns the created item. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.get` | Query | Requires `id` and returns the item or `null`. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.list` | Query | Accepts optional `status` and returns matching items. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.children` | Query | Requires `parentID` and returns direct children. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.add_dep` | Mutate | Requires `fromID`, `toID`, and dependency `type`; it refuses self-edges, missing endpoints, and cycles. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.deps` | Query | Requires `toID` and returns incoming dependencies. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.deps_from` | Query | Requires `fromID` and returns outgoing dependencies. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.child_rollup` | Query | Requires `parentID` and returns `total` plus `byStatus`. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.list_ready` | Query | Returns all ready items. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.is_ready` | Query | Requires `id` and returns a boolean. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.claim` | Mutate | Requires `id` and `worker`, accepts `leafClaimer`, and returns either the item or `not_found|not_leaf|conflict`. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.set_status` | Mutate | Requires `id` and a valid status token and returns `{ok:true}`. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.mint_graph` | Mutate | Decodes `MintGraphInput` and returns the minted campaign graph. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.close_epic` | Mutate | Requires `epicID`, accepts string `cancellationWaivers`, and returns `{ok:true}` after store validation. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.cancel_campaign_item` | Mutate | Requires `itemID` and returns canceled IDs or `noop_already_terminal`. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.rearm_slice` | Mutate | Resolves an item or alias, requires `idempotencyKey`, and returns the durable rearm response or a typed rearm refusal. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.stamp_merged` | Mutate | Decodes `StampMergedInput`, stores the first merge stamp, and returns `{ok:true}`. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.claim_dispatch` | Mutate | Decodes `ClaimDispatchInput` and returns the claimed dispatch result. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.dispatch_intent` | Query | Requires `intentID` and returns the dispatch intent or `null`. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.mark_dispatch_launched` | Mutate | Requires `intentID`, marks it launched, and returns `{ok:true}`. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.link_execution` | Mutate | Requires `workItemID` and `backgroundTaskID` and returns `{ok:true}`. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.executions` | Query | Requires `workItemID` and returns linked background task IDs. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.resolve_alias` | Query | Accepts canonical IDs or campaign aliases and returns one resolved item, `not_found`, or `ambiguous_alias` with candidates. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.list_scoped` | Query | Accepts caller scope and `all|campaignID|readyOnly|blocked`; it returns active sections and waiting actions. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.show_composite` | Query | Accepts item or alias plus delivery selectors and returns the composite review projection. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.delivery_snapshot` | Query | Requires work item and generation, returns the frozen snapshot, and refuses with `delivery_snapshot_absent` when missing. (`crates/prefrontal-core-module/src/dispatch.rs`) |
| `work.settle` | Mutate | Accepts ID, quality, refs, policy, optional CAS, and notes; the asynchronous manager returns saga state or typed refusal. (`crates/prefrontal-core-module/src/dispatch.rs`, `crates/prefrontal-core-module/src/manager_runtime.rs`) |
| `work.restamp` | Mutate | Accepts ID, expected old stamp, new ref, integration head, reason, and CAS values; the asynchronous manager returns the correction result. (`crates/prefrontal-core-module/src/dispatch.rs`, `crates/prefrontal-core-module/src/manager_runtime.rs`) |
| `work.rescore` | Mutate | Requires item ID, score (0-100), nonblank notes, caller session, and idempotency key. Only the session that evaluated the original settlement (or the campaign's owning session for a slice) may correct a scored settlement. Updates the single execution evaluation and appends an audit row; `work show` retains the original review notes and displays every correction. (`crates/prefrontal-core-module/src/manager_runtime.rs`, `crates/prefrontal-core-store/migrations/000_baseline.sql`, `work_score_correction`) |
| `manager.adopt_operator_launch` | Query | Uses the transport-stamped parent session plus launch key and returns existing live launch ownership or `{adopted:false}`. (`crates/prefrontal-core-module/src/main.rs`, `crates/prefrontal-core-store/src/manager.rs`) |

- Missing fields, invalid enum tokens, not-found IDs, alias ambiguity, cycles, campaign policy failures, and unsafe settlement refs return typed refusals rather than partial success. (`crates/prefrontal-core-module/src/dispatch.rs`, `crates/prefrontal-core-module/src/manager_runtime.rs`)

### Operator projections

- Default `work.list_scoped` returns active epics, standalone leaves with active executions, and actions waiting on the caller; `all=true` returns items updated in the last 24 hours. (`crates/prefrontal-core-module/src/dispatch.rs`)
- Waiting delivery rows derive `none|merged|unmerged|unknown` from current Git ancestry, include branch, commits ahead, integration ref, and error class, and sort unmerged deliveries before other states. (`crates/prefrontal-base/src/task_lifecycle/work_list.rs`)
- Execution projections merge graph generations with manager task state and expose last activity, last tool call, failure detail, launch time, and Mason productivity facts. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
- `work.show_composite` returns item, dependencies, executions, deliveries, latest valid delivery, settlement, operation, stamps, campaign context, readiness, invalidation, rejection, contamination, state version, and waiting predicate. (`crates/prefrontal-core-module/src/dispatch.rs`)
- `show` is rendered by the module from the composite projection, delivery review, and requested transcript. (`crates/prefrontal-core-module/src/codemode_head_runtime.rs`, `work`; `crates/prefrontal-base/src/render/work_view/mod.rs`)
- A missing execution task row is projected as an explicit invariant violation instead of being omitted. (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)

### Self-diagnosis

- `diagnostics.findings` reports what the module knows is wrong with itself: one finding per check that has rows, with a count, samples and a hint. (`crates/prefrontal-core-module/src/manager_runtime/findings_op.rs`, `diagnostics_findings_op`)
- Its checks for the work graph and its workers are `stuck_effect_intents` (an effect is unsettled past its deadline), `queued_launches` (a launch has waited over ten minutes for a slot), `contract_stalls` (a worker's completion declaration isn't accepted) and `preservation_exhausted` (a finished worktree can't be preserved). (`crates/prefrontal-base/src/diagnostics_findings.rs`, `summary_for`)

### Configuration

- `worktrees.pool.size` sets how many checkouts are prepared in advance; `worktrees.review_grace_hours` and `worktrees.cleanup.inactive_minutes` set how long finished checkouts stay. Every mason gets a worktree. (`crates/prefrontal-ground/src/worktree.rs`, `WorktreesConfig`)
- `PREFRONTAL_REVIEW_PACKAGE_TOKEN_BUDGET` overrides the positive delivery-review token budget. (`crates/prefrontal-ground/src/delivery_review.rs`)
- Cross-reference: [settings reference](../configuration.md#settings).

### Events and wakes

- `work run` passes the brief, routing requirements, and work-item creation input to `manager.launch`; the manager owns execution and terminal parent notification. (`crates/prefrontal-core-module/src/work_tool_runtime/run.rs`)
- `work list` and `work show` are pull projections over graph, manager, Git, and ask state. (`crates/prefrontal-core-module/src/dispatch.rs`)

## State

### Graph and execution tables

- `work_items` stores an item ID, type, title, optional description and acceptance criteria, status, parent, assignment and claim facts, creator, and timestamps. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `work_item_deps` stores typed edges, indexes both directions, and enforces uniqueness of `(from_id,to_id,type)`. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `work_item_executions` associates work items with background tasks, retains every attempt, and permits only one non-superseded ownership link for each background task. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- Campaign rows in `work_items` also hold campaign identity, revision, role, mint hash, merge stamp, selected delivery execution, rearm time, cancellation reason, state version, candidate identity, verifier binding, and provenance. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `work_dispatch_intent` stores campaign launch payload and hash, background task, state, revision, ordinal, failure reason, and supersession time. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `delivery_snapshot` freezes one review input set per `(work_item_id,execution_generation)`, including base and head SHAs, changed paths, gate entries, skips, hydration, fence, acceptance, outline, policy digest, and build time. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `work_settlement_saga` stores one successful durable settlement receipt per operation and idempotency key with refs, phase, outcome, state versions, git receipt, and affected items. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `work_stamp_correction` is an append-only restamp audit, and `work_rearm_saga` stores the exact completed rearm response. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `work_score_correction` retains each correction's old and new score, reason, correcting session, timestamp, and idempotency key. The current score remains in the execution-keyed `manager_task_evaluation`; its original review notes and timestamp are unchanged. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- Launch adoption combines a caller-scoped live key on `manager_task` with the non-superseded owner link in `work_item_executions`. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)

- The authoritative SQLite tables are `work_items`, `work_item_deps`, `work_item_executions`, `work_graph_mint`, `work_dispatch_intent`, `rigor_envelope_charge`, `work_epic_failure`, `work_settlement_saga`, `work_stamp_correction`, `work_score_correction`, `work_rearm_saga`, `work_execution_relaunch`, `work_relaunch_sweep`, `delivery_snapshot`, `manager_pool_repo`, and `worktree_pool`. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- Delivery evidence is persisted in one `delivery_snapshot` row per item generation; gate entries and other structured fields are JSON columns in that row. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `manager_pool_repo` stores per-repository allocation and failure counters, while `worktree_pool` stores path, branch, pool state, fill identity, hydration digest, acquisition intent, verification time, and row version with unique path and repository-branch keys. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- Manager-owned execution state and worktree JSON remain in `manager_task`; work graph rows name manager tasks by background task ID without a database foreign key. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- Read indexes cover item creation, parent, claimed and created scope, dependency directions, execution lookup, campaign readiness, dispatch state, and settlement or rearm history. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `work_items`, `work_item_deps`, `work_item_executions`, `work_dispatch_intent`)

## Lifecycle

### Launch identity and adoption

1. A `run` launch key hashes the `work-run-launch-v3` domain tag and serialized launch identity. Identical head, target, brief, and launch settings produce the same key. (`crates/prefrontal-core-module/src/work_tool_runtime/run.rs`)
2. `run` checks adoption before launch and again after the reply. The manager receives `workItemCreate` for a fresh item rather than a separate tool-side mint before launch. A timeout or host-unavailable reply triggers a receipt read that distinguishes created, not-created, and still-unknown outcomes. (`crates/prefrontal-core-module/src/work_tool_runtime/run.rs`, `run`)
3. Adoption is scoped to the transport-stamped parent session and launch key, and a successful adoption returns the durable owning work item and background task. (`crates/prefrontal-core-module/src/dispatch.rs`)
4. Recording adoption preserves the first non-superseded owner link, and the caller-scoped live launch key prevents a second unfinalized task from claiming the same launch identity. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `work_item_executions`, `manager_task`)

### Settlement saga and lifecycle decisions

1. `work.settle` is handled asynchronously outside the synchronous dispatch arm; the handler returns a typed error or a serialized success object. (`crates/prefrontal-core-module/src/main.rs`)
2. Settlement takes one `workQuality` score in `0..100`, or `unscored=true` with notes and a `merged_ref`; `provenance_merge` additionally requires `supersededBranch`. (`crates/prefrontal-core-module/src/manager_runtime.rs`)
3. The handler resolves the item, selected execution generation, idempotency key, live settlement state, and integration head before building a saga request. A latest execution that delivered remains the delivery, including a normal retry that carries earlier commits forward. Only when the latest execution failed or was cancelled without a delivery does selection look back: a sole earlier execution with a current-run commit delivery becomes the delivery for both show and settle, and show names the empty duplicate as history. In that fallback case, multiple earlier commit-delivering executions require the head to choose one with `work(action="settle", id="bg_...", score=..., merged_ref=...)`; `work(action="show", id="bg_...")` reviews that candidate. Settlement verifies containment of the selected execution's tip and records the score against that execution's model and route, not the duplicate's. Dispatch and manually linked candidates are ordered together by creation time and rowid; superseded dispatch eras and declarations from before a resumed run are not candidates. (`crates/prefrontal-core-store/src/work_graph.rs`, `review_execution_conn`; `crates/prefrontal-base/src/task_lifecycle/service_settlement.rs`, `task_lifecycle_work_settle_op`)
4. The optional caller CAS values are compared with the live generation and settlement row version; absent values are filled from the live row. (`crates/prefrontal-core-module/src/manager_runtime.rs`)
5. `verify_only` proves the resolved merge ref is an ancestor of the integration head and never creates a merge commit; `provenance_merge` runs the guarded external git effect and records its receipt. (`crates/prefrontal-core-store/src/work_graph.rs`)
6. The durable saga row is written only when the store has committed the settlement. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `work_settlement_saga`)
7. The store transaction finalizes the linked manager task, records its evaluation, settles the dispatch intent, stamps candidate and verifier fields, marks the selected execution and item done, and writes the saved response. (`crates/prefrontal-core-store/src/work_graph.rs`)
8. Settlement then attempts immediate reclaim of the clean merged worktree. (`crates/prefrontal-core-module/src/manager_runtime.rs`)
9. `reject` is a scored negative evaluation for a bad initial delivery, while `discard` is quality-neutral removal of an unwanted finished delivery. (`crates/prefrontal-core-module/src/work_tool_runtime/review.rs`, `reject`, `discard`)
10. The tool's `cancel` stops active workers and cascades campaign dependencies; module-level epic closure remains a separate internal operation. (`crates/prefrontal-core-module/src/work_tool_runtime/control.rs`, `cancel`)

Accepting a captured delivery also copies its frozen ignored files from `.cortexkit/internal-docs/` and `.cortexkit/scripts/` into the primary checkout before cleanup. This applies to every accepting Git policy, including partial and unintegrated acceptance, and to an accepted outside-graph replacement delivery. Reject and discard copy nothing. The entire batch is checked before copying: unsafe paths refuse settlement by name, and identical existing files are left alone. An existing file in the primary checkout is replaced only when its bytes still match the copy the worker received at launch, meaning the worker edited a document it was given and nobody changed it since. Otherwise the delivered file is written beside it under a suffixed name, so a document edited in the primary checkout is never overwritten. A failed settlement rolls back files created by that attempt. Copies use no-follow directory-relative opens and exclusive creation; only regular files are carried. Scripts retain their owner's executable bit with owner-only permissions, never setuid or setgid. Files over 1 MiB, or beyond the shared 8 MiB per-delivery cap, aren't frozen at delivery. Settle carries them from the live worktree instead, up to 256 MiB per file, and lists anything larger as not carried. (`crates/prefrontal-ground/src/internal_docs.rs`, `PreparedDocs`; `crates/prefrontal-base/src/task_lifecycle/service.rs`, `prepare_accepted_delivery_internal_docs`)

### Stamp, restamp, rearm, and supersession

1. `work.stamp_merged` accepts a verify leaf without an execution, stores the first verified ref, marks the item done, and returns `{ok:true}`. (`crates/prefrontal-core-module/src/dispatch.rs`)
2. `work.restamp` checks the expected old stamp, verifies the replacement against the integration head, records an audit event, and invalidates affected downstream readiness. Downstream means the transitive `blocks` dependents reached from a corrected slice, or reached from the slice named by a corrected verifier's `validates` edge. (`crates/prefrontal-core-module/src/main.rs`, `crates/prefrontal-core-module/src/manager_runtime.rs`)
3. Rearm resolves a campaign slice, requires a strike-cancelled state and an eligible campaign, supersedes failed dispatch attempts, clears the epic failure latch when applicable, and returns the next ordinal. (`crates/prefrontal-core-module/src/dispatch.rs`)
4. A launch can record a prior-to-relaunched execution edge; settlement follows that chain and marks prior executions `superseded_by_relaunch` in the same transaction. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `work_execution_relaunch`, `crates/prefrontal-core-store/src/work_graph.rs`)

### Worktrees, hydration, and reclaim

1. `worktrees.pool.size` checkouts are kept ready. With 0, none is prepared and ready ones are removed. (`crates/prefrontal-ground/src/worktree.rs`; `crates/prefrontal-base/src/worktree_runtime/runtime.rs`)
2. A task worktree record stores path, branch, base SHA, repository root, hydration results, pending-create state, and project hints; branch names are derived under `alfonso/task/<task>-<slug>`. (`crates/prefrontal-ground/src/worktree.rs`)
3. Pool slots use `reserved|filling|ready|acquiring|consumed|stale|tearing_down|quarantined|quarantined_pending_guard`, with a row version for compare-and-set transitions. (`crates/prefrontal-core/src/manager/store.rs`)
4. Materialization creates a detached worktree at the verified base, moves it to the reserved branch, installs tracked `.gitignore` policy, and records a marker before publication as ready. (`crates/prefrontal-ground/src/worktree.rs`)
5. Adoption is a single store transaction that moves a matching ready slot through acquisition to consumed task ownership, and stale materializations lose to row-version guards. (`crates/prefrontal-core-store/src/manager.rs`)
6. Hydration rejects a dirty parent repository, verifies the requested base, creates or adopts the task branch, installs `.cortexkit` ignore policy, writes the marker, and checks the resulting branch. (`crates/prefrontal-ground/src/worktree.rs`)
7. Prompt files are copied into `.cortexkit/prefrontal/prompts` inside the worktree, and the rewritten path must remain under the worktree root. (`crates/prefrontal-ground/src/worktree.rs`)
8. Ordinary reclaim classifies tracked and untracked dirt; a dirty tree can be preserved by a WIP commit, and branch reachability is checked before removal. (`crates/prefrontal-ground/src/worktree.rs`)
9. The settled fast path reclaims only a clean worktree whose recorded head is integrated into the resolved merged ref, while a dirty or unmerged checkout remains for ordinary reclaim. (`crates/prefrontal-ground/src/worktree.rs`)
10. Reclaim acquires a teardown marker, rechecks bridge liveness and destructive preconditions, removes the worktree, deletes only an integrated branch, and writes a sibling `.reclaimed` marker. (`crates/prefrontal-ground/src/worktree.rs`)
11. The sibling marker contains `reclaimedAtMs`, branch, and repository root so processes holding the deleted directory can observe durable reclamation. (`crates/prefrontal-ground/src/worktree.rs`)
12. The janitor preserves a dirty or unmerged worktree, retries transient failures with backoff, records permanent failures, and marks a successful reclaim on the task row. (`crates/prefrontal-base/src/worktree_runtime/runtime.rs`)

### Delivery records and review package

1. A completed Mason declaration is parsed from the last `<alfonso_background_result>` block, and its `verified`, `changed_files`, `mutation_evidence`, and `least_confident` data feed the delivery snapshot. (`crates/prefrontal-base/src/delivery_snapshot.rs`)
2. Snapshot construction resolves and verifies the task branch head, computes Git changes rather than trusting `changed_files`, serializes gate output as bytes, and stores immutable review fields plus a policy digest. (`crates/prefrontal-base/src/delivery_snapshot.rs`, `crates/prefrontal-core-store/migrations/000_baseline.sql`, `delivery_snapshot`)
3. Snapshot insertion is idempotent when all immutable fields match and refuses a second write that differs. (`crates/prefrontal-core-store/src/delivery_snapshot.rs`)
4. Review rendering uses live worktree Git objects or the retained repository branch. An ancestral recorded dispatch base takes precedence over the merge base with the checked-out integration branch, excluding inherited dispatch history. A rebased delivery whose recorded base is no longer an ancestor uses the integration merge base; the header names the base and reason. When the candidate is already integrated and the recorded base is unusable, review uses the candidate's first parent and labels the fallback. Explicit ranges retain their requested endpoints and are labeled in the header. `delivery="files"` always lists inventory and per-file stats only, including with range and path selections; `delivery="full"` renders a budgeted review package. (`crates/prefrontal-ground/src/delivery_review.rs`, `git_review_for_range`, `delivery_review_base`)
5. Tier 1 is verification code, Tier 2 is trust-boundary paths such as migrations, wire, schema, permissions, auth, and config, and Tier 3 is remaining changed logic. (`crates/prefrontal-ground/src/delivery_review.rs`)
6. Tier 1 and Tier 2 render fully; Tier 3 renders fully under budget and only its first hunk per file over budget. (`crates/prefrontal-ground/src/delivery_review.rs`)
7. The default budget is 30,000 estimated tokens and can be overridden by `PREFRONTAL_REVIEW_PACKAGE_TOKEN_BUDGET`; a delivery that names a parity check, or one above 150,000 estimated tokens that describes a relocation, is shown with its recorded parity evidence and its test changes instead of the whole diff. (`crates/prefrontal-ground/src/delivery_review.rs`)
8. Worker claims are explicitly labeled unverified, and mutation evidence is checked for the named failing test, collateral failures, staged mutation evidence, restoration evidence, vacuous test filters, and piped exit-code claims. (`crates/prefrontal-ground/src/delivery_review.rs`)
9. Ignored files in `.cortexkit/internal-docs/` and `.cortexkit/scripts/` are frozen alongside the Git delivery and listed under `INTERNAL DOCS` in `work show`; full review can render the captured content. Other new or changed ignored files under `.cortexkit/` are frozen as a path-and-size inventory, not as carried content, and shown under `IGNORED FILES NOT CARRIED (will be deleted with the worktree)`. Unchanged files core hydrated into the worktree are excluded using the recorded copy provenance. These inventories do not reread the worker checkout after delivery and can be narrowed with the review's file selection. (`crates/prefrontal-base/src/delivery_snapshot.rs`, `build_delivery_snapshot`; `crates/prefrontal-ground/src/delivery_review.rs`, `append_internal_docs`)

## Invariants

- Every non-superseded execution has at most one owning work item, and every unfinalized launch identity has at most one manager task within a parent session. The ownership index and `same_operator_launch_key_adopts_live_task_and_keeps_exactly_one_manager_row` pin these separate fences. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `work_item_executions`, `manager_task`, `crates/prefrontal-core-store/tests/it/manager_store.rs`, named test)
- A claim applies only to a ready, open leaf and changes it to `in_progress`; an epic cannot be leaf-claimed. (`crates/prefrontal-core-store/src/work_graph.rs`)
- A settlement request is replay-safe by operation ID and idempotency key, and the same key with changed request bytes conflicts. Test: `settlement_retry_returns_saved_phase_and_restamp_audits_the_cas`. (`crates/prefrontal-core-store/src/work_graph/tests.rs`)
- `verify_only` cannot merge; `provenance_merge` is the only policy allowed to create the external ancestry receipt. (`crates/prefrontal-core-store/src/work_graph.rs`)
- Immediate settled reclaim never removes dirty or unintegrated work. Test: `janitor_autocommit_on_top_of_merged_work_is_integrated`. (`crates/prefrontal-ground/src/worktree/tests.rs`)
- Review tiers are derived from paths and Rust `cfg(test)` regions, not from worker prose. Test: `path_glob_table_pins_review_tiers_and_test_labels_cannot_demote_assertions` and `rust_cfg_test_hunks_split_from_sibling_logic_hunks`. (`crates/prefrontal-ground/src/delivery_review/tests.rs`)
- A mutation-evidence claim is not trusted merely because output is red; the package names missing application proof, missing restore proof, a different failed test, collateral failures, or an empty filter. Test: `mutation_claims_and_evidence_verdicts_are_pinned`. (`crates/prefrontal-ground/src/delivery_review/tests.rs`)

### Test pins

- `work_is_served_in_full` compares the runner-head schema to core's contract and validates representative actions. (`crates/prefrontal-base/src/runner_head_tools_tests.rs`)
- `a_runner_heads_work_runs_in_core` checks tool-side mint/launch wiring and brief retention plus discard after a refused launch. (`crates/prefrontal-core-module/src/runner_head_tool_runtime_tests.rs`)
- `continue_from_retry_forwards_raw_value_and_changes_only_launch_identity` checks forwarding and launch-key separation for a chosen prior execution. (`crates/prefrontal-core-module/src/work_tool_runtime/run_tests.rs`)
- `core_head_tool_errors_match_provider_contract` checks typed tool errors, including missing work arguments and unknown targets. (`crates/prefrontal-core-module/src/runner_head_tool_runtime_tests.rs`)
- `work_show_omits_unreported_mutation_evidence`, `unsettled_work_show_keeps_full_evidence_without_delivery_selection`, and `rejected_and_discarded_work_show_summarizes_terminal_evidence` pin evidence presentation. (`crates/prefrontal-base/src/render/work_view/mod.rs`, named tests)
- `unmerged_deliveries_sort_before_errors_and_merged_rows` checks Git ancestry and priority over graph-only status. (`crates/prefrontal-base/src/task_lifecycle/work_list.rs`)
- `janitor_autocommit_on_top_of_merged_work_is_integrated` checks WIP preservation and branch integration before reclaim. (`crates/prefrontal-ground/src/worktree/tests.rs`)
- `reclaimed_marker_path_is_a_sibling_outside_the_git_tree` checks durable marker placement. (`crates/prefrontal-ground/src/worktree/tests.rs`)

## Failure modes and recovery

- Store conflicts, missing items, ambiguous aliases, invalid generations, and unsafe git states stop the requested mutation and preserve durable state for retry. (`crates/prefrontal-core-module/src/dispatch.rs`, `crates/prefrontal-core-store/src/work_graph.rs`)
- A repeated settlement reads and returns the stored response when the operation ID or idempotency key matches the same request. (`crates/prefrontal-core-store/src/work_graph.rs`)
- Worktree janitor retries transient bridge, dirty-state, and Git failures with bounded backoff while permanent failures remain recorded for health inspection. (`crates/prefrontal-base/src/worktree_runtime/runtime.rs`)
- Worktree recovery reconciles stored pool rows with disk and Git before filling capacity, and a failure to remove an orphan does not permit the same slot to be published ready. (`crates/prefrontal-base/src/worktree_runtime/runtime.rs`)
- A reclaimed worktree can still be reviewed from its retained branch; if both live worktree and branch are unavailable, the review package degrades to a clearly labeled claims-only fallback. (`crates/prefrontal-ground/src/delivery_review.rs`)

### Out of scope

- Athena owns consult internals and the spec pipeline; this document covers only the graph and execution projections consumed by `work`. (`crates/prefrontal-core-module/src/work_tool_runtime/review.rs`, `start_spec`)
- Sidekick research handles are recognized separately from graph targets and are specified in [sidekick.md](sidekick.md). (`crates/prefrontal-core-module/src/work_tool_runtime/mod.rs`)
- Provider session liveness, completion candidacy, and task state transitions are specified in [worker-lifecycle.md](worker-lifecycle.md). (`crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
