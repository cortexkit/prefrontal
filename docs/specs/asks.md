# Asks

Status: shipped. (`crates/prefrontal-core/src/ask/types.rs`)

## Purpose
Asks give workers a blocking path to a parent and give heads a durable, nonblocking decision record for the user. Both tools are served by core. (`crates/prefrontal-core-module/src/main.rs`, `handle_ask_tool_call_with_fallback_id`; `crates/prefrontal-core-module/src/runner_head_tool_runtime.rs`)

## Vocabulary
Parent ask: a `parent_session` record with task and parent session identifiers; it blocks the asking worker. (`crates/prefrontal-core/src/ask/types.rs`)
User ask: a `user` record that parks without holding the head's call open; its silence policy is computed by the module. (`crates/prefrontal-core-module/src/runner_head_tool_runtime.rs`, `crates/prefrontal-core-module/src/dispatch.rs`)
Clarification: a `user` thread entry that adds context while the ask remains pending and answerable. (`crates/prefrontal-core-store/src/ask.rs`)
Campaign approval: an ask whose purpose is `campaign_approval`; accepted answers are `approve`, `reject`, or structured `amend` with feedback. (`crates/prefrontal-core/src/ask/types.rs`, `crates/prefrontal-core-store/src/ask.rs`)
Campaign release: the campaign approval transaction is the only consumer of a campaign approval ask. (`crates/prefrontal-core-store/src/ask.rs`)
Owner instance: the optional durable `ownerInstanceID` on the ask, used by owner leases and claim refresh. (`crates/prefrontal-core/src/ask/types.rs`, `crates/prefrontal-base/src/task_lifecycle/runtime.rs`)
Owner lease: a durable 60-second heartbeat row keyed by owner instance with expiry and update timestamps. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `ask_owner_lease`, `crates/prefrontal-core-store/src/ask.rs`)
Claimant: the delivery consumer recorded in `consumed_by`, which is coupled to the `consumed_at` fence. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `ask_requests`)

## Surfaces
- For a new decision, use the Fonso's `autonomyLevel` override if present. Otherwise use `autonomy.level` from the applied settings, in order of precedence: project, workspace, user, default (0). If the daemon rejects the project's settings before it has accepted any version, do not substitute the user's general setting.
- The level and the reversibility of the decision determine the waiting period. `material_damage: true` always requires an explicit answer. Changing the setting does not change the saved policy of an open question.

### Agent-facing tools
- A head's `ask` supports `create`, `list`, `read`, `update`, `dismiss`, `append`, `park`, `unpark`, and `reopen`; create defaults when `action` is absent. Creation parks a user ask and returns its id. The answer arrives later through the inbox. `list` also shows the open questions of the Fonsos that report to this head and that wait for its answer. (`crates/prefrontal-core-module/src/runner_head_tool_runtime.rs`)
- When Entorhinal moves Fonsos from an ended supervisor to a new head, new questions follow the new reporting line; questions already redirected to the person stay there.
- When the person keeps an open user question for later or changes its note, the asking Fonso gets one inbox notice that passes do-not-disturb (waking it when the note is present, otherwise riding along; a newer note replaces a waiting one and answering, closing, or taking the question up again drops a waiting one), while `ask` list and read show the kept mark and note and `create` names up to three of its questions already kept. (`crates/prefrontal-core-store/src/ask/keep_for_later.rs`, `crates/prefrontal-ground/src/render/ask/mod.rs`, `crates/prefrontal-core-module/src/runner_head_tool_runtime.rs`)
- A worker's `ask` records a parent ask and requests a parent wake. Core holds the bounded tool call while waiting; durable ask state outlives that call. (`crates/prefrontal-core-module/src/main.rs`, `handle_ask_tool_call_with_fallback_id`; `crates/prefrontal-base/src/broca_ask.rs`, `TOOL_WAIT_LIMIT`)
- A worker's question passes the Fonso's own do-not-disturb. If the person sets do-not-disturb, it holds a question from earlier work until the hold ends; a newly filed question from work begun during the hold can pass. Time under the hold does not count toward the parent's answer deadline or reminder intervals. (`crates/prefrontal-core-store/src/inbox/item.rs`, `crates/prefrontal-core-store/src/inbox/adopt_b.rs`)
- Head actions identify existing asks with `id`, for example `ask(action="dismiss", id="ask_...")`. Create, append, and update materialize attachments into artifact ids before the ask write. Omitted update attachments keep the stored set; a supplied list replaces it. (`crates/prefrontal-core-module/src/runner_head_tool_runtime.rs`)
- `reopen` opens a question again that its asker dismissed; an answered one, or one that the person dismissed, stays closed for the asker. The person gets no alert, and silence never settles it. `dismiss` from the tool refuses a question that the person parked (`ask_kept_by_user`). `list` also takes `state: "dismissed"`, `to` (`user` or `me`) and `query` (every word must stand in the question or the form title). Closed questions routed to a supervising head aren't in its list. (`crates/prefrontal-core-store/src/ask/open_again.rs`, `crates/prefrontal-core-store/src/ask/list.rs`)

### Wire operations
- The [ask operation table](../../crates/prefrontal-core-module/src/operations/ask.rs) lists the supported queries and mutations. Use `ask.get` to read a question and `ask.attachment_content` for an attachment.
- The manifest takes them from that table and exposes them on the module-managed management surface. (`crates/prefrontal-core-module/src/operations.rs`)
- APNs observes ask transitions; delivery, retraction, no-route wait, thread update, and resolved outcomes are stored separately. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `ask_push_delivery`)

A person can reopen an eligible closed user ask or keep it for later in one step, using the revision they saw. The ask keeps its ID, advances its revision, and shows its previous outcome until it closes again. A reopened form starts a fresh, unanswered round. Reopening disables automatic settlement and does not alert the person; the asker gets a notice. An asker can park its own open asks or asks it dismissed, and can bring back only the asks it parked.

## State
- `ask_requests` stores audience, owner, decision framing, silence policy, answer, cancellation, consumption, auto-proceed, and renudge fields; one active parent ask is allowed per task. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `attachments_json`, `thread_json`, and `resolution` preserve compatibility attachment bytes, clarification exchanges, and delivery resolution. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `ask_requests`)
- `ask_artifact` associates requests with artifact ids in stable ordinal order and forbids duplicate associations; legacy inline attachments share a 262,144-byte total budget. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `crates/prefrontal-core-module/src/dispatch.rs`)
- `ask_push_delivery` audits each device submission outcome without treating APNs acceptance as user delivery. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)

## Lifecycle
1. Head creation explicitly records a user ask. Parent-ask admission requires the asker's task or consult lineage and the recorded parent. The module forces parent asks to block and user asks to park, regardless of caller-supplied blocking flags. (`crates/prefrontal-core-module/src/runner_head_tool_runtime.rs`, `crates/prefrontal-core-module/src/dispatch.rs`)
2. User silence policy computes effective autonomy from autonomy and reversibility, then applies hard guarantees and the material-damage clamp before selecting `fyi`, `block`, or `veto_window`. (`crates/prefrontal-core/src/ask/silence_policy.rs`)
3. The worker tool derives a stable ask request id from the worker call identity, records the ask, and requests a parent wake. (`crates/prefrontal-core-module/src/main.rs`, `handle_ask_tool_call_with_fallback_id`)
4. `mark_consumed_by` uses a compare-and-set predicate so the same claimant may retry but another claimant cannot consume an already claimed answer. (`crates/prefrontal-core-store/src/ask.rs`)
5. A dead owner leaves its answer durable; revival candidates are blocking parent asks with an answer and no consumption or cancellation. (`crates/prefrontal-core-store/src/ask.rs`)
6. Provider recovery gives retained owners two heartbeat intervals after module restart, and ask takeover waits an additional grace window beyond lease expiry. (`crates/prefrontal-core-module/src/manager_runtime.rs`)
7. Reclaimable user asks can be reassigned when their owner differs from the current instance and they remain neither consumed nor auto-proceeded. (`crates/prefrontal-core-store/src/ask.rs`)
8. Push creation sends a visible delivery only for user asks above low urgency or asks marked blocking; append sends a thread update under the same urgency gate. (`crates/prefrontal-ground/src/push_sender.rs`)
9. Answer, dismissal, cancellation, or auto-proceed retracts an accepted visible banner and emits a silent resolved event. (`crates/prefrontal-ground/src/push_sender.rs`)
10. An authenticated operator device may answer any user ask across projects, while agent primaries remain project-scoped. (`crates/prefrontal-core-store/src/ask.rs`)

Ask lists, watch rows, and `ask.get` show summaries of up to ten reviews filed with the ask or opened on any version of its attachments, plus the time the asker last revised the attachments. On an open user ask, Fonso review replies, note state changes, review rounds, and attachment edits are grouped into a notice 20 seconds after the last change or two minutes after the first, whichever comes first. The pending burst survives a restart but ends when the ask closes or moves with its Fonso, and is not restored from backup. The notice carries its sequence and presence destination; phone delivery uses the ask's `thread_update`. Low non-blocking asks do not announce these updates, and attachment-only news is quiet in the first ten minutes until the person has written on the ask or its reviews. Replies on closed or unlinked reviews still use the separate review alert.

## Invariants
- `a_runner_heads_ask_parks_for_the_user_and_returns_at_once` pins the head tool's nonblocking behavior; `record_reply_carries_module_owned_block_or_park_mode` pins module-owned audience policy. (`crates/prefrontal-core-module/src/runner_head_tool_runtime_tests.rs`, `crates/prefrontal-core-module/src/dispatch/ask/tests.rs`)
- Audience authority is pinned by `persist_answer_enforces_audience_and_keeps_authorized_replays_idempotent`. (`crates/prefrontal-core-module/src/dispatch/ask/tests.rs`)
- Push urgency is pinned by `urgency_gate_low_or_non_user_ask_sends_nothing`, including its eligible normal/high and blocking-low cases. (`crates/prefrontal-ground/src/push_sender_tests.rs`)
- Retraction and silent resolution are pinned by `all_terminal_transitions_retract_and_resolve_only_visible_banners`. (`crates/prefrontal-ground/src/push_sender_tests.rs`)
- Without a test: dead-owner revival selects answered, unconsumed, uncanceled blocking parent asks. (`crates/prefrontal-core-store/src/ask.rs`)

## Failure modes and recovery
- Missing caller identity returns `IdentityMissing`, while a present but unauthorized identity returns `Denied` with the required authority. (`crates/prefrontal-core-store/src/ask.rs`)
- No device, no route, environment mismatch, and credential failure are durable push outcomes rather than successful delivery. (`crates/prefrontal-ground/src/push_sender.rs`)
- Campaign approval answers cannot be cleared or consumed through ordinary ask operations. (`crates/prefrontal-core-store/src/ask.rs`)

## Purposes
- An ask has one purpose: `general`, `campaign_approval`, `provider_consent`, `tool_permission` or `hire_decision`. Approving a campaign ask arms its immutable plan; there is no separate release ask. (`crates/prefrontal-core/src/ask/types.rs`, `crates/prefrontal-core-store/src/ask.rs`)
