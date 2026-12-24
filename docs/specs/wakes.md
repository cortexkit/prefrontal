# Wakes

Status: shipped. (`crates/prefrontal-ground/src/schedule_driver.rs`)

## Purpose
The wake plane turns flow digests, schedules, room posts, and room lifecycle transitions into recoverable prompts for registered agents. It resolves policy immediately before delivery, composes one bounded system reminder, and claims durable fires with the effect intent in one transaction. (`crates/prefrontal-core-module/src/manager_runtime.rs`, `crates/prefrontal-base/src/flow_sinks.rs`, `crates/prefrontal-core-store/src/wake_delivery.rs`)

## Vocabulary
Wake sources are `schedule`, `external_event`, `flow`, `peer_message`, and internal `room_post`. Older fire records can still carry `condition` or `idleness`: they stay readable in `wake.fires_list`, but Prefrontal creates no wakes of either kind. Prefrontal does not poll GitHub for `external_event` wakes. (`crates/prefrontal-core-store/src/wake_policy.rs`, `crates/prefrontal-base/src/wake_ops.rs`)

Policy scope: `global`, `workspace`, `project`, or `agent`; the resolution chain is ordered agent, project, workspace, global. (`crates/prefrontal-core-store/src/wake_policy.rs`, `crates/prefrontal-base/src/wake_ops.rs`)

Urgency action: `wake` opens a delivery window, `piggyback` rides another wake, and `silent` remains durable without opening delivery. (`crates/prefrontal-core-store/src/wake_policy.rs`, `crates/prefrontal-ground/src/wake_external_events/commands.rs`)

Schedule kind: `cron`, `interval`, or `instant`; payload kind is `wake_prompt` or `mint_work`. (`crates/prefrontal-core-store/src/wake_policy.rs`)

Fire: one durable source input identified by `wf_` id and the unique tuple `(agent_id, source_kind, input_key)`. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `wake_fire`)

Edition: a schedule fire for one due instant and content hash; a changed undelivered edition supersedes the old row rather than deleting it. (`crates/prefrontal-ground/src/schedule_driver.rs`, `crates/prefrontal-core-store/src/wake_delivery.rs`)

Delivery plan: the selected fires, digest, deterministic effect id, and SHA-256 payload hash. (`crates/prefrontal-ground/src/wake_external_events/commands.rs`)

Wake plan: a closed authoring object containing intent prose, policy, an optional schedule, and an explanation. Its kinds are `schedule` and `existing_watch`; condition sources, scripts, registrations, and schedule condition references are not accepted. (`crates/prefrontal-core/src/wake_plan.rs`)

## Surfaces
- Tools (agent-facing): sidekick does not author or commit wakes; its sessions have no wake tools. Existing wake records and schedules are unchanged. (`crates/prefrontal-base/src/sidekick/lanes/`)
- Internal authoring operation: `wake.author` is a Query advertised by the manager and returns an authored plan without committing it. (`crates/prefrontal-core-module/src/main.rs`, `crates/prefrontal-core-module/src/manager_runtime.rs`)
- Operations: `wake.policy_set`, `wake.policy_delete`, `wake.schedule_set`, `wake.schedule_delete`, `wake.fire_ack`, and `wake.create` are Mutate; `wake.policy_list`, `wake.effective`, `wake.schedule_list`, and `wake.fires_list` are Query. (`crates/prefrontal-base/src/wake_ops.rs`)
- Dispatch: all ten operations remove transport-stamped caller identity before closed request decoding and route through one match. Unknown operations refuse `unknown_method`. (`crates/prefrontal-base/src/wake_ops.rs`)
- Authority: a primary session may write every scope; a live agent may write only its own `agent` scope; unauthenticated writers are refused `unauthorized`. Reads have no scope-write gate. (`crates/prefrontal-base/src/wake_ops.rs`)
- `wake.policy_set`: accepts scope, source, optional action, minimum interval, coalesce, debounce, quiet window, and `break_through`; it returns `{policy}`. (`crates/prefrontal-base/src/wake_ops.rs`)
- `wake.effective`: accepts `agent_id`, `source_kind`, and optional `source_key`; it returns the scope chain and every field as `{value, winning_scope, resolution}`. (`crates/prefrontal-base/src/wake_ops.rs`)
- `wake.schedule_set`: accepts scope, `when_kind`, expression, payload, and authoring flags. A `condition_ref` is refused; agents are limited to non-cron one-shots without self-granted `mint_work_allowed`. (`crates/prefrontal-base/src/wake_ops.rs`)
- `wake.fires_list` accepts camel-case `agentId` and optional `sinceMs`; `wake.fire_ack` accepts `fireId` and reports first or repeated acknowledgement. (`crates/prefrontal-base/src/wake_ops.rs`)
- `wake.create`: accepts `{plan}` and commits policy plus an optional schedule in one transaction. An existing-watch plan only upserts its policy. (`crates/prefrontal-base/src/wake_ops.rs`)
- Main dispatch stamps caller identity, invokes `wake_ops::dispatch`, and rearms policy or schedule recovery after successful mutations. (`crates/prefrontal-core-module/src/main.rs`)
- Flow digests: an authorized flow sink commits a `flow` wake fire with its receipt; the ordinary delivery pass applies policy and dispatches it. (`crates/prefrontal-base/src/flow_sinks.rs`)
- Status line: each project shows `WK R<n>`, the number of worker deliveries that have waited two hours or more for their owner's review. (`crates/prefrontal-core-module/src/manager_runtime.rs`, `crates/prefrontal-ground/src/wake_external_events/state.rs`)
- Events emitted: admitted wakes become durable `prompt_session` effect intents over `pi_plugin` or `live_server`. (`crates/prefrontal-core-store/src/wake_delivery.rs`)
- Lifecycle wakes: room `starting`, `adjourn`, and `cancelled` events dispatch pre-recorded per-member `room:` effect intents and do not use a distinct `lifecycle` wake source. (`crates/prefrontal-core-module/src/manager_runtime.rs`, `crates/prefrontal-core-store/tests/it/rooms_store.rs`)

## State
- `wake_policy` stores the unique scope/source row, nullable inheritable delivery fields, quiet window with named zone, author, and timestamps; `idx_wake_policy_source` supports source resolution. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `wake_schedule` stores timer grammar, optional `condition_ref`, payload, creator, one-shot flag, in-flight slot, next fire, last fire, and timestamps; indexes cover scope and next fire. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `wake_policy` rows also carry the `debounce_ms` and `debounce_cap_ms` fields. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `wake_fire` stores the two content channels `user_prose` and canonical `machine_value_json`, action, due/created/delivered/acked times, effect id, and payload hash. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `wake_fire` marks a replaced schedule edition with `superseded_at` and records the latest skip in `last_delivery_skip_reason` and `last_delivery_skip_at`. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `wake_pending_plan` stores a `wp_` authored plan for 24 hours and later records its committed policy and schedule ids as an idempotency receipt. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- In-memory recovery state keeps the durable schedule deadline, per-agent delivery replan notifications, and the shared status-line holder. (`crates/prefrontal-ground/src/wake_external_events/state.rs`)

## Lifecycle
1. GitHub events reach an agent through a flow, not through Prefrontal. Flow digests use the shared wake-fire delivery path. (`crates/prefrontal-base/src/flow_sinks.rs`)
2. The schedule pass arms fresh rows and atomically mints at most one currently due occurrence. Cron and interval downtime catch-up emits one fire and rearms from the current time. (`crates/prefrontal-ground/src/schedule_driver.rs`)
3. Room posts create durable recipient obligations. A direct mention can wake its recipient, and a request for the stage can wake the meeting chair. Quiet hours defer eligible room notices until delivery is permitted. (`crates/prefrontal-ground/src/wake_external_events/room_posts.rs`)
4. The delivery pass lists agents with due fires, rejects sleeping or unroutable residences, and resolves every source policy again. (`crates/prefrontal-ground/src/wake_external_events/runtime.rs`, `crates/prefrontal-ground/src/wake_external_events/commands.rs`)
5. Flow digests are durable `flow` fires; normal wake policy controls whether they wake, ride another delivery, or remain silent. (`crates/prefrontal-base/src/flow_sinks.rs`)
6. Quiet time, snooze, and a recent source delivery degrade `wake` to `piggyback` unless `break_through` bypasses quiet and snooze. A `silent` policy remains silent. (`crates/prefrontal-ground/src/wake_external_events/commands.rs`)
7. The oldest due `wake` opens the coalesce window; once the window closes, every due wake and rider joins one digest. (`crates/prefrontal-ground/src/wake_external_events/commands.rs`)
8. The composer emits one `<system-reminder>` with source sections and a piggyback backlog. Untrusted text is sanitized before interpolation. (`crates/prefrontal-ground/src/wake_external_events/commands.rs`)
9. The digest hash becomes `payload_hash`; sorted fire ids plus agent and payload hashes form the deterministic effect id. The claim stamps every fire delivered and acknowledged and inserts the effect intent atomically. (`crates/prefrontal-ground/src/wake_external_events/commands.rs`, `crates/prefrontal-core-store/src/wake_delivery.rs`)
10. On daemon restart, durable schedules, fires, and effects are replayed by recovery. On host or worker death, an unclaimed fire remains pending and a claimed prompt remains in the effect ledger for reconciliation. (`crates/prefrontal-ground/src/wake_external_events/recovery.rs`, `crates/prefrontal-core-store/src/wake_delivery.rs`)

## Invariants
- Policy resolves independently per field from agent to project to workspace to global, with a keyed row before the source default at each rung. Tests: `ladder_narrow_null_field_inherits_broader_value_per_field`, `ladder_narrow_non_null_field_wins_over_broader_per_field`, and `ladder_source_key_row_overrides_source_kind_default_at_same_scope`. (`crates/prefrontal-core-store/src/wake_policy.rs`)
- Quiet windows carry a valid IANA zone. Tests: `policy_set_rejects_quiet_window_without_zone_on_the_wire`, `policy_set_rejects_a_zone_unknown_to_this_build_and_names_it`, and `iana_quiet_window_flips_between_zone_east_and_west_at_same_instant`. (`crates/prefrontal-base/src/wake_ops.rs`, `crates/prefrontal-ground/src/wake_external_events/commands.rs`)
- Schedule catch-up fires once, and changed content files a new edition. Tests: `single_catch_up_guard_mutation_proof_fires_once_and_rearms_from_now`, `changed_schedule_content_files_a_new_edition_without_touching_the_legacy_fire`, and `delivered_schedule_edition_is_never_superseded_retroactively`. (`crates/prefrontal-ground/src/schedule_driver.rs`)
- Flow data remains inside the bounded reminder renderer. Tests: `flow_digest_quotes_untrusted_fields_on_wake_and_rider_paths` and `machine_value_never_reaches_system_reminder_outside_a_value_interpolation_site`. (`crates/prefrontal-ground/src/wake_external_events/commands.rs`)
- A delivery claim has one winner and cannot return to pending. (`crates/prefrontal-core-store/src/wake_delivery.rs`)
- Room folds do not show a post twice after replay. (`crates/prefrontal-ground/src/wake_external_events/room_posts.rs`)

## Failure modes and recovery
- Invalid schedule grammar and missing delivery targets remain stored, increment `invalid` or `unroutable`, and are retried on a later pass after correction. (`crates/prefrontal-ground/src/schedule_driver.rs`)
- The wake-delivery path records the latest refusal on each still-pending fire. Exact skip spellings are `agent-sleep`, `residence-missing`, `residence-harness-unsupported`, `residence-address-invalid`, `residence-session-missing`, `policy-silent`, `policy-snooze`, `policy-quiet`, `policy-cooldown`, `policy-piggyback`, `not-due`, `coalesce-window`, `directory-miss`, `no-provider`, `status-active`, `status-terminal`, `session-missing`, `status-probe-error`, `planning-error`, `episode-superseded`, `claim-refused-stale-episode`, `board-nudge-stale`, `claim-refused`, and `dispatch-failed`. `status-probe-error` means only that the host could not answer the session status probe; a digest refused by the delivery claim or one that could not be handed to the host after an idle probe records `claim-refused-stale-episode`, `claim-refused` or `dispatch-failed` instead, and the cause is logged. (`crates/prefrontal-ground/src/wake_external_events/commands.rs`, `crates/prefrontal-core-store/src/wake_delivery.rs`)
- Transient skip timestamps refresh, and a successful claim clears skip state. Test: `repeated_transient_delivery_skip_refreshes_latest_timestamp`. (`crates/prefrontal-core-store/src/wake_delivery.rs`)
- A board-hygiene digest is checked against the current board during planning and final handoff. Done items and retired lanes are removed, as are claims that no longer hold: an extended or removed ETA, a wait that is no longer ended, a changed item state, or an unchanged window restarted after the entry's `since_ms`. The check uses the named owner's board, including peer-wait nudges addressed to another recipient. Planning supersedes an entirely obsolete fire with `board-nudge-stale` so it cannot ride a later prompt; mixed digests and their piggyback projections are rebuilt without obsolete items. Unparseable references remain unchanged and log once per process. No observation timestamp is inferred from the digest's post time. (`crates/prefrontal-ground/src/wake_external_events/commands.rs`, `crates/prefrontal-ground/src/wake_external_events/room_posts.rs`)
- A failing session status probe never delivers blind and never expires a fire: the fires stay pending under `status-probe-error`, each failure is logged with its cause, and once an agent's probe has failed without a break for 15 minutes core health turns degraded naming the agent, session and cause (`wakeStatusProbeFailures` in the metrics). The entry clears by itself on the first pass that gets past the probe. (`crates/prefrontal-ground/src/wake_external_events/runtime.rs`, `crates/prefrontal-core-module/src/manager_runtime.rs`)
- A missing or active host never receives a blind wake; delivery records a skip and recovery notes the next eligible or one-second retry time. (`crates/prefrontal-ground/src/wake_external_events/runtime.rs`)
