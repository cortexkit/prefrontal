# Athena consults

## Purpose

Athena consults are durable, asynchronously driven model consultations with three stored kinds: `verdict`, `campaign`, and `spec`. The public Athena tool returns verdicts and explicitly requested experiments; spec campaigns are launched through `work`. (`crates/prefrontal-core/src/consult/types.rs`, `crates/prefrontal-core-module/src/runner_head_athena.rs`, `crates/prefrontal-core-module/src/work_tool_runtime/review.rs`, `start_spec`)

A verdict consult gathers evidence and asks a selected panel for judgments, a campaign consult drives campaign planning and execution phases, and a spec consult reviews a frozen specification before minting and dispatching a work graph. (`crates/prefrontal-campaign/src/consult/runtime.rs`, `crates/prefrontal-campaign/src/spec/commands.rs`)

## Terms

- **Consult kind** is the closed `verdict | campaign | spec` discriminator persisted on the consult and attempt ledgers. (`crates/prefrontal-core/src/consult/types.rs`, `crates/prefrontal-core-store/migrations/000_baseline.sql`, `consult`, `llm_attempt`)
- **Role** is `standalone`, `partition_parent`, or `partition_child`; only verdict audit or design-review work can be mechanically promoted into the partition parent and child path. (`crates/prefrontal-core/src/consult/types.rs`, `crates/prefrontal-campaign/src/consult/runtime.rs`)
- **Phase** is durable lifecycle state, while `phase_epoch` is the compare-and-set fence that prevents an old driver from advancing a newer phase. (`crates/prefrontal-core/src/consult/types.rs`, `crates/prefrontal-core-store/migrations/000_baseline.sql`, `consult`)
- **Attempt** is one durable LLM send with states `prepared`, `sent`, `canceling`, `replied`, `failed`, `superseded`, `dead`, or `canceled`. (`crates/prefrontal-core/src/consult/types.rs`)
- **Requested plan** is the classifier or mechanical intake output; **executed plan** is the qualified and clamped plan used for panel and evidence decisions. (`crates/prefrontal-campaign/src/consult/runtime.rs`)
- **Drive** is a single-owner loop that reads a fresh snapshot, handles a due cancellation or attempt, runs the operation for the current kind and phase, and repeats only after durable progress. (`crates/prefrontal-campaign/src/consult/runtime.rs`)

## State semantics

The complete shared phase vocabulary is `classify`, `gather`, `clarify`, `plan`, `await_children`, `approval`, `acquire`, `fanout`, `discuss`, `merge`, `synthesize`, `mint_pending`, `mint`, `dispatch`, `close`, `done`, `failed`, and `superseded`; only the last three are terminal. (`crates/prefrontal-core/src/consult/types.rs`)

| Kind or role | Normal phase shape | Meaning |
|---|---|---|
| Verdict standalone | `classify -> gather -> fanout -> merge -> synthesize -> done` | Classification and optional evidence precede one frozen panel round and synthesis. (`crates/prefrontal-campaign/src/consult/runtime.rs`) |
| Verdict partition parent | `classify -> plan -> await_children -> synthesize -> done` | Deterministic splitting creates child consults, and the parent later synthesizes their outputs. (`crates/prefrontal-campaign/src/consult/runtime.rs`) |
| Campaign | `classify -> gather -> plan -> approval -> acquire -> ... -> report -> done` | Campaign phases are parsed through a larger campaign vocabulary that also includes provisioning, execution, banking, discussion, and teardown. (`crates/prefrontal-core/src/campaign/types.rs`, `crates/prefrontal-campaign/src/consult/runtime.rs`) |
| Spec | `classify -> gather -> clarify -> spec_rounds_pending -> fanout -> merge -> synthesize -> mint_pending -> mint -> dispatch -> close/done` | Intake classification is mechanical when the caller requested spec mode, then spec-specific phase operations own review, mint, and dispatch. (`crates/prefrontal-campaign/src/consult/runtime.rs`, `crates/prefrontal-campaign/src/spec/commands.rs`) |

Spec rows can expose the holding reason `rounds_deferred_to_later_slice`, `mint_pending`, or `escalation_parked` without inventing another consult phase. (`crates/prefrontal-core/src/campaign/types.rs`, `crates/prefrontal-campaign/src/consult/runtime.rs`)

A spec cancellation uses campaign phase vocabulary and the spec failure publication path, while verdict cancellation terminalizes directly and campaign cancellation records the desired terminal state for teardown and report. (`crates/prefrontal-campaign/src/consult/runtime.rs`)

### Drive ladder and recovery

1. A drive pass first handles a due attempt in `canceling`; other due `prepared` or `sent` work is processed before phase-specific logic, except campaign and spec classify or clarify phases that own their own attempt policy. (`crates/prefrontal-campaign/src/consult/runtime.rs`)
2. Prepared Broca attempts persist frozen send payloads and recover with `send_frozen`, so restart recovery does not repeat routing, model selection, or tool reconstruction. (`crates/prefrontal-runners/src/llm_runner_consumer/mod.rs`)
3. A drive that waits on its surroundings, because no tool catalog has arrived yet or another process still holds the campaign lease, adds no strike. (`crates/prefrontal-campaign/src/consult/runtime/drive.rs`, `drive_failure_is_environment_wait`)
4. A failure that the same input always produces, such as a changed draft or a store rule violation, ends the consult at once. An unreadable aggregator reply ends it when the same message comes twice in a row. Any other failure ends it after 20 failed passes in a row. (`crates/prefrontal-campaign/src/consult/runtime/drive.rs`, `escalate_repeated_drive_failure`, `classify_drive_failure`)
5. A drive makes at most 32 steps in one pass, then schedules the next pass. (`crates/prefrontal-campaign/src/consult/runtime/attempts.rs`, `CONSULT_DRIVE_ITERATION_CAP`)
6. Recovery skips consults whose `next_action_at` lies in the future and drives each due one the same way. (`crates/prefrontal-campaign/src/consult/runtime/recovery.rs`)

Cancellation is a durable two-step ladder: the driver requests `session.retract` for a queued Broca submission or `run.cancel` for an active run, then marks the attempt dead only after the 60-second cancel grace (`CONSULT_CANCEL_GRACE_MS`) expires without proof of completion. (`crates/prefrontal-campaign/src/consult/runtime.rs`, `crates/prefrontal-runners/src/llm_runner_consumer/mod.rs`)

A canceling attempt whose parent terminalizes is recorded as `canceled`, which is intentionally distinct from `dead` so later harvest and reroute scans cannot treat it as a failed worker generation. (`crates/prefrontal-core/src/consult/types.rs`)

### Panel selection and evidence

Panel selection receives the requested size, IQ floor, diversity, normalized class, temperature spread, roster, selection mode, token estimate, exclusions, available models, and subscription keys. (`crates/prefrontal-campaign/src/consult/runtime.rs`)

Selection freezes the chosen members, runner-up, admission decision, shortfall, and policy metadata in one `panel_round`; a spec or audit consult refuses an unmeetable multi-member diversity requirement rather than silently degrading to one seat. (`crates/prefrontal-campaign/src/consult/runtime.rs`, `crates/prefrontal-core-store/migrations/000_baseline.sql`)

Gathered evidence is pinned to `evidence_head_sha`, and the consult record separately retains `evidence_ref`, includes, and mixed-snapshot information so the result can report which repository snapshot it used. (`crates/prefrontal-core/src/consult/types.rs`, `crates/prefrontal-core-store/migrations/000_baseline.sql`, `consult`)

## Data model

| Schema object | Purpose, important columns, constraints, indexes, and migration |
|---|---|
| `consult` | Root record with identity, kind, role, caller, prompt and plan inputs, phase and epoch, evidence pins, timestamps, and terminal reason. The table checks kind, role and phase, and also holds the partition and fire-readiness fields. (`crates/prefrontal-core-store/migrations/000_baseline.sql`) |
| `llm_attempt` | Attempt ledger keyed by `attempt_id`, unique on consult, phase, round, subject, and attempt number; it stores routing, send, reply, error, usage, cancellation, and retry scheduling facts, with indexes for due and session lookups. (`crates/prefrontal-core-store/migrations/000_baseline.sql`) |
| `panel_round` | Frozen panel and runner-up selection for one consult round, keyed by `(consult_id, round)` and indexed by consult and round. (`crates/prefrontal-core-store/migrations/000_baseline.sql`) |
| `evidence_staging` and `consult_evidence` | Append staging and accepted evidence ledgers; accepted units preserve JSON, source, gathered head, supersession, and sequence under consult foreign keys. (`crates/prefrontal-core-store/migrations/000_baseline.sql`) |
| `member_verdict` and `synthesis_result` | Immutable panel replies and final synthesis, each tied to the consult and attempt; synthesis has one row per consult and supports late-verdict recovery metadata. (`crates/prefrontal-core-store/migrations/000_baseline.sql`) |
| `consult_usage_summary` | Terminal usage rollup retained after raw attempt payload aging, with token classes, provider retries, attempt count, and a consult primary key. (`crates/prefrontal-core-store/migrations/000_baseline.sql`) |

## Tool and operation surface

The core management manifest exposes `athena.cancel`, `athena.pause`, `athena.resume`, and `athena.list_consults`. (`crates/prefrontal-core-module/src/main.rs`)

`athena.cancel` records cancellation, the list operation returns durable progress, and a Fonso's own `athena` tool renders one consult in full. (`crates/prefrontal-core-module/src/manager_runtime.rs`, `crates/prefrontal-core-module/src/runner_head_tool_runtime.rs`; the text is rendered in `crates/prefrontal-base/src/render/athena/mod.rs`)

### Agent-facing tools

The module-served `athena` tool takes prompt, panel_context, evidence, and optional mode. A plain `athena(prompt="<question>")` returns a verdict. Request a machine-backed experiment explicitly with `athena(prompt="<objective and budget>", mode="experiment")`; without that mode, classification cannot acquire a machine or arm an experiment. (`crates/prefrontal-core-module/src/runner_head_athena.rs`, `crates/prefrontal-campaign/src/consult/runtime.rs`)

Use `athena(action="list")` for recent consults and `athena(action="show", consult_id="ct_...")` for progress on one consult. The `pause`, `resume`, and `cancel` actions also take `consult_id`. Spec campaigns use `work(action="spec", draft="<absolute draft path>")`, `work(action="spec", id="ct_...", prompt="<rulings and optional front matter>")`, `work(action="show", id="ct_...")`, and `work(action="cancel", id="ct_...")`. The internal launch function carries spec refire options to the operation; those options are not public Athena arguments. (`crates/prefrontal-core-module/src/runner_head_athena.rs`, `athena`; `crates/prefrontal-core-module/src/work_tool_runtime/review.rs`, `spec`, `start_spec`)

## Failure behavior

- A missing or malformed spec draft terminalizes with `draft_invalid` and publishes through the normal terminal wake instead of leaving a silently failed row. (`crates/prefrontal-campaign/src/consult/runtime.rs`)
- Dirty unpinned repositories are refused at evidence intake for evidence-bearing fires and terminalized as `dirty_repository` when classification selects gather or audit; refusals name the dirty entries. A named `evidence.ref` skips both checks because tracked files come from its pinned commit and working-tree includes are frozen at fire.
- An empty panel without a typed shortfall fails as `panel_exhausted`; an unmeetable spec or audit diversity width fails as `panel_diversity_unmeetable`. (`crates/prefrontal-campaign/src/consult/runtime.rs`)
- Repeated non-transient driver errors terminalize verdict consults directly, route spec failures through the spec publication path, and route campaign failures through campaign teardown rather than mixing phase vocabularies. (`crates/prefrontal-campaign/src/consult/runtime.rs`)
- Cancellation races report `already_terminal`, `racing`, `cancel_recorded`, or `canceled` according to the durable winner instead of claiming an effect that lost its compare-and-set fence. A cancel that loses is tried again against the step that won, three times in all; `racing` then means that nothing was cancelled. (`crates/prefrontal-campaign/src/consult/runtime.rs`)

## Test evidence

- `refire_inherits_predecessor_plan_facts_without_a_classify_llm_leg` proves that explicit spec refire intake does not spend an LLM classify leg. (`crates/prefrontal-runtime-tests/tests/runtime_tests/consult_worktree/consult.rs`)
- `fanout_canceling_within_grace_is_untouched_by_the_sweep` and `mutation_proof_fanout_canceling_past_grace_resolves_and_rearms_its_slot_in_one_sweep_pass` pin the cancellation boundary. (`crates/prefrontal-runtime-tests/tests/runtime_tests/consult_worktree/consult.rs`)
- `two_identical_deterministic_drive_failures_still_terminalize` proves exact-repeat termination, while `audit_two_identical_known_transients_must_not_terminalize` proves its environmental exclusion. (`crates/prefrontal-runtime-tests/tests/runtime_tests/consult_worktree/consult.rs`)
- `drive_failure_without_tool_catalog_is_an_environment_wait` proves classification of the missing-tool condition into the wait lane. (`crates/prefrontal-runtime-tests/tests/runtime_tests/consult_worktree/consult.rs`)
- `consult_driver_forwards_a_finite_budget_through_its_narrow_recovery_seam` and `drive_cap_cooldown_skips_the_hot_consult_and_clears_after_a_healthy_pass` pin recovery and drive fairness. (`crates/prefrontal-runtime-tests/tests/runtime_tests/consult_worktree/consult.rs`)
- `invalid_retention_config_is_retried_on_later_pass` proves an invalid configuration skips pruning and is read again on a later maintenance pass. (`crates/prefrontal-campaign/src/consult/state.rs`)

## Operational notes

Consult retention maintenance runs no more than once per ten minutes and executes independent backfill, raw-attempt, synthesis, evidence-staging, accepted-evidence, member-verdict, and spec-round operations. (`crates/prefrontal-campaign/src/consult/state.rs`)

The module defaults raw attempt payload retention to seven days and consult child-row retention to fourteen days; invalid retention configuration skips new pruning rather than guessing. (`crates/prefrontal-campaign/src/consult/runtime.rs`, `crates/prefrontal-campaign/src/consult/state.rs`)

`athena.list_consults` gives the apps a bounded overview. Attempt, evidence, verdict, usage, and synthesis detail of one consult reach only a Fonso, through its `athena` tool with `action="show"`. (`crates/prefrontal-core-module/src/manager_runtime.rs`, `crates/prefrontal-core-module/src/runner_head_athena.rs`)
