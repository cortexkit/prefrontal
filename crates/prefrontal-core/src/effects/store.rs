//! The effect-layer store TRAIT (pure; the SQLite impl lives in prefrontal-core-store).
//! Two durable structures: the provider registry and the effect-intent log. This is
//! the module-side half of the manager-cutover effect contract; the plugin-side
//! half (the run-at-most-once dedup) lives in the TS host-bridge.

use super::types::{EffectIntent, EffectStatus, IntentOutcome, RecordIntentInput};

/// Depth of unsettled intents by status (for the health report).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UnsettledIntentCounts {
    /// Known Broca admissions waiting on their originating run, never a delivery backlog.
    pub waiting_on_run: i64,
    /// Backward-compatible totals across every effect class.
    pub sent_pending: i64,
    pub outcome_unknown: i64,
    /// Effects whose loss can strand a task or wake.
    pub sent_pending_critical: i64,
    pub outcome_unknown_critical: i64,
    /// Best-effort UI metadata backfills that do not affect task liveness.
    pub sent_pending_cosmetic: i64,
    pub outcome_unknown_cosmetic: i64,
}

/// One unsettled CRITICAL intent with the identity + age anchor the health surface
/// renders. `created_at` is the intent's own mint time (never the snapshot time):
/// rows here settle-and-prune in seconds, so an id alone answers "which row" only
/// while the row exists, while the age answers "has anything been here long" from a
/// single sample.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsettledCriticalIntentRow {
    pub effect_id: String,
    pub status: EffectStatus,
    pub created_at: i64,
    /// Dispatch time of an account re-probe whose quota hold has been released.
    pub reprobe_dispatched_at: Option<i64>,
    /// Delivery-backlog age starts at dispatch for an account re-probe, at the
    /// scheduled routing retry if known, or at mint time otherwise.
    pub backlog_since: i64,
}

/// The at-most-once outcome of `record_intent` (an arm-or-skip decision).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordOutcome {
    /// Fresh, or a retired (superseded/not_sent) row re-armed → the caller EXECUTES the effect.
    Armed(EffectIntent),
    /// The effect already ran (completed/terminal) → serve the stored outcome, do NOT re-run.
    AlreadySettled(EffectIntent),
    /// A sent_pending/outcome_unknown row another dispatch owns → do NOT re-run (single-flight).
    InFlight(EffectIntent),
}

/// The result of `record_orphan_abort_if_unowned`: either the abort intent was recorded (with its
/// `RecordOutcome`), or a DIFFERENT non-terminal task was found to own the session inside the same
/// transaction, so NO abort was recorded (never kill a concurrently-bound live runner).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrphanAbortGuard {
    /// No other task owns the session → the abort intent was recorded.
    Recorded(RecordOutcome),
    /// Another non-terminal task owns the session → abort skipped; the session is NOT an orphan.
    OwnedElsewhere,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EffectStoreError(pub String);

impl std::fmt::Display for EffectStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "effect store: {}", self.0)
    }
}

impl std::error::Error for EffectStoreError {}

pub type EffectStoreResult<T> = Result<T, EffectStoreError>;

/// Why a compare-and-set settle did not apply (the intent was no longer the
/// `sent_pending` row at the expected epoch).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettleOutcome {
    /// The intent was settled to the requested outcome.
    Applied,
    /// The intent was not `sent_pending` (already settled or superseded): the
    /// caller's outcome is dropped, never overwriting a terminal state.
    Lost,
}

pub trait EffectStore {
    /// Re-home the UNSETTLED (`sent_pending`/`outcome_unknown`) intents of a proven-dead provider
    /// to its live successor. Without this, a dead owner's undelivered wakes/aborts redrive
    /// against a channel that can never answer (the provider_id never reconnects), so a completed
    /// task's parent notification would strand forever. Settled/retired intents are history and
    /// keep their original owner. A Pi-routed intent never moves
    /// to a non-Pi owner. Returns the number of intents rewritten.
    fn rehome_intent_owners(
        &self,
        from_provider: &str,
        to_provider: &str,
        now: i64,
    ) -> EffectStoreResult<usize>;
    /// Re-home one unsettled intent when its owner row was already pruned. The WHERE clause keeps
    /// the original `from_provider`, so a concurrent recovery pass cannot move a row already
    /// chosen for a different target provider. Returns `false` without moving the row when
    /// the intent is Pi-routed and `to_provider` is not a Pi owner.
    fn rehome_intent_owner(
        &self,
        effect_id: &str,
        from_provider: &str,
        to_provider: &str,
        now: i64,
    ) -> EffectStoreResult<bool>;

    // ── effect intent log ──────────────────────────────────────────────
    /// ARM an intent for dispatch (the at-most-once gate). The caller has stamped
    /// `intent_epoch` from the provider's current connection epoch under the dispatch lock.
    /// Returns a `RecordOutcome` so the caller runs the host effect AT MOST ONCE:
    /// - `Armed`: a fresh effect_id, OR a re-dispatch of a RETIRED (`superseded`/`not_sent`)
    ///   row: the row is now `sent_pending` at this epoch → the caller EXECUTES.
    /// - `AlreadySettled(intent)`: the effect already ran (`completed`/`terminal`): the caller
    ///   does NOT re-run; it serves the stored outcome (idempotent re-dispatch).
    /// - `InFlight(intent)`: a `sent_pending`/`outcome_unknown` row another dispatch owns,
    ///   or a `waiting_on_run` row whose admission is known. The caller does NOT re-run;
    ///   a waiting row serves its admission receipt and the run observer owns delivery.
    ///
    /// This makes a re-dispatch of the SAME deterministic effect_id safe (the create-retry /
    /// restart-requeue path) without ever double-running host I/O.
    fn record_intent(
        &self,
        input: &RecordIntentInput,
        now: i64,
    ) -> EffectStoreResult<RecordOutcome>;

    /// Like `record_intent`, but ATOMIC with an ownership guard for an orphan-session abort: in ONE
    /// transaction, first check whether ANY non-terminal `manager_task` row owns `guard_session_id`
    ///: a DIFFERENT task that adopted it via title-token in the race window, OR the SAME
    /// `owner_task_id` that a concurrent `start_task_body` just bound it to. If any live owner
    /// exists, return `OrphanAbortGuard::OwnedElsewhere` WITHOUT recording the abort, so a
    /// concurrently-bound LIVE runner (including the task's OWN just-bound session) is never killed.
    /// Otherwise record the intent exactly as `record_intent` and return
    /// `OrphanAbortGuard::Recorded(outcome)`. This closes the check-then-await TOCTOU where a
    /// per-session re-read in the caller could go stale across the abort's await. `owner_task_id` is
    /// passed for diagnostics/symmetry; the predicate does NOT exclude it (guarding the same task is
    /// load-bearing: the caller's per-session re-read is fail-open).
    fn record_orphan_abort_if_unowned(
        &self,
        input: &RecordIntentInput,
        guard_session_id: &str,
        owner_task_id: &str,
        now: i64,
    ) -> EffectStoreResult<OrphanAbortGuard>;

    fn get_intent(&self, effect_id: &str) -> EffectStoreResult<Option<EffectIntent>>;

    /// Retain an executor failure without settling or rescheduling its uncertain effect.
    /// The epoch and unsettled-status guard exclude stale attempts and terminal receipts.
    fn record_dispatch_error(
        &self,
        effect_id: &str,
        expected_epoch: i64,
        error_json: &str,
    ) -> EffectStoreResult<bool>;

    /// Compare-and-set an intent from `sent_pending` (at `expected_epoch`) to a known
    /// outcome. Returns `Lost` if the intent is no longer `sent_pending` at that epoch
    /// (a superseded connection's late outcome), so a stale reply never overwrites a
    /// terminal state.
    fn settle_intent(
        &self,
        effect_id: &str,
        expected_epoch: i64,
        outcome: &IntentOutcome,
        now: i64,
    ) -> EffectStoreResult<SettleOutcome>;

    /// Mark an intent `superseded` (a relaunch/abort retired it). Idempotent.
    /// Retire a `sent_pending` intent to `superseded` (a provably-not-sent effect, so a fresh
    /// re-dispatch starts clean). Returns whether the row was ACTUALLY retired (it was still
    /// `sent_pending`): `false` means a concurrent sweep already moved it to `outcome_unknown`
    /// (the reconcile loop now owns it): the caller must NOT treat the retire as applied.
    fn supersede_intent(&self, effect_id: &str, now: i64) -> EffectStoreResult<bool>;

    /// Same retirement CAS, retaining a short cause code in `terminal_reason`
    /// so pruning the payload into a tombstone does not erase why it never ran.
    fn supersede_intent_with_reason(
        &self,
        effect_id: &str,
        reason: &str,
        now: i64,
    ) -> EffectStoreResult<bool>;

    /// Retire an intent toward a PROVABLY-GONE target from BOTH `sent_pending` AND `outcome_unknown`
    /// to `superseded` (the deletion cascade's notify-suppression). `supersede_intent` only retires
    /// `sent_pending`, so an `outcome_unknown` notify toward a deleted parent would otherwise linger
    /// in the reconciler until it 404-settles. Race-safe vs the reconciler's `outcome_unknown` CAS.
    fn retire_intent_for_deleted_target(
        &self,
        effect_id: &str,
        now: i64,
    ) -> EffectStoreResult<bool>;

    /// Resolve an `outcome_unknown` intent to a terminal outcome once the reconcile
    /// loop has learned its fate (a redrive served the stored result, or a host probe
    /// confirmed it). CAS on `status = 'outcome_unknown'` so two concurrent reconcile
    /// passes cannot double-resolve. Distinct from `settle_intent`, whose CAS fires
    /// only from `sent_pending`; an `outcome_unknown` row needs this second hop.
    /// Returns `Lost` if the intent is no longer `outcome_unknown`.
    fn resolve_reconciled_intent(
        &self,
        effect_id: &str,
        outcome: &IntentOutcome,
        now: i64,
    ) -> EffectStoreResult<SettleOutcome>;

    /// Terminalize a reconciling intent the loop gave up on (deadline or attempt cap),
    /// recording the terminal reason (e.g. `create_indeterminate`,
    /// `reconcile_exhausted`). CAS on `status = 'outcome_unknown'`.
    fn terminalize_reconciled_intent(
        &self,
        effect_id: &str,
        reason: &str,
        now: i64,
    ) -> EffectStoreResult<SettleOutcome>;

    /// The reconnect sweep: all `sent_pending` intents for a provider whose
    /// `intent_epoch` is below `current_epoch` (dispatched over a now-superseded
    /// connection; they must be reconciled against host state).
    fn list_intents_to_resweep(
        &self,
        owner_provider: &str,
        current_epoch: i64,
    ) -> EffectStoreResult<Vec<EffectIntent>>;

    /// `sent_pending` intents for a provider whose `intent_epoch != new_epoch`: the PRE-RESTART
    /// generation. Used by the restart-RESET resweep: after the epoch mirror is reset to `new_epoch`, the normal
    /// `< current_epoch` resweep can no longer match pre-restart intents (their OLD-generation epoch
    /// may be HIGHER than the new epoch), so they would wait for the slower reconcile due-query.
    /// EXCLUDING `new_epoch` ensures a fresh dispatch that stamped an intent at the new epoch BETWEEN
    /// the mirror reset and the resweep is NOT demoted (it is healthy in-flight work on the new
    /// generation). Bounds the ambiguous window to one ping without touching new-generation intents.
    fn list_pre_restart_sent_pending(
        &self,
        owner_provider: &str,
        new_epoch: i64,
    ) -> EffectStoreResult<Vec<EffectIntent>>;

    /// The bounded-reconcile scheduler: `sent_pending`/`outcome_unknown` intents due
    /// for a reconcile attempt at/after `now` (next_reconcile_at <= now).
    fn list_intents_due_for_reconcile(
        &self,
        now: i64,
        limit: i64,
    ) -> EffectStoreResult<Vec<EffectIntent>>;
    /// Bump an intent's reconcile attempt count + schedule the next attempt. When
    /// the attempt count reaches the deadline the caller terminalizes it instead.
    fn bump_reconcile(&self, effect_id: &str, next_reconcile_at: i64) -> EffectStoreResult<()>;
    /// Reschedule WITHOUT advancing `reconcile_attempts`: for a non-authoritative read that must
    /// re-read later but must not consume the bounded attempt/deadline budget.
    fn reschedule_reconcile(
        &self,
        effect_id: &str,
        next_reconcile_at: i64,
    ) -> EffectStoreResult<()>;

    /// GC: drop settled (completed/terminal/not_sent/superseded) intents older than
    /// `before`. Never removes a `sent_pending`/`outcome_unknown` row (still needs
    /// reconcile). Returns the count pruned.
    fn prune_settled_intents(&self, before: i64) -> EffectStoreResult<usize>;

    /// Total intent rows currently in the log (observability: the durable proof that
    /// a dispatch actually persisted an intent, surfaced by `manager.status`).
    fn count_intents(&self) -> EffectStoreResult<i64>;

    /// Whether an UNSETTLED (`sent_pending`/`outcome_unknown`) intent of `effect_type` already
    /// targets `target_session`. Used by the renudge sweep to AVOID inserting a new timestamped
    /// renudge row every sweep during a provider outage (the prior one never settled), which
    /// would grow the intent log unboundedly per pending ask. If one is already in flight, the
    /// sweep skips the dispatch (the existing row redrives / hits its bounded deadline).
    fn has_unsettled_intent_for_target(
        &self,
        target_session: &str,
        effect_type: &str,
    ) -> EffectStoreResult<bool>;

    /// The `prompt_session` intent a revival claim (follow-up or detached resume) inserted for
    /// the run that started at `run_started_at`. Those claims stamp the run's `started_at` and
    /// the intent's `created_at` from the same clock read in one transaction, so the equality
    /// names exactly that run's prompt: a later stall or contract nudge to the same session is a
    /// different prompt and never answers "did this run's prompt land". The launch prompt
    /// (`initial-prompt-{task_id}`) is excluded; it belongs to the first run, not a revival.
    fn revival_prompt_intent(
        &self,
        task_id: &str,
        run_started_at: i64,
    ) -> EffectStoreResult<Option<EffectIntent>>;

    /// COMPLETED `create_session` intents whose task is TERMINAL but never bound the landed
    /// session (`t.session_id` is NULL/empty or differs from the intent's result sessionId). This
    /// is the orphan-reaper backstop: if a create settled `completed`, the task then terminalized
    /// UNBOUND, and the module crashed before the bind path aborted the landed session, NO other
    /// recovery scans it (a completed intent is not reconcile-due; a terminal task is not
    /// `starting`). Returns `(task_id, landed_session_id, owner_provider)` per orphan so the
    /// caller records a durable abort before prune removes the create intent.
    fn list_terminal_unbound_create_orphans(
        &self,
        limit: i64,
    ) -> EffectStoreResult<Vec<(String, String, String)>>;

    /// Depth of UNSETTLED intents by status and liveness class. The total counters remain for
    /// compatibility; critical counters exclude cosmetic metadata backfills so health reports
    /// delivery pressure only when task progress or wakes are at risk.
    fn count_unsettled_intents(&self) -> EffectStoreResult<UnsettledIntentCounts>;

    /// The unsettled CRITICAL intents themselves (identity + mint time), oldest first, so the
    /// health surface can render each row's id and age rather than only the aggregate depth.
    /// Critical means the same class the counters use: everything except cosmetic metadata
    /// backfills.
    fn list_unsettled_critical_intents(&self)
        -> EffectStoreResult<Vec<UnsettledCriticalIntentRow>>;

    /// Count of intents whose `settled_at` was stamped at or after `since`: the
    /// settled-throughput sibling of the unsettled gauges. A gauge designed to read zero needs a
    /// neighbour that does not, else "0 critical" and "counter never wired" render identically.
    fn count_recently_settled_intents(&self, since: i64) -> EffectStoreResult<i64>;

    /// Close the `terminal` status with NULL `settled_at` contradiction: stamp `settled_at`
    /// on every such row so nothing that keys on unsettled rows (reconcile reschedules,
    /// prune eligibility, health counts) ever touches them again. Returns the affected
    /// effect ids so the caller logs each once.
    fn settle_orphaned_terminal_intents(&self, now: i64) -> EffectStoreResult<Vec<String>>;

    /// Repair a legacy `not_sent` row whose bounded reconciliation already exhausted but
    /// was left due and unsettled. Such a row is terminalized with `reconcile_exhausted`
    /// rather than silently abandoned outside the due scheduler. A parent notification is
    /// instead retired as `superseded`, naming the other attempt, when another attempt with
    /// the same text has landed since it was created or is still being delivered. Returns the
    /// ids terminalized; retired rows are not in the list.
    fn terminalize_exhausted_not_sent_intents(
        &self,
        max_attempts: i64,
        now: i64,
    ) -> EffectStoreResult<Vec<String>>;
}
