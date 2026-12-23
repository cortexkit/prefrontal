//! The ask store TRAIT (pure; the SQLite impl lives in prefrontal-core-store).
//! Mirrors the TS `AskStore` method surface. The delivery side (silence scheduler
//! wakes, presence/idle reads) stays plugin-side; the RECORD + all CAS lifecycle
//! transitions move to the module.

use super::types::{
    AskRequest, PersistAnswerResult, RecordAskInput, RecordCampaignApprovalAskInput,
    ResolveUserAskResult,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AskStoreError(pub String);

impl std::fmt::Display for AskStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ask store: {}", self.0)
    }
}

impl std::error::Error for AskStoreError {}

pub type AskStoreResult<T> = Result<T, AskStoreError>;

/// The ask domain contract.
pub trait AskStore {
    fn record(&self, input: &RecordAskInput) -> AskStoreResult<AskRequest>;
    fn owner_lease_expires_at(&self, owner_instance_id: &str) -> AskStoreResult<Option<i64>>;
    fn prune_expired_owner_leases(&self, now: i64) -> AskStoreResult<usize>;
    fn record_campaign_approval(
        &self,
        input: &RecordCampaignApprovalAskInput,
    ) -> AskStoreResult<AskRequest>;
    fn get(&self, id: &str) -> AskStoreResult<Option<AskRequest>>;

    // parent-ask queries
    /// The active (unresolved, completion-BLOCKING) ask for a task, if any. Scoped to
    /// `blocking = 1 AND recipient_kind = 'parent_session'` and NOT answered/canceled/auto-proceeded
    ///: i.e. only a blocking parent ask blocks completion (a non-blocking or user ask does not).
    fn get_active_for_task(&self, task_id: &str) -> AskStoreResult<Option<AskRequest>>;
    /// Pending blocking parent asks for a task, oldest first. Normal worker tasks permit one,
    /// but consult-owned clarification asks defensively select the oldest if damaged state leaves
    /// more than one pending row.
    fn list_pending_parent_asks_for_task(&self, task_id: &str) -> AskStoreResult<Vec<AskRequest>>;
    fn get_current_for_task(&self, task_id: &str) -> AskStoreResult<Option<AskRequest>>;
    /// The MOST RECENT RESOLUTION time of a BLOCKING PARENT ask
    /// (`MAX(answered_at, canceled_at, auto_proceeded_at)` over asks with
    /// `blocking = 1 AND recipient_kind = 'parent_session'`), or `None` if the task has no resolved
    /// blocking parent ask. The completion gate uses this as the decision WATERMARK: it floors
    /// `saw_turn_end` to it so a STALE pre-resolution "question" stop (the assistant turn that
    /// emitted the ask) cannot complete the task: only a turn-end produced AFTER the latest
    /// resolution counts (the child must emit a fresh post-resume stop). `claim_completing`'s CAS
    /// mirrors this EXACT predicate (incl. auto_proceeded_at) with `>=`, so the two never diverge:
    /// see the regression test locking that boundary. A NON-blocking / user ask is intentionally
    /// EXCLUDED: it never blocked completion, so its resolution is not a completion boundary.
    fn latest_resolved_ask_at(&self, task_id: &str) -> AskStoreResult<Option<i64>>;
    fn list_pending_for_parent(
        &self,
        parent_session_id: Option<&str>,
    ) -> AskStoreResult<Vec<AskRequest>>;
    fn list_answered_unconsumed(
        &self,
        owner_instance_id: Option<&str>,
    ) -> AskStoreResult<Vec<AskRequest>>;
    fn list_answered_unconsumed_for_recipient(
        &self,
        recipient_kind: &str,
        limit: usize,
    ) -> AskStoreResult<Vec<AskRequest>>;
    /// User asks with an answer or an authenticated-operator dismissal, awaiting delivery to the asker.
    fn list_resolved_unconsumed_user_asks(&self, limit: usize) -> AskStoreResult<Vec<AskRequest>>;
    /// Answered, undelivered parent asks whose asking task runs on a substrate
    /// the module delivers to itself (Pi or Broca), oldest answer first. Only
    /// these rows are actionable by the module's substrate delivery pass, so
    /// selecting them in the query keeps other harnesses' answered asks, which
    /// are never marked delivered here, from filling the page ahead of them.
    fn list_answered_substrate_parent_asks(&self, limit: usize) -> AskStoreResult<Vec<AskRequest>>;
    /// Bounded page of answered blocking parent asks that still need an answer delivered to the
    /// worker. The module cadence filters live owners after this store read.
    fn list_answered_parent_revival_candidates(
        &self,
        limit: usize,
    ) -> AskStoreResult<Vec<AskRequest>>;

    fn list_parent_delivery_page(
        &self,
        limit: usize,
        after: Option<(i64, &str)>,
        now: i64,
    ) -> AskStoreResult<Vec<AskRequest>>;

    // user-ask queries
    fn list_pending_for_user(
        &self,
        asker_session_id: Option<&str>,
    ) -> AskStoreResult<Vec<AskRequest>>;
    fn list_pending_user_asks_for_proceed(
        &self,
        owner_instance_id: Option<&str>,
    ) -> AskStoreResult<Vec<AskRequest>>;
    fn list_reclaimable_user_asks(&self, current_owner: &str) -> AskStoreResult<Vec<AskRequest>>;

    // answer / lifecycle (CAS-guarded)
    fn persist_answer(
        &self,
        id: &str,
        answer: &str,
        answered_at: i64,
    ) -> AskStoreResult<PersistAnswerResult>;
    fn clear_answer(&self, id: &str) -> AskStoreResult<()>;
    fn mark_consumed(&self, id: &str, consumed_at: i64) -> AskStoreResult<bool>;
    /// Acquire a delivery claim for 120 seconds, or refresh the same claimant's claim.
    fn mark_consumed_by(
        &self,
        id: &str,
        consumed_at: i64,
        claimant: Option<&str>,
    ) -> AskStoreResult<bool>;
    /// Release only this attempt's claim after delivery could not complete.
    fn clear_consumed_by(&self, id: &str, claimant: &str) -> AskStoreResult<()>;
    fn release_claim(&self, id: &str, claimant: &str) -> AskStoreResult<()> {
        self.clear_consumed_by(id, claimant)
    }
    fn clear_consumed(&self, id: &str) -> AskStoreResult<()>;
    fn mark_auto_proceeded(&self, id: &str, at: i64) -> AskStoreResult<bool>;
    fn clear_auto_proceeded(&self, id: &str) -> AskStoreResult<()>;
    fn reassign_owner(&self, id: &str, new_owner: &str) -> AskStoreResult<()>;

    fn resolve_user_ask(
        &self,
        id: &str,
        asker_session_id: &str,
        resolution: Option<&str>,
        at: i64,
    ) -> AskStoreResult<ResolveUserAskResult>;
    fn mark_canceled_for_task(
        &self,
        task_id: &str,
        canceled_at: i64,
    ) -> AskStoreResult<Vec<AskRequest>>;
    /// Cancel only still-pending asks for a task. This is narrower than cancelling everything for a
    /// terminal task: it must not cancel an ask if an answer already arrived.
    fn mark_pending_canceled_for_task(
        &self,
        task_id: &str,
        canceled_at: i64,
    ) -> AskStoreResult<Vec<AskRequest>>;
    /// Cancel a SINGLE ask by its own `request_id` (always present, unlike `task_id` which may be
    /// NULL). Used by the renudge backstop to bound a `task_id = None` ask whose task-keyed cancel
    /// would be a no-op (else it renudges the parent forever + grows the intent log).
    fn mark_canceled_by_request_id(&self, request_id: &str, canceled_at: i64)
        -> AskStoreResult<()>;
    /// Cancel one ask only while it is still pending. Returns the row only when this caller won the
    /// pending-only cancel CAS.
    fn mark_pending_canceled_by_request_id(
        &self,
        request_id: &str,
        canceled_at: i64,
    ) -> AskStoreResult<Option<AskRequest>>;
    /// Mark asks renudged: always advances `last_renudged_at` (the debounce anchor); increments
    /// `renudge_attempts` (the dead-parent cancel cap) only when `delivered`.
    fn mark_renudged(&self, ids: &[String], nudged_at: i64, delivered: bool) -> AskStoreResult<()>;
}
