use super::assessment::BuiltPartitionAssessment;
use super::splitter::PartitionPlanningDecision;
use super::transitions::{AttemptTrigger, LifecyclePhase};
use super::types::*;

const INVARIANT_ERROR_MARKER: &str = "\u{1e}invariant:";
const INVARIANT_TRANSPORT_MARKER: &str = "[consult-store-invariant] ";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsultStoreError(pub String);

impl ConsultStoreError {
    pub fn invariant(message: impl Into<String>) -> Self {
        Self(format!("{INVARIANT_ERROR_MARKER}{}", message.into()))
    }

    pub fn invariant_for_transport(message: impl Into<String>) -> Self {
        Self(format!(
            "{INVARIANT_ERROR_MARKER}{INVARIANT_TRANSPORT_MARKER}{}",
            message.into()
        ))
    }

    pub fn is_invariant(&self) -> bool {
        self.0.starts_with(INVARIANT_ERROR_MARKER)
    }

    pub fn take_transport_invariant_marker(message: &str) -> Option<String> {
        message
            .contains(INVARIANT_TRANSPORT_MARKER)
            .then(|| message.replace(INVARIANT_TRANSPORT_MARKER, ""))
    }

    fn message(&self) -> &str {
        let message = self
            .0
            .strip_prefix(INVARIANT_ERROR_MARKER)
            .unwrap_or(&self.0);
        message
            .strip_prefix(INVARIANT_TRANSPORT_MARKER)
            .unwrap_or(message)
    }

    fn has_transport_marker(&self) -> bool {
        self.0
            .strip_prefix(INVARIANT_ERROR_MARKER)
            .is_some_and(|message| message.starts_with(INVARIANT_TRANSPORT_MARKER))
    }
}

impl std::fmt::Display for ConsultStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let transport_marker = if self.has_transport_marker() {
            INVARIANT_TRANSPORT_MARKER
        } else {
            ""
        };
        write!(f, "consult store: {transport_marker}{}", self.message())
    }
}

impl std::error::Error for ConsultStoreError {}

pub type ConsultStoreResult<T> = Result<T, ConsultStoreError>;

/// Store contract for the durable validation-only marker.
///
/// The implementation owns the consult/campaign schema. Keeping this small
/// companion trait separate from `ConsultStore` lets existing store
/// implementations remain source-compatible while the lifecycle migration
/// adds the marker's write-once row.
pub trait SpecValidationStore: Send + Sync {
    fn record_spec_validation(
        &self,
        record: &SpecValidationRecord,
    ) -> ConsultStoreResult<WriteOnceOutcome<SpecValidationRecord>>;
    fn get_spec_validation(
        &self,
        consult_id: &str,
    ) -> ConsultStoreResult<Option<SpecValidationRecord>>;
}

pub trait ConsultStore: Send + Sync {
    fn get_consult(&self, consult_id: &str) -> ConsultStoreResult<Option<ConsultRecord>>;
    fn list_consults_by_ids(
        &self,
        consult_ids: &[String],
    ) -> ConsultStoreResult<Vec<ConsultRecord>>;
    fn get_consult_snapshot(&self, consult_id: &str)
        -> ConsultStoreResult<Option<ConsultSnapshot>>;
    /// Drive-loop snapshot containing only attempts for the consult's current phase.
    fn get_consult_drive_snapshot(
        &self,
        consult_id: &str,
    ) -> ConsultStoreResult<Option<ConsultSnapshot>>;
    fn record_mechanical_classify_result(
        &self,
        consult_id: &str,
        expected_epoch: i64,
        plan_json: &str,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<()>>;
    fn record_executable_plan(
        &self,
        consult_id: &str,
        expected_epoch: i64,
        plan_json: &str,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<()>>;
    fn transition_consult(
        &self,
        consult_id: &str,
        expected_phase: ConsultPhase,
        expected_epoch: i64,
        next_phase: ConsultPhase,
        next_round: i64,
        now: i64,
    ) -> ConsultStoreResult<ConsultCasOutcome>;
    fn fail_consult(
        &self,
        consult_id: &str,
        expected_phase: ConsultPhase,
        expected_epoch: i64,
        reason: &str,
        now: i64,
    ) -> ConsultStoreResult<ConsultCasOutcome>;
    fn enter_fanout(
        &self,
        expected_phase: ConsultPhase,
        expected_epoch: i64,
        panel: &PanelRoundInput,
        now: i64,
    ) -> ConsultStoreResult<ConsultCasOutcome>;
    /// Freeze a selection before a terminal decision consumes it. The phase/epoch
    /// fence prevents a stale drive pass from replacing a newer panel decision.
    /// The boolean is true only for the call that inserted the durable row.
    fn record_panel_selection(
        &self,
        expected_phase: ConsultPhase,
        expected_epoch: i64,
        panel: &PanelRoundInput,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<bool>>;
    /// Freeze a selection without advancing either an ordinary consult or a spec
    /// campaign. The lifecycle phase and epoch fence the same write-once row.
    fn record_panel_selection_in_phase(
        &self,
        expected_phase: LifecyclePhase,
        expected_epoch: i64,
        panel: &PanelRoundInput,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<bool>>;
    /// Freeze runtime seating causes and replacements on the live round. Both the
    /// phase/epoch and the previous row are fenced so concurrent drives cannot
    /// overwrite a replacement or its explanation with an older selection.
    fn revise_panel_seating(
        &self,
        expected_epoch: i64,
        previous: &PanelRoundRecord,
        panel: &PanelRoundInput,
    ) -> ConsultStoreResult<FenceOutcome<()>>;
    fn enter_merge(
        &self,
        expected_phase: ConsultPhase,
        expected_epoch: i64,
        input: &MergeRoundInput,
        now: i64,
    ) -> ConsultStoreResult<ConsultCasOutcome>;
    fn record_merge_round(&self, input: &MergeRoundInput, now: i64) -> ConsultStoreResult<bool>;
    fn get_merge_round(
        &self,
        consult_id: &str,
        round: i64,
    ) -> ConsultStoreResult<Option<MergeRoundRecord>>;
    fn list_request_executions(
        &self,
        consult_id: &str,
        round: i64,
    ) -> ConsultStoreResult<Vec<RequestExecutionRecord>>;
    fn list_panel_rounds(&self, consult_id: &str) -> ConsultStoreResult<Vec<PanelRoundRecord>>;
    fn list_verdicts_by_round(
        &self,
        consult_id: &str,
        round: i64,
    ) -> ConsultStoreResult<Vec<MemberVerdictRecord>>;
    fn list_verdicts_by_round_grouped_by_slot(
        &self,
        consult_id: &str,
        round: i64,
    ) -> ConsultStoreResult<Vec<SlotVerdictsRecord>>;

    fn prepare_llm_attempt(
        &self,
        input: &PrepareLlmAttemptInput,
        now: i64,
    ) -> ConsultStoreResult<WriteOnceOutcome<LlmAttemptRecord>>;
    fn get_llm_attempt(&self, attempt_id: &str) -> ConsultStoreResult<Option<LlmAttemptRecord>>;
    /// Read watch liveness without loading the frozen send body. Missing attempts are not sent.
    fn is_llm_attempt_sent(&self, attempt_id: &str) -> ConsultStoreResult<bool>;
    /// Read only the frozen send bytes for a payload-consuming send or retry.
    /// Lean snapshots intentionally leave the record's payload field empty, so
    /// callers that resend an attempt must use this explicit attempt-id lookup.
    fn get_llm_attempt_payload(&self, attempt_id: &str) -> ConsultStoreResult<Option<String>>;
    /// The session's current attempt: the newest one still prepared, sent or
    /// canceling, else the newest settled one. A continued seat round and a
    /// same-model reseat share their session with an earlier attempt.
    /// This metadata lookup does not load the frozen body.
    fn get_llm_attempt_by_session(
        &self,
        session_id: &str,
    ) -> ConsultStoreResult<Option<LlmAttemptRecord>>;
    /// Store provider-reported run-total token usage once when it is available.
    /// A missing provider report remains absent rather than becoming fabricated zero usage.
    fn record_attempt_usage(
        &self,
        attempt_id: &str,
        usage_json: Option<&str>,
        now: i64,
    ) -> ConsultStoreResult<bool>;
    /// Preserve a structured provider error before the generic terminal disposition is written.
    /// The write is first-writer-wins so a later recovery pass cannot replace the original cause.
    fn record_attempt_error(
        &self,
        attempt_id: &str,
        error_json: &str,
        now: i64,
    ) -> ConsultStoreResult<bool>;
    /// Atomically terminalize a received reply that failed the consumer's grammar.
    /// A successor can only continue a terminal predecessor, so callers must not
    /// record this rejection separately from the failed state transition. The raw
    /// reply is retained for diagnosis rather than replaced by a placeholder.
    fn reject_llm_attempt_reply(
        &self,
        attempt_id: &str,
        error_json: &str,
        rejected_text: Option<&str>,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<LlmAttemptRecord>>;
    fn transition_llm_attempt(
        &self,
        attempt_id: &str,
        trigger: AttemptTrigger,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<LlmAttemptRecord>>;
    fn fail_llm_attempt_send(
        &self,
        attempt_id: &str,
        error_json: &str,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<LlmAttemptRecord>>;
    fn reschedule_llm_attempt(
        &self,
        attempt_id: &str,
        next_action_at: i64,
        now: i64,
    ) -> ConsultStoreResult<bool>;
    /// Refresh a live attempt's probe schedule after authoritative liveness was observed.
    /// This clears accumulated probe failures so a transient outage cannot turn into a
    /// cancellation after the run has demonstrably resumed.
    fn refresh_llm_attempt(
        &self,
        attempt_id: &str,
        next_action_at: i64,
        now: i64,
    ) -> ConsultStoreResult<bool>;
    /// Claim the one reply continuation a sent attempt may make in its own session.
    /// `marker_json` is stored under `registry_context_json.<key>`; it must carry this
    /// attempt's id as `attemptId`, because a successor copies its predecessor's
    /// registry context and must not read the predecessor's claim as its own. Returns
    /// false when the attempt is not sent or already holds a claim for its own id.
    fn claim_llm_attempt_reply_continuation(
        &self,
        attempt_id: &str,
        key: &str,
        marker_json: &str,
        now: i64,
    ) -> ConsultStoreResult<bool>;
    /// Cancel only if the state, deadline and same-session turn still match the
    /// caller's observation. A resumed continuation makes old due work lose.
    fn begin_canceling(
        &self,
        expected: &LlmAttemptRecord,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<LlmAttemptRecord>>;
    fn mark_cancel_attempted(
        &self,
        attempt_id: &str,
        cancel_grace_at: i64,
        next_action_at: i64,
        now: i64,
    ) -> ConsultStoreResult<bool>;
    fn settle_canceling(
        &self,
        attempt_id: &str,
        disposition: ProbeDisposition,
        now: i64,
    ) -> ConsultStoreResult<LlmAttemptRecord>;
    /// Resolve a grace-expired cancellation through a phase-owned retry ladder.
    /// This is atomic so a concurrent harvester cannot overwrite the failure reason
    /// between the cancellation-state fence and the terminal transition.
    fn fail_canceling_after_grace(
        &self,
        attempt_id: &str,
        error_json: &str,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<LlmAttemptRecord>>;
    /// Reap: settle every `canceling` attempt whose consult is ALREADY terminal (done/failed)
    /// — state -> `canceled`, terminal reason `parent_terminal`. The terminalization fence
    /// keeps new rows out; this sweep closes the rows that predate it (a canceling attempt on
    /// a terminal consult otherwise probes forever). Returns `(attempt_id, consult_id)` per
    /// settled row so the caller logs each once. Attempts on LIVE consults are untouched.
    fn settle_canceling_attempts_on_terminal_consults(
        &self,
        now: i64,
    ) -> ConsultStoreResult<Vec<(String, String)>>;
    /// Sent attempts that a terminalizing or parked consult settled straight to
    /// `canceled` (`parent_terminal` or `parent_parked`) with no run cancel ever sent
    /// to Broca, settled at or after `settled_since`, oldest first. That transaction moves a sent
    /// attempt through `canceling` to `canceled` in one step, so the canceling driver
    /// that sends `run.cancel` never sees it and its Broca run keeps generating.
    fn list_parent_terminal_runs_to_cancel(
        &self,
        settled_since: i64,
        limit: usize,
    ) -> ConsultStoreResult<Vec<LlmAttemptRecord>>;
    /// Record that the run cancel for such an attempt was sent, by stamping
    /// `cancel_grace_at`, so the sweep sends it once. Returns false when the row is
    /// not a canceled attempt awaiting that cancel.
    fn mark_parent_terminal_run_cancel_sent(
        &self,
        attempt_id: &str,
        now: i64,
    ) -> ConsultStoreResult<bool>;
    fn create_successor(
        &self,
        predecessor_id: &str,
        successor: &PrepareLlmAttemptInput,
        carry_recorded_items: bool,
        now: i64,
    ) -> ConsultStoreResult<Option<LlmAttemptRecord>>;
    fn apply_attempt_fallback(
        &self,
        attempt_id: &str,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<()>>;

    fn record_classify_result(
        &self,
        attempt_id: &str,
        plan_json: Option<&str>,
        failure_json: Option<&str>,
        applied_default: bool,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<()>>;
    /// Publish the frozen evidence SHA, include records and prompt together,
    /// clearing pendingEvidence only for a consult still in the classify phase.
    fn complete_pending_evidence(
        &self,
        consult_id: &str,
        head_sha: &str,
        revision: Option<&str>,
        includes_json: &str,
        prompt_json: &str,
        now: i64,
    ) -> ConsultStoreResult<()>;

    /// Persist the first capacity estimate for a class in the consult envelope.
    /// Partition children inherit that envelope without inheriting admitted seats.
    fn record_package_ceiling_estimate(
        &self,
        consult_id: &str,
        estimate: &PackageCeilingEstimate,
        now: i64,
    ) -> ConsultStoreResult<PackageCeilingEstimate>;

    /// First-writer-wins pin for the repository snapshot consulted by evidence gathering.
    /// The returned SHA is authoritative when a concurrent or recovered drive already pinned it.
    fn pin_evidence_head_sha(
        &self,
        consult_id: &str,
        candidate_sha: &str,
        now: i64,
    ) -> ConsultStoreResult<String>;
    /// Preserve the first fail-open reason that caused evidence to mix repository snapshots.
    fn record_evidence_mixed_snapshot(
        &self,
        consult_id: &str,
        detail: &str,
        now: i64,
    ) -> ConsultStoreResult<String>;
    fn record_partition_planning_decision(
        &self,
        consult_id: &str,
        decision: &PartitionPlanningDecision,
        now: i64,
    ) -> ConsultStoreResult<WriteOnceOutcome<PartitionPlanningDecisionRecord>>;
    fn get_partition_planning_decision(
        &self,
        consult_id: &str,
    ) -> ConsultStoreResult<Option<PartitionPlanningDecisionRecord>>;

    /// The classified (executed) plan as stored, `None` before classification.
    /// Projections read the requested panel size from it: the campaign row's
    /// panel policy is empty for spec campaigns.
    fn classified_plan_json(&self, consult_id: &str) -> ConsultStoreResult<Option<String>>;
    fn promote_to_partition_parent(
        &self,
        consult_id: &str,
        expected_epoch: i64,
        now: i64,
    ) -> ConsultStoreResult<PartitionPromotionOutcome>;
    fn create_partition_child(
        &self,
        input: &CreatePartitionChildInput,
        now: i64,
    ) -> ConsultStoreResult<PartitionCreateOutcome<PartitionChildRecord>>;
    fn record_partition_assessment(
        &self,
        child_consult_id: &str,
        assessment: &BuiltPartitionAssessment,
        now: i64,
    ) -> ConsultStoreResult<WriteOnceOutcome<PartitionAssessmentRecord>>;
    fn list_partition_children(
        &self,
        parent_consult_id: &str,
    ) -> ConsultStoreResult<Vec<PartitionChildRecord>>;
    fn get_partition_assessment(
        &self,
        child_consult_id: &str,
    ) -> ConsultStoreResult<Option<PartitionAssessmentRecord>>;
    fn count_active_leaves(&self, parent_consult_id: &str) -> ConsultStoreResult<usize>;
    /// Terminalize without a parent-wake intent. Partition children use this so
    /// only the parent consult notifies the original caller.
    fn terminalize_consult_silent(
        &self,
        consult_id: &str,
        expected_phase: ConsultPhase,
        expected_epoch: i64,
        terminal_phase: ConsultPhase,
        terminal_reason: &str,
        now: i64,
    ) -> ConsultStoreResult<ConsultCasOutcome>;
    fn record_member_verdict(
        &self,
        attempt_id: &str,
        member_key: &str,
        verdict_json: &str,
        ingest_flags_json: &str,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<()>>;
    fn record_synthesis_result(
        &self,
        attempt_id: &str,
        result_json: &str,
        mechanical: bool,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<()>>;
    /// Bank the partition-parent rollup without reserving an LLM synthesis attempt.
    /// The mechanical cross-partition aggregation is authoritative; an optional
    /// narrative LLM pass may enrich it later.
    fn bank_partition_parent_synthesis(
        &self,
        consult_id: &str,
        expected_epoch: i64,
        result_json: &str,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<()>>;
    /// Bank the completed panel's mechanical verdict when the explicit aggregator
    /// pin is refused before a synthesis attempt can be prepared.
    fn bank_pin_refused_synthesis(
        &self,
        consult_id: &str,
        expected_epoch: i64,
        result_json: &str,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<()>>;
    fn record_passthrough_synthesis(
        &self,
        consult_id: &str,
        expected_epoch: i64,
        member_attempt_id: &str,
        result_json: &str,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<SynthesisResultRecord>>;
    fn force_final_synthesis(
        &self,
        consult_id: &str,
        fence: VerdictFence,
        now: i64,
    ) -> ConsultStoreResult<ConsultCasOutcome>;

    fn observe_evidence_tool_call(
        &self,
        attempt_id: &str,
        tool_call_key: &str,
        now: i64,
    ) -> ConsultStoreResult<bool>;
    fn settle_evidence_tool_call(
        &self,
        attempt_id: &str,
        tool_call_key: &str,
        outcome: &str,
        now: i64,
    ) -> ConsultStoreResult<bool>;
    fn append_evidence_staging(
        &self,
        attempt_id: &str,
        tool_call_key: &str,
        unit_json: &str,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<WriteOnceOutcome<StagedEvidenceRecord>>>;
    fn list_evidence_staging(
        &self,
        attempt_id: &str,
    ) -> ConsultStoreResult<Vec<StagedEvidenceRecord>>;
    fn promote_evidence(
        &self,
        attempt_id: &str,
        producer_key: &str,
        now: i64,
    ) -> ConsultStoreResult<PromotionOutcome>;
    fn settle_deterministic_request(
        &self,
        consult_id: &str,
        round: i64,
        request_key: &str,
        drafts: &[EvidenceDraft],
        now: i64,
    ) -> ConsultStoreResult<PromotionOutcome>;
    fn fail_request_execution(
        &self,
        consult_id: &str,
        round: i64,
        request_key: &str,
        error_json: &str,
        now: i64,
    ) -> ConsultStoreResult<bool>;
    fn list_consult_evidence(
        &self,
        consult_id: &str,
        watermark: Option<i64>,
    ) -> ConsultStoreResult<Vec<EvidenceRecord>>;
    /// Copy a source's durable evidence pack into a newly promoted spec campaign
    /// only while its pin is the supplied current repository head.
    fn reuse_consult_evidence(
        &self,
        source_consult_id: &str,
        target_consult_id: &str,
        expected_head_sha: &str,
        now: i64,
    ) -> ConsultStoreResult<bool>;

    fn terminalize_consult_with_intents(
        &self,
        consult_id: &str,
        expected_phase: ConsultPhase,
        expected_epoch: i64,
        terminal_phase: ConsultPhase,
        terminal_reason: &str,
        notify: &TerminalNotifyIntent,
        now: i64,
    ) -> ConsultStoreResult<ConsultCasOutcome>;
    fn list_due_attempts(
        &self,
        consult_id: &str,
        now: i64,
        limit: usize,
    ) -> ConsultStoreResult<Vec<LlmAttemptRecord>>;
    fn list_open_gather_attempts(&self) -> ConsultStoreResult<Vec<LlmAttemptRecord>>;
    /// The earliest `next_action_at` among live attempts (prepared, sent, canceling),
    /// so the recovery owner can sleep until the next attempt is due instead of its
    /// backstop: a reply that Broca finished seconds ago otherwise waits minutes.
    fn earliest_live_llm_attempt_action_at(&self) -> ConsultStoreResult<Option<i64>>;
    fn list_recovery_page(&self, now: i64, limit: usize) -> ConsultStoreResult<RecoveryPage>;
    /// Return a cyclic page beginning after the prior consult id so a fixed per-tick budget cannot
    /// starve consults that sort behind continuously active work.
    fn list_recovery_page_after(
        &self,
        now: i64,
        limit: usize,
        after_consult_id: Option<&str>,
    ) -> ConsultStoreResult<RecoveryPage>;
    /// Find member attempts whose consult terminalized recently after their outcome was unknown.
    fn list_late_verdict_recovery_candidates(
        &self,
        now: i64,
        limit: usize,
    ) -> ConsultStoreResult<Vec<LlmAttemptRecord>>;
    /// Claim one due late-verdict probe. An expired claim can be taken again.
    fn claim_late_verdict_recovery(&self, attempt_id: &str, now: i64) -> ConsultStoreResult<bool>;
    /// Finish a claimed late-verdict probe without changing the consult lifecycle phase.
    fn finish_late_verdict_recovery(
        &self,
        attempt_id: &str,
        status: &str,
        now: i64,
    ) -> ConsultStoreResult<bool>;
}
