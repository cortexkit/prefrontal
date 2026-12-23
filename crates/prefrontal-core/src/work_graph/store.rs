//! The work-graph store TRAIT (pure; the SQLite impl lives in prefrontal-core-store).
//! Mirrors `prefrontal-routing-core::RouteStateStore`: the domain contract is defined
//! here so the core stays rusqlite-free and a postgres backend is a clean sibling.

use std::collections::BTreeMap;

use super::types::{
    CampaignWorkItem, ClaimDispatchInput, ClaimDispatchSuccessorInput, ClaimResult,
    CreateWorkItemInput, DispatchFailureOutcome, MintGraphInput, MintGraphResult,
    RearmContinuation, RearmSliceInput, RearmSliceOutcome, RescoreWorkItemInput,
    RestampWorkItemInput, RestampWorkItemOutcome, SettleWorkItemInput, SettleWorkItemOutcome,
    SliceWorkerDemand, StampMergedInput, WorkDispatchIntent, WorkEpicFailure, WorkItemDepRecord,
    WorkItemDepType, WorkItemRecord, WorkItemStatus, WorkScoreCorrection, WorkSettlementContext,
    WorkStampCorrection,
};

/// A domain-level store error (the backend stringifies its driver error into this).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkGraphStoreError(pub String);

impl std::fmt::Display for WorkGraphStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "work-graph store: {}", self.0)
    }
}

impl std::error::Error for WorkGraphStoreError {}

pub type WorkGraphStoreResult<T> = Result<T, WorkGraphStoreError>;

/// Child-status rollup for an epic (computed when read; no count is stored).
/// `by_status` keys are the `WorkItemStatus` wire strings; a BTreeMap keeps the
/// output deterministic (the TS object enumerates all five statuses).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildRollup {
    pub total: i64,
    pub by_status: BTreeMap<String, i64>,
}

/// The work-graph domain contract.
pub trait WorkGraphStore {
    fn create_item(&self, input: &CreateWorkItemInput) -> WorkGraphStoreResult<WorkItemRecord>;
    fn get_item(&self, item_id: &str) -> WorkGraphStoreResult<Option<WorkItemRecord>>;
    fn list_items(
        &self,
        status: Option<WorkItemStatus>,
    ) -> WorkGraphStoreResult<Vec<WorkItemRecord>>;
    fn children(&self, parent_id: &str) -> WorkGraphStoreResult<Vec<WorkItemRecord>>;

    /// List the work items minted for one campaign (epic, slices, verify
    /// leaves, epic-close) at the newest minted revision. Read-only projection
    /// helper; the store resolves the revision internally because the consult
    /// row's round does not track the mint revision for campaigns.
    fn list_campaign_items(&self, campaign_id: &str)
        -> WorkGraphStoreResult<Vec<CampaignWorkItem>>;

    /// Fetch the dispatch intent row for a slice work item, if any.
    fn get_dispatch_intent_for_item(
        &self,
        item_id: &str,
    ) -> WorkGraphStoreResult<Option<WorkDispatchIntent>>;

    fn add_dep(
        &self,
        from_id: &str,
        to_id: &str,
        dep_type: WorkItemDepType,
    ) -> WorkGraphStoreResult<WorkItemDepRecord>;
    /// Incoming edges: deps where this item is the target (its blockers etc.).
    fn deps(&self, to_id: &str) -> WorkGraphStoreResult<Vec<WorkItemDepRecord>>;
    /// Outgoing edges: deps where this item is the source (what it blocks etc.).
    fn deps_from(&self, from_id: &str) -> WorkGraphStoreResult<Vec<WorkItemDepRecord>>;

    fn child_rollup(&self, parent_id: &str) -> WorkGraphStoreResult<ChildRollup>;

    fn list_ready(&self) -> WorkGraphStoreResult<Vec<WorkItemRecord>>;
    /// List ready rows from one minted campaign revision without materializing
    /// unrelated ready work from the global ledger.
    fn list_ready_for_campaign(
        &self,
        campaign_id: &str,
        campaign_revision: i64,
    ) -> WorkGraphStoreResult<Vec<WorkItemRecord>>;
    fn is_ready(&self, item_id: &str) -> WorkGraphStoreResult<bool>;

    /// Atomically claim a ready leaf for a worker. `leaf_claimer` (e.g. a mason) is
    /// rejected on an epic. Exactly one of two racers wins.
    fn claim(
        &self,
        item_id: &str,
        worker: &str,
        leaf_claimer: bool,
    ) -> WorkGraphStoreResult<ClaimResult>;

    fn set_status(&self, item_id: &str, status: WorkItemStatus) -> WorkGraphStoreResult<()>;

    /// Atomically materialize every campaign-owned graph row and edge.
    fn mint_graph(&self, input: &MintGraphInput) -> WorkGraphStoreResult<MintGraphResult>;
    fn close_epic(
        &self,
        epic_id: &str,
        cancellation_waivers: &[String],
    ) -> WorkGraphStoreResult<()>;
    /// Cancel the target's campaign cascade and return only rows whose status changed.
    /// An empty vector is an honest already-terminal no-op.
    fn cancel_campaign_item(&self, item_id: &str) -> WorkGraphStoreResult<Vec<String>>;
    /// Reopen one strike-cancelled campaign slice and retire its failed attempt era.
    fn rearm_slice(&self, input: &RearmSliceInput) -> WorkGraphStoreResult<RearmSliceOutcome>;
    /// Return the item named by an existing re-arm receipt without changing it.
    fn rearm_receipt_item(&self, idempotency_key: &str) -> WorkGraphStoreResult<Option<String>>;
    /// Re-arm with caller-supplied continuation data, preserved on idempotent replay.
    fn rearm_slice_continuing(
        &self,
        input: &RearmSliceInput,
        continuation: &RearmContinuation,
    ) -> WorkGraphStoreResult<RearmSliceOutcome> {
        self.rearm_slice_with_demand(input, continuation, &SliceWorkerDemand::default())
    }
    /// Record demand overrides in the same transaction that makes the slice ready.
    fn rearm_slice_with_demand(
        &self,
        input: &RearmSliceInput,
        continuation: &RearmContinuation,
        demand: &SliceWorkerDemand,
    ) -> WorkGraphStoreResult<RearmSliceOutcome>;
    /// Read the continuation recorded on one specific re-arm of the slice that
    /// started it (identified by its re-arm time).
    /// Returns `None` for dependents restored by another slice's re-arm, or when
    /// the re-arm record's `continue_from` and `addendum` are both NULL.
    fn rearm_continuation(
        &self,
        item_id: &str,
        rearm_at: i64,
    ) -> WorkGraphStoreResult<Option<RearmContinuation>>;
    fn stamp_merged(&self, input: &StampMergedInput) -> WorkGraphStoreResult<()>;
    /// Resolve the latest delivery under review. An empty failed latest attempt
    /// falls back to a sole earlier commit delivery, or requires an explicit choice
    /// if multiple earlier executions delivered.
    fn review_execution(
        &self,
        item_id: &str,
        execution_id: Option<&str>,
    ) -> WorkGraphStoreResult<Option<String>>;
    /// Read all local data needed to verify a settlement before the transaction begins.
    /// Accepts an item ID or an execution ID to disambiguate multiple deliveries.
    fn settlement_context(&self, item_id: &str) -> WorkGraphStoreResult<WorkSettlementContext>;
    /// Return a recorded settlement only for the item's current completed generation.
    fn completed_settlement(
        &self,
        item_id: &str,
        generation: Option<i64>,
    ) -> WorkGraphStoreResult<Option<SettleWorkItemOutcome>>;
    /// The newest recorded settlement of a completed item, whatever its generation.
    /// `work show` reads it to say whether the accepted delivery was integrated.
    fn latest_settlement(
        &self,
        item_id: &str,
    ) -> WorkGraphStoreResult<Option<SettleWorkItemOutcome>>;
    /// Atomically finalize the linked terminal task, stamp the merge, and advance the graph.
    fn settle_work_item(
        &self,
        input: &SettleWorkItemInput,
    ) -> WorkGraphStoreResult<SettleWorkItemOutcome>;
    /// Correct an existing stamp while preserving an append-only audit row.
    fn restamp_work_item(
        &self,
        input: &RestampWorkItemInput,
    ) -> WorkGraphStoreResult<RestampWorkItemOutcome>;
    fn list_work_stamp_corrections(
        &self,
        item_id: &str,
    ) -> WorkGraphStoreResult<Vec<WorkStampCorrection>>;
    /// Correct the current evaluation while retaining the original review and an audit row.
    fn rescore_work_item(
        &self,
        input: &RescoreWorkItemInput,
    ) -> WorkGraphStoreResult<WorkScoreCorrection>;
    fn list_work_score_corrections(
        &self,
        item_id: &str,
    ) -> WorkGraphStoreResult<Vec<WorkScoreCorrection>>;
    fn claim_dispatch(
        &self,
        input: &ClaimDispatchInput,
    ) -> WorkGraphStoreResult<WorkDispatchIntent>;
    /// Claim a retry only after the immediately preceding attempt has been durably
    /// marked failed. The store derives the successor task ID from the complete
    /// successor intent identity and enforces the ordinal cap.
    fn claim_dispatch_successor(
        &self,
        input: &ClaimDispatchSuccessorInput,
    ) -> WorkGraphStoreResult<WorkDispatchIntent>;
    fn list_dispatch_attempts(
        &self,
        item_id: &str,
        revision: i64,
    ) -> WorkGraphStoreResult<Vec<WorkDispatchIntent>>;
    /// CAS a terminal-bad task into a failed dispatch attempt. Attempts 1 and 2
    /// rearm an eligible slice; attempt 3 cancels it and records one epic failure.
    fn reconcile_dispatch_failure(
        &self,
        intent_id: &str,
        background_task_id: &str,
        failure_reason: &str,
    ) -> WorkGraphStoreResult<DispatchFailureOutcome>;
    fn list_epic_failures(&self, campaign_id: &str) -> WorkGraphStoreResult<Vec<WorkEpicFailure>>;
    fn get_dispatch_intent(
        &self,
        intent_id: &str,
    ) -> WorkGraphStoreResult<Option<WorkDispatchIntent>>;
    /// Return durable retry registrations that process-local spec state must
    /// reconstruct after a module restart.
    fn list_unsettled_dispatch_intents(
        &self,
        campaign_id: &str,
    ) -> WorkGraphStoreResult<Vec<WorkDispatchIntent>>;
    /// Count one typed launch refusal while retaining the pending state that permits automatic
    /// recovery. A different code resets the count, so the result measures consecutive refusals.
    fn record_dispatch_launch_refusal(
        &self,
        intent_id: &str,
        code: &str,
    ) -> WorkGraphStoreResult<u32>;
    /// Clear a pending launch-refusal streak after a transient outcome or successful launch.
    fn clear_dispatch_launch_refusal(&self, intent_id: &str) -> WorkGraphStoreResult<()>;
    fn mark_dispatch_launched(&self, intent_id: &str) -> WorkGraphStoreResult<()>;
    /// Settle a campaign leaf only after manager.finalize has accepted its terminal task.
    /// Returns the owning campaign so the runtime can dispatch newly-ready dependents.
    fn settle_dispatch_accept(
        &self,
        background_task_id: &str,
    ) -> WorkGraphStoreResult<Option<String>>;

    fn link_execution(
        &self,
        work_item_id: &str,
        background_task_id: &str,
    ) -> WorkGraphStoreResult<()>;
    fn executions(&self, work_item_id: &str) -> WorkGraphStoreResult<Vec<String>>;
    /// The settlement generation of one execution: the ordinal of its live
    /// (unsuperseded) dispatch intent. Settlement fences on this value, not on
    /// the execution's position in the item's lifetime history: a rearm
    /// restarts ordinals at 1 while the history keeps every prior era, so the
    /// two diverge after the first rearm. `None` for an execution with no
    /// dispatch intent (a plain `work(run)` item), where position is the fence.
    fn execution_generation(
        &self,
        work_item_id: &str,
        background_task_id: &str,
    ) -> WorkGraphStoreResult<Option<i64>>;
    /// The completed execution whose delivery a work reader should review.
    fn delivery_execution_cursor(&self, work_item_id: &str)
        -> WorkGraphStoreResult<Option<String>>;
    /// The work item a background-task execution is linked to, if any. Completion
    /// wakes carry this so work-mode callers see the work-shaped id, not the bg_ id.
    fn work_item_for_execution(
        &self,
        background_task_id: &str,
    ) -> WorkGraphStoreResult<Option<String>>;
}
