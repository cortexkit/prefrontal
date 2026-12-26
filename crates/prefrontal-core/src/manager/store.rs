//! The manager task-ledger store TRAIT (pure; the SQLite impl lives in
//! prefrontal-core-store). It records a task at launch, binds its
//! host-minted session, advances lifecycle state, snapshots the result, and records
//! the finalize evaluation.
//!
//! The owner LEASE is the provider_registry (effects domain), NOT a task column;
//! parent NOTIFICATION is a notify_parent effect_intent, NOT an outbox table.

use super::task_record::{
    FinalizationIntentSpec, ManagerTaskRecord, RecordTaskEvaluationInput, RecordTaskInput,
    SnapshotTaskResultInput, TaskEvaluationRecord, TaskResultRecord,
};
use crate::work_graph::types::{CampaignDeliveryRejectionOutcome, SliceWorkerDemand};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagerStoreError(pub String);

/// Launch/store refusal token when a managed parent is already terminal or finalized.
pub const PARENT_TERMINAL_REFUSAL: &str = "parent_terminal";

impl ManagerStoreError {
    pub fn is_parent_terminal(&self) -> bool {
        self.0.contains(PARENT_TERMINAL_REFUSAL)
    }
}

impl std::fmt::Display for ManagerStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "manager store: {}", self.0)
    }
}

impl std::error::Error for ManagerStoreError {}

/// One outstanding parent-terminal child-cascade outbox row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TerminalChildCascade {
    pub parent_task_id: String,
    pub parent_session_id: String,
    pub created_at: i64,
}

/// The narrow child-task projection needed to drain a terminal cascade.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TerminalCascadeChild {
    pub background_task_id: String,
    pub task_state: Option<String>,
    pub status_snapshot: String,
    pub time_created: i64,
}

pub type ManagerStoreResult<T> = Result<T, ManagerStoreError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManagerTaskListStatus {
    All,
    Active,
    Terminal,
    NeedsResume,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManagerTaskListOrder {
    Newest,
    Oldest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ManagerTaskPageQuery {
    pub status: ManagerTaskListStatus,
    pub order: ManagerTaskListOrder,
    pub limit: usize,
    pub offset: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagerTaskPage {
    pub tasks: Vec<ManagerTaskRecord>,
    pub total_count: usize,
    pub limit: usize,
    pub offset: usize,
}

/// Durable negative proof that a completed row cannot be repaired from transcript or git evidence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletedDeliveryBackfillDisposition {
    Irreparable,
    /// The stored owner is no longer registered and the worktree directory is gone.
    OwnerPrunedIrreparable,
}

impl CompletedDeliveryBackfillDisposition {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Irreparable => "irreparable",
            Self::OwnerPrunedIrreparable => "owner_pruned_irreparable",
        }
    }
}

/// Durable directory and activity evidence for a primary session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrimarySessionEvidence {
    pub session_id: String,
    pub directory: String,
    pub last_activity_ms: i64,
}

/// A live child and its latest task or heartbeat clock, without its launch payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NonterminalChildRow {
    pub background_task_id: String,
    pub session_id: Option<String>,
    pub agent: Option<String>,
    pub progress_json: Option<String>,
    pub time_updated: i64,
}

/// Routing identities needed to move a live task off an unavailable provider.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderRecoveryTask {
    pub background_task_id: String,
    pub session_id: Option<String>,
}

/// One delivered work item that has not received a chair disposition or revision prompt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnreviewedDelivery {
    pub item_id: String,
    pub title: String,
    pub delivered_at: i64,
    pub age_ms: i64,
    /// Retained launch metadata lets the runtime classify branch reachability without
    /// making the SQLite store execute repository commands.
    pub worktree_json: Option<String>,
    /// The run failed without declaring a delivery. It is listed so commits it left on its task
    /// branch are not mistaken for an idle slot; callers drop it when the branch has none.
    pub failed_undeclared: bool,
}

/// Project-scoped read used by reminder surfaces. Implementations must fail closed on
/// missing ownership so one project can never observe another project's deliveries.
pub trait UnreviewedDeliveryStore {
    fn list_unreviewed_deliveries(
        &self,
        caller_directory: &str,
        older_than_ms: i64,
        now: i64,
    ) -> ManagerStoreResult<Vec<UnreviewedDelivery>>;
}

/// A newly observed busy-to-idle transition for a board-owning session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BoardIdleTransition {
    pub previous_idle_at: Option<i64>,
    pub idle_at: i64,
}

/// The result of a CAS-guarded state write (optimistic concurrency on row_version).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskCasOutcome {
    /// The write applied; the new row_version is returned.
    Applied { row_version: i64 },
    /// The expected row_version did not match (a concurrent write won); the caller
    /// re-reads and retries. Never silently clobbers.
    Lost,
}

/// The result of a CAS-guarded worktree-field write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorktreeCasOutcome {
    /// The worktree write applied; the incremented worktree version is returned.
    Applied { new_version: i64 },
    /// A newer worktree write won; callers must re-read before making a decision.
    Lost { current: i64 },
}

/// The durable lifecycle states of a pre-warmed pool slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorktreePoolState {
    Reserved,
    Filling,
    Ready,
    Acquiring,
    Consumed,
    Stale,
    TearingDown,
    Quarantined,
    QuarantinedPendingGuard,
}

impl WorktreePoolState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Reserved => "reserved",
            Self::Filling => "filling",
            Self::Ready => "ready",
            Self::Acquiring => "acquiring",
            Self::Consumed => "consumed",
            Self::Stale => "stale",
            Self::TearingDown => "tearing_down",
            Self::Quarantined => "quarantined",
            Self::QuarantinedPendingGuard => "quarantined_pending_guard",
        }
    }
}

impl std::str::FromStr for WorktreePoolState {
    type Err = ManagerStoreError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "reserved" => Ok(Self::Reserved),
            "filling" => Ok(Self::Filling),
            "ready" => Ok(Self::Ready),
            "acquiring" => Ok(Self::Acquiring),
            "consumed" => Ok(Self::Consumed),
            "stale" => Ok(Self::Stale),
            "tearing_down" => Ok(Self::TearingDown),
            "quarantined" => Ok(Self::Quarantined),
            "quarantined_pending_guard" => Ok(Self::QuarantinedPendingGuard),
            other => Err(ManagerStoreError(format!(
                "unknown worktree pool state: {other}"
            ))),
        }
    }
}

/// One repository that has launched an unreclaimed worktree task, with the first-seen
/// finalized flag and `time_updated` used to order refill candidates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorktreePoolCandidateRepo {
    pub repo_root: String,
    pub finalized: bool,
    pub time_updated: i64,
}

/// One repository with its most recent worktree task launch, used to rank warm pool slots.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorktreePoolRecentLaunchRepo {
    pub repo_root: String,
    pub last_launched_at: i64,
}

/// The identity and parent spool needed to remove an aged finalized task output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskOutputPruneCandidate {
    pub background_task_id: String,
    pub parent_directory: String,
}

/// Ownership and hydration checks do not need a task's launch payloads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorktreeOwner {
    pub background_task_id: String,
    pub task_state: Option<String>,
    pub status_snapshot: String,
    pub worktree_json: Option<String>,
}

impl WorktreeOwner {
    pub fn into_task_record(self) -> ManagerTaskRecord {
        ManagerTaskRecord {
            background_task_id: self.background_task_id,
            task_state: self.task_state,
            status_snapshot: self.status_snapshot,
            worktree_json: self.worktree_json,
            ..Default::default()
        }
    }
}

/// Fields the ten-minute worktree reclaim pass reads from a finalized row.
/// Launch payloads (`prompt`, `routing_json`, `initial_prompt_json`) are omitted so
/// the cadence does not materialize them only to discard already-cleaned rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorktreeReclaimCandidate {
    pub background_task_id: String,
    pub session_id: Option<String>,
    pub task_state: Option<String>,
    pub status_snapshot: String,
    pub terminal_reason: Option<String>,
    pub worktree_json: Option<String>,
    pub worktree_version: i64,
    pub finalized_at: Option<i64>,
    pub time_updated: i64,
    pub completed_at: Option<i64>,
}

impl WorktreeReclaimCandidate {
    /// Rebuild the task-shaped record reclaim already consumes, leaving unused
    /// launch-payload columns empty.
    pub fn into_task_record(self) -> ManagerTaskRecord {
        ManagerTaskRecord {
            background_task_id: self.background_task_id,
            session_id: self.session_id,
            task_state: self.task_state,
            status_snapshot: self.status_snapshot,
            terminal_reason: self.terminal_reason,
            worktree_json: self.worktree_json,
            worktree_version: self.worktree_version,
            finalized_at: self.finalized_at,
            time_updated: self.time_updated,
            completed_at: self.completed_at,
            ..Default::default()
        }
    }
}

impl From<WorktreeReclaimCandidate> for ManagerTaskRecord {
    fn from(candidate: WorktreeReclaimCandidate) -> Self {
        candidate.into_task_record()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorktreePoolRecord {
    pub pool_id: i64,
    pub repo_root: String,
    /// Legacy single-root slots have no owner or checkout binding.
    pub project_id: Option<String>,
    pub execution_binding_json: Option<String>,
    pub path: String,
    pub branch: String,
    pub state: WorktreePoolState,
    pub head_sha_at_fill: Option<String>,
    pub hydration_config_digest: Option<String>,
    pub fill_attempt_token: String,
    pub acquire_intent_json: Option<String>,
    pub created_at: i64,
    pub last_verified_at: Option<i64>,
    pub row_version: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReservedWorktreePoolSlot {
    pub pool_id: i64,
    pub path: String,
    pub branch: String,
    pub fill_attempt_token: String,
    pub row_version: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorktreePoolCasOutcome {
    Applied { row_version: i64 },
    Lost { current: Option<i64> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorktreePoolAdoptionOutcome {
    Applied {
        task_worktree_version: i64,
        pool_row_version: i64,
    },
    Lost {
        task_worktree_version: Option<i64>,
        pool_row_version: Option<i64>,
    },
}

/// Final action to apply when the race-closing finalize latch wins.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FinalizeDisposition {
    Accept,
    Reject {
        notes: String,
        /// What the owner who rejects the delivery asks of the slice's next run;
        /// a missing `iq` then asks for more than the rejected run did. `None` when
        /// core itself closes the task, which says nothing about its model.
        demand: Option<SliceWorkerDemand>,
    },
    Discard,
    Cancel,
}

/// Outcome of `mark_finalized_if_terminal` (the race-closing finalize latch).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FinalizeLatchOutcome {
    /// This call stamped `finalized_at` (the task was terminal + unfinalized).
    Latched,
    /// `finalized_at` was already set: a prior close-out won.
    AlreadyFinalized,
    /// The task is no longer terminal (a `background_prompt` follow-up revived it); the caller
    /// must NOT finalize and should report `task_active`.
    TaskActive,
    /// A follow-up replaced the reviewed run and already reached a terminal state.
    RunChanged,
}

/// The latch result includes any campaign transition committed with finalization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinalizeLatchResult {
    pub outcome: FinalizeLatchOutcome,
    pub rejection: Option<CampaignDeliveryRejectionOutcome>,
    /// Discarding the current delivery reopened its slice for another dispatch.
    pub slice_reopened: bool,
    /// The `iq` (reasoning demand) a rejected campaign slice asks for when it runs again.
    pub next_slice_iq: Option<i64>,
}

impl FinalizeLatchResult {
    pub fn new(outcome: FinalizeLatchOutcome) -> Self {
        Self {
            outcome,
            rejection: None,
            slice_reopened: false,
            next_slice_iq: None,
        }
    }
}

/// The manager task-ledger contract.
pub trait ManagerTaskStore {
    /// SET-ONLY cadence gate. Once true, a later false/absent config push must not disable it;
    /// only a deliberate database reset clears it.
    fn set_cadence_silence_loops_enabled(&self, now: i64) -> ManagerStoreResult<()>;
    fn cadence_silence_loops_enabled(&self) -> ManagerStoreResult<bool>;

    /// Record primary-session evidence without moving the activity clock backward.
    fn upsert_primary_session_evidence(
        &self,
        session_id: &str,
        directory: &str,
        last_activity_ms: i64,
    ) -> ManagerStoreResult<PrimarySessionEvidence>;
    fn touch_primary_session_activity(
        &self,
        session_id: &str,
        last_activity_ms: i64,
    ) -> ManagerStoreResult<bool>;
    fn list_primary_session_evidence(&self) -> ManagerStoreResult<Vec<PrimarySessionEvidence>>;
    /// Atomically claim one reasoning-only stop nudge inside the rolling per-session cap.
    /// The durable effect intent remains the permanent per-message dedup anchor.
    fn claim_reasoning_stop_nudge(
        &self,
        session_id: &str,
        message_id: &str,
        now: i64,
        window_ms: i64,
        max_per_window: i64,
    ) -> ManagerStoreResult<bool>;
    /// Release a rate-window claim when dispatch never records or sends its effect.
    fn release_reasoning_stop_nudge(
        &self,
        session_id: &str,
        message_id: &str,
    ) -> ManagerStoreResult<()>;
    fn prune_primary_session_evidence(&self, activity_cutoff_ms: i64) -> ManagerStoreResult<usize>;

    /// Record one sampled busy/idle state and return a transition only when the sample changes
    /// from busy to idle. The transition clocks survive module restarts.
    fn observe_board_idle(
        &self,
        session_id: &str,
        is_idle: bool,
        observed_at: i64,
    ) -> ManagerStoreResult<Option<BoardIdleTransition>>;

    /// Record a freshly launched task as `recovery_state='live'`, the given
    /// `task_state`/`status_snapshot`. Fails if `background_task_id` already exists.
    fn record_task(
        &self,
        input: &RecordTaskInput,
        now: i64,
    ) -> ManagerStoreResult<ManagerTaskRecord>;

    fn get_task(&self, background_task_id: &str) -> ManagerStoreResult<Option<ManagerTaskRecord>>;
    /// Read the durable worktree reclaim timestamp without loading the task's full launch record.
    fn worktree_reclaimed_at(&self, background_task_id: &str) -> ManagerStoreResult<Option<i64>>;
    fn get_task_by_session(
        &self,
        session_id: &str,
    ) -> ManagerStoreResult<Option<ManagerTaskRecord>>;
    fn list_tasks_by_session_ids(
        &self,
        session_ids: &[String],
    ) -> ManagerStoreResult<Vec<ManagerTaskRecord>>;
    fn list_tasks_by_ids(&self, task_ids: &[String]) -> ManagerStoreResult<Vec<ManagerTaskRecord>>;

    /// Prompts waiting for model capacity before restarting an existing worker session.
    /// Includes completed executions, which the ordinary active-task recovery scan omits.
    fn list_slot_prompt_tasks(&self) -> ManagerStoreResult<Vec<ManagerTaskRecord>>;
    /// Update scheduler-owned send data without replacing observer progress. A stale
    /// task snapshot cannot replace newer queue data or resurrect a cleared request.
    fn update_slot_prompt(
        &self,
        task_id: &str,
        payload: Option<&str>,
        expected_row_version: i64,
        now: i64,
    ) -> ManagerStoreResult<TaskCasOutcome>;
    /// Drop a queued revival without changing the previous run's delivery. Bumps the row
    /// version so a preflight holding an older snapshot cannot claim the cancelled prompt.
    fn clear_slot_prompt(
        &self,
        task_id: &str,
        effect_id: Option<&str>,
        now: i64,
    ) -> ManagerStoreResult<bool>;

    /// Tasks owned by one provider (the affinity read; an owner_unknown task has a
    /// stale/absent provider row: the caller decides, this just filters by column).
    fn list_tasks_by_owner(
        &self,
        owner_provider_id: &str,
    ) -> ManagerStoreResult<Vec<ManagerTaskRecord>>;

    /// Same live-set predicate as `list_non_terminal_tasks`, without launch payloads.
    fn list_task_owners_for_provider_recovery(&self) -> ManagerStoreResult<Vec<String>>;

    /// Owner tasks in creation order, excluding only recognized terminal task states.
    /// NULL and unknown states remain eligible regardless of `recovery_state`.
    fn list_provider_recovery_tasks(
        &self,
        owner_provider_id: &str,
    ) -> ManagerStoreResult<Vec<ProviderRecoveryTask>>;

    /// Whether the provider owns any task eligible for provider recovery.
    fn has_provider_recovery_tasks(&self, owner_provider_id: &str) -> ManagerStoreResult<bool>;

    /// Every task, terminal or not, whose row moved at or after `since_ms` (host-wide;
    /// the correlation read behind a worker's failure wake, where an earlier victim of the
    /// same provider hang may already be terminal).
    fn list_tasks_updated_since(&self, since_ms: i64)
        -> ManagerStoreResult<Vec<ManagerTaskRecord>>;

    /// Re-home a task's provider affinity from a PROVEN-DEAD provider to its live successor:
    /// rewrites `owner_provider_id` and/or `parent_provider_id` wherever they equal `from`
    /// (each column independently: a child owned by the dead provider whose parent lives
    /// elsewhere rewrites only the owner). Applies only while the task is non-terminal and
    /// still references `from` (a concurrent terminalize/re-home makes this a no-op). Bumps
    /// row_version (concurrent CAS holders re-read). Returns whether a row changed.
    fn rehome_task_provider(
        &self,
        background_task_id: &str,
        from_provider: &str,
        to_provider: &str,
        now: i64,
    ) -> ManagerStoreResult<bool>;
    /// Re-point a task's provider affinity for a REVIVAL prompt (resume/follow-up), terminal
    /// states included. The background dead-owner re-home pass deliberately skips terminal rows
    /// and the provider GC prunes a dead provider once only terminal tasks reference it, so a
    /// terminal task's recorded owner can be permanently unresolvable, and a prompt routed
    /// through it parks on status_unconfirmed forever. This rewrite is the point-of-use heal:
    /// sets `owner_provider_id` (and `parent_provider_id` when `rewrite_parent`), bumps
    /// row_version (concurrent CAS holders re-read). Never touches finalized rows.
    fn rehome_prompt_affinity(
        &self,
        background_task_id: &str,
        to_provider: &str,
        rewrite_parent: bool,
        now: i64,
    ) -> ManagerStoreResult<bool>;
    /// Tasks for one parent session (the per-parent notify serialization + listing).
    fn list_tasks_by_parent(
        &self,
        parent_session_id: &str,
    ) -> ManagerStoreResult<Vec<ManagerTaskRecord>>;
    /// Whether any direct child of the session is still live (not terminal by recovery state
    /// or task state). An existence answer for the board staleness gate, which must not
    /// materialise the children to learn it.
    fn has_nonterminal_children(&self, parent_session_id: &str) -> ManagerStoreResult<bool>;
    fn list_nonterminal_children(
        &self,
        parent_session_id: &str,
    ) -> ManagerStoreResult<Vec<NonterminalChildRow>>;
    /// A filtered page for the bounded list wire operation. Filtering is applied before
    /// limit/offset; the legacy unpaged method remains available to runtime recovery callers.
    fn list_tasks_by_parent_page(
        &self,
        parent_session_id: &str,
        query: ManagerTaskPageQuery,
    ) -> ManagerStoreResult<ManagerTaskPage>;

    /// All NON-TERMINAL tasks (recovery_state != 'terminal' AND task_state not a terminal
    /// state). The module-restart rehydration set: every task that was in-flight when the
    /// module last ran and must be reattached/re-queued/terminalized on boot.
    fn list_non_terminal_tasks(&self) -> ManagerStoreResult<Vec<ManagerTaskRecord>>;
    /// Bound running/starting rows whose durable manager-store clock is stale enough for the
    /// event-independent completion sweep. Rows are returned oldest-first so a persistent backlog
    /// makes deterministic progress across bounded cadence passes.
    fn list_stale_completion_sweep_candidates(
        &self,
        updated_before_or_at: i64,
        limit: usize,
    ) -> ManagerStoreResult<Vec<ManagerTaskRecord>>;
    /// List completed linked work executions whose result row is missing or whose result text lacks
    /// a valid tagged delivery block. Irreparable rows are durably excluded from the bounded batch.
    fn list_completed_work_missing_delivery(
        &self,
        limit: usize,
    ) -> ManagerStoreResult<Vec<ManagerTaskRecord>>;
    /// Permanently exclude a completed delivery row after both transcript and worktree evidence
    /// sources are proven absent.
    fn record_completed_delivery_backfill_irreparable(
        &self,
        background_task_id: &str,
        observed_at: i64,
    ) -> ManagerStoreResult<()>;
    /// Persist a durable backfill disposition so the same doomed row is not selected every pass.
    fn record_completed_delivery_backfill_disposition(
        &self,
        background_task_id: &str,
        disposition: CompletedDeliveryBackfillDisposition,
        observed_at: i64,
    ) -> ManagerStoreResult<()>;
    /// Every task that still has a worktree record and was never explicitly finalized:
    /// the candidate set for the inactivity reclaim pass (directory-only cleanup; the
    /// branch always survives).
    fn list_unfinalized_worktree_tasks(&self) -> ManagerStoreResult<Vec<ManagerTaskRecord>>;
    /// Paths currently owned by task worktree records, without loading the task launch payloads.
    /// Used by pool maintenance to protect task-owned directories from orphan cleanup.
    fn list_worktree_task_paths(&self) -> ManagerStoreResult<Vec<String>>;
    /// Finalized tasks keep their worktree record until directory and branch cleanup both complete.
    /// The reclaim cadence retries this set after process crashes and prior cleanup failures.
    fn list_finalized_worktree_tasks(&self) -> ManagerStoreResult<Vec<ManagerTaskRecord>>;
    /// Unreclaimed worktree owners, unfinalized first, then finalized, each in
    /// update order. Backends can omit launch payloads from this projection.
    fn list_worktree_owners(&self) -> ManagerStoreResult<Vec<WorktreeOwner>> {
        let mut tasks = self.list_unfinalized_worktree_tasks()?;
        tasks.extend(self.list_finalized_worktree_tasks()?);
        Ok(tasks
            .into_iter()
            .map(|task| WorktreeOwner {
                background_task_id: task.background_task_id,
                task_state: task.task_state,
                status_snapshot: task.status_snapshot,
                worktree_json: task.worktree_json,
            })
            .collect())
    }
    /// Finalized, unreclaimed worktree rows that do not yet have an integer
    /// `cleanupCompletedAt`, oldest `time_updated` first. Reclaim uses this instead of
    /// loading every finalized worktree task row (including already-cleaned ones).
    fn list_worktree_reclaim_candidates(&self)
        -> ManagerStoreResult<Vec<WorktreeReclaimCandidate>>;
    /// Terminal output files stay available for review until finalization, then age out
    /// on the same cadence that reclaims finalized worktrees.
    fn list_task_output_prune_candidates(
        &self,
        finalized_before: i64,
        limit: usize,
    ) -> ManagerStoreResult<Vec<TaskOutputPruneCandidate>>;
    /// Mark a task's output file as reclaimed (deleted, or already absent) so the
    /// next prune pass selects past it. A failed removal is not recorded and
    /// stays a candidate.
    fn record_task_output_reclaimed(
        &self,
        background_task_id: &str,
        now: i64,
    ) -> ManagerStoreResult<()>;
    /// Distinct repository roots that have launched unreclaimed worktree tasks, unfinalized
    /// first and then by `time_updated`. Pool refill uses this instead of loading every
    /// worktree task row just to dedupe `repo_root`.
    fn list_worktree_pool_candidate_repos(
        &self,
    ) -> ManagerStoreResult<Vec<WorktreePoolCandidateRepo>>;

    /// Repository roots that launched a worktree task at or after `since_ms` (reclaimed or
    /// not), each with its most recent launch time, most recent first. The worktree pool keeps
    /// warm slots only for these repositories and prefers the most recently launched ones.
    fn list_worktree_pool_recent_launch_repos(
        &self,
        since_ms: i64,
    ) -> ManagerStoreResult<Vec<WorktreePoolRecentLaunchRepo>>;

    /// Reserve a never-reused pool slot and its path/branch names before touching git. The repo
    /// counter and this row are inserted atomically, so a crash cannot make a later fill reuse a
    /// name whose directory or branch may still exist.
    fn reserve_worktree_pool_slot(
        &self,
        repo_root: &str,
        path_prefix: &str,
        branch_prefix: &str,
        fill_attempt_token: &str,
        now: i64,
    ) -> ManagerStoreResult<ReservedWorktreePoolSlot>;
    /// Atomically reserve a slot owned by a project/root, optionally bound to its
    /// checkout incarnation and registration epoch.
    fn reserve_owned_worktree_pool_slot(
        &self,
        repo_root: &str,
        project_id: Option<&str>,
        execution_binding_json: Option<&str>,
        path_prefix: &str,
        branch_prefix: &str,
        fill_attempt_token: &str,
        now: i64,
    ) -> ManagerStoreResult<ReservedWorktreePoolSlot>;
    fn get_worktree_pool_slot(
        &self,
        pool_id: i64,
    ) -> ManagerStoreResult<Option<WorktreePoolRecord>>;
    fn list_worktree_pool_slots(
        &self,
        repo_root: Option<&str>,
    ) -> ManagerStoreResult<Vec<WorktreePoolRecord>>;
    fn transition_worktree_pool(
        &self,
        pool_id: i64,
        expected_row_version: i64,
        expected_state: WorktreePoolState,
        next_state: WorktreePoolState,
        now: i64,
    ) -> ManagerStoreResult<WorktreePoolCasOutcome>;
    fn publish_worktree_pool_ready(
        &self,
        pool_id: i64,
        expected_row_version: i64,
        fill_attempt_token: &str,
        head_sha_at_fill: &str,
        hydration_config_digest: &str,
        now: i64,
    ) -> ManagerStoreResult<WorktreePoolCasOutcome>;
    fn claim_worktree_pool_acquire(
        &self,
        pool_id: i64,
        expected_row_version: i64,
        acquire_intent_json: &str,
        now: i64,
    ) -> ManagerStoreResult<WorktreePoolCasOutcome>;
    fn adopt_worktree_pool_slot(
        &self,
        task_id: &str,
        expected_task_worktree_version: i64,
        planned_path: &str,
        full_materialized_worktree_json: &str,
        pool_id: i64,
        expected_pool_row_version: i64,
        now: i64,
    ) -> ManagerStoreResult<WorktreePoolAdoptionOutcome>;
    fn delete_worktree_pool_slot(
        &self,
        pool_id: i64,
        expected_row_version: i64,
        expected_state: WorktreePoolState,
    ) -> ManagerStoreResult<WorktreePoolCasOutcome>;
    fn record_worktree_pool_label_failure(
        &self,
        repo_root: &str,
        error: &str,
        now: i64,
    ) -> ManagerStoreResult<()>;
    fn worktree_pool_label_tombstone(
        &self,
        repo_root: &str,
    ) -> ManagerStoreResult<Option<(i64, Option<String>, i64)>>;

    /// Claim an eligible worktree reclaim before its directory is removed, so later sweeps do not
    /// rescan it. Branch metadata remains in `worktree_json` for finalization and rematerialization.
    /// The caller must claim the decision with the worktree version it read; a lost claim means the
    /// directory must not be removed.
    fn mark_worktree_reclaimed(
        &self,
        background_task_id: &str,
        expected_worktree_version: i64,
        reclaimed_at: i64,
    ) -> ManagerStoreResult<WorktreeCasOutcome>;

    /// Persist one pushed module-config payload (concurrency, worktrees) keyed by name.
    /// Plugin config pushes are otherwise in-memory only, so a module restart would revert
    /// to builtin defaults until some plugin instance reboots and re-pushes.
    fn save_module_config(&self, key: &str, value_json: &str, now: i64) -> ManagerStoreResult<()>;
    /// Load the last-pushed config payload for `key` (boot rehydration).
    fn load_module_config(&self, key: &str) -> ManagerStoreResult<Option<String>>;

    /// Bind the host-minted session id once create(-reconcile) resolves it. CAS on
    /// row_version so a stale writer cannot rebind. A NULL session_id row is the
    /// pre-create state.
    fn set_task_session(
        &self,
        background_task_id: &str,
        session_id: &str,
        expected_row_version: i64,
        now: i64,
    ) -> ManagerStoreResult<TaskCasOutcome>;

    /// Store substrate-private run metadata. This is not lifecycle-authoritative; it is the durable
    /// scratchpad a substrate consumer uses to make later effects (especially abort) idempotent after
    /// a module restart.
    fn set_task_substrate_run_json(
        &self,
        background_task_id: &str,
        substrate_run_json: Option<&str>,
        now: i64,
    ) -> ManagerStoreResult<()>;

    /// Advance the task's lifecycle (task_state + status_snapshot + optional
    /// recovery_state/terminal_reason/last_error/progress/timestamps), CAS-guarded.
    /// The state machine (task_state.rs) decides the transition; this just persists the
    /// decided next state.
    fn update_task_state(
        &self,
        background_task_id: &str,
        update: &TaskStateUpdate,
        expected_row_version: i64,
        now: i64,
    ) -> ManagerStoreResult<TaskCasOutcome>;

    /// Clear a recovered transport error only if the running row still carries the exact observed
    /// error and version. The handled episode remains in progress_json as forensic history.
    fn clear_task_last_error(
        &self,
        background_task_id: &str,
        expected_error: &str,
        expected_row_version: i64,
        now: i64,
    ) -> ManagerStoreResult<TaskCasOutcome>;

    /// CAS-update the routed model metadata for a terminal task before a follow-up revive. This is
    /// intentionally separate from `update_task_state`: `model_json`/`routing_json` are nullable
    /// payload columns and `update_task_state` uses COALESCE for lifecycle-only partial updates.
    fn set_task_model_and_routing(
        &self,
        background_task_id: &str,
        model_json: &str,
        routing_json: &str,
        expected_row_version: i64,
        now: i64,
    ) -> ManagerStoreResult<TaskCasOutcome>;

    /// CAS-update model_json, routing_json and initial_prompt_json.model on an
    /// unbound pending task with no started_at. The caller must exclude concurrent
    /// queue promotion while writing and claiming the start (ManagerRuntime holds
    /// its starts_in_flight and queued locks).
    fn rebind_queued_task(
        &self,
        background_task_id: &str,
        model_json: &str,
        routing_json: &str,
        expected_row_version: i64,
        now: i64,
    ) -> ManagerStoreResult<TaskCasOutcome>;

    /// CAS-update the routed model on a task that is still starting or running.
    /// A launch whose host could not resolve the selected model excludes that
    /// route and prompts the next candidate without first failing the task.
    /// Terminal rows stay on [`Self::set_task_model_and_routing`].
    fn set_live_task_model_and_routing(
        &self,
        background_task_id: &str,
        model_json: &str,
        routing_json: &str,
        expected_row_version: i64,
        now: i64,
    ) -> ManagerStoreResult<TaskCasOutcome>;

    /// ATOMIC completion claim: the running/starting→completing CAS that ALSO requires (in the SAME
    /// statement) that the task has NO active BLOCKING PARENT ask AND that no BLOCKING PARENT ask
    /// RESOLVED at-or-after the decision watermark. This closes BOTH TOCTOUs between a separate
    /// ask-store read and the CAS: (1) an ask RECORDED in the window (active-ask absence), and (2) an
    /// ask RESOLVED in the window (the resolved-ask watermark): a resolution that lands after the
    /// gate read its decision transcript (newest message = `decision_watermark`) but before this CAS
    /// is no longer "active", yet the child has not produced its post-answer turn, so completing here
    /// would drop the answer. The CAS applies only when the row is at `expected_row_version` AND no
    /// `ask_requests` row for the task is a blocking parent ask that is unanswered+uncanceled+not-
    /// auto-proceeded AND no blocking parent ask has
    /// MAX(answered_at, canceled_at, auto_proceeded_at) >= `decision_watermark`. Both predicates are
    /// scoped to `blocking = 1 AND recipient_kind = 'parent_session'` (a non-blocking / user ask does
    /// not block completion), `auto_proceeded_at` counts as a resolution (the default decision was
    /// delivered to the child like an answer → dropping it is data loss), and the watermark uses `>=`
    /// (an answer at EXACTLY the watermark ms is not yet consumed; the forward gate floor stays
    /// strict `>`). Returns `Lost` if the version moved, an active blocking ask exists, OR a blocking
    /// ask resolved at-or-after the watermark. (`ask_requests` and `manager_task` share the single
    /// store connection, so this is one atomic cross-table CAS.)
    fn claim_completing(
        &self,
        background_task_id: &str,
        update: &TaskStateUpdate,
        expected_row_version: i64,
        decision_watermark: i64,
        now: i64,
    ) -> ManagerStoreResult<TaskCasOutcome>;

    /// [`Self::claim_completing`] for a worker whose runner reported its run completed. A held
    /// worker ask whose answer is published but not yet acknowledged by the runner no longer
    /// blocks the claim, since no call in a completed run can still wait for it; an unanswered
    /// held ask still does.
    fn claim_completing_after_completed_run(
        &self,
        background_task_id: &str,
        update: &TaskStateUpdate,
        expected_row_version: i64,
        decision_watermark: i64,
        now: i64,
    ) -> ManagerStoreResult<TaskCasOutcome>;

    /// TERMINALIZE a task AND insert its required finalization side-effect intents in ONE
    /// transaction. The terminal `update_task_state` CAS (on
    /// `expected_row_version`) and the `effect_intent` inserts commit together, so a terminal
    /// row ALWAYS carries its durable notify/abort intents: a crash after the CAS cannot lose
    /// them. Intent inserts are idempotent on `effect_id` (`ON CONFLICT DO UPDATE` that RE-ARMS a
    /// retired superseded/not_sent row back to `sent_pending`, else leaves an in-flight/completed
    /// row untouched), so a recovery re-terminalize never duplicates or strands an intent.
    /// Returns `Lost` (and inserts NOTHING)
    /// if the CAS does not apply, so a finalize that lost the race writes no side effects.
    ///
    /// When `require_unbound` is true the CAS additionally requires `session_id IS NULL`: the
    /// UNBOUND-failure path (a create that never produced a session) builds NO abort intent, so
    /// if a concurrent reconcile binds a session between the caller's unbound read and this CAS,
    /// the terminal must LOSE (returns `Lost`): otherwise it would commit a terminal row with a
    /// bound live session but no abort intent (a leaked runner). The bind path then owns the row.
    fn terminalize_with_intents(
        &self,
        background_task_id: &str,
        update: &TaskStateUpdate,
        expected_row_version: i64,
        intents: &[FinalizationIntentSpec],
        require_unbound: bool,
        forbid_if_result: bool,
        now: i64,
    ) -> ManagerStoreResult<TaskCasOutcome>;

    /// Snapshot the (large) result text on completion. One row per task; WRITE-ONCE
    /// (insert-if-absent): an existing snapshot is NOT overwritten, so a recovery re-snapshot
    /// can never clobber a committed result.
    /// Write the result snapshot WHILE the task is `completing` (write-once). Returns
    /// `Ok(Some(..))` when the result was written or already present, `Ok(None)` when the task was
    /// NOT `completing` (a benign SKIP: recovery already terminalized it / the live finalizer lost
    /// the race), and `Err` only on a real store failure. Callers MUST distinguish `Ok(None)` (yield
    /// to the winner, do not retry) from `Err` (transient → leave `completing` for recovery).
    fn snapshot_result(
        &self,
        input: &SnapshotTaskResultInput,
    ) -> ManagerStoreResult<Option<TaskResultRecord>>;
    fn get_result(&self, background_task_id: &str) -> ManagerStoreResult<Option<TaskResultRecord>>;

    /// Add or repair a delivery record after the task is terminal. This is intentionally separate
    /// from completion-time snapshots: cancellation capture and bounded historical backfill both
    /// run after the completion claim is no longer writable through `snapshot_result`.
    fn record_terminal_delivery_result(
        &self,
        background_task_id: &str,
        result_text: &str,
        source_session_id: &str,
        now: i64,
    ) -> ManagerStoreResult<bool>;

    /// Record the finalize evaluation (accept/reject). One row per task.
    fn record_evaluation(
        &self,
        input: &RecordTaskEvaluationInput,
    ) -> ManagerStoreResult<TaskEvaluationRecord>;
    fn get_evaluation(
        &self,
        background_task_id: &str,
    ) -> ManagerStoreResult<Option<TaskEvaluationRecord>>;

    /// Stamp `finalized_at` (making the task unpromptable): the explicit accept/reject/discard
    /// close-out. First-writer-wins: returns `true` when it set the column (was NULL), `false` when
    /// the task was already finalized (so the caller reports `already_finalized` and does NOT
    /// re-schedule a worktree teardown). No row_version CAS: finalize is a one-way terminal latch.
    fn mark_finalized(
        &self,
        background_task_id: &str,
        finalized_at: i64,
    ) -> ManagerStoreResult<bool>;

    /// Stamp `finalized_at` ONLY while the task is still TERMINAL (the race-closing variant of
    /// `mark_finalized`). The plain `mark_finalized` checks only `finalized_at IS NULL`, so a
    /// `background_prompt` follow-up that flips `completed|error → running` between
    /// `finalize_precondition`'s read and the latch would be wrongly finalized mid-run. This CAS
    /// stamps only `WHERE finalized_at IS NULL AND task_state IN ('completed','error','cancelled',
    /// 'interrupt')`, so a concurrent revive makes it LOSE. The disposition controls the work graph
    /// transition in the same transaction: only acceptance publishes `done`; rejection returns its
    /// typed recovery outcome, while discard and cancel retire the dispatch intent negatively.
    fn mark_finalized_if_terminal(
        &self,
        background_task_id: &str,
        disposition: FinalizeDisposition,
        now: i64,
    ) -> ManagerStoreResult<FinalizeLatchResult>;

    /// FOLLOW-UP claim: atomically flip a TERMINAL task back to `running` for a `background_prompt`
    /// follow-up AND insert its `prompt_session` delivery intent, in ONE transaction (mirrors
    /// `terminalize_with_intents`). The CAS requires
    /// `task_state IN ('completed','error') AND finalized_at IS NULL AND session_id IS NOT NULL` on
    /// `expected_row_version` (a `cancelled` row whose terminal_reason is `circuit_breaker` also
    /// qualifies: the breaker once cancelled the tasks it stopped). On win it HARD-SETS (not COALESCE: `update_task_state` is all
    /// COALESCE and so CANNOT clear) the terminal fields to NULL (completed_at, terminal_reason,
    /// last_error, retain_until, memory_evicted_at), sets `started_at = now`, `recovery_state='live'`,
    /// `row_version + 1`, DELETEs the stale `manager_task_result` row (else `snapshot_result` is
    /// overwrite-only-if-null and the new run's result would be dropped), and inserts the prompt
    /// intent (`sent_pending`, idempotent on effect_id). The result DELETE is safe under this CAS: the
    /// task is leaving terminal, and the gate/recovery only read a result for a `completing` task.
    /// `Lost` (and writes NOTHING) if the CAS does not apply. Caller dispatches the recorded intent
    /// AFTER commit; NotSent/Terminal are owned by the reconcile loop.
    fn claim_follow_up(
        &self,
        background_task_id: &str,
        expected_row_version: i64,
        prompt_intent: &FinalizationIntentSpec,
        now: i64,
    ) -> ManagerStoreResult<TaskCasOutcome>;

    /// Replace a running worker's session, reset its substrate state, and record the
    /// new session's first prompt in one transaction. A lost row/session CAS writes
    /// nothing. Retire unsent prompts for the old session so recovery cannot revive it.
    fn replace_running_task_session(
        &self,
        background_task_id: &str,
        expected_row_version: i64,
        old_session_id: &str,
        substrate_run_json: &str,
        progress_json: &str,
        prompt_intent: &FinalizationIntentSpec,
        now: i64,
    ) -> ManagerStoreResult<TaskCasOutcome>;

    /// RESUME claim: atomically flip a DETACHED task with a live bound session back to `running` for
    /// a resume AND insert its `prompt_session` delivery intent, in ONE transaction. The CAS requires
    /// `task_state IN ('detached_running','detached_pending') AND session_id IS NOT NULL` on
    /// `expected_row_version` (the caller has already host-validated the session is alive). On win it
    /// sets `task_state='running'`, `recovery_state='live'`, `started_at = now`, `row_version + 1`, and
    /// inserts the prompt intent. No terminal-field clearing (a detached task is not terminal). `Lost`
    /// (writes NOTHING) if the CAS does not apply. Caller dispatches the recorded intent AFTER commit.
    fn claim_resume(
        &self,
        background_task_id: &str,
        expected_row_version: i64,
        prompt_intent: &FinalizationIntentSpec,
        now: i64,
    ) -> ManagerStoreResult<TaskCasOutcome>;

    /// Persist a serialized worktree record after hydration or revival. The worktree version is
    /// independent from row_version, so session binds and lifecycle transitions do not invalidate
    /// a captured worktree decision.
    /// An integer `cleanupCompletedAt` also records reclamation at that time in the same write;
    /// without that marker, the record owns a fresh checkout and clears an older reclaim time.
    fn set_worktree(
        &self,
        background_task_id: &str,
        worktree_json: &str,
        expected_worktree_version: i64,
        now: i64,
    ) -> ManagerStoreResult<WorktreeCasOutcome>;

    /// Mark a terminal worktree for cache rehydration before deleting its local
    /// build caches. Recheck the retention window against max(completed_at, time_updated) in the
    /// same write as the terminal-state, run-start and worktree-version predicates. Recent lifecycle movement
    /// must invalidate an earlier age check even when worktree_version did not change.
    /// A runtime-verified retry carrying the interrupted attempt's work may bypass its age check;
    /// terminal-state, version and positive inactivity-timeout checks still apply. Finalized and
    /// reclaim-deferred checkouts may lose build caches too, without authorizing source removal.
    fn claim_terminal_worktree_cache_purge(
        &self,
        background_task_id: &str,
        worktree_json: &str,
        expected_worktree_version: i64,
        expected_started_at: Option<i64>,
        inactive_timeout_ms: i64,
        review_grace_ms: i64,
        carried_interrupt: bool,
        now: i64,
    ) -> ManagerStoreResult<WorktreeCasOutcome>;

    /// Persist a materialized worktree and, when present, the initial prompt spliced with the newly
    /// created worktree context, guarded by the captured worktree version. Launch hashes are written
    /// only if absent, so re-preparation cannot replace the worker's original carry baseline.
    /// The cleanup marker sets or clears reclamation exactly as in `set_worktree`.
    fn set_worktree_and_initial_prompt(
        &self,
        background_task_id: &str,
        worktree_json: &str,
        initial_prompt_json: Option<&str>,
        internal_doc_launch_hashes_json: Option<&str>,
        expected_worktree_version: i64,
        now: i64,
    ) -> ManagerStoreResult<WorktreeCasOutcome>;

    /// Update the PARENT context (session/message/agent/model/tools) recorded for a task, so a later
    /// completion/failure WAKE targets the session that most recently prompted it (a steer/resume/
    /// follow-up may come from a different primary turn than the launch). Best-effort, not a CAS:
    /// these fields only route a future wake and a slightly stale value is benign (the wake lands on
    /// the prior parent, same session in practice). A None arg leaves that column unchanged (COALESCE).
    fn set_parent_context(
        &self,
        background_task_id: &str,
        ctx: &ParentContextUpdate,
        now: i64,
    ) -> ManagerStoreResult<()>;

    /// Durably record a `session.deleted` cascade tombstone BEFORE the async cascade runs, so a
    /// crash mid-cascade does not lose the deletion. Idempotent (INSERT OR IGNORE on the PK).
    fn record_session_deleted_tombstone(
        &self,
        session_id: &str,
        now: i64,
    ) -> ManagerStoreResult<()>;
    /// Clear a cascade tombstone once handle_session_deleted has finished its (idempotent) work.
    fn clear_session_deleted_tombstone(&self, session_id: &str) -> ManagerStoreResult<()>;
    /// List outstanding cascade tombstones (the boot redrive set: deletions whose cascade may not
    /// have finished before the last crash).
    fn list_session_deleted_tombstones(&self) -> ManagerStoreResult<Vec<String>>;

    /// Whether a durable deletion tombstone exists for `session_id` (the parent was deleted and the
    /// cascade has not yet provably finished). `finalize_terminal` consults this to SUPPRESS a
    /// parent notify toward a provably-deleted parent regardless of terminal_reason: the racing
    /// completion that won a `completing` child's snapshot (so the cascade's CAS lost) would
    /// otherwise emit an unsuppressed wake toward the deleted parent.
    fn session_has_deleted_tombstone(&self, session_id: &str) -> ManagerStoreResult<bool>;

    /// Durably record a parent-terminal child-cascade outbox row. Idempotent on parent task id.
    fn record_terminal_child_cascade(
        &self,
        parent_task_id: &str,
        parent_session_id: &str,
        now: i64,
    ) -> ManagerStoreResult<()>;
    /// Outstanding parent-terminal cascades (boot/cadence redrive set).
    fn list_terminal_child_cascades(&self) -> ManagerStoreResult<Vec<TerminalChildCascade>>;
    /// Direct children admitted no later than a cascade's terminalization timestamp.
    fn list_children_admitted_before(
        &self,
        parent_session_id: &str,
        cutoff_ms: i64,
    ) -> ManagerStoreResult<Vec<TerminalCascadeChild>>;
    /// One cascade row, if still outstanding.
    fn get_terminal_child_cascade(
        &self,
        parent_task_id: &str,
    ) -> ManagerStoreResult<Option<TerminalChildCascade>>;
    /// Clear the cascade row only when no non-terminal direct child was admitted at or before its
    /// terminalization cutoff. Returns whether a row was deleted.
    fn try_clear_terminal_child_cascade(&self, parent_task_id: &str) -> ManagerStoreResult<bool>;
}

/// The fields an `update_task_state` write may set. `None` leaves a column unchanged
/// (a partial update); the CAS is on `expected_row_version`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskStateUpdate {
    pub task_state: Option<String>,
    pub status_snapshot: Option<String>,
    pub recovery_state: Option<String>,
    pub terminal_reason: Option<String>,
    pub last_error: Option<String>,
    pub progress_json: Option<String>,
    /// Replace the pinned model together with retry bookkeeping in one CAS. None keeps it.
    pub model_json: Option<String>,
    pub owner_provider_id: Option<String>,
    pub started_at: Option<i64>,
    pub completed_at: Option<i64>,
    pub finalized_at: Option<i64>,
    /// The key of a drafted prompt that `progress_json` queues with this write. The draft
    /// counts as sent in the same transaction.
    pub queued_prompt: Option<String>,
}

/// The parent-context columns a steer/resume/follow-up refreshes (so a later wake targets the most
/// recent prompting turn). Every field is optional → a None leaves that column unchanged.
#[derive(Debug, Clone, Default)]
pub struct ParentContextUpdate {
    pub parent_session_id: Option<String>,
    pub parent_message_id: Option<String>,
    pub parent_tool_call_id: Option<String>,
    pub parent_agent: Option<String>,
    pub parent_model_json: Option<String>,
    pub parent_tools_json: Option<String>,
}
