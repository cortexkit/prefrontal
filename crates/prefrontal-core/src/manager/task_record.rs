//! Manager task-ledger record + input types (pure data; the SQLite mapping lives in
//! prefrontal-core-store). Mirrors the `manager_task` / `manager_task_result` /
//! `manager_task_evaluation` tables. Serde uses camelCase for
//! fields in manager operation requests and replies.

use serde::{Deserialize, Serialize};

/// Role identity and source retained across launches of the same worker, sidekick call or consult.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerRoleChoice {
    pub id: String,
    pub digest: Option<String>,
    pub source: WorkerRoleSource,
    pub agent_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerRoleSource {
    Builtin,
    Computer,
    Persona,
}

/// One background task as the ledger stores it (the launch inputs + host-minted ids +
/// lifecycle + recovery columns). Optional columns are `None` until written.
#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManagerTaskRecord {
    pub background_task_id: String,
    pub session_id: Option<String>,
    pub root_session_id: Option<String>,
    pub parent_session_id: Option<String>,
    pub parent_message_id: Option<String>,
    pub parent_tool_call_id: Option<String>,
    pub parent_directory: Option<String>,
    pub description: Option<String>,
    pub prompt: Option<String>,
    /// When the finished worker's `prompt` was deleted. `None` with no prompt means that none
    /// was recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_deleted_at: Option<i64>,
    pub agent: Option<String>,
    pub parent_agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_role: Option<WorkerRoleChoice>,
    /// Explicit worker substrate. NULL/None means the historical OpenCode substrate.
    pub substrate: Option<String>,
    /// Substrate-private Broca state: active and queued run ids needed to retract queued work
    /// and cancel active runs when abort handling is retried.
    pub substrate_run_json: Option<String>,
    /// When the finished worker's run record was deleted. `substrate_run_json` then holds only
    /// the summary the lists use.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub substrate_run_deleted_at: Option<i64>,

    pub task_state: Option<String>,
    pub status_snapshot: String,
    pub terminal_reason: Option<String>,
    pub last_error: Option<String>,
    pub progress_json: Option<String>,
    pub row_version: i64,
    /// Version for optimistic concurrency on worktree-owned fields only. Unlike row_version,
    /// unrelated lifecycle/session writes do not change this counter.
    pub worktree_version: i64,

    pub owner_provider_id: Option<String>,
    /// The provider that owns the PARENT session. Distinct from
    /// `owner_provider_id` (this task's runner): the completion/failure wake must route to the
    /// PARENT's provider, which in a multi-provider topology can differ from the child's. Recorded
    /// at launch; equal to the owner today (single-provider), inert until multi-provider.
    pub parent_provider_id: Option<String>,

    pub recovery_state: String,
    pub detach_reason: Option<String>,
    pub resume_kind: Option<String>,
    pub shutdown_kind: Option<String>,
    pub resume_allowed: bool,
    pub manual_resume_required: bool,
    pub resume_nudge_attempts: i64,
    pub resume_nudged_at: Option<i64>,
    pub resume_nudge_claim_id: Option<String>,
    pub resume_nudge_claimed_at: Option<i64>,

    pub parent_model_json: Option<String>,
    pub parent_tools_json: Option<String>,
    pub model_json: Option<String>,
    pub fallback_chain_json: Option<String>,
    pub system_content: Option<String>,
    pub session_permission_json: Option<String>,
    /// The OPAQUE provider-agnostic initial-prompt body the plugin assembled at launch
    /// (agent/model/variant/system/tools/parts), replayed verbatim as the durable `initial_prompt`
    /// effect once the session binds. NULL for tasks with no initial prompt (pure resumes).
    pub initial_prompt_json: Option<String>,
    /// When the finished worker's initial prompt was deleted. `None` with no prompt means
    /// that none was recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_prompt_deleted_at: Option<i64>,
    pub worktree_json: Option<String>,
    /// SHA-256 content hashes of carried documents/scripts copied at launch. NULL is legacy;
    /// an empty map records a launch with no copied files.
    #[serde(default)]
    pub internal_doc_launch_hashes_json: Option<String>,
    pub routing_json: Option<String>,
    /// When the record of how the finished worker's model was chosen was deleted. `routing_json`
    /// then holds only the summary the lists use.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routing_deleted_at: Option<i64>,
    pub concurrency_group: Option<String>,
    pub spawn_depth: Option<i64>,
    pub ttl: Option<i64>,
    pub write_output_to_file: bool,
    pub output_file_path: Option<String>,

    pub retain_until: Option<i64>,
    pub memory_evicted_at: Option<i64>,
    pub queued_at: Option<i64>,
    pub started_at: Option<i64>,
    pub completed_at: Option<i64>,
    pub finalized_at: Option<i64>,
    pub time_created: i64,
    pub time_updated: i64,
}
crate::held_bytes!(serialized: ManagerTaskRecord);

impl Clone for ManagerTaskRecord {
    fn clone(&self) -> Self {
        self.clone_with_run_and_progress(
            self.substrate_run_json.clone(),
            self.progress_json.clone(),
        )
    }
}

impl ManagerTaskRecord {
    /// Copy the record with replacement documents, without cloning the old documents.
    pub fn clone_with_run_and_progress(
        &self,
        substrate_run_json: Option<String>,
        progress_json: Option<String>,
    ) -> Self {
        Self {
            background_task_id: self.background_task_id.clone(),
            session_id: self.session_id.clone(),
            root_session_id: self.root_session_id.clone(),
            parent_session_id: self.parent_session_id.clone(),
            parent_message_id: self.parent_message_id.clone(),
            parent_tool_call_id: self.parent_tool_call_id.clone(),
            parent_directory: self.parent_directory.clone(),
            description: self.description.clone(),
            prompt: self.prompt.clone(),
            prompt_deleted_at: self.prompt_deleted_at,
            agent: self.agent.clone(),
            parent_agent: self.parent_agent.clone(),
            worker_role: self.worker_role.clone(),
            substrate: self.substrate.clone(),
            substrate_run_json,
            substrate_run_deleted_at: self.substrate_run_deleted_at,
            task_state: self.task_state.clone(),
            status_snapshot: self.status_snapshot.clone(),
            terminal_reason: self.terminal_reason.clone(),
            last_error: self.last_error.clone(),
            progress_json,
            row_version: self.row_version,
            worktree_version: self.worktree_version,
            owner_provider_id: self.owner_provider_id.clone(),
            parent_provider_id: self.parent_provider_id.clone(),
            recovery_state: self.recovery_state.clone(),
            detach_reason: self.detach_reason.clone(),
            resume_kind: self.resume_kind.clone(),
            shutdown_kind: self.shutdown_kind.clone(),
            resume_allowed: self.resume_allowed,
            manual_resume_required: self.manual_resume_required,
            resume_nudge_attempts: self.resume_nudge_attempts,
            resume_nudged_at: self.resume_nudged_at,
            resume_nudge_claim_id: self.resume_nudge_claim_id.clone(),
            resume_nudge_claimed_at: self.resume_nudge_claimed_at,
            parent_model_json: self.parent_model_json.clone(),
            parent_tools_json: self.parent_tools_json.clone(),
            model_json: self.model_json.clone(),
            fallback_chain_json: self.fallback_chain_json.clone(),
            system_content: self.system_content.clone(),
            session_permission_json: self.session_permission_json.clone(),
            initial_prompt_json: self.initial_prompt_json.clone(),
            initial_prompt_deleted_at: self.initial_prompt_deleted_at,
            worktree_json: self.worktree_json.clone(),
            internal_doc_launch_hashes_json: self.internal_doc_launch_hashes_json.clone(),
            routing_json: self.routing_json.clone(),
            routing_deleted_at: self.routing_deleted_at,
            concurrency_group: self.concurrency_group.clone(),
            spawn_depth: self.spawn_depth,
            ttl: self.ttl,
            write_output_to_file: self.write_output_to_file,
            output_file_path: self.output_file_path.clone(),
            retain_until: self.retain_until,
            memory_evicted_at: self.memory_evicted_at,
            queued_at: self.queued_at,
            started_at: self.started_at,
            completed_at: self.completed_at,
            finalized_at: self.finalized_at,
            time_created: self.time_created,
            time_updated: self.time_updated,
        }
    }

    pub fn worker_placement(&self) -> super::substrate::WorkerPlacement {
        super::substrate::WorkerPlacement::for_task(
            self.model_json.as_deref(),
            self.substrate.as_deref(),
        )
    }

    /// A terminal follow-up uses the retained session and clears the old run's
    /// terminal fields. Explicit cancellations and shutdown interrupts are not
    /// revivals; only a host interruption may re-enter this path.
    pub fn can_follow_up(&self) -> bool {
        self.finalized_at.is_none()
            && self
                .session_id
                .as_deref()
                .is_some_and(|session| !session.is_empty())
            && match self.task_state.as_deref().unwrap_or(&self.status_snapshot) {
                "completed" | "error" => true,
                "cancelled" => self.terminal_reason.as_deref() == Some("circuit_breaker"),
                "interrupt" => matches!(
                    self.terminal_reason.as_deref(),
                    Some("host_interrupted" | "broca_interrupted")
                ),
                _ => false,
            }
    }

    /// Lifecycle stays `running` while the watchdog gathers enough host evidence to act, but every
    /// operator-facing projection must show that the row is under suspicion instead of claiming
    /// unqualified liveness.
    pub fn public_state_token(&self) -> &str {
        if self.task_state.as_deref() == Some("running")
            && self.status_snapshot == "stalled_suspect"
        {
            &self.status_snapshot
        } else {
            self.task_state.as_deref().unwrap_or(&self.status_snapshot)
        }
    }
}

/// Prefix of the last error of a never-started execution replaced by a work retry.
pub const SUPERSEDED_BY_RETRY: &str = "superseded_by_retry";

/// The launch inputs for `record_task`. Only the fields a launch actually sets;
/// everything else defaults (recovery_state='live', row_version=1, the nudge/recovery
/// columns NULL/0). camelCase to match the TS consumer.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecordTaskInput {
    pub background_task_id: String,
    /// Execution folder already chosen at launch, for descriptive scope metadata.
    /// Unlike parent_directory, this is where the child executes, not where
    /// core can reconnect to the parent's provider.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_workdir: Option<String>,
    pub root_session_id: Option<String>,
    pub parent_session_id: Option<String>,
    pub parent_message_id: Option<String>,
    pub parent_tool_call_id: Option<String>,
    pub parent_directory: Option<String>,
    pub description: Option<String>,
    pub prompt: Option<String>,
    pub agent: Option<String>,
    pub parent_agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_role: Option<WorkerRoleChoice>,
    pub substrate: Option<String>,
    pub task_state: Option<String>,
    pub status_snapshot: String,
    pub owner_provider_id: Option<String>,
    pub parent_provider_id: Option<String>,
    pub parent_model_json: Option<String>,
    pub parent_tools_json: Option<String>,
    pub model_json: Option<String>,
    pub fallback_chain_json: Option<String>,
    pub system_content: Option<String>,
    pub session_permission_json: Option<String>,
    /// Opaque provider-agnostic initial-prompt body (see ManagerTaskRecord::initial_prompt_json).
    pub initial_prompt_json: Option<String>,
    pub worktree_json: Option<String>,
    pub routing_json: Option<String>,
    pub concurrency_group: Option<String>,
    pub spawn_depth: Option<i64>,
    pub ttl: Option<i64>,
    pub write_output_to_file: bool,
    pub output_file_path: Option<String>,
    pub retain_until: Option<i64>,
    pub queued_at: Option<i64>,
}

/// The result snapshot row (large text written once on completion).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskResultRecord {
    pub background_task_id: String,
    pub result_text: Option<String>,
    pub result_summary: Option<String>,
    pub output_file_path: Option<String>,
    pub snapshot_error: Option<String>,
    pub snapshotted_at: i64,
    pub source_session_id: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotTaskResultInput {
    pub background_task_id: String,
    pub result_text: Option<String>,
    pub result_summary: Option<String>,
    pub output_file_path: Option<String>,
    pub snapshot_error: Option<String>,
    pub snapshotted_at: i64,
    pub source_session_id: String,
}

/// The finalize evaluation row (accept/reject outcome + scores).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskEvaluationRecord {
    pub background_task_id: String,
    pub outcome: String,
    pub agent: Option<String>,
    pub model_json: Option<String>,
    pub requirement_json: Option<String>,
    pub signals_json: Option<String>,
    /// Holistic reviewer craft score, 0-100: the single axis that replaced the two
    /// collinear correctness/code_quality guesses. discard/cancel outcomes carry
    /// None (nothing about the work's quality is being asserted).
    pub work_quality: Option<i64>,
    /// Legacy columns kept only for historical rows; the module no longer writes them.
    pub correctness: Option<i64>,
    pub code_quality: Option<i64>,
    pub notes: Option<String>,
    pub evaluator_session_id: Option<String>,
    pub created_at: i64,
}

/// One finalization side-effect to insert ATOMICALLY with the terminal CAS
/// (`terminalize_with_intents`). This makes finalization durable because the
/// intent row is written in the SAME transaction as the terminal state, a crash after the
/// terminal CAS can never lose the wake/abort: the finalization reconciler finds the row and
/// redrives it. `next_reconcile_at` is set (NOT NULL) so the reconciler's due-query picks it
/// up if this process never eagerly dispatches it; the insert is idempotent on `effect_id`
/// (`ON CONFLICT DO UPDATE` that RE-ARMS a retired superseded/not_sent row back to sent_pending,
/// else leaves an in-flight/completed row untouched) so a recovery re-terminalize never duplicates
/// or strands a row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinalizationIntentSpec {
    pub effect_id: String,
    pub effect_type: String,
    pub target_session: Option<String>,
    pub owner_provider: String,
    pub intent_epoch: i64,
    pub transport: Option<String>,
    pub payload_json: String,
    /// When the finalization reconciler should pick this up if it is still unsettled.
    pub next_reconcile_at: i64,
    /// Deadline hint for bounded effect types (e.g. create_session reconcile). NOTE: the
    /// finalization side effects (notify_parent / abort_session) NEVER give up at this deadline:
    /// they redrive indefinitely until settled (a terminal task's parent wake / child abort must
    /// not be silently dropped); decide_reconcile only terminalizes the bounded create path here.
    pub reconcile_deadline: Option<i64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecordTaskEvaluationInput {
    pub scorer_agent_id: Option<String>,
    pub background_task_id: String,
    pub outcome: String,
    pub agent: Option<String>,
    pub model_json: Option<String>,
    pub requirement_json: Option<String>,
    pub signals_json: Option<String>,
    /// Holistic reviewer craft score, 0-100. See TaskEvaluationRecord::work_quality.
    pub work_quality: Option<i64>,
    /// Legacy scores accepted only from pre-cutover plugins during the reload window;
    /// the module folds them into work_quality and no longer writes these columns.
    pub correctness: Option<i64>,
    pub code_quality: Option<i64>,
    pub notes: Option<String>,
    pub evaluator_session_id: Option<String>,
    pub created_at: i64,
}

#[cfg(test)]
mod tests {
    use super::ManagerTaskRecord;

    #[test]
    fn running_stalled_suspect_uses_honest_public_state_without_changing_lifecycle() {
        let task = ManagerTaskRecord {
            task_state: Some("running".to_string()),
            status_snapshot: "stalled_suspect".to_string(),
            ..Default::default()
        };
        assert_eq!(task.task_state.as_deref(), Some("running"));
        assert_eq!(task.public_state_token(), "stalled_suspect");
    }
}
