//! The `manager` domain's SQLite implementation over the shared `AlfonsoCoreStore`
//! handle. The background-task ledger. The owner lease is the provider_registry
//! (effects domain) and parent notifications are notify_parent effect_intents, so
//! this domain owns ONLY the task rows + result snapshot + finalize evaluation.

use prefrontal_core::manager::store::{
    BoardIdleTransition, CompletedDeliveryBackfillDisposition, FinalizeDisposition,
    FinalizeLatchOutcome, FinalizeLatchResult, ManagerStoreError, ManagerTaskListOrder,
    ManagerTaskListStatus, ManagerTaskPage, ManagerTaskPageQuery, ManagerTaskStore,
    NonterminalChildRow, ParentContextUpdate, PrimarySessionEvidence, ProviderRecoveryTask,
    ReservedWorktreePoolSlot, TaskCasOutcome, TaskOutputPruneCandidate, TaskStateUpdate,
    TerminalCascadeChild, TerminalChildCascade, WorktreeCasOutcome, WorktreePoolAdoptionOutcome,
    WorktreePoolCandidateRepo, WorktreePoolCasOutcome, WorktreePoolRecentLaunchRepo,
    WorktreePoolRecord, WorktreePoolState, WorktreeReclaimCandidate, PARENT_TERMINAL_REFUSAL,
};
use prefrontal_core::manager::task_record::{
    FinalizationIntentSpec, ManagerTaskRecord, RecordTaskEvaluationInput, RecordTaskInput,
    SnapshotTaskResultInput, TaskEvaluationRecord, TaskResultRecord,
};
use prefrontal_core::{directory_key, MODULE_ID as PREFRONTAL_MODULE_ID};
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde_json::Value;
use std::sync::atomic::Ordering;

use crate::effects::settle_moot_task_intents_tx;
use crate::slice_owner_addenda::{reject_campaign_delivery_tx, reject_unfinished_slice_tx};
use crate::{AlfonsoCoreStore, CoreStoreError, ProjectIdentitySnapshot};

pub(crate) mod attempt_finalization;
mod completion_sweep;
pub(crate) mod delivery_backfill;
mod evaluation;
use evaluation::record_evaluation_tx;
mod follow_up;
pub(crate) use follow_up::{follow_up_cas_tx, restore_follow_up_tx};
pub(crate) mod narrow_task_reads;
mod routing_decisions;
mod run_close;
mod run_result;
mod slot_prompt;
mod task_record_sql;
pub use narrow_task_reads::{SessionTaskRetirement, TaskSlotState};
pub(crate) mod worker_git_seals;
mod worktree_cache_read;
mod worktree_identity;
mod worktree_owner_reclaim;
mod worktree_reclaim_sql;
pub use routing_decisions::TaskRoutingDecisions;
pub use run_close::TerminalWorkItemCloseOutcome;
use run_result::row_to_result;
use task_record_sql::insert_task_row;
use worktree_identity::{preserve_worktree_identity, require_worktree_identity};
pub use worktree_reclaim_sql::LIST_WORKTREE_RECLAIM_CANDIDATES_SQL;

impl AlfonsoCoreStore {
    pub fn campaign_infrastructure_failure(task: &ManagerTaskRecord) -> bool {
        campaign_infrastructure_failure(task)
    }

    pub fn campaign_dispatch_for_task(
        &self,
        task: &str,
    ) -> Result<Option<String>, ManagerStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT intent_id FROM work_dispatch_intent WHERE bg_task_id=?1",
                [task],
                |row| row.get(0),
            )
            .optional()
        })
        .map_err(err)
    }
    /// Runner selection only needs each task's substrate, so this reads that one
    /// column instead of loading every task's full record.
    pub fn task_substrate(&self, task_id: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT substrate FROM manager_task WHERE background_task_id=?1",
                [task_id],
                |row| row.get(0),
            )
            .optional()
            .map(Option::flatten)
        })
    }

    /// Read placement without hydrating the task's run document. Before a worker has a
    /// session, its pending task id serves as the lookup key.
    pub fn task_placement_for_session(
        &self,
        session: &str,
    ) -> Result<Option<prefrontal_core::manager::substrate::WorkerPlacement>, CoreStoreError> {
        self.with_read(|c| {
            let placement = |row: &rusqlite::Row<'_>| {
                let model: Option<String> = row.get(0)?;
                let substrate: Option<String> = row.get(1)?;
                Ok(
                    prefrontal_core::manager::substrate::WorkerPlacement::stored_for_task(
                        model.as_deref(),
                        substrate.as_deref(),
                    ),
                )
            };
            let bound = c
                .query_row(
                    "SELECT model_json,substrate FROM manager_task WHERE session_id=?1",
                    [session],
                    placement,
                )
                .optional()?;
            if bound.is_some() {
                return Ok(bound.flatten());
            }
            c.query_row(
                "SELECT model_json,substrate FROM manager_task WHERE background_task_id=?1",
                [session],
                placement,
            )
            .optional()
            .map(Option::flatten)
        })
    }

    pub fn transient_worker_placement(
        &self,
        session: &str,
    ) -> Result<Option<prefrontal_core::manager::substrate::WorkerPlacement>, CoreStoreError> {
        use prefrontal_core::manager::substrate::WorkerPlacement;
        self.with_read(|conn| {
            let attempt: Option<String> = conn.query_row(
                "SELECT json_extract(registry_context_json,'$.workerPlacement') FROM llm_attempt WHERE session_id=?1 ORDER BY created_at DESC LIMIT 1",
                [session], |row| row.get(0),
            ).optional()?.flatten();
            if let Some(attempt) = attempt.and_then(|raw| serde_json::from_str(&raw).ok()) {
                return Ok(Some(attempt));
            }
            let model: Option<String> = conn.query_row(
                "SELECT json_extract(resume_json,'$.route') FROM agent_sidekick_task_session WHERE session_id=?1 LIMIT 1",
                [session], |row| row.get(0),
            ).optional()?.flatten();
            if let Some(placement) = model.and_then(|raw| serde_json::from_str(&raw).ok()).as_ref().and_then(WorkerPlacement::from_model) {
                return Ok(Some(placement));
            }
            let oneshot: Option<String> = conn.query_row(
                "SELECT json_extract(detail_json,'$.workerPlacement') FROM observe_runs WHERE kind='oneshot' AND run_key=?1",
                [session], |row| row.get(0),
            ).optional()?.flatten();
            Ok(oneshot.and_then(|raw| serde_json::from_str(&raw).ok()))
        })
    }
}

fn campaign_infrastructure_failure(task: &ManagerTaskRecord) -> bool {
    matches!(task.task_state.as_deref(), Some("error" | "interrupt"))
        && task.finalized_at.is_none()
        && matches!(
            task.terminal_reason.as_deref(),
            Some(
                "provider_quota_exhausted"
                    | "routing_launch_refused"
                    | "broca_provider_outage"
                    | "host_interrupted"
                    | "host_crashed"
                    | "runner_restart"
                    | "runner_shutdown"
                    | "runner_crash"
            )
        )
}

#[cfg(test)]
#[path = "manager_slow_reads_tests.rs"]
mod slow_reads_tests;

pub const LIST_NONTERMINAL_CHILDREN_SQL: &str =
    "SELECT manager_task.background_task_id, session_id, agent, progress_json, MAX(manager_task.time_updated,COALESCE(h.time_updated,manager_task.time_updated)) AS time_updated \
     FROM manager_task INDEXED BY manager_task_nodark_live_children_idx \
     LEFT JOIN manager_task_run_heartbeat h ON h.background_task_id=manager_task.background_task_id \
     WHERE parent_session_id = ?1 \
       AND recovery_state != 'terminal' \
       AND (task_state IS NULL OR task_state NOT IN ('completed','error','cancelled','interrupt')) \
     ORDER BY time_created";

/// Existence probe behind the board idle work-clear gate: one indexed lookup answers
/// "is any child still live" without decoding a single task row. The terminal vocabulary
/// mirrors `is_terminal_state_token`.
pub const HAS_NONTERMINAL_CHILDREN_SQL: &str =
    "SELECT EXISTS(
        SELECT 1 FROM manager_task INDEXED BY manager_task_nodark_live_children_idx
         WHERE parent_session_id = ?1
           AND recovery_state != 'terminal'
           AND (task_state IS NULL OR task_state NOT IN ('completed','error','cancelled','interrupt'))
     )";

/// Recovery must include NULL/unknown task states, even with terminal recovery metadata.
/// The covering partial index excludes terminal history before any row is read.
/// Rowid breaks timestamp ties just as the original owner/creation index did.
pub const LIST_PROVIDER_RECOVERY_TASKS_SQL: &str =
    "SELECT background_task_id, session_id FROM manager_task \
     INDEXED BY manager_task_provider_recovery_idx \
     WHERE owner_provider_id = ?1 \
       AND (task_state IS NULL OR task_state NOT IN ('completed','error','cancelled','interrupt')) \
     ORDER BY time_created, rowid";

/// Terminal tasks whose reused `pool-N` checkout still needs its cache retried. The partial
/// index holds only tasks that still own an unreclaimed worktree, so the scan never reads the
/// worktree JSON of every terminal task in history.
pub const TERMINAL_POOL_WORKTREE_CACHE_SQL: &str = "SELECT background_task_id FROM manager_task \
     INDEXED BY manager_task_worktree_pool_candidates_idx \
     WHERE worktree_json IS NOT NULL \
       AND worktree_json != '' \
       AND worktree_reclaimed_at IS NULL \
       AND (CASE WHEN finalized_at IS NULL THEN 0 ELSE 1 END) = 0 \
       AND task_state IN ('completed','error','cancelled','interrupt') \
       AND CASE WHEN json_valid(worktree_json) THEN \
           (json_extract(worktree_json, '$.path') LIKE '%/pool-%' OR \
            json_extract(worktree_json, '$.path') LIKE '\\\\?\\%\\pool-%') END";

/// Retirement needs only an indexed existence answer, not task records.
pub const HAS_PROVIDER_RECOVERY_TASKS_SQL: &str =
    "SELECT EXISTS(SELECT 1 FROM manager_task \
     INDEXED BY manager_task_provider_recovery_idx \
     WHERE owner_provider_id = ?1 \
       AND (task_state IS NULL OR task_state NOT IN ('completed','error','cancelled','interrupt')))";

/// Discover owners using the same live-task census as before, without payloads.
/// Unlike per-owner recovery, this census excludes NULL task states and terminal recovery metadata.
pub const LIST_TASK_OWNERS_FOR_PROVIDER_RECOVERY_SQL: &str =
    "SELECT owner_provider_id FROM manager_task INDEXED BY manager_task_live_set_idx \
     WHERE recovery_state != 'terminal' \
       AND task_state NOT IN ('completed','error','cancelled','interrupt') \
     ORDER BY time_created";

/// Direct children admitted by the run that a terminal cascade closes.
pub const LIST_CHILDREN_ADMITTED_BEFORE_SQL: &str =
    "SELECT background_task_id, task_state, status_snapshot, time_created \
     FROM manager_task INDEXED BY manager_task_parent_created_idx \
     WHERE parent_session_id = ?1 \
       AND time_created <= ?2 \
     ORDER BY time_created";

/// Delete a terminal cascade only after all children admitted by its run are terminal.
pub const TRY_CLEAR_TERMINAL_CHILD_CASCADE_SQL: &str = "DELETE FROM manager_terminal_child_cascade
      WHERE parent_task_id = ?1
        AND NOT EXISTS (
          SELECT 1 FROM manager_task child
           WHERE child.parent_session_id = manager_terminal_child_cascade.parent_session_id
             AND child.time_created <= manager_terminal_child_cascade.created_at
             AND (child.task_state IS NULL
                  OR child.task_state NOT IN ('completed', 'error', 'cancelled', 'interrupt'))
        )";

pub use delivery_backfill::LIST_COMPLETED_WORK_MISSING_DELIVERY_SQL;
/// Candidate repositories for worktree-pool refill. Projects only `repo_root` plus the
/// first-seen (unfinalized-first, then `time_updated`) sort keys so a stable tick does
/// not materialize every unreclaimed worktree task row.
///
/// `GROUP BY` is the DISTINCT-on-repo_root: `MIN(finalized)` prefers an unfinalized
/// task when both exist, and the `COALESCE` picks that first-seen `time_updated`.
/// The query-plan regression exercises this statement text, not a copy of it.
/// Pin the unreclaimed index so the recent-launch index cannot attract a
/// historical scan when planner statistics are absent or stale.
pub const WORKTREE_POOL_CANDIDATE_REPOS_SQL: &str =
    "SELECT DISTINCT json_extract(worktree_json,'$.repoRoot') AS repo_root, \
     MIN(CASE WHEN finalized_at IS NULL THEN 0 ELSE 1 END) AS finalized, \
     COALESCE(MIN(CASE WHEN finalized_at IS NULL THEN time_updated END), MIN(time_updated)) AS time_updated \
     FROM manager_task INDEXED BY manager_task_worktree_pool_candidates_idx \
     WHERE worktree_json IS NOT NULL AND worktree_json != '' \
       AND worktree_reclaimed_at IS NULL \
       AND json_valid(worktree_json) \
       AND json_type(worktree_json,'$.repoRoot') = 'text' \
      GROUP BY json_extract(worktree_json,'$.repoRoot') \
     ORDER BY 2, 3";

/// Owned text paths, including finalized tasks until reclamation is recorded. The
/// partial expression index carries the paths without reading or parsing task payloads.
/// Pin it so stale statistics cannot choose an index that re-reads task JSON.
pub const LIST_WORKTREE_TASK_PATHS_SQL: &str = "SELECT CASE WHEN json_valid(worktree_json) \
                       AND json_type(worktree_json, '$.path') = 'text' \
                      THEN json_extract(worktree_json, '$.path') END \
     FROM manager_task INDEXED BY manager_task_worktree_owned_paths_idx \
     WHERE worktree_json IS NOT NULL AND worktree_json != '' \
       AND worktree_reclaimed_at IS NULL \
       AND CASE WHEN json_valid(worktree_json) \
                THEN json_type(worktree_json, '$.path') ELSE NULL END = 'text'";

/// Repositories with a worktree task launched at or after `?1`, newest launch first. Reclaimed
/// tasks count: a repository whose recent deliveries were all settled and reclaimed is still in
/// active use. Materialize the indexed text projection before grouping: otherwise SQLite keeps
/// the original JSON in the sorter and recomputes the repository expression for each group.
pub const WORKTREE_POOL_RECENT_LAUNCH_REPOS_SQL: &str = "WITH recent AS MATERIALIZED (\
     SELECT CASE WHEN json_valid(worktree_json) \
                 THEN json_extract(worktree_json,'$.repoRoot') END AS repo_root, time_created \
     FROM manager_task INDEXED BY manager_task_worktree_recent_launch_idx \
     WHERE time_created >= ?1 \
       AND worktree_json IS NOT NULL AND worktree_json != '' \
       AND json_valid(worktree_json) \
       AND json_type(worktree_json,'$.repoRoot') = 'text') \
     SELECT repo_root, MAX(time_created) AS last_launched_at FROM recent \
     GROUP BY repo_root \
     ORDER BY 2 DESC, 1";

/// Persist one pushed module-config payload (raw op params) so a module restart
/// rehydrates the last-pushed state instead of reverting to builtin defaults.
pub(crate) fn save_module_config(
    store: &AlfonsoCoreStore,
    key: &str,
    value_json: &str,
    now: i64,
) -> Result<(), ManagerStoreError> {
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO module_config (key, value_json, updated_at) VALUES (?1, ?2, ?3)
                 ON CONFLICT(key) DO UPDATE SET value_json = ?2, updated_at = ?3",
                params![key, value_json, now],
            )?;
            Ok(())
        })
        .map_err(err)
}

pub(crate) fn load_module_config(
    store: &AlfonsoCoreStore,
    key: &str,
) -> Result<Option<String>, ManagerStoreError> {
    store
        .with_read(|conn| {
            conn.query_row(
                "SELECT value_json FROM module_config WHERE key = ?1",
                params![key],
                |row| row.get::<_, String>(0),
            )
            .map(Some)
            .or_else(|e| match e {
                rusqlite::Error::QueryReturnedNoRows => Ok(None),
                other => Err(other),
            })
        })
        .map_err(err)
}

// Cleanup metadata and path ownership must be committed together. A fresh
// checkout has no integer completion marker, so it clears an older reclaim time.
fn worktree_cleanup_completed_at(worktree_json: &str) -> Option<i64> {
    serde_json::from_str::<Value>(worktree_json)
        .ok()
        .and_then(|value| value.get("cleanupCompletedAt").and_then(Value::as_i64))
}

fn err(e: impl std::fmt::Display) -> ManagerStoreError {
    ManagerStoreError(e.to_string())
}

fn row_to_primary_session_evidence(row: &Row<'_>) -> rusqlite::Result<PrimarySessionEvidence> {
    Ok(PrimarySessionEvidence {
        session_id: row.get("session_id")?,
        directory: row.get("directory")?,
        last_activity_ms: row.get("last_activity_ms")?,
    })
}

fn task_list_status_predicate(status: ManagerTaskListStatus) -> &'static str {
    // Keep this vocabulary aligned with the plugin's matchesStatus fallback. A NULL task_state is
    // treated as pending there, so it belongs to active; needs_resume additionally requires the
    // durable resume flag because detached alone is not sufficient.
    match status {
        ManagerTaskListStatus::All => "1 = 1",
        ManagerTaskListStatus::Active => {
            "(task_state IS NULL OR task_state IN ('pending','starting','running','completing','detached_pending','detached_running'))"
        }
        ManagerTaskListStatus::Terminal => {
            "task_state IN ('completed','error','cancelled','interrupt')"
        }
        ManagerTaskListStatus::NeedsResume => {
            "task_state IN ('detached_pending','detached_running') AND resume_allowed != 0"
        }
    }
}

pub(crate) fn row_to_task_projection(row: &Row<'_>) -> rusqlite::Result<ManagerTaskRecord> {
    Ok(ManagerTaskRecord {
        background_task_id: row.get("background_task_id")?,
        session_id: row.get("session_id")?,
        root_session_id: row.get("root_session_id")?,
        parent_session_id: row.get("parent_session_id")?,
        parent_message_id: row.get("parent_message_id")?,
        parent_tool_call_id: row.get("parent_tool_call_id")?,
        parent_directory: row.get("parent_directory")?,
        description: row.get("description")?,
        prompt: row.get("prompt")?,
        agent: row.get("agent")?,
        parent_agent: row.get("parent_agent")?,
        worker_role: crate::payload_archive::optional_column::<String>(row, "worker_role_json")?
            .map(|raw| {
                serde_json::from_str(&raw).map_err(|error| {
                    rusqlite::Error::FromSqlConversionFailure(
                        row.as_ref().column_index("worker_role_json").unwrap_or(0),
                        rusqlite::types::Type::Text,
                        Box::new(error),
                    )
                })
            })
            .transpose()?,
        substrate: row.get("substrate")?,
        substrate_run_json: if crate::payload_archive::optional_column::<String>(
            row,
            "substrate_run_archive_sha256",
        )?
        .is_some()
        {
            row.get("substrate_run_scan_json")?
        } else {
            // Only a deleted run leaves a summary without a run or a reference.
            row.get::<_, Option<String>>("substrate_run_json")?.or(
                crate::payload_archive::optional_column(row, "substrate_run_scan_json")?,
            )
        },
        substrate_run_deleted_at: crate::payload_archive::optional_column(
            row,
            "substrate_run_deleted_at",
        )?,
        routing_deleted_at: crate::payload_archive::optional_column(row, "routing_deleted_at")?,
        initial_prompt_deleted_at: crate::payload_archive::optional_column(
            row,
            "initial_prompt_deleted_at",
        )?,
        prompt_deleted_at: crate::payload_archive::optional_column(row, "prompt_deleted_at")?,
        task_state: row.get("task_state")?,
        status_snapshot: row.get("status_snapshot")?,
        terminal_reason: row.get("terminal_reason")?,
        last_error: row.get("last_error")?,
        progress_json: row.get("progress_json")?,
        row_version: row.get("row_version")?,
        worktree_version: row.get("worktree_version")?,
        owner_provider_id: row.get("owner_provider_id")?,
        parent_provider_id: row.get("parent_provider_id")?,
        recovery_state: row.get("recovery_state")?,
        detach_reason: row.get("detach_reason")?,
        resume_kind: row.get("resume_kind")?,
        shutdown_kind: row.get("shutdown_kind")?,
        resume_allowed: row.get::<_, i64>("resume_allowed")? != 0,
        manual_resume_required: row.get::<_, i64>("manual_resume_required")? != 0,
        resume_nudge_attempts: row.get("resume_nudge_attempts")?,
        resume_nudged_at: row.get("resume_nudged_at")?,
        resume_nudge_claim_id: row.get("resume_nudge_claim_id")?,
        resume_nudge_claimed_at: row.get("resume_nudge_claimed_at")?,
        parent_model_json: row.get("parent_model_json")?,
        parent_tools_json: row.get("parent_tools_json")?,
        model_json: row.get("model_json")?,
        fallback_chain_json: row.get("fallback_chain_json")?,
        system_content: row.get("system_content")?,
        session_permission_json: row.get("session_permission_json")?,
        initial_prompt_json: row.get("initial_prompt_json")?,
        worktree_json: row.get("worktree_json")?,
        internal_doc_launch_hashes_json: row.get("internal_doc_launch_hashes_json")?,
        routing_json: row.get::<_, Option<String>>("routing_json")?.or(
            crate::payload_archive::optional_column(row, "routing_scan_json")?,
        ),
        concurrency_group: row.get("concurrency_group")?,
        spawn_depth: row.get("spawn_depth")?,
        ttl: row.get("ttl")?,
        write_output_to_file: row.get::<_, i64>("write_output_to_file")? != 0,
        output_file_path: row.get("output_file_path")?,
        retain_until: row.get("retain_until")?,
        memory_evicted_at: row.get("memory_evicted_at")?,
        queued_at: row.get("queued_at")?,
        started_at: row.get("started_at")?,
        completed_at: row.get("completed_at")?,
        finalized_at: row.get("finalized_at")?,
        time_created: row.get("time_created")?,
        time_updated: row.get("time_updated")?,
    })
}

pub(crate) fn row_to_task(
    connection: &Connection,
    row: &Row<'_>,
) -> rusqlite::Result<ManagerTaskRecord> {
    crate::payload_archive::full_task(connection, row)
}

fn row_to_eval(row: &Row<'_>) -> rusqlite::Result<TaskEvaluationRecord> {
    Ok(TaskEvaluationRecord {
        background_task_id: row.get("background_task_id")?,
        outcome: row.get("outcome")?,
        agent: row.get("agent")?,
        model_json: row.get("model_json")?,
        requirement_json: row.get("requirement_json")?,
        signals_json: row.get("signals_json")?,
        work_quality: row.get("work_quality")?,
        correctness: row.get("correctness")?,
        code_quality: row.get("code_quality")?,
        notes: row.get("notes")?,
        evaluator_session_id: row.get("evaluator_session_id")?,
        created_at: row.get("created_at")?,
    })
}

pub(crate) fn set_task_session_tx(
    tx: &rusqlite::Transaction<'_>,
    background_task_id: &str,
    session_id: &str,
    expected_row_version: i64,
    now: i64,
) -> rusqlite::Result<TaskCasOutcome> {
    // Empty sessions must stay NULL so unbound-task CAS predicates agree with
    // the runtime's interpretation of an unbound worker.
    let normalized = Some(session_id).filter(|s| !s.is_empty());
    let changed = tx.execute(
        "UPDATE manager_task
         SET session_id = ?1, row_version = row_version + 1, time_updated = ?2
         WHERE background_task_id = ?3 AND row_version = ?4",
        params![normalized, now, background_task_id, expected_row_version],
    )?;
    if changed > 0 {
        crate::session_scope::refresh_task_scope_tx(tx, background_task_id, now)?;
        // A session bound to a task that has already ended can never be revived.
        crate::entorhinal_session_sync::queue_ended_session_end_tx(tx, background_task_id, now)?;
    }
    cas_outcome(tx, background_task_id, changed)
}

/// Map a CAS UPDATE's changed-row count to the outcome, reading back the new
/// row_version when it applied.
pub(crate) fn cas_outcome(
    c: &rusqlite::Connection,
    background_task_id: &str,
    changed: usize,
) -> rusqlite::Result<TaskCasOutcome> {
    if changed == 0 {
        return Ok(TaskCasOutcome::Lost);
    }
    let row_version = read_row_version(c, background_task_id)?;
    Ok(TaskCasOutcome::Applied { row_version })
}

/// Map a worktree-field CAS update to its three-way outcome. A missing row is reported
/// as version zero so callers treat it as a lost decision rather than clobbering anything.
fn worktree_cas_outcome(
    c: &rusqlite::Connection,
    background_task_id: &str,
    changed: usize,
) -> rusqlite::Result<WorktreeCasOutcome> {
    let current = c
        .query_row(
            "SELECT worktree_version FROM manager_task WHERE background_task_id = ?1",
            params![background_task_id],
            |row| row.get::<_, i64>(0),
        )
        .optional()?
        .unwrap_or(0);
    if changed == 0 {
        Ok(WorktreeCasOutcome::Lost { current })
    } else {
        Ok(WorktreeCasOutcome::Applied {
            new_version: current,
        })
    }
}

/// Read a task's current row_version (after a won CAS, inside the same tx).
fn read_row_version(c: &rusqlite::Connection, background_task_id: &str) -> rusqlite::Result<i64> {
    c.query_row(
        "SELECT row_version FROM manager_task WHERE background_task_id = ?1",
        params![background_task_id],
        |r| r.get(0),
    )
}

/// The task row as the caller's transaction sees it.
pub(crate) fn task_record_tx(
    c: &rusqlite::Connection,
    background_task_id: &str,
) -> rusqlite::Result<Option<ManagerTaskRecord>> {
    c.query_row(
        "SELECT * FROM manager_task WHERE background_task_id = ?1",
        params![background_task_id],
        |row| row_to_task(c, row),
    )
    .optional()
}

/// [`AlfonsoCoreStore::find_running_broca_task_by_progress`]'s query: equality on the
/// indexed (recovery_state, task_state) pair keeps it to live running tasks, and only
/// those rows' progress JSON is parsed.
pub const RUNNING_BROCA_TASK_BY_PROGRESS_SQL: &str = "SELECT * FROM manager_task
    WHERE recovery_state = 'live' AND task_state = 'running' AND substrate IN ('broca','thalamus-opencode')
      AND json_valid(progress_json)
      AND json_extract(progress_json, ?1) = ?2 AND json_extract(progress_json, ?3) = ?4
    ORDER BY time_updated DESC LIMIT 1";

/// The new session a terminal task is revived into by
/// [`AlfonsoCoreStore::claim_follow_up_in_fresh_session`]: its id, its run state and
/// the task's progress as they must read once the revival commits.
#[derive(Debug, Clone, Copy)]
pub struct FreshSessionFollowUp<'a> {
    pub session_id: &'a str,
    pub substrate_run_json: &'a str,
    pub progress_json: &'a str,
}

impl AlfonsoCoreStore {
    /// Keep a refused follow-up and its caller notice in the same durable transaction.
    /// The execution link makes the failure visible on the work item without changing
    /// the outcome of the worker's previous run.
    pub fn record_follow_up_failure(
        &self,
        task_id: &str,
        failure: &Value,
        notice: Option<(&str, &crate::inbox::CoreNotice)>,
        now: i64,
    ) -> Result<(), String> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            tx.execute(
                "UPDATE manager_task SET progress_json=json_set(
                CASE WHEN json_valid(progress_json) THEN progress_json ELSE '{}' END,
                '$.follow_up_failure',json(?2)),row_version=row_version+1,time_updated=?3
                WHERE background_task_id=?1 AND finalized_at IS NULL",
                params![task_id, failure.to_string(), now],
            )?;
            if let Some((session, notice)) = notice {
                crate::inbox::insert_for_session_tx(&tx, Some(task_id), session, notice, now)?;
            }
            tx.commit_input()
        })
        .map_err(|error| error.to_string())
    }

    pub fn clear_follow_up_failure(&self, task_id: &str) -> Result<(), String> {
        self.with_board_input(|conn| {
            conn.execute(
                "UPDATE manager_task SET
            progress_json=json_remove(progress_json,'$.follow_up_failure')
            WHERE background_task_id=?1 AND json_valid(progress_json)
                AND json_type(progress_json,'$.follow_up_failure') IS NOT NULL",
                [task_id],
            )
        })
        .map(|_| ())
        .map_err(|error| error.to_string())
    }
}

fn row_to_pool(row: &Row<'_>) -> rusqlite::Result<WorktreePoolRecord> {
    let state: String = row.get("state")?;
    let state = state
        .parse::<WorktreePoolState>()
        .map_err(|_| rusqlite::Error::InvalidQuery)?;
    Ok(WorktreePoolRecord {
        pool_id: row.get("pool_id")?,
        repo_root: row.get("repo_root")?,
        project_id: row.get("project_id")?,
        execution_binding_json: row.get("execution_binding_json")?,
        path: row.get("path")?,
        branch: row.get("branch")?,
        state,
        head_sha_at_fill: row.get("head_sha_at_fill")?,
        hydration_config_digest: row.get("hydration_config_digest")?,
        fill_attempt_token: row.get("fill_attempt_token")?,
        acquire_intent_json: row.get("acquire_intent_json")?,
        created_at: row.get("created_at")?,
        last_verified_at: row.get("last_verified_at")?,
        row_version: row.get("row_version")?,
    })
}

fn pool_cas_outcome(
    c: &rusqlite::Connection,
    pool_id: i64,
    changed: usize,
) -> rusqlite::Result<WorktreePoolCasOutcome> {
    let current = c
        .query_row(
            "SELECT row_version FROM worktree_pool WHERE pool_id = ?1",
            params![pool_id],
            |row| row.get::<_, i64>(0),
        )
        .optional()?;
    if changed == 0 {
        Ok(WorktreePoolCasOutcome::Lost { current })
    } else {
        Ok(WorktreePoolCasOutcome::Applied {
            row_version: current.ok_or(rusqlite::Error::InvalidQuery)?,
        })
    }
}

fn read_pool_adoption_loss(
    c: &rusqlite::Connection,
    task_id: &str,
    pool_id: i64,
) -> rusqlite::Result<WorktreePoolAdoptionOutcome> {
    let task_worktree_version = c
        .query_row(
            "SELECT worktree_version FROM manager_task WHERE background_task_id = ?1",
            params![task_id],
            |row| row.get::<_, i64>(0),
        )
        .optional()?;
    let pool_row_version = c
        .query_row(
            "SELECT row_version FROM worktree_pool WHERE pool_id = ?1",
            params![pool_id],
            |row| row.get::<_, i64>(0),
        )
        .optional()?;
    Ok(WorktreePoolAdoptionOutcome::Lost {
        task_worktree_version,
        pool_row_version,
    })
}

/// Insert a `prompt_session` delivery intent for a follow-up/resume in the SAME tx as the
/// running-claim CAS (so a crash after the CAS cannot lose the prompt). Same idempotent
/// `ON CONFLICT DO UPDATE` re-arm shape as `terminalize_with_intents`: a retired (superseded/
/// not_sent) row for this effect_id is re-armed to `sent_pending`; an in-flight/completed row is
/// left untouched (so a redrive never duplicates the prompt). Born `sent_pending` with
/// next_reconcile_at SET, so the reconciler redrives it if this process never eagerly dispatches.
/// A re-armed row takes the claim's `created_at` (as `record_intent`'s re-arm does): the claim
/// stamps the run's `started_at` from the same `now`, and `revival_prompt_intent` finds a run's
/// prompt by that equality. A completed or in-flight row keeps its old `created_at`, so a claim
/// that reused one never reads as having delivered the new run's prompt.
fn insert_prompt_intent(
    tx: &rusqlite::Connection,
    background_task_id: &str,
    spec: &FinalizationIntentSpec,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO effect_intent
            (effect_id, task_id, effect_type, target_session, owner_provider,
             intent_epoch, transport, payload_json, status, next_reconcile_at,
             reconcile_deadline, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'sent_pending', ?9, ?10, ?11)
         ON CONFLICT(effect_id) DO UPDATE SET
            task_id = excluded.task_id,
            effect_type = excluded.effect_type,
            target_session = excluded.target_session,
            owner_provider = excluded.owner_provider,
            intent_epoch = excluded.intent_epoch,
            transport = excluded.transport,
            payload_json = excluded.payload_json,
            status = 'sent_pending',
            result_json = NULL, error_code = NULL, error_json = NULL,
            terminal_reason = NULL, settled_at = NULL,
            reconcile_attempts = 0,
            next_reconcile_at = excluded.next_reconcile_at,
            reconcile_deadline = excluded.reconcile_deadline,
            created_at = excluded.created_at
          WHERE effect_intent.status IN ('superseded', 'not_sent')",
        params![
            spec.effect_id,
            background_task_id,
            spec.effect_type,
            spec.target_session,
            spec.owner_provider,
            spec.intent_epoch,
            spec.transport,
            spec.payload_json,
            spec.next_reconcile_at,
            spec.reconcile_deadline,
            now,
        ],
    )?;
    crate::worker_prompt::accept_draft(tx, background_task_id, &spec.effect_id)
}

/// A managed parent that is already terminal or finalized cannot admit a new child.
/// Primary/root sessions have no manager_task row and stay valid parents.
fn refuse_terminal_managed_parent(
    connection: &Connection,
    parent_session_id: Option<&str>,
) -> rusqlite::Result<()> {
    let Some(parent_session_id) = parent_session_id.filter(|id| !id.is_empty()) else {
        return Ok(());
    };
    let parent = connection
        .query_row(
            "SELECT background_task_id, task_state, recovery_state, finalized_at
               FROM manager_task
              WHERE session_id = ?1",
            params![parent_session_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<i64>>(3)?,
                ))
            },
        )
        .optional()?;
    let Some((parent_id, task_state, recovery_state, finalized_at)) = parent else {
        return Ok(());
    };
    let state_terminal = task_state
        .as_deref()
        .is_some_and(|state| matches!(state, "completed" | "error" | "cancelled" | "interrupt"));
    if finalized_at.is_some() || recovery_state == "terminal" || state_terminal {
        return Err(rusqlite::Error::InvalidParameterName(format!(
            "{PARENT_TERMINAL_REFUSAL}: parent task {parent_id} (session {parent_session_id}) is terminal or finalized"
        )));
    }
    Ok(())
}

/// Record the child-cascade outbox in the same transaction as the parent terminal CAS.
fn record_terminal_child_cascade_tx(
    tx: &rusqlite::Transaction<'_>,
    parent_task_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let session_id: Option<String> = tx.query_row(
        "SELECT session_id FROM manager_task WHERE background_task_id = ?1",
        params![parent_task_id],
        |row| row.get(0),
    )?;
    let Some(session_id) = session_id.filter(|id| !id.is_empty()) else {
        return Ok(());
    };
    tx.execute(
        "INSERT OR IGNORE INTO manager_terminal_child_cascade
            (parent_task_id, parent_session_id, created_at)
         VALUES (?1, ?2, ?3)",
        params![parent_task_id, session_id, now],
    )?;
    Ok(())
}

fn link_work_item_execution(
    connection: &Connection,
    work_item_id: &str,
    background_task_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let item_exists = connection
        .query_row(
            "SELECT 1 FROM work_items WHERE id = ?1",
            params![work_item_id],
            |_| Ok(()),
        )
        .optional()?
        .is_some();
    if !item_exists {
        return Err(rusqlite::Error::InvalidParameterName(format!(
            "unknown work item {work_item_id}"
        )));
    }
    let existing_item = connection
        .query_row(
            "SELECT work_item_id FROM work_item_executions
             WHERE background_task_id = ?1 AND adoption_state IS NULL
             ORDER BY created_at, id LIMIT 1",
            params![background_task_id],
            |row| row.get::<_, String>(0),
        )
        .optional()?;
    if existing_item
        .as_deref()
        .is_some_and(|id| id != work_item_id)
    {
        return Err(rusqlite::Error::InvalidParameterName(format!(
            "background task {background_task_id} is already linked to work item {}; cannot link to work item {work_item_id}",
            existing_item.as_deref().unwrap_or("unknown")
        )));
    }
    let execution_id = crate::mint_id(connection, "wex")?;
    connection.execute(
        "INSERT OR IGNORE INTO work_item_executions
         (id,work_item_id,background_task_id,created_at,origin_directory)
         VALUES (?1,?2,?3,?4,(
           SELECT parent_directory FROM manager_task WHERE background_task_id=?3
         ))",
        params![execution_id, work_item_id, background_task_id, now],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    /// Record a Git observation without replacing launch or cleanup metadata.
    /// Both fences matter: a resumed run may reuse the same worktree version.
    pub fn record_execution_worktree_tip(
        &self,
        task_id: &str,
        expected_worktree_version: i64,
        run_started_at: i64,
        tip: &str,
        now: i64,
    ) -> Result<WorktreeCasOutcome, ManagerStoreError> {
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            let changed = tx.execute(
                "UPDATE manager_task SET worktree_json=json_set(worktree_json,
                    '$.tipSha',?4,'$.tipRunStartedAt',?3,'$.tipRecordedAt',?5),
                    worktree_version=worktree_version+1,time_updated=?5
                 WHERE background_task_id=?1 AND worktree_version=?2
                   AND COALESCE(started_at,time_created)=?3
                   AND CASE WHEN json_valid(worktree_json) THEN json_type(worktree_json) END='object'",
                params![task_id, expected_worktree_version, run_started_at, tip, now],
            )?;
            let outcome = worktree_cas_outcome(&tx, task_id, changed)?;
            tx.commit_input()?;
            Ok(outcome)
        }).map_err(err)
    }

    pub fn worktree_path_has_other_owner(
        &self,
        task_id: &str,
        path: &str,
    ) -> Result<bool, ManagerStoreError> {
        let exact = self
            .with_read(|connection| {
                connection.query_row(
                    "SELECT EXISTS(SELECT 1 FROM manager_task
                 INDEXED BY manager_task_worktree_owned_paths_idx
                 WHERE worktree_json IS NOT NULL AND worktree_json != ''
                   AND worktree_reclaimed_at IS NULL
                   AND CASE WHEN json_valid(worktree_json)
                            THEN json_type(worktree_json, '$.path') ELSE NULL END = 'text'
                   AND CASE WHEN json_valid(worktree_json)
                                 AND json_type(worktree_json, '$.path') = 'text'
                            THEN json_extract(worktree_json, '$.path') END = ?2
                   AND background_task_id != ?1)",
                    params![task_id, path],
                    |row| row.get(0),
                )
            })
            .map_err(err)?;
        if exact {
            return Ok(true);
        }
        let canonical = match std::fs::canonicalize(path) {
            Ok(path) => path,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(err(error)),
        };
        // A live owner may record a symlink or lexical alias of the same checkout.
        // The indexed exact-path check is insufficient for those aliases; compare physical paths.
        let live_paths = self
            .with_read(|connection| {
                connection
                    .prepare(
                        "SELECT json_extract(worktree_json, '$.path') FROM manager_task
                 WHERE background_task_id != ?1 AND worktree_reclaimed_at IS NULL
                   AND COALESCE(task_state,status_snapshot) NOT IN
                       ('completed','error','cancelled','interrupt')
                   AND CASE WHEN json_valid(worktree_json)
                            THEN json_type(worktree_json, '$.path') ELSE NULL END = 'text'",
                    )?
                    .query_map([task_id], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(err)?;
        for live_path in live_paths {
            match std::fs::canonicalize(live_path) {
                Ok(path) if path == canonical => return Ok(true),
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(err(error)),
            }
        }
        Ok(false)
    }

    // Match the index expression and predicates exactly so the scan only reads index pages.
    pub(crate) const WORKTREE_RECLAIM_PATH_OWNERS_SQL: &'static str =
        "SELECT rowid, CASE WHEN json_valid(worktree_json) AND json_type(worktree_json, '$.path') = 'text'
                            THEN json_extract(worktree_json, '$.path') END
         FROM manager_task INDEXED BY manager_task_worktree_owned_paths_idx
         WHERE worktree_json IS NOT NULL AND worktree_json != ''
           AND worktree_reclaimed_at IS NULL
           AND CASE WHEN json_valid(worktree_json)
                    THEN json_type(worktree_json, '$.path') ELSE NULL END = 'text'";

    /// Return the unreclaimed owners of one physical path, newest task first. Creation order is
    /// stable across cleanup retries; time_updated would let an old retry steal newest ownership.
    pub fn worktree_reclaim_path_owners(
        &self,
        path: &std::path::Path,
    ) -> Result<Vec<ManagerTaskRecord>, ManagerStoreError> {
        let canonical = std::fs::canonicalize(path).map_err(err)?;
        self.with_read(|connection| {
            let paths = connection
                .prepare_cached(Self::WORKTREE_RECLAIM_PATH_OWNERS_SQL)?
                .query_map([], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut owners = Vec::new();
            for (rowid, recorded) in paths {
                let recorded_path = std::path::Path::new(&recorded);
                // Core creates real worktree directories, never symlinks. Filter by basename
                // before making any filesystem calls to resolve aliases in the parent path.
                if recorded_path.file_name() != canonical.file_name() {
                    continue;
                }
                let matches = recorded_path == canonical
                    || match std::fs::canonicalize(&recorded) {
                        Ok(recorded) => recorded == canonical,
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
                        Err(error) => {
                            return Err(rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
                        }
                    };
                if matches {
                    let owner = connection.query_row(
                        "SELECT * FROM manager_task WHERE rowid = ?1",
                        [rowid],
                        |row| row_to_task(connection, row),
                    )?;
                    owners.push((rowid, owner));
                }
            }
            owners.sort_unstable_by_key(|(rowid, owner)| {
                std::cmp::Reverse((owner.time_created, *rowid))
            });
            crate::task_run_heartbeat::hydrate_many(
                connection,
                owners.into_iter().map(|(_, owner)| owner).collect(),
            )
        })
        .map_err(err)
    }

    /// Consumed pool checkouts retain their pool-N paths after task adoption. Return only ids for
    /// terminal cache retries so a stable janitor tick never loads every task's launch payload.
    /// It is a pure read, so it runs on a reader. On the writer, after a restart with a cold
    /// cache, it held the write connection for over two seconds.
    pub fn terminal_pool_worktree_cache_task_ids(&self) -> Result<Vec<String>, ManagerStoreError> {
        self.with_read(|connection| {
            let mut statement = connection.prepare(TERMINAL_POOL_WORKTREE_CACHE_SQL)?;
            let rows = statement
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    /// Close standalone work and record its review in one commit. Execution terminalization
    /// is not a work-item outcome: a failed run stays reviewable until the head decides.
    /// A prior task close-out must not prevent that decision, or be stamped again by it.
    /// Campaign rejection retains its separate retry/strike contract.
    pub fn close_terminal_work_item(
        &self,
        evaluation: &RecordTaskEvaluationInput,
        reviewed_started_at: Option<i64>,
    ) -> Result<TerminalWorkItemCloseOutcome, ManagerStoreError> {
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            let task_id = &evaluation.background_task_id;
            let item: Option<(String, String, Option<String>)> = tx
                .query_row(
                    "SELECT wi.id,wi.status,x.terminal_state
                 FROM work_item_executions x JOIN work_items wi ON wi.id=x.work_item_id
                 WHERE x.background_task_id=?1 AND x.adoption_state IS NULL
                   AND wi.campaign_id IS NULL",
                    params![task_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()?;
            let Some((item_id, status, execution_terminal)) = item else {
                return Ok(TerminalWorkItemCloseOutcome::NotStandalone);
            };
            if matches!(status.as_str(), "done" | "cancelled") {
                return Ok(TerminalWorkItemCloseOutcome::AlreadyClosed);
            }
            if execution_terminal.is_some() {
                return Ok(TerminalWorkItemCloseOutcome::NotStandalone);
            }
            let terminal = run_close::terminal_run(&tx, task_id, reviewed_started_at)?;
            if terminal == run_close::TerminalRun::Changed {
                return Ok(TerminalWorkItemCloseOutcome::RunChanged);
            }
            let active: bool = tx.query_row(
                "SELECT EXISTS (
                   SELECT 1 FROM work_item_executions x
                    JOIN manager_task t ON t.background_task_id=x.background_task_id
                     JOIN work_item_executions closing ON closing.background_task_id=?2 AND closing.adoption_state IS NULL
                     WHERE x.work_item_id=?1 AND x.adoption_state IS NULL AND x.terminal_state IS NULL AND (x.created_at,x.id)>(closing.created_at,closing.id)
                     AND COALESCE(t.task_state,t.status_snapshot) NOT IN
                         ('completed','error','cancelled','interrupt')
                 )",
                 params![item_id, task_id],
                 |row| row.get(0),
            )?;
            if terminal != run_close::TerminalRun::Reviewed || active {
                return Ok(TerminalWorkItemCloseOutcome::TaskActive);
            }
            tx.execute(
                "UPDATE work_items SET status='cancelled',state_version=state_version+1,
                     completed_at=?2,updated_at=?2,cancellation_reason=?3
                 WHERE id=?1 AND status NOT IN ('done','cancelled')",
                params![item_id, evaluation.created_at, evaluation.outcome],
            )?;
            record_evaluation_tx(&tx, evaluation)?;
            attempt_finalization::finish_item_attempts_tx(&tx, &item_id, evaluation.created_at)?;
            tx.commit()?;
            Ok(TerminalWorkItemCloseOutcome::Closed)
        })
        .map_err(err)
    }

    /// A deferred observer probe is not worker activity and must not reset its stale clock.
    pub fn record_deferred_delivery_repair(
        &self,
        id: &str,
        version: i64,
        progress: &str,
    ) -> Result<bool, ManagerStoreError> {
        self.with_board_input(|connection| connection.execute(
            "UPDATE manager_task SET progress_json=CASE
                WHEN json_valid(progress_json) AND json_type(progress_json, '$.slot_prompt') = 'object'
                THEN json_set(?3, '$.slot_prompt', json_extract(progress_json, '$.slot_prompt'),
                    '$.startupSteers', COALESCE(json_extract(?3, '$.startupSteers'), json_extract(progress_json, '$.startupSteers'), json('[]'))) ELSE ?3 END,
                row_version=row_version+1 WHERE background_task_id=?1 AND row_version=?2",
            params![id, version, progress],
        ).map(|changed| changed == 1)).map_err(err)
    }

    /// Return every declaration for one execution in the order the worker made them.
    /// Review surfaces need the earlier rows to explain which delivery a revision replaced.
    pub fn list_task_result_declarations(
        &self,
        background_task_id: &str,
    ) -> Result<Vec<TaskResultRecord>, ManagerStoreError> {
        self.with_conn(|connection| {
            let mut statement = connection.prepare(
                "SELECT * FROM manager_task_result
                 WHERE background_task_id=?1
                 ORDER BY declaration_ordinal ASC",
            )?;
            let rows = statement
                .query_map(params![background_task_id], row_to_result)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    /// Adopt a previously registered work-item launch before doing any launch planning.
    /// The transaction also repairs a task row from a pre-fix launch whose execution link was lost.
    pub fn adopt_work_item_execution(
        &self,
        work_item_id: &str,
        background_task_id: &str,
        now: i64,
    ) -> Result<Option<ManagerTaskRecord>, ManagerStoreError> {
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            let task = tx
                .query_row(
                    "SELECT * FROM manager_task WHERE background_task_id = ?1",
                    params![background_task_id],
                    |row| row_to_task(&tx, row),
                )
                .optional()?;
            if task.is_some() {
                link_work_item_execution(&tx, work_item_id, background_task_id, now)?;
            }
            let task = task
                .map(|task| crate::task_run_heartbeat::hydrate(&tx, task))
                .transpose()?;
            tx.commit()?;
            Ok(task)
        })
        .map_err(err)
    }

    /// Read a launch receipt regardless of whether the execution is still adoptable.
    /// A failed or finalized task is still evidence that a timed-out launch committed.
    pub fn operator_launch_receipt(
        &self,
        caller_session_id: &str,
        launch_idempotency_key: &str,
    ) -> Result<Option<ManagerTaskRecord>, ManagerStoreError> {
        // Pure reads: a launch must not queue behind, or block, store writes.
        self.with_read(|connection| {
            let receipt = connection
                .query_row(
                    "SELECT * FROM manager_task
                     WHERE parent_session_id = ?1 AND launch_idempotency_key = ?2
                     ORDER BY time_created DESC, background_task_id DESC LIMIT 1",
                    params![caller_session_id, launch_idempotency_key],
                    |row| row_to_task(connection, row),
                )
                .optional()?
                .map(|task| crate::task_run_heartbeat::hydrate(connection, task))
                .transpose()?;
            crate::restored::accepted_before::guard_launch_replay(
                connection,
                receipt.is_some(),
                caller_session_id,
                launch_idempotency_key,
            )?;
            Ok(receipt)
        })
        .map_err(crate::restored::accepted_before::launch_error)
    }

    /// Find an unfinalized operator launch by its caller-scoped retry key.
    /// A terminal execution is adoptable only after it recorded a delivery for review;
    /// an undelivered terminal task cannot advance work and must not suppress a retry.
    pub fn adopt_operator_launch(
        &self,
        caller_session_id: &str,
        launch_idempotency_key: &str,
    ) -> Result<Option<ManagerTaskRecord>, ManagerStoreError> {
        self.with_read(|connection| {
            let receipt = connection
                .query_row(
                    "SELECT * FROM manager_task
                     WHERE parent_session_id = ?1
                       AND launch_idempotency_key = ?2
                       AND finalized_at IS NULL
                       AND (
                         task_state IS NULL
                         OR task_state NOT IN ('completed', 'error', 'cancelled', 'interrupt')
                         OR EXISTS (
                           SELECT 1 FROM manager_task_result result
                           WHERE result.background_task_id = manager_task.background_task_id
                         )
                       )",
                    params![caller_session_id, launch_idempotency_key],
                    |row| row_to_task(connection, row),
                )
                .optional()?
                .map(|task| crate::task_run_heartbeat::hydrate(connection, task))
                .transpose()?;
            crate::restored::accepted_before::guard_launch_replay(
                connection,
                receipt.is_some(),
                caller_session_id,
                launch_idempotency_key,
            )?;
            Ok(receipt)
        })
        .map_err(crate::restored::accepted_before::launch_error)
    }

    /// Return a terminal, undelivered attempt that must release its key for a fresh launch.
    pub fn dead_operator_launch(
        &self,
        caller_session_id: &str,
        launch_idempotency_key: &str,
    ) -> Result<Option<ManagerTaskRecord>, ManagerStoreError> {
        self.with_read(|connection| {
            connection
                .query_row(
                    "SELECT * FROM manager_task
                     WHERE parent_session_id = ?1
                       AND launch_idempotency_key = ?2
                       AND finalized_at IS NULL
                       AND task_state IN ('completed', 'error', 'cancelled', 'interrupt')
                       AND NOT EXISTS (
                         SELECT 1 FROM manager_task_result result
                         WHERE result.background_task_id = manager_task.background_task_id
                       )",
                    params![caller_session_id, launch_idempotency_key],
                    |row| row_to_task(connection, row),
                )
                .optional()?
                .map(|task| crate::task_run_heartbeat::hydrate(connection, task))
                .transpose()
        })
        .map_err(err)
    }

    /// Register an operator launch intent atomically with its optional work-item link.
    /// A racing retry adopts the row that already owns this caller-and-key pair.
    pub fn record_task_with_operator_launch(
        &self,
        input: &RecordTaskInput,
        work_item_id: Option<&str>,
        launch_idempotency_key: &str,
        now: i64,
    ) -> Result<(ManagerTaskRecord, bool), ManagerStoreError> {
        self.record_task_with_operator_launch_item(
            input,
            work_item_id,
            None,
            launch_idempotency_key,
            now,
        )
    }

    /// Record a launch's work item and execution before routing selects its model.
    /// Routing needs a durable task to identify the worker requesting the selection.
    pub fn record_task_with_operator_launch_item(
        &self,
        input: &RecordTaskInput,
        work_item_id: Option<&str>,
        new_item: Option<&prefrontal_core::work_graph::types::CreateWorkItemInput>,
        launch_idempotency_key: &str,
        now: i64,
    ) -> Result<(ManagerTaskRecord, bool), ManagerStoreError> {
        let caller_session_id = input.parent_session_id.as_deref().ok_or_else(|| {
            ManagerStoreError("operator launch requires parent_session_id".into())
        })?;
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            if let Some(task) = tx
                .query_row(
                    "SELECT * FROM manager_task
                         WHERE parent_session_id = ?1
                           AND launch_idempotency_key = ?2
                           AND finalized_at IS NULL
                           AND (
                             task_state IS NULL
                             OR task_state NOT IN ('completed', 'error', 'cancelled', 'interrupt')
                             OR EXISTS (
                               SELECT 1 FROM manager_task_result result
                               WHERE result.background_task_id = manager_task.background_task_id
                             )
                           )",
                    params![caller_session_id, launch_idempotency_key],
                    |row| row_to_task(&tx, row),
                )
                .optional()?
            {
                let task = crate::task_run_heartbeat::hydrate(&tx, task)?;
                tx.commit()?;
                return Ok((task, true));
            }
            crate::restored::accepted_before::guard_launch_replay(
                &tx,
                false,
                caller_session_id,
                launch_idempotency_key,
            )?;
            // Preserve the failed owner before releasing its unique launch key. The
            // replacement may fail too, so this edge is only a candidate: work settlement
            // follows it later and retires the prior item in the same commit as acceptance.
            let prior_relaunch: Option<(String, String)> = tx
                .query_row(
                    "SELECT task.background_task_id,execution.work_item_id
                     FROM manager_task task
                     JOIN work_item_executions execution
                       ON execution.background_task_id=task.background_task_id
                      AND execution.terminal_state IS NULL
                      AND execution.adoption_state IS NULL
                     JOIN work_items item ON item.id=execution.work_item_id
                     WHERE task.parent_session_id=?1
                       AND task.launch_idempotency_key=?2
                       AND task.finalized_at IS NULL
                       AND task.task_state IN ('completed','error','cancelled','interrupt')
                       AND item.status NOT IN ('done','cancelled')
                       AND NOT EXISTS (
                         SELECT 1 FROM manager_task_result result
                         WHERE result.background_task_id=task.background_task_id
                       )
                     ORDER BY task.time_updated DESC,task.background_task_id DESC
                     LIMIT 1",
                    params![caller_session_id, launch_idempotency_key],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            // A terminal task without a delivery cannot be reviewed or resumed. Release its
            // retry key before inserting so the partial unique index admits a fresh attempt.
            tx.execute(
                "UPDATE manager_task
                     SET launch_idempotency_key = NULL
                     WHERE parent_session_id = ?1
                       AND launch_idempotency_key = ?2
                       AND finalized_at IS NULL
                       AND task_state IN ('completed', 'error', 'cancelled', 'interrupt')
                       AND NOT EXISTS (
                         SELECT 1 FROM manager_task_result result
                         WHERE result.background_task_id = manager_task.background_task_id
                       )",
                params![caller_session_id, launch_idempotency_key],
            )?;
            refuse_terminal_managed_parent(&tx, input.parent_session_id.as_deref())?;
            let task = insert_task_row(&tx, input, Some(launch_idempotency_key), now)?;
            let new_item_id = new_item
                .map(|item| crate::work_graph::insert_launch_work_item(&tx, item))
                .transpose()?;
            let work_item_id = new_item_id.as_deref().or(work_item_id);
            if let Some(work_item_id) = work_item_id {
                link_work_item_execution(&tx, work_item_id, &input.background_task_id, now)?;
                // An earlier execution of this item that is parked rather than ended
                // is replaced by this one; retire it in the same commit.
                crate::replaced_executions::retire_replaced_executions_tx(
                    &tx,
                    Some(work_item_id),
                    now,
                )?;
                if let Some((prior_task_id, prior_item_id)) = prior_relaunch.as_ref() {
                    if prior_item_id != work_item_id {
                        tx.execute(
                            "INSERT OR IGNORE INTO work_execution_relaunch
                             (prior_background_task_id,relaunched_background_task_id,
                              launch_idempotency_key,caller_session_id,created_at)
                             VALUES (?1,?2,?3,?4,?5)",
                            params![
                                prior_task_id,
                                input.background_task_id,
                                launch_idempotency_key,
                                caller_session_id,
                                now
                            ],
                        )?;
                    }
                }
            }
            tx.commit()?;
            Ok((task, false))
        })
        .map_err(crate::restored::accepted_before::launch_error)
    }

    /// Copy the caller's model pin from the task's original routing to its work item
    /// after launch admission. Do this before rebinding the task's routing, which may
    /// select a different runtime variant of the requested model.
    pub fn retain_operator_launch_model_pin(
        &self,
        background_task_id: &str,
    ) -> Result<(), ManagerStoreError> {
        self.with_board_input(|connection| {
            connection.execute(
                "UPDATE work_items SET model_pin=launch.pin
                 FROM (
                     SELECT CASE WHEN json_valid(routing_json) THEN json_extract(routing_json,'$.modelPin') END AS pin
                     FROM manager_task
                     WHERE background_task_id=?1 AND launch_idempotency_key IS NOT NULL
                 ) AS launch
                 WHERE work_items.id IN (
                     SELECT work_item_id FROM work_item_executions
                     WHERE background_task_id=?1 AND adoption_state IS NULL
                 ) AND work_items.model_pin IS NOT launch.pin",
                [background_task_id],
            )?;
            Ok(())
        })
        .map_err(err)
    }

    /// Register the manager task and its work-item execution in one transaction.
    /// A retry using the same deterministic task id adopts the first row and cannot mint a sibling.
    pub fn record_task_with_work_item_execution(
        &self,
        input: &RecordTaskInput,
        work_item_id: &str,
        now: i64,
    ) -> Result<(ManagerTaskRecord, bool), ManagerStoreError> {
        let outcome = self
            .with_conn(|connection| {
                let tx = crate::board_generations::transaction(connection)?;
                // A dispatch intent is not permission to start after its slice has
                // stopped. Commit the refusal, but never insert a task or execution.
                let intent_id: Option<String> = tx
                    .query_row(
                        "SELECT intent_id FROM work_dispatch_intent WHERE bg_task_id=?1 AND item_id=?2",
                        params![input.background_task_id, work_item_id],
                        |row| row.get(0),
                    )
                    .optional()?;
                let refusal = if let Some(intent_id) = intent_id {
                    crate::work_graph::mark_dispatch_launched_tx(&tx, &intent_id)?
                } else if crate::work_graph::fail_terminal_dispatch_tx(&tx, work_item_id)? {
                    Some(crate::work_graph::TERMINAL_DISPATCH_FAILURE.to_string())
                } else {
                    None
                };
                if let Some(reason) = refusal {
                    tx.commit()?;
                    return Ok(Err(reason));
                }
                if let Some(task) = tx
                    .query_row(
                        "SELECT * FROM manager_task WHERE background_task_id = ?1",
                        params![input.background_task_id],
                        |row| row_to_task(&tx, row),
                    )
                    .optional()?
                {
                    // A concurrent launch may win after the admission read. Do not repair
                    // its execution link with a different repoRoot or executionBinding.
                    let identity = |raw: Option<&str>| -> rusqlite::Result<serde_json::Value> {
                        let value: serde_json::Value = raw
                            .map(serde_json::from_str)
                            .transpose()
                            .map_err(|_| {
                                rusqlite::Error::InvalidParameterName(
                                    "adoption_root_mismatch".into(),
                                )
                            })?
                            .unwrap_or(serde_json::Value::Null);
                        Ok(serde_json::json!([
                            value["repoRoot"],
                            value["executionBinding"]
                        ]))
                    };
                    if identity(task.worktree_json.as_deref())?
                        != identity(input.worktree_json.as_deref())?
                    {
                        return Err(rusqlite::Error::InvalidParameterName(
                            "adoption_root_mismatch".into(),
                        ));
                    }
                    link_work_item_execution(&tx, work_item_id, &input.background_task_id, now)?;
                    let task = crate::task_run_heartbeat::hydrate(&tx, task)?;
                    tx.commit()?;
                    return Ok(Ok((task, true)));
                }
                refuse_terminal_managed_parent(&tx, input.parent_session_id.as_deref())?;
                let task = insert_task_row(&tx, input, None, now)?;
                link_work_item_execution(&tx, work_item_id, &input.background_task_id, now)?;
                crate::replaced_executions::retire_replaced_executions_tx(
                    &tx,
                    Some(work_item_id),
                    now,
                )?;
                tx.commit()?;
                Ok(Ok((task, false)))
            })
            .map_err(err)?;
        outcome.map_err(ManagerStoreError)
    }

    /// Create a task with an immutable snapshot for its optional parent role.
    /// A missing parent has no identity role; a present parent must already have
    /// been stamped by the caller before this store boundary.
    pub fn record_task_with_parent_identity(
        &self,
        input: &RecordTaskInput,
        parent_identity: Option<&ProjectIdentitySnapshot>,
        now: i64,
    ) -> Result<ManagerTaskRecord, ManagerStoreError> {
        let parent_directory = input.parent_directory.as_deref().map(directory_key);
        if parent_directory.is_some() != parent_identity.is_some() {
            return Err(ManagerStoreError("identity-integrity".to_string()));
        }
        if let Some(identity) = parent_identity {
            identity
                .validate()
                .map_err(|error| ManagerStoreError(error.to_string()))?;
            if parent_directory != Some(directory_key(&identity.origin_dir)) {
                return Err(ManagerStoreError("identity-integrity".to_string()));
            }
        }
        self.with_conn(|c| {
            require_worktree_identity(input.worktree_json.as_deref())?;
            let tx = crate::board_generations::transaction(c)?;
            task_record_sql::admit_new_work(
                &tx,
                input,
                parent_identity.map(|p| p.project_id.as_str()),
            )?;
            tx.execute(
                "INSERT INTO manager_task (
                   background_task_id, root_session_id, parent_session_id, parent_message_id,
                   parent_directory, description, prompt, agent, parent_agent,
                   task_state, status_snapshot, owner_provider_id, parent_provider_id, substrate,
                   recovery_state, resume_allowed, manual_resume_required, resume_nudge_attempts,
                   parent_model_json, parent_tools_json, model_json, fallback_chain_json,
                   system_content, session_permission_json, worktree_json, routing_json,
                   concurrency_group, spawn_depth, ttl, write_output_to_file, output_file_path,
                   retain_until, queued_at, initial_prompt_json, row_version, worktree_version,
                   time_created, time_updated, parent_tool_call_id, parent_origin_dir,
                   parent_project_id, parent_project_id_provisional,
                   parent_project_id_provisional_since
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?30, ?31,
                           'live', 0, 0, 0, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22,
                           ?23, ?24, ?25, ?26, ?27, ?28, 1, 1, ?29, ?29, ?32, ?33, ?34, ?35, ?36)",
                params![
                    input.background_task_id,
                    input.root_session_id,
                    input.parent_session_id,
                    input.parent_message_id,
                    parent_directory,
                    input.description,
                    input.prompt,
                    input.agent,
                    input.parent_agent,
                    input.task_state,
                    input.status_snapshot,
                    input.owner_provider_id,
                    input.parent_model_json,
                    input.parent_tools_json,
                    input.model_json,
                    input.fallback_chain_json,
                    input.system_content,
                    input.session_permission_json,
                    input.worktree_json,
                    input.routing_json,
                    input.concurrency_group,
                    input.spawn_depth,
                    input.ttl,
                    i64::from(input.write_output_to_file),
                    input.output_file_path,
                    input.retain_until,
                    input.queued_at,
                    input.initial_prompt_json,
                    now,
                    input.parent_provider_id,
                    input.substrate,
                    input.parent_tool_call_id,
                    parent_identity.map(|identity| identity.origin_dir.as_str()),
                    parent_identity.map(|identity| identity.project_id.as_str()),
                    parent_identity.map(|identity| i64::from(identity.provisional)),
                    parent_identity.and_then(|identity| identity.provisional_since),
                ],
            )?;
            crate::session_scope::refresh_task_scope_tx(&tx, &input.background_task_id, now)?;
            let task = tx
                .query_row(
                    "SELECT * FROM manager_task WHERE background_task_id = ?1",
                    params![input.background_task_id],
                    |row| row_to_task(&tx, row),
                )
                .optional()?;
            tx.commit()?;
            task.ok_or(rusqlite::Error::QueryReturnedNoRows)
        })
        .map_err(err)
    }

    /// Register a no-dark candidate with its creation-time project snapshot.
    pub fn upsert_primary_session_evidence_with_project_identity(
        &self,
        session_id: &str,
        directory: &str,
        identity: &ProjectIdentitySnapshot,
        last_activity_ms: i64,
    ) -> Result<PrimarySessionEvidence, ManagerStoreError> {
        identity
            .validate()
            .map_err(|error| ManagerStoreError(error.to_string()))?;
        if directory_key(directory) != directory_key(&identity.origin_dir) {
            return Err(ManagerStoreError("identity-integrity".to_string()));
        }
        self.with_board_input(|conn| {
            conn.execute(
                "INSERT INTO primary_session_evidence(
                    session_id, directory, last_activity_ms,
                    origin_dir, project_id, project_id_provisional, project_id_provisional_since
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(session_id) DO UPDATE SET
                   directory = excluded.directory,
                   last_activity_ms = MAX(primary_session_evidence.last_activity_ms, excluded.last_activity_ms)",
                params![
                    session_id,
                    directory_key(directory),
                    last_activity_ms,
                    identity.origin_dir,
                    identity.project_id,
                    i64::from(identity.provisional),
                    identity.provisional_since,
                ],
            )?;
            conn.query_row(
                "SELECT session_id, directory, last_activity_ms
                   FROM primary_session_evidence WHERE session_id = ?1",
                params![session_id],
                row_to_primary_session_evidence,
            )
        })
        .map_err(err)
    }
}

fn settle_dispatch_negative_tx(
    tx: &rusqlite::Transaction<'_>,
    background_task_id: &str,
    failure_reason: &str,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE work_dispatch_intent
         SET state='failed',failure_reason=?2,settled_at=COALESCE(settled_at,?3),
             superseded_at=COALESCE(superseded_at,?3)
         WHERE bg_task_id=?1",
        params![background_task_id, failure_reason, now],
    )?;
    Ok(())
}

impl ManagerTaskStore for AlfonsoCoreStore {
    fn set_cadence_silence_loops_enabled(&self, now: i64) -> Result<(), ManagerStoreError> {
        self.with_conn(|c| {
            c.execute(
                "INSERT INTO manager_cadence_config (key, enabled, updated_at) VALUES ('silence_loops', 1, ?1) \
                 ON CONFLICT(key) DO UPDATE SET enabled = 1, updated_at = excluded.updated_at",
                params![now],
            )?;
            Ok(())
        })
        .map_err(err)
    }

    fn cadence_silence_loops_enabled(&self) -> Result<bool, ManagerStoreError> {
        self.with_read(|c| {
            let enabled = c
                .query_row(
                    "SELECT enabled FROM manager_cadence_config WHERE key = 'silence_loops'",
                    [],
                    |r| r.get::<_, i64>(0),
                )
                .optional()?
                .unwrap_or(0);
            Ok(enabled != 0)
        })
        .map_err(err)
    }

    fn upsert_primary_session_evidence(
        &self,
        session_id: &str,
        directory: &str,
        last_activity_ms: i64,
    ) -> Result<PrimarySessionEvidence, ManagerStoreError> {
        self.with_board_input(|conn| {
            conn.execute(
                "INSERT INTO primary_session_evidence
                     (session_id, directory, last_activity_ms)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(session_id) DO UPDATE SET
                    directory = excluded.directory,
                    last_activity_ms = MAX(primary_session_evidence.last_activity_ms, excluded.last_activity_ms)",
                params![session_id, directory_key(directory), last_activity_ms],
            )?;
            conn.query_row(
                "SELECT session_id, directory, last_activity_ms
                   FROM primary_session_evidence WHERE session_id = ?1",
                params![session_id],
                row_to_primary_session_evidence,
            )
        })
        .map_err(err)
    }

    fn touch_primary_session_activity(
        &self,
        session_id: &str,
        last_activity_ms: i64,
    ) -> Result<bool, ManagerStoreError> {
        self.with_board_input(|conn| {
            Ok(conn.execute(
                "UPDATE primary_session_evidence
                    SET last_activity_ms = MAX(last_activity_ms, ?2)
                  WHERE session_id = ?1",
                params![session_id, last_activity_ms],
            )? == 1)
        })
        .map_err(err)
    }

    fn list_primary_session_evidence(
        &self,
    ) -> Result<Vec<PrimarySessionEvidence>, ManagerStoreError> {
        self.with_read(|conn| {
            let mut statement = conn.prepare(
                "SELECT session_id, directory, last_activity_ms
                   FROM primary_session_evidence ORDER BY last_activity_ms ASC, session_id ASC",
            )?;
            let rows = statement
                .query_map([], row_to_primary_session_evidence)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn claim_reasoning_stop_nudge(
        &self,
        session_id: &str,
        message_id: &str,
        now: i64,
        window_ms: i64,
        max_per_window: i64,
    ) -> Result<bool, ManagerStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let cutoff = now.saturating_sub(window_ms);
            tx.execute(
                "DELETE FROM reasoning_stop_nudge_claim WHERE claimed_at <= ?1",
                params![cutoff],
            )?;
            let already_claimed = tx.query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM reasoning_stop_nudge_claim
                    WHERE session_id = ?1 AND message_id = ?2
                 )",
                params![session_id, message_id],
                |row| row.get::<_, bool>(0),
            )?;
            let claimed_in_window = tx.query_row(
                "SELECT COUNT(*) FROM reasoning_stop_nudge_claim WHERE session_id = ?1",
                params![session_id],
                |row| row.get::<_, i64>(0),
            )?;
            if already_claimed || claimed_in_window >= max_per_window {
                tx.commit()?;
                return Ok(false);
            }
            tx.execute(
                "INSERT INTO reasoning_stop_nudge_claim (session_id, message_id, claimed_at)
                 VALUES (?1, ?2, ?3)",
                params![session_id, message_id, now],
            )?;
            tx.commit()?;
            Ok(true)
        })
        .map_err(err)
    }

    fn release_reasoning_stop_nudge(
        &self,
        session_id: &str,
        message_id: &str,
    ) -> Result<(), ManagerStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "DELETE FROM reasoning_stop_nudge_claim
                 WHERE session_id = ?1 AND message_id = ?2",
                params![session_id, message_id],
            )?;
            Ok(())
        })
        .map_err(err)
    }

    fn prune_primary_session_evidence(
        &self,
        activity_cutoff_ms: i64,
    ) -> Result<usize, ManagerStoreError> {
        let due = self
            .with_read(|conn| {
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM primary_session_evidence WHERE last_activity_ms < ?1)",
                    [activity_cutoff_ms],
                    |row| row.get::<_, bool>(0),
                )
            })
            .map_err(err)?;
        if !due {
            return Ok(0);
        }
        self.with_board_input(|conn| {
            // Recheck the cutoff because activity can advance after the read.
            conn.execute(
                "DELETE FROM primary_session_evidence WHERE last_activity_ms < ?1",
                params![activity_cutoff_ms],
            )
        })
        .map_err(err)
    }

    fn observe_board_idle(
        &self,
        session_id: &str,
        is_idle: bool,
        observed_at: i64,
    ) -> Result<Option<BoardIdleTransition>, ManagerStoreError> {
        self.observe_board_idle_pooled(session_id, is_idle, observed_at)
    }

    fn record_task(
        &self,
        input: &RecordTaskInput,
        now: i64,
    ) -> Result<ManagerTaskRecord, ManagerStoreError> {
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            refuse_terminal_managed_parent(&tx, input.parent_session_id.as_deref())?;
            let task = insert_task_row(&tx, input, None, now)?;
            tx.commit()?;
            Ok(task)
        })
        .map_err(err)
    }

    fn get_task(
        &self,
        background_task_id: &str,
    ) -> Result<Option<ManagerTaskRecord>, ManagerStoreError> {
        self.with_read(|c| {
            let task = c
                .prepare_cached("SELECT * FROM manager_task WHERE background_task_id = ?1")?
                .query_row(params![background_task_id], |row| row_to_task(c, row))
                .optional()?;
            task.map(|task| crate::payload_archive::hydrate(c, task))
                .transpose()
        })
        .map_err(err)
    }

    fn worktree_reclaimed_at(
        &self,
        background_task_id: &str,
    ) -> Result<Option<i64>, ManagerStoreError> {
        self.with_read(|c| {
            let reclaimed_at = c
                .query_row(
                    "SELECT worktree_reclaimed_at FROM manager_task WHERE background_task_id = ?1",
                    params![background_task_id],
                    |row| row.get::<_, Option<i64>>(0),
                )
                .optional()?;
            Ok(reclaimed_at.flatten())
        })
        .map_err(err)
    }

    fn get_task_by_session(
        &self,
        session_id: &str,
    ) -> Result<Option<ManagerTaskRecord>, ManagerStoreError> {
        self.full_task_by_session(session_id)
    }

    fn list_tasks_by_session_ids(
        &self,
        session_ids: &[String],
    ) -> Result<Vec<ManagerTaskRecord>, ManagerStoreError> {
        if session_ids.is_empty() {
            return Ok(Vec::new());
        }
        self.with_conn(|c| {
            let placeholders = (1..=session_ids.len())
                .map(|n| format!("?{n}"))
                .collect::<Vec<_>>()
                .join(",");
            let mut stmt = c.prepare(&format!(
                "SELECT * FROM manager_task WHERE session_id IN ({placeholders})"
            ))?;
            let rows = stmt
                .query_map(
                    rusqlite::params_from_iter(session_ids.iter()),
                    crate::payload_archive::TaskPayload::from_row,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            crate::payload_archive::hydrate_many(c, rows)
        })
        .map_err(err)
    }

    fn list_tasks_by_ids(
        &self,
        task_ids: &[String],
    ) -> Result<Vec<ManagerTaskRecord>, ManagerStoreError> {
        if task_ids.is_empty() {
            return Ok(Vec::new());
        }
        self.with_conn(|c| {
            let placeholders = (1..=task_ids.len())
                .map(|n| format!("?{n}"))
                .collect::<Vec<_>>()
                .join(",");
            let mut stmt = c.prepare(&format!(
                "SELECT * FROM manager_task WHERE background_task_id IN ({placeholders})"
            ))?;
            let rows = stmt
                .query_map(
                    rusqlite::params_from_iter(task_ids.iter()),
                    crate::payload_archive::TaskPayload::from_row,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            crate::payload_archive::hydrate_many(c, rows)
        })
        .map_err(err)
    }

    fn list_tasks_updated_since(
        &self,
        since_ms: i64,
    ) -> Result<Vec<ManagerTaskRecord>, ManagerStoreError> {
        self.with_conn(|c| {
            let retry_updates = crate::mason_report_retry::updated_since_union(c)?;
            let mut stmt = c.prepare(&format!(
                "SELECT * FROM manager_task WHERE background_task_id IN (
                    SELECT background_task_id FROM manager_task WHERE time_updated >= ?1
                    UNION SELECT background_task_id FROM manager_task_run_heartbeat WHERE time_updated >= ?1
                    {retry_updates})
                 ORDER BY time_created",
            ))?;
            let rows = stmt
                .query_map(params![since_ms], crate::payload_archive::TaskPayload::from_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            crate::payload_archive::hydrate_legacy_list(c, rows)
        })
        .map_err(err)
    }

    fn list_tasks_by_owner(
        &self,
        owner_provider_id: &str,
    ) -> Result<Vec<ManagerTaskRecord>, ManagerStoreError> {
        self.with_conn(|c| {
            let mut stmt = c.prepare(
                "SELECT * FROM manager_task WHERE owner_provider_id = ?1 ORDER BY time_created",
            )?;
            let rows = stmt
                .query_map(
                    params![owner_provider_id],
                    crate::payload_archive::TaskPayload::from_row,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            crate::payload_archive::hydrate_legacy_list(c, rows)
        })
        .map_err(err)
    }

    fn list_task_owners_for_provider_recovery(&self) -> Result<Vec<String>, ManagerStoreError> {
        self.with_read(|c| {
            let mut stmt = c.prepare(LIST_TASK_OWNERS_FOR_PROVIDER_RECOVERY_SQL)?;
            let rows = stmt
                .query_map([], |row| row.get::<_, Option<String>>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows.into_iter().flatten().collect())
        })
        .map_err(err)
    }

    fn list_provider_recovery_tasks(
        &self,
        owner_provider_id: &str,
    ) -> Result<Vec<ProviderRecoveryTask>, ManagerStoreError> {
        self.with_read(|c| {
            let mut stmt = c.prepare(LIST_PROVIDER_RECOVERY_TASKS_SQL)?;
            let rows = stmt
                .query_map(params![owner_provider_id], |row| {
                    Ok(ProviderRecoveryTask {
                        background_task_id: row.get(0)?,
                        session_id: row.get(1)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn has_provider_recovery_tasks(
        &self,
        owner_provider_id: &str,
    ) -> Result<bool, ManagerStoreError> {
        self.with_read(|c| {
            c.query_row(
                HAS_PROVIDER_RECOVERY_TASKS_SQL,
                params![owner_provider_id],
                |row| row.get(0),
            )
        })
        .map_err(err)
    }

    fn rehome_prompt_affinity(
        &self,
        background_task_id: &str,
        to_provider: &str,
        rewrite_parent: bool,
        now: i64,
    ) -> Result<bool, ManagerStoreError> {
        self.with_board_input(|c| {
            let changed = if rewrite_parent {
                c.execute(
                    "UPDATE manager_task SET
                        owner_provider_id = ?2,
                        parent_provider_id = ?2,
                        row_version = row_version + 1,
                        time_updated = ?3
                     WHERE background_task_id = ?1 AND finalized_at IS NULL",
                    params![background_task_id, to_provider, now],
                )?
            } else {
                c.execute(
                    "UPDATE manager_task SET
                        owner_provider_id = ?2,
                        row_version = row_version + 1,
                        time_updated = ?3
                     WHERE background_task_id = ?1 AND finalized_at IS NULL",
                    params![background_task_id, to_provider, now],
                )?
            };
            Ok(changed == 1)
        })
        .map_err(err)
    }

    fn list_tasks_by_parent(
        &self,
        parent_session_id: &str,
    ) -> Result<Vec<ManagerTaskRecord>, ManagerStoreError> {
        self.with_conn(|c| {
            let mut stmt = c.prepare(
                "SELECT * FROM manager_task WHERE parent_session_id = ?1 ORDER BY time_created",
            )?;
            let rows = stmt
                .query_map(
                    params![parent_session_id],
                    crate::payload_archive::TaskPayload::from_row,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            crate::payload_archive::hydrate_many(c, rows)
        })
        .map_err(err)
    }

    fn list_children_admitted_before(
        &self,
        parent_session_id: &str,
        cutoff_ms: i64,
    ) -> Result<Vec<TerminalCascadeChild>, ManagerStoreError> {
        self.with_conn(|c| {
            let mut stmt = c.prepare(LIST_CHILDREN_ADMITTED_BEFORE_SQL)?;
            let rows = stmt
                .query_map(params![parent_session_id, cutoff_ms], |row| {
                    Ok(TerminalCascadeChild {
                        background_task_id: row.get(0)?,
                        task_state: row.get(1)?,
                        status_snapshot: row.get(2)?,
                        time_created: row.get(3)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn has_nonterminal_children(&self, parent_session_id: &str) -> Result<bool, ManagerStoreError> {
        self.with_read(|c| {
            c.query_row(
                HAS_NONTERMINAL_CHILDREN_SQL,
                params![parent_session_id],
                |row| row.get::<_, bool>(0),
            )
        })
        .map_err(err)
    }

    fn list_nonterminal_children(
        &self,
        parent_session_id: &str,
    ) -> Result<Vec<NonterminalChildRow>, ManagerStoreError> {
        self.with_read(|conn| {
            conn.prepare(LIST_NONTERMINAL_CHILDREN_SQL)?
                .query_map([parent_session_id], |row| {
                    Ok(NonterminalChildRow {
                        background_task_id: row.get("background_task_id")?,
                        session_id: row.get("session_id")?,
                        agent: row.get("agent")?,
                        progress_json: row.get("progress_json")?,
                        time_updated: row.get("time_updated")?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .map_err(err)
    }

    fn list_tasks_by_parent_page(
        &self,
        parent_session_id: &str,
        query: ManagerTaskPageQuery,
    ) -> Result<ManagerTaskPage, ManagerStoreError> {
        let limit = i64::try_from(query.limit)
            .map_err(|_| ManagerStoreError("page limit exceeds SQLite range".into()))?;
        let offset = i64::try_from(query.offset)
            .map_err(|_| ManagerStoreError("page offset exceeds SQLite range".into()))?;
        let predicate = task_list_status_predicate(query.status);
        let order = match query.order {
            ManagerTaskListOrder::Newest => "DESC",
            ManagerTaskListOrder::Oldest => "ASC",
        };
        self.with_conn(|c| {
            let total_count: i64 = c.query_row(
                &format!(
                    "SELECT COUNT(*) FROM manager_task WHERE parent_session_id = ?1 AND {predicate}"
                ),
                params![parent_session_id],
                |row| row.get(0),
            )?;
            let mut stmt = c.prepare(&format!(
                "SELECT * FROM manager_task WHERE parent_session_id = ?1 AND {predicate} \
                 ORDER BY time_created {order} LIMIT ?2 OFFSET ?3"
            ))?;
            let tasks = stmt
                .query_map(
                    params![parent_session_id, limit, offset],
                    crate::payload_archive::TaskPayload::from_row,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let tasks = crate::payload_archive::hydrate_many(c, tasks)?;
            Ok(ManagerTaskPage {
                tasks,
                total_count: total_count as usize,
                limit: query.limit,
                offset: query.offset,
            })
        })
        .map_err(err)
    }

    fn list_unfinalized_worktree_tasks(&self) -> Result<Vec<ManagerTaskRecord>, ManagerStoreError> {
        self.full_row_worktree_list_calls
            .fetch_add(1, Ordering::Relaxed);
        self.with_read(|c| {
            let mut stmt = c.prepare(
                "SELECT * FROM manager_task
                 WHERE worktree_json IS NOT NULL AND worktree_json != ''
                   AND finalized_at IS NULL AND worktree_reclaimed_at IS NULL
                 ORDER BY time_updated",
            )?;
            let rows = stmt
                .query_map([], row_to_task_projection)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            crate::task_run_heartbeat::hydrate_many(c, rows)
        })
        .map_err(err)
    }

    fn list_worktree_task_paths(&self) -> Result<Vec<String>, ManagerStoreError> {
        // A reclaimed worktree (finalized or not) no longer owns its directory, so it must not
        // protect that path: a pool slot later created at the same path would otherwise be
        // treated as task-owned and quarantined forever. The set is exactly the union of
        // `list_unfinalized_worktree_tasks` and `list_finalized_worktree_tasks`.
        self.with_read(|c| {
            let mut stmt = c.prepare(LIST_WORKTREE_TASK_PATHS_SQL)?;
            let rows = stmt
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<Vec<String>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn list_finalized_worktree_tasks(&self) -> Result<Vec<ManagerTaskRecord>, ManagerStoreError> {
        self.full_row_worktree_list_calls
            .fetch_add(1, Ordering::Relaxed);
        self.with_read(|c| {
            let mut stmt = c.prepare(
                "SELECT * FROM manager_task
                 WHERE worktree_json IS NOT NULL AND worktree_json != ''
                    AND finalized_at IS NOT NULL
                    AND worktree_reclaimed_at IS NULL
                 ORDER BY time_updated",
            )?;
            let rows = stmt
                .query_map([], row_to_task_projection)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            crate::task_run_heartbeat::hydrate_many(c, rows)
        })
        .map_err(err)
    }

    fn list_worktree_owners(
        &self,
    ) -> Result<Vec<prefrontal_core::manager::store::WorktreeOwner>, ManagerStoreError> {
        self.with_read(|c| {
            c.prepare(
                "SELECT background_task_id,task_state,status_snapshot,worktree_json
                 FROM manager_task
                 WHERE worktree_json IS NOT NULL AND worktree_json != ''
                   AND worktree_reclaimed_at IS NULL
                 ORDER BY finalized_at IS NOT NULL,time_updated,rowid",
            )?
            .query_map([], |row| {
                Ok(prefrontal_core::manager::store::WorktreeOwner {
                    background_task_id: row.get(0)?,
                    task_state: row.get(1)?,
                    status_snapshot: row.get(2)?,
                    worktree_json: row.get(3)?,
                })
            })?
            .collect()
        })
        .map_err(err)
    }

    fn list_worktree_reclaim_candidates(
        &self,
    ) -> Result<Vec<WorktreeReclaimCandidate>, ManagerStoreError> {
        self.with_read(|c| {
            let mut stmt = c.prepare(LIST_WORKTREE_RECLAIM_CANDIDATES_SQL)?;
            let rows = stmt
                .query_map([], |row| {
                    Ok(WorktreeReclaimCandidate {
                        background_task_id: row.get("background_task_id")?,
                        session_id: row.get("session_id")?,
                        task_state: row.get("task_state")?,
                        status_snapshot: row.get("status_snapshot")?,
                        terminal_reason: row.get("terminal_reason")?,
                        worktree_json: row.get("worktree_json")?,
                        worktree_version: row.get("worktree_version")?,
                        finalized_at: row.get("finalized_at")?,
                        time_updated: row.get("time_updated")?,
                        completed_at: row.get("completed_at")?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn list_task_output_prune_candidates(
        &self,
        finalized_before: i64,
        limit: usize,
    ) -> Result<Vec<TaskOutputPruneCandidate>, ManagerStoreError> {
        self.with_conn(|connection| {
            let mut statement = connection.prepare(
                "SELECT background_task_id,parent_directory FROM manager_task
                 WHERE write_output_to_file=1
                   AND parent_directory IS NOT NULL AND parent_directory!=''
                   AND task_state IN ('completed','error','cancelled','interrupt')
                   AND finalized_at IS NOT NULL AND finalized_at<?1
                   AND output_reclaimed_at IS NULL
                 ORDER BY finalized_at,background_task_id LIMIT ?2",
            )?;
            let rows = statement
                .query_map(params![finalized_before, limit.max(1) as i64], |row| {
                    Ok(TaskOutputPruneCandidate {
                        background_task_id: row.get(0)?,
                        parent_directory: row.get(1)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn record_task_output_reclaimed(
        &self,
        background_task_id: &str,
        now: i64,
    ) -> Result<(), ManagerStoreError> {
        self.with_board_input(|connection| {
            connection.execute(
                "UPDATE manager_task SET output_reclaimed_at=?2
                 WHERE background_task_id=?1 AND output_reclaimed_at IS NULL",
                params![background_task_id, now],
            )?;
            Ok(())
        })
        .map_err(err)
    }

    fn list_worktree_pool_candidate_repos(
        &self,
    ) -> Result<Vec<WorktreePoolCandidateRepo>, ManagerStoreError> {
        self.pool_candidate_repo_list_calls
            .fetch_add(1, Ordering::Relaxed);
        self.with_conn(|c| {
            let mut stmt = c.prepare_cached(WORKTREE_POOL_CANDIDATE_REPOS_SQL)?;
            let rows = stmt
                .query_map([], |row| {
                    Ok(WorktreePoolCandidateRepo {
                        repo_root: row.get(0)?,
                        finalized: row.get::<_, i64>(1)? != 0,
                        time_updated: row.get(2)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn list_worktree_pool_recent_launch_repos(
        &self,
        since_ms: i64,
    ) -> Result<Vec<WorktreePoolRecentLaunchRepo>, ManagerStoreError> {
        self.with_read(|c| {
            let mut stmt = c.prepare_cached(WORKTREE_POOL_RECENT_LAUNCH_REPOS_SQL)?;
            let rows = stmt
                .query_map([since_ms], |row| {
                    Ok(WorktreePoolRecentLaunchRepo {
                        repo_root: row.get(0)?,
                        last_launched_at: row.get(1)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn reserve_worktree_pool_slot(
        &self,
        repo_root: &str,
        path_prefix: &str,
        branch_prefix: &str,
        fill_attempt_token: &str,
        now: i64,
    ) -> Result<ReservedWorktreePoolSlot, ManagerStoreError> {
        self.reserve_owned_worktree_pool_slot(
            repo_root,
            None,
            None,
            path_prefix,
            branch_prefix,
            fill_attempt_token,
            now,
        )
    }

    fn reserve_owned_worktree_pool_slot(
        &self,
        repo_root: &str,
        project_id: Option<&str>,
        execution_binding_json: Option<&str>,
        path_prefix: &str,
        branch_prefix: &str,
        fill_attempt_token: &str,
        now: i64,
    ) -> Result<ReservedWorktreePoolSlot, ManagerStoreError> {
        // Verbatim Windows paths do not interpret a slash as a separator.
        // Keep the existing spelling for all other stored ownership keys.
        let slot_path = |ordinal: i64| {
            if cfg!(windows) && path_prefix.starts_with(r"\\?\") {
                format!(r"{path_prefix}\pool-{ordinal}")
            } else {
                format!("{path_prefix}/pool-{ordinal}")
            }
        };
        loop {
            let saved = self
                .with_read(|c| {
                    c.query_row(
                        "SELECT next_slot_ordinal FROM manager_pool_repo WHERE repo_root = ?1",
                        params![repo_root],
                        |row| row.get::<_, i64>(0),
                    )
                    .optional()
                })
                .map_err(err)?
                .unwrap_or(0);
            let mut ordinal = saved;
            // After a restore, workers may still use the directories whose
            // ordinals the restored store has not yet allocated.
            let (path, next) = loop {
                let path = slot_path(ordinal);
                let next = ordinal
                    .checked_add(1)
                    .ok_or_else(|| err(rusqlite::Error::InvalidQuery))?;
                match std::fs::symlink_metadata(&path) {
                    Ok(_) => ordinal = next,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        // Windows can return NotFound for a child of a regular file.
                        match std::fs::metadata(path_prefix) {
                            Ok(meta) if !meta.is_dir() => {
                                return Err(err(std::io::Error::from(
                                    std::io::ErrorKind::NotADirectory,
                                )));
                            }
                            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                                return Err(err(error));
                            }
                            _ => break (path, next),
                        }
                    }
                    Err(error) => return Err(err(error)),
                }
            };
            let reserved = self
                .with_conn(|c| {
                    let tx = crate::board_generations::transaction(c)?;
                    tx.execute(
                "INSERT OR IGNORE INTO manager_pool_repo (repo_root, updated_at) VALUES (?1, ?2)",
                params![repo_root, now],
            )?;
                    if tx.execute(
                        "UPDATE manager_pool_repo SET next_slot_ordinal = ?2, updated_at = ?3
                 WHERE repo_root = ?1 AND next_slot_ordinal = ?4",
                        params![repo_root, next, now, saved],
                    )? == 0
                    {
                        return Ok(None);
                    }
                    let branch = format!("{branch_prefix}{ordinal}");
                    tx.execute(
                        "INSERT INTO worktree_pool
                    (repo_root, path, branch, state, fill_attempt_token, created_at, row_version,
                     project_id, execution_binding_json)
                 VALUES (?1, ?2, ?3, 'reserved', ?4, ?5, 1, ?6, ?7)",
                        params![
                            repo_root,
                            path,
                            branch,
                            fill_attempt_token,
                            now,
                            project_id,
                            execution_binding_json
                        ],
                    )?;
                    let pool_id = tx.last_insert_rowid();
                    tx.commit()?;
                    Ok(Some(ReservedWorktreePoolSlot {
                        pool_id,
                        path,
                        branch,
                        fill_attempt_token: fill_attempt_token.to_string(),
                        row_version: 1,
                    }))
                })
                .map_err(err)?;
            if let Some(reserved) = reserved {
                return Ok(reserved);
            }
        }
    }

    fn get_worktree_pool_slot(
        &self,
        pool_id: i64,
    ) -> Result<Option<WorktreePoolRecord>, ManagerStoreError> {
        self.with_conn(|c| {
            c.query_row(
                "SELECT * FROM worktree_pool WHERE pool_id = ?1",
                params![pool_id],
                row_to_pool,
            )
            .optional()
        })
        .map_err(err)
    }

    fn list_worktree_pool_slots(
        &self,
        repo_root: Option<&str>,
    ) -> Result<Vec<WorktreePoolRecord>, ManagerStoreError> {
        self.with_read(|c| {
            let mut stmt = c.prepare(if repo_root.is_some() {
                "SELECT * FROM worktree_pool WHERE repo_root = ?1 ORDER BY pool_id"
            } else {
                "SELECT * FROM worktree_pool ORDER BY pool_id"
            })?;
            let rows = if let Some(repo_root) = repo_root {
                stmt.query_map(params![repo_root], row_to_pool)?
            } else {
                stmt.query_map([], row_to_pool)?
            };
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })
        .map_err(err)
    }

    fn transition_worktree_pool(
        &self,
        pool_id: i64,
        expected_row_version: i64,
        expected_state: WorktreePoolState,
        next_state: WorktreePoolState,
        now: i64,
    ) -> Result<WorktreePoolCasOutcome, ManagerStoreError> {
        self.with_conn(|c| {
            let changed = c.execute(
                "UPDATE worktree_pool
                 SET state = ?2, row_version = row_version + 1, last_verified_at = ?3
                 WHERE pool_id = ?1 AND row_version = ?4 AND state = ?5",
                params![
                    pool_id,
                    next_state.as_str(),
                    now,
                    expected_row_version,
                    expected_state.as_str()
                ],
            )?;
            pool_cas_outcome(c, pool_id, changed)
        })
        .map_err(err)
    }

    fn publish_worktree_pool_ready(
        &self,
        pool_id: i64,
        expected_row_version: i64,
        fill_attempt_token: &str,
        head_sha_at_fill: &str,
        hydration_config_digest: &str,
        now: i64,
    ) -> Result<WorktreePoolCasOutcome, ManagerStoreError> {
        self.with_conn(|c| {
            let changed = c.execute(
                "UPDATE worktree_pool
                 SET state = 'ready', head_sha_at_fill = ?2,
                     hydration_config_digest = ?3, last_verified_at = ?4,
                     row_version = row_version + 1
                 WHERE pool_id = ?1 AND row_version = ?5 AND state = 'filling'
                   AND fill_attempt_token = ?6",
                params![
                    pool_id,
                    head_sha_at_fill,
                    hydration_config_digest,
                    now,
                    expected_row_version,
                    fill_attempt_token
                ],
            )?;
            pool_cas_outcome(c, pool_id, changed)
        })
        .map_err(err)
    }

    fn claim_worktree_pool_acquire(
        &self,
        pool_id: i64,
        expected_row_version: i64,
        acquire_intent_json: &str,
        now: i64,
    ) -> Result<WorktreePoolCasOutcome, ManagerStoreError> {
        self.with_conn(|c| {
            let changed = c.execute(
                "UPDATE worktree_pool
                 SET state = 'acquiring', acquire_intent_json = ?2,
                     row_version = row_version + 1, last_verified_at = ?3
                 WHERE pool_id = ?1 AND row_version = ?4 AND state = 'ready'",
                params![pool_id, acquire_intent_json, now, expected_row_version],
            )?;
            pool_cas_outcome(c, pool_id, changed)
        })
        .map_err(err)
    }

    fn adopt_worktree_pool_slot(
        &self,
        task_id: &str,
        expected_task_worktree_version: i64,
        planned_path: &str,
        full_materialized_worktree_json: &str,
        pool_id: i64,
        expected_pool_row_version: i64,
        now: i64,
    ) -> Result<WorktreePoolAdoptionOutcome, ManagerStoreError> {
        let materialized: serde_json::Value = serde_json::from_str(full_materialized_worktree_json)
            .map_err(|e| ManagerStoreError(format!("invalid materialized worktree JSON: {e}")))?;
        // The worktree serializer omits pendingCreate when it is false.
        // An omitted flag is materialized; only an explicit true is rejected.
        if materialized
            .get("pendingCreate")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
        {
            return Err(ManagerStoreError(
                "pool adoption requires pendingCreate=false".to_string(),
            ));
        }
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let worktree_json =
                preserve_worktree_identity(&tx, task_id, full_materialized_worktree_json)?;
            let task_changed = tx.execute(
                "UPDATE manager_task
                 SET worktree_json = ?2, worktree_reclaimed_at = NULL,
                     worktree_version = worktree_version + 1, time_updated = ?3
                 WHERE background_task_id = ?1
                   AND worktree_version = ?4
                   AND worktree_reclaimed_at IS NULL
                   AND (task_state IS NULL OR task_state NOT IN
                        ('completed', 'error', 'cancelled', 'interrupt'))
                   AND json_extract(worktree_json, '$.path') = ?5
                   AND json_extract(worktree_json, '$.pendingCreate') = 1",
                params![
                    task_id,
                    worktree_json,
                    now,
                    expected_task_worktree_version,
                    planned_path
                ],
            )?;
            if task_changed != 1 {
                drop(tx);
                return read_pool_adoption_loss(c, task_id, pool_id);
            }
            let pool_changed = tx.execute(
                "UPDATE worktree_pool
                 SET state = 'consumed', acquire_intent_json = NULL,
                     row_version = row_version + 1, last_verified_at = ?2
                 WHERE pool_id = ?1 AND row_version = ?3
                   AND state IN ('acquiring', 'quarantined_pending_guard')",
                params![pool_id, now, expected_pool_row_version],
            )?;
            if pool_changed != 1 {
                drop(tx);
                return read_pool_adoption_loss(c, task_id, pool_id);
            }
            // The worker now runs in the pool slot, not the planned checkout. A
            // worker scope already published names the planned folder, which
            // the daemon keeps for the scope's epoch, so start the next epoch.
            if materialized.get("path").and_then(serde_json::Value::as_str) != Some(planned_path) {
                crate::session_scope::begin_next_task_scope_epoch_for_moved_checkout_tx(
                    &tx, task_id, now,
                )?;
            }
            let task_version: i64 = tx.query_row(
                "SELECT worktree_version FROM manager_task WHERE background_task_id = ?1",
                params![task_id],
                |row| row.get(0),
            )?;
            let pool_version: i64 = tx.query_row(
                "SELECT row_version FROM worktree_pool WHERE pool_id = ?1",
                params![pool_id],
                |row| row.get(0),
            )?;
            tx.commit()?;
            Ok(WorktreePoolAdoptionOutcome::Applied {
                task_worktree_version: task_version,
                pool_row_version: pool_version,
            })
        })
        .map_err(err)
    }

    fn delete_worktree_pool_slot(
        &self,
        pool_id: i64,
        expected_row_version: i64,
        expected_state: WorktreePoolState,
    ) -> Result<WorktreePoolCasOutcome, ManagerStoreError> {
        self.with_conn(|c| {
            let changed = c.execute(
                "DELETE FROM worktree_pool
                 WHERE pool_id = ?1 AND row_version = ?2 AND state = ?3",
                params![pool_id, expected_row_version, expected_state.as_str()],
            )?;
            if changed == 0 {
                pool_cas_outcome(c, pool_id, 0)
            } else {
                Ok(WorktreePoolCasOutcome::Applied {
                    row_version: expected_row_version + 1,
                })
            }
        })
        .map_err(err)
    }

    fn record_worktree_pool_label_failure(
        &self,
        repo_root: &str,
        error: &str,
        now: i64,
    ) -> Result<(), ManagerStoreError> {
        self.with_conn(|c| {
            c.execute(
                "INSERT INTO manager_pool_repo
                    (repo_root, failed_label_count, last_error, updated_at)
                 VALUES (?1, 1, ?2, ?3)
                 ON CONFLICT(repo_root) DO UPDATE SET
                   failed_label_count = manager_pool_repo.failed_label_count + 1,
                   last_error = excluded.last_error, updated_at = excluded.updated_at",
                params![repo_root, error, now],
            )?;
            Ok(())
        })
        .map_err(err)
    }

    fn worktree_pool_label_tombstone(
        &self,
        repo_root: &str,
    ) -> Result<Option<(i64, Option<String>, i64)>, ManagerStoreError> {
        self.with_conn(|c| {
            c.query_row(
                "SELECT failed_label_count, last_error, updated_at
                 FROM manager_pool_repo WHERE repo_root = ?1",
                params![repo_root],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
        })
        .map_err(err)
    }

    fn mark_worktree_reclaimed(
        &self,
        background_task_id: &str,
        expected_worktree_version: i64,
        reclaimed_at: i64,
    ) -> Result<WorktreeCasOutcome, ManagerStoreError> {
        self.with_conn(|c| {
            // One transaction, so a cancelled task's end is queued with its reclaim.
            let tx = c.unchecked_transaction()?;
            let changed = tx.execute(
                "UPDATE manager_task
                 SET worktree_reclaimed_at = ?2,
                     worktree_version = worktree_version + 1,
                     time_updated = ?3
                 WHERE background_task_id = ?1 AND worktree_version = ?4",
                params![
                    background_task_id,
                    reclaimed_at,
                    reclaimed_at,
                    expected_worktree_version
                ],
            )?;
            if changed > 0 {
                crate::entorhinal_session_sync::queue_ended_session_end_tx(
                    &tx,
                    background_task_id,
                    reclaimed_at,
                )?;
            }
            let outcome = worktree_cas_outcome(&tx, background_task_id, changed)?;
            tx.commit()?;
            Ok(outcome)
        })
        .map_err(err)
    }

    fn save_module_config(
        &self,
        key: &str,
        value_json: &str,
        now: i64,
    ) -> Result<(), ManagerStoreError> {
        save_module_config(self, key, value_json, now)
    }

    fn load_module_config(&self, key: &str) -> Result<Option<String>, ManagerStoreError> {
        load_module_config(self, key)
    }

    fn list_non_terminal_tasks(&self) -> Result<Vec<ManagerTaskRecord>, ManagerStoreError> {
        self.with_read(|c| {
            let mut stmt = c.prepare(
                "SELECT * FROM manager_task
                 WHERE recovery_state != 'terminal'
                    AND task_state NOT IN ('completed','error','cancelled','interrupt')
                 ORDER BY time_created",
            )?;
            let rows = stmt
                .query_map([], row_to_task_projection)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            crate::task_run_heartbeat::hydrate_many(c, rows)
        })
        .map_err(err)
    }

    fn list_stale_completion_sweep_candidates(
        &self,
        updated_before_or_at: i64,
        limit: usize,
    ) -> Result<Vec<ManagerTaskRecord>, ManagerStoreError> {
        self.list_stale_completion_sweep_candidates_after(updated_before_or_at, limit, None)
    }

    fn list_completed_work_missing_delivery(
        &self,
        limit: usize,
    ) -> Result<Vec<ManagerTaskRecord>, ManagerStoreError> {
        self.list_completed_work_missing_delivery_at(limit, crate::now_ms())
    }

    fn record_completed_delivery_backfill_irreparable(
        &self,
        background_task_id: &str,
        observed_at: i64,
    ) -> Result<(), ManagerStoreError> {
        self.record_completed_delivery_backfill_disposition(
            background_task_id,
            CompletedDeliveryBackfillDisposition::Irreparable,
            observed_at,
        )
    }

    fn record_completed_delivery_backfill_disposition(
        &self,
        background_task_id: &str,
        disposition: CompletedDeliveryBackfillDisposition,
        observed_at: i64,
    ) -> Result<(), ManagerStoreError> {
        self.with_conn(|c| {
            c.execute(
                "INSERT INTO manager_completed_delivery_backfill_disposition(
                   background_task_id, disposition, observed_at
                 ) VALUES (?1, ?2, ?3)
                 ON CONFLICT(background_task_id) DO UPDATE SET
                   disposition=excluded.disposition, observed_at=excluded.observed_at
                 WHERE manager_completed_delivery_backfill_disposition.observed_at <
                   (SELECT COALESCE(started_at,time_created) FROM manager_task
                    WHERE background_task_id=excluded.background_task_id)",
                params![background_task_id, disposition.as_str(), observed_at],
            )?;
            Ok(())
        })
        .map_err(err)
    }

    fn set_task_session(
        &self,
        background_task_id: &str,
        session_id: &str,
        expected_row_version: i64,
        now: i64,
    ) -> Result<TaskCasOutcome, ManagerStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let outcome = set_task_session_tx(
                &tx,
                background_task_id,
                session_id,
                expected_row_version,
                now,
            )?;
            tx.commit()?;
            Ok(outcome)
        })
        .map_err(err)
    }

    fn set_task_substrate_run_json(
        &self,
        background_task_id: &str,
        substrate_run_json: Option<&str>,
        now: i64,
    ) -> Result<(), ManagerStoreError> {
        self.set_task_run_observation(background_task_id, substrate_run_json, None, now)
            .map_err(err)
    }

    fn rehome_task_provider(
        &self,
        background_task_id: &str,
        from_provider: &str,
        to_provider: &str,
        now: i64,
    ) -> Result<bool, ManagerStoreError> {
        self.with_board_input(|c| {
            // Each provider column rewrites INDEPENDENTLY (owner-dead/parent-live rewrites only
            // owner). Guarded to non-terminal rows still referencing `from`; row_version bumps so
            // any concurrent CAS holder re-reads before writing.
            let changed = c.execute(
                "UPDATE manager_task SET
                    owner_provider_id = CASE WHEN owner_provider_id = ?2 THEN ?3 ELSE owner_provider_id END,
                    parent_provider_id = CASE WHEN parent_provider_id = ?2 THEN ?3 ELSE parent_provider_id END,
                    row_version = row_version + 1,
                    time_updated = ?4
                 WHERE background_task_id = ?1
                   AND (owner_provider_id = ?2 OR parent_provider_id = ?2)
                   AND task_state NOT IN ('completed','error','cancelled','interrupt')",
                params![background_task_id, from_provider, to_provider, now],
            )?;
            Ok(changed == 1)
        })
        .map_err(err)
    }

    fn update_task_state(
        &self,
        background_task_id: &str,
        update: &TaskStateUpdate,
        expected_row_version: i64,
        now: i64,
    ) -> Result<TaskCasOutcome, ManagerStoreError> {
        let progress_json = update
            .progress_json
            .as_deref()
            .map(crate::task_run_heartbeat::without_active_at);
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            // A queued campaign task may outlive its launch acknowledgement.
            // Check cancellation in the transaction that changes it to starting.
            if update.task_state.as_deref() == Some("starting") {
                if let Some(item_id) = crate::work_graph::work_item_for_execution_conn(&tx, background_task_id)? {
                    if crate::work_graph::fail_terminal_dispatch_tx(&tx, &item_id)? {
                        tx.commit()?;
                        return Ok(TaskCasOutcome::Lost);
                    }
                }
            }
            // COALESCE(?, col): a None bind is NULL, which keeps the existing value;
            // a Some value replaces it. So a partial update sets only the provided
            // fields. (Columns intended to be NULLABLE-to-NULL are not in this set;
            // these fields only advance through this partial-update API.)
            // Slot-wait requests are scheduler-owned, not observer progress. Preserve the
            // durable payload even when an observer replaces its entire progress document.
            let changed = tx.execute(
                "UPDATE manager_task SET
                    task_state = COALESCE(?1, task_state),
                    status_snapshot = COALESCE(?2, status_snapshot),
                    recovery_state = COALESCE(?3, recovery_state),
                    terminal_reason = COALESCE(?4, terminal_reason),
                    last_error = COALESCE(?5, last_error),
                    progress_json = CASE
                        WHEN ?6 IS NULL THEN progress_json
                        WHEN json_valid(progress_json) AND json_type(progress_json, '$.slot_prompt') = 'object'
                        THEN json_set(?6, '$.slot_prompt', json_extract(progress_json, '$.slot_prompt'),
                            '$.startupSteers', COALESCE(json_extract(?6, '$.startupSteers'), json_extract(progress_json, '$.startupSteers'), json('[]')))
                        ELSE ?6 END,
                    owner_provider_id = COALESCE(?7, owner_provider_id),
                    started_at = COALESCE(?8, started_at),
                    completed_at = COALESCE(?9, completed_at),
                    finalized_at = COALESCE(?10, finalized_at),
                    model_json = COALESCE(?14, model_json),
                    row_version = row_version + 1,
                    time_updated = ?11
                 WHERE background_task_id = ?12 AND row_version = ?13
                   AND (?1='cancelled' OR NOT EXISTS(SELECT 1 FROM manager_task_pause p WHERE p.background_task_id=manager_task.background_task_id AND p.resumed_at IS NULL))",
                params![
                    update.task_state,
                    update.status_snapshot,
                    update.recovery_state,
                    update.terminal_reason,
                    update.last_error,
                    progress_json,
                    update.owner_provider_id,
                    update.started_at,
                    update.completed_at,
                    update.finalized_at,
                    now,
                    background_task_id,
                    expected_row_version,
                    update.model_json,
                ],
            )?;
            if changed == 1 {
                if let Some(message_key) = &update.queued_prompt {
                    crate::worker_prompt::accept_draft(&tx, background_task_id, message_key)?;
                }
                if update.task_state.as_deref() == Some("starting") {
                    crate::attribution::jobs::start_worker(&tx, background_task_id, now)?;
                }
                delivery_backfill::refresh_after_state_update(&tx, background_task_id, update)?;
                if let Some(state) = update.task_state.as_deref() {
                    if matches!(state, "completed" | "error" | "cancelled" | "interrupt") {
                        settle_moot_task_intents_tx(&tx, background_task_id, state, now)?;
                    }
                }
                run_close::settle_task_state_update_tx(&tx, background_task_id, update, now)?;
                crate::entorhinal_session_sync::queue_ended_session_end_tx(&tx, background_task_id, now)?;
            }
            let outcome = cas_outcome(&tx, background_task_id, changed)?;
            tx.commit()?;
            Ok(outcome)
        })
        .map_err(err)
    }

    fn list_slot_prompt_tasks(&self) -> Result<Vec<ManagerTaskRecord>, ManagerStoreError> {
        self.with_read(slot_prompt::list).map_err(err)
    }

    fn update_slot_prompt(
        &self,
        task_id: &str,
        payload: Option<&str>,
        expected_row_version: i64,
        now: i64,
    ) -> Result<TaskCasOutcome, ManagerStoreError> {
        self.with_board_input(|c| {
            let changed = c.execute(
                "UPDATE manager_task SET progress_json = CASE WHEN ?2 IS NULL
                    THEN json_remove(COALESCE(progress_json, '{}'), '$.slot_prompt')
                    ELSE json_set(COALESCE(progress_json, '{}'), '$.slot_prompt', json(?2)) END,
                 row_version = row_version + 1, time_updated = ?4
                 WHERE background_task_id = ?1 AND row_version = ?3",
                params![task_id, payload, expected_row_version, now],
            )?;
            cas_outcome(c, task_id, changed)
        })
        .map_err(err)
    }

    fn clear_slot_prompt(
        &self,
        task_id: &str,
        effect_id: Option<&str>,
        now: i64,
    ) -> Result<bool, ManagerStoreError> {
        self.with_board_input(|c| {
            c.execute(
                "UPDATE manager_task SET progress_json = json_remove(progress_json, '$.slot_prompt', '$.startupSteers'),
                 row_version = row_version + 1, time_updated = ?2
                 WHERE background_task_id = ?1 AND json_valid(progress_json)
                 AND json_type(progress_json, '$.slot_prompt') = 'object'
                 AND (?3 IS NULL OR json_extract(progress_json, '$.slot_prompt.effect_id') = ?3)",
                params![task_id, now, effect_id],
            ).map(|changed| changed > 0)
        }).map_err(err)
    }

    fn clear_task_last_error(
        &self,
        background_task_id: &str,
        expected_error: &str,
        expected_row_version: i64,
        now: i64,
    ) -> Result<TaskCasOutcome, ManagerStoreError> {
        self.with_board_input(|c| {
            let changed = c.execute(
                "UPDATE manager_task
                 SET last_error=NULL,
                     progress_json=CASE WHEN json_valid(progress_json)
                         THEN json_remove(progress_json,'$.runnerCauses') ELSE progress_json END,
                     row_version=row_version+1,time_updated=?4
                 WHERE background_task_id=?1 AND last_error=?2 AND row_version=?3
                   AND task_state='running'",
                params![
                    background_task_id,
                    expected_error,
                    expected_row_version,
                    now
                ],
            )?;
            cas_outcome(c, background_task_id, changed)
        })
        .map_err(err)
    }

    fn set_task_model_and_routing(
        &self,
        background_task_id: &str,
        model_json: &str,
        routing_json: &str,
        expected_row_version: i64,
        now: i64,
    ) -> Result<TaskCasOutcome, ManagerStoreError> {
        self.with_board_input(|c| {
            let changed = c.execute(
                "UPDATE manager_task SET
                    model_json = ?2,
                    routing_json = ?3,
                    row_version = row_version + 1,
                    time_updated = ?4
                 WHERE background_task_id = ?1
                   AND row_version = ?5
                   AND finalized_at IS NULL
                   AND task_state IN ('completed','error')",
                params![
                    background_task_id,
                    model_json,
                    routing_json,
                    now,
                    expected_row_version
                ],
            )?;
            cas_outcome(c, background_task_id, changed)
        })
        .map_err(err)
    }

    fn rebind_queued_task(
        &self,
        background_task_id: &str,
        model_json: &str,
        routing_json: &str,
        expected_row_version: i64,
        now: i64,
    ) -> Result<TaskCasOutcome, ManagerStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let changed = tx.execute(
                "UPDATE manager_task SET model_json=?2, routing_json=?3,
                    initial_prompt_json=CASE WHEN json_valid(initial_prompt_json)
                        THEN json_set(initial_prompt_json,'$.model',json(?2)) ELSE initial_prompt_json END,
                    row_version=row_version+1, time_updated=?4
                 WHERE background_task_id=?1 AND row_version=?5
                    AND task_state='pending' AND session_id IS NULL AND started_at IS NULL
                    AND finalized_at IS NULL",
                params![background_task_id, model_json, routing_json, now, expected_row_version],
            )?;
            if changed != 0 {
                crate::session_scope::refresh_task_scope_tx(&tx, background_task_id, now)?;
            }
            let result = cas_outcome(&tx, background_task_id, changed)?;
            tx.commit_input()?;
            Ok(result)
        }).map_err(err)
    }

    fn set_live_task_model_and_routing(
        &self,
        background_task_id: &str,
        model_json: &str,
        routing_json: &str,
        expected_row_version: i64,
        now: i64,
    ) -> Result<TaskCasOutcome, ManagerStoreError> {
        self.with_board_input(|c| {
            use prefrontal_core::manager::substrate::WorkerPlacement;
            let previous: Option<(Option<String>, Option<String>)> = c.query_row(
                "SELECT model_json,substrate FROM manager_task WHERE background_task_id=?1 AND row_version=?2 AND session_id IS NOT NULL",
                params![background_task_id,expected_row_version], |row| Ok((row.get(0)?,row.get(1)?)),
            ).optional()?;
            if let Some((previous_model, substrate)) = previous {
                let previous = WorkerPlacement::for_task(previous_model.as_deref(), substrate.as_deref());
                let next = WorkerPlacement::for_task(Some(model_json), substrate.as_deref());
                if previous != next {
                    return Ok(TaskCasOutcome::Lost);
                }
            }
            let changed = c.execute(
                "UPDATE manager_task SET
                    model_json = ?2,
                    routing_json = ?3,
                    progress_json = CASE WHEN json_valid(progress_json)
                        THEN json_remove(progress_json, '$.runnerCauses', '$.sessionErrorAutoResume.pendingRunnerFailure')
                        ELSE progress_json END,
                    row_version = row_version + 1,
                    time_updated = ?4
                 WHERE background_task_id = ?1
                   AND row_version = ?5
                   AND finalized_at IS NULL
                   AND task_state IN ('running','starting')",
                params![
                    background_task_id,
                    model_json,
                    routing_json,
                    now,
                    expected_row_version
                ],
            )?;
            cas_outcome(c, background_task_id, changed)
        })
        .map_err(err)
    }

    fn claim_completing(
        &self,
        background_task_id: &str,
        update: &TaskStateUpdate,
        expected_row_version: i64,
        decision_watermark: i64,
        now: i64,
    ) -> Result<TaskCasOutcome, ManagerStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let outcome = crate::awaited_work::holds::claim_completing_conn(
                &tx,
                background_task_id,
                update,
                expected_row_version,
                decision_watermark,
                now,
                true,
                false,
            )?;
            tx.commit()?;
            Ok(outcome)
        })
        .map_err(err)
    }

    fn claim_completing_after_completed_run(
        &self,
        background_task_id: &str,
        update: &TaskStateUpdate,
        expected_row_version: i64,
        decision_watermark: i64,
        now: i64,
    ) -> Result<TaskCasOutcome, ManagerStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let outcome = crate::awaited_work::holds::claim_completing_conn(
                &tx,
                background_task_id,
                update,
                expected_row_version,
                decision_watermark,
                now,
                false,
                false,
            )?;
            tx.commit()?;
            Ok(outcome)
        })
        .map_err(err)
    }

    fn terminalize_with_intents(
        &self,
        background_task_id: &str,
        update: &TaskStateUpdate,
        expected_row_version: i64,
        intents: &[FinalizationIntentSpec],
        require_unbound: bool,
        forbid_if_result: bool,
        now: i64,
    ) -> Result<TaskCasOutcome, ManagerStoreError> {
        self.terminalize_with_completion(
            background_task_id,
            update,
            expected_row_version,
            intents,
            None,
            require_unbound,
            forbid_if_result,
            now,
        )
        .map(|(outcome, _)| outcome)
    }

    fn snapshot_result(
        &self,
        input: &SnapshotTaskResultInput,
    ) -> Result<Option<TaskResultRecord>, ManagerStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            // Retrying finalization for one run must remain write-once, while a later
            // follow-up run must append a declaration. `started_at` is reset by the
            // follow-up claim, so a declaration at or after that boundary belongs to
            // the current run and suppresses another append.
            // Both writes require `completing`; the transition to `completed`
            // refreshes backfill membership using the committed snapshot.
            tx.execute(
                "UPDATE manager_task_result SET
                    result_text=?2,result_summary=?3,output_file_path=?4,
                    snapshot_error=?5,snapshotted_at=?6,source_session_id=?7
                 WHERE background_task_id=?1
                   AND declaration_ordinal=(
                     SELECT MAX(newest.declaration_ordinal)
                     FROM manager_task_result newest
                     WHERE newest.background_task_id=?1
                   )
                   AND snapshotted_at >= COALESCE((
                     SELECT started_at FROM manager_task WHERE background_task_id=?1
                   ),(
                     SELECT time_created FROM manager_task WHERE background_task_id=?1
                   ))
                   AND EXISTS (
                     SELECT 1 FROM manager_task
                     WHERE background_task_id=?1 AND task_state='completing'
                   )
                   AND (result_text IS NULL OR result_text='')
                   AND ?2 IS NOT NULL AND ?2 != ''",
                params![
                    input.background_task_id,
                    input.result_text,
                    input.result_summary,
                    input.output_file_path,
                    input.snapshot_error,
                    input.snapshotted_at,
                    input.source_session_id,
                ],
            )?;
            tx.execute(
                "INSERT INTO manager_task_result
                    (background_task_id,declaration_ordinal,result_text,result_summary,
                     output_file_path,snapshot_error,snapshotted_at,source_session_id)
                 SELECT ?1,
                        COALESCE((SELECT MAX(result.declaration_ordinal)+1
                                  FROM manager_task_result result
                                  WHERE result.background_task_id=?1),1),
                        ?2,?3,?4,?5,?6,?7
                 FROM manager_task task
                 WHERE task.background_task_id=?1 AND task.task_state='completing'
                   AND NOT EXISTS (
                     SELECT 1 FROM manager_task_result current
                     WHERE current.background_task_id=?1
                       AND current.snapshotted_at >= COALESCE(task.started_at,task.time_created)
                   )",
                params![
                    input.background_task_id,
                    input.result_text,
                    input.result_summary,
                    input.output_file_path,
                    input.snapshot_error,
                    input.snapshotted_at,
                    input.source_session_id,
                ],
            )?;
            let saved = tx
                .query_row(
                    "SELECT * FROM manager_task_result
                     WHERE background_task_id=?1
                     ORDER BY declaration_ordinal DESC LIMIT 1",
                    params![input.background_task_id],
                    row_to_result,
                )
                .optional()?;
            tx.commit()?;
            Ok(saved)
        })
        .map_err(err)
    }

    fn get_result(
        &self,
        background_task_id: &str,
    ) -> Result<Option<TaskResultRecord>, ManagerStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT * FROM manager_task_result
                 WHERE background_task_id=?1
                 ORDER BY declaration_ordinal DESC LIMIT 1",
                params![background_task_id],
                row_to_result,
            )
            .optional()
        })
        .map_err(err)
    }

    fn record_terminal_delivery_result(
        &self,
        background_task_id: &str,
        result_text: &str,
        source_session_id: &str,
        now: i64,
    ) -> Result<bool, ManagerStoreError> {
        self.append_terminal_delivery(
            background_task_id,
            result_text,
            source_session_id,
            now,
            false,
        )
    }

    fn set_worktree(
        &self,
        background_task_id: &str,
        worktree_json: &str,
        expected_worktree_version: i64,
        now: i64,
    ) -> Result<WorktreeCasOutcome, ManagerStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let worktree_json = preserve_worktree_identity(&tx, background_task_id, worktree_json)?;
            let reclaimed_at = worktree_cleanup_completed_at(&worktree_json);
            let changed = tx.execute(
                "UPDATE manager_task
                 SET worktree_json = ?2,
                     worktree_reclaimed_at = ?5,
                     worktree_version = worktree_version + 1,
                     time_updated = ?3
                 WHERE background_task_id = ?1 AND worktree_version = ?4",
                params![
                    background_task_id,
                    worktree_json,
                    now,
                    expected_worktree_version,
                    reclaimed_at
                ],
            )?;
            if changed == 1 && reclaimed_at.is_some() {
                let value: Value = serde_json::from_str(&worktree_json).unwrap_or(Value::Null);
                if let Some(path) = value["path"].as_str().filter(|path| {
                    std::path::Path::new(path).file_name().and_then(|name| name.to_str())
                        .and_then(|name| name.strip_prefix("pool-"))
                        .is_some_and(|id| !id.is_empty() && id.bytes().all(|byte| byte.is_ascii_digit()))
                }) {
                    // Finalized cleanup owns its JSON completion marker. Stamp older owners in
                    // the same transaction so they cannot retain ownership of an absent pool path.
                    // The predicates repeat manager_task_worktree_owned_paths_idx exactly so
                    // SQLite seeks by path, and INDEXED BY makes the statement fail to
                    // prepare rather than fall back to scanning every task row while
                    // it holds the writer.
                    let stamped = tx.prepare(
                        "UPDATE manager_task INDEXED BY manager_task_worktree_owned_paths_idx
                         SET worktree_reclaimed_at=?3,
                         worktree_version=worktree_version+1,time_updated=?3
                         WHERE background_task_id != ?1
                           AND worktree_json IS NOT NULL AND worktree_json != ''
                           AND worktree_reclaimed_at IS NULL
                           AND CASE WHEN json_valid(worktree_json)
                                    THEN json_type(worktree_json, '$.path') ELSE NULL END = 'text'
                           AND CASE WHEN json_valid(worktree_json)
                                     AND json_type(worktree_json, '$.path') = 'text'
                                    THEN json_extract(worktree_json, '$.path') END = ?2
                           AND (time_created,rowid) < (SELECT time_created,rowid FROM manager_task WHERE background_task_id=?1)
                         RETURNING background_task_id",
                    )?
                    .query_map(params![background_task_id, path, reclaimed_at], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                    // A cancelled older owner's session ends with its reclaimed checkout.
                    for owner in stamped {
                        crate::entorhinal_session_sync::queue_ended_session_end_tx(&tx, &owner, now)?;
                    }
                }
            }
            if changed == 1 && reclaimed_at.is_some() {
                crate::entorhinal_session_sync::queue_ended_session_end_tx(&tx, background_task_id, now)?;
            }
            let outcome = worktree_cas_outcome(&tx, background_task_id, changed)?;
            tx.commit_input()?;
            Ok(outcome)
        })
        .map_err(err)
    }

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
    ) -> Result<WorktreeCasOutcome, ManagerStoreError> {
        self.with_conn(|c| {
            let worktree_json = preserve_worktree_identity(c, background_task_id, worktree_json)?;
            // A claim updates the checkout version but does not mean work moved or caches were removed.
            // If all output has to be retained, the next idle sweep can try it again.
            let changed = c.execute(
                "UPDATE manager_task
                 SET worktree_json = ?2,
                     worktree_version = worktree_version + 1
                 WHERE background_task_id = ?1
                    AND worktree_version = ?4
                     AND started_at IS ?8
                    AND task_state IN ('completed','error','cancelled','interrupt')
                    AND ?5 > 0
                     AND ((task_state = 'interrupt' AND ?7)
                         OR (?3 - MAX(COALESCE(completed_at, 0), time_updated)) >=
                             CASE WHEN task_state = 'completed' THEN ?6 ELSE ?5 END)",
                params![
                    background_task_id,
                    worktree_json,
                    now,
                    expected_worktree_version,
                    inactive_timeout_ms,
                    review_grace_ms,
                    carried_interrupt,
                    expected_started_at
                ],
            )?;
            worktree_cas_outcome(c, background_task_id, changed)
        })
        .map_err(err)
    }

    fn set_worktree_and_initial_prompt(
        &self,
        background_task_id: &str,
        worktree_json: &str,
        initial_prompt_json: Option<&str>,
        internal_doc_launch_hashes_json: Option<&str>,
        expected_worktree_version: i64,
        now: i64,
    ) -> Result<WorktreeCasOutcome, ManagerStoreError> {
        self.with_conn(|c| {
            let worktree_json = preserve_worktree_identity(c, background_task_id, worktree_json)?;
            let reclaimed_at = worktree_cleanup_completed_at(&worktree_json);
            // One transaction, so a cancelled task's end is queued with its reclaim.
            let tx = c.unchecked_transaction()?;
            let changed = tx.execute(
                "UPDATE manager_task
                 SET worktree_json = ?2,
                     initial_prompt_json = COALESCE(?3, initial_prompt_json),
                     internal_doc_launch_hashes_json = COALESCE(internal_doc_launch_hashes_json, ?6),
                     worktree_reclaimed_at = ?7,
                     worktree_version = worktree_version + 1,
                     time_updated = ?4
                 WHERE background_task_id = ?1 AND worktree_version = ?5",
                params![
                    background_task_id,
                    worktree_json,
                    initial_prompt_json,
                    now,
                    expected_worktree_version,
                    internal_doc_launch_hashes_json,
                    reclaimed_at
                ],
            )?;
            if changed == 1 && reclaimed_at.is_some() {
                crate::entorhinal_session_sync::queue_ended_session_end_tx(&tx, background_task_id, now)?;
            }
            let outcome = worktree_cas_outcome(&tx, background_task_id, changed)?;
            tx.commit()?;
            Ok(outcome)
        })
        .map_err(err)
    }

    fn mark_finalized(
        &self,
        background_task_id: &str,
        finalized_at: i64,
    ) -> Result<bool, ManagerStoreError> {
        self.with_conn(|c| {
            // First-writer-wins: only stamp when still NULL, so a concurrent second finalize/discard
            // sees changed == 0 and reports already_finalized (no double worktree teardown).
            let tx = crate::board_generations::transaction(c)?;
            let changed = attempt_finalization::mark_finalized_tx(
                &tx,
                background_task_id,
                finalized_at,
                Some(finalized_at),
                finalized_at,
            )?;
            tx.commit()?;
            Ok(changed.is_some())
        })
        .map_err(err)
    }

    fn set_parent_context(
        &self,
        background_task_id: &str,
        ctx: &ParentContextUpdate,
        now: i64,
    ) -> Result<(), ManagerStoreError> {
        self.with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET
                    parent_session_id = COALESCE(?2, parent_session_id),
                    parent_message_id = COALESCE(?3, parent_message_id),
                     parent_tool_call_id = COALESCE(?4, parent_tool_call_id),
                     parent_agent = COALESCE(?5, parent_agent),
                     parent_model_json = COALESCE(?6, parent_model_json),
                     parent_tools_json = COALESCE(?7, parent_tools_json),
                     time_updated = ?8
                 WHERE background_task_id = ?1",
                params![
                    background_task_id,
                    ctx.parent_session_id,
                    ctx.parent_message_id,
                    ctx.parent_tool_call_id,
                    ctx.parent_agent,
                    ctx.parent_model_json,
                    ctx.parent_tools_json,
                    now,
                ],
            )?;
            Ok(())
        })
        .map_err(err)
    }

    fn mark_finalized_if_terminal(
        &self,
        background_task_id: &str,
        disposition: FinalizeDisposition,
        now: i64,
    ) -> Result<FinalizeLatchResult, ManagerStoreError> {
        self.mark_finalized_if_terminal_inner(background_task_id, disposition, now, None)
    }

    fn claim_follow_up(
        &self,
        background_task_id: &str,
        expected_row_version: i64,
        prompt_intent: &FinalizationIntentSpec,
        now: i64,
    ) -> Result<TaskCasOutcome, ManagerStoreError> {
        self.claim_follow_up_inner(
            background_task_id,
            expected_row_version,
            prompt_intent,
            now,
            None,
            None,
        )
    }

    fn replace_running_task_session(
        &self,
        background_task_id: &str,
        expected_row_version: i64,
        old_session_id: &str,
        substrate_run_json: &str,
        progress_json: &str,
        prompt_intent: &FinalizationIntentSpec,
        now: i64,
    ) -> Result<TaskCasOutcome, ManagerStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let previous = task_record_tx(&tx, background_task_id)?
                .map(|task| crate::task_run_heartbeat::hydrate(&tx, task))
                .transpose()?
                .and_then(|task| task.substrate_run_json);
            let mut fresh: serde_json::Value = serde_json::from_str(substrate_run_json)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            fresh["session_executions"] = serde_json::to_value(
                crate::agent_details::task_session_executions(old_session_id, previous.as_deref()),
            )
            .expect("task session history serializes");
            let first_send_confirmed =
                crate::task_run_observation::first_send_confirmation(Some(&fresh));
            let (fresh, retries) = crate::mason_report_retry::split(Some(&fresh.to_string()));
            let (fresh, activity, control) =
                crate::task_run_heartbeat::split_run_json(fresh.as_deref());
            let (fresh, observations) = crate::task_run_observation::split(fresh.as_deref());
            let changed = tx.execute(
                "UPDATE manager_task SET session_id=?4, substrate_run_json=?5,
                    substrate_run_archive_sha256=NULL,substrate_run_scan_json=NULL,
                    first_send_confirmed=?8,
                    progress_json=CASE WHEN json_valid(?6)
                        THEN json_remove(?6, '$.slot_prompt', '$.runnerCauses', '$.sessionErrorAutoResume.pendingRunnerFailure',
                            '$.brocaProviderRetry.pending.runner_causes', '$.brocaQuotaExhausted.runnerCauses') ELSE ?6 END,
                    started_at=?7, row_version=row_version+1, time_updated=?7
                 WHERE background_task_id=?1 AND row_version=?2 AND session_id=?3
                    AND task_state='running' AND finalized_at IS NULL
                    AND ?4 IS NOT NULL AND ?4 != '' AND ?4 != session_id",
                params![
                    background_task_id,
                    expected_row_version,
                    old_session_id,
                    prompt_intent.target_session,
                    fresh,
                    progress_json,
                    now,
                    first_send_confirmed,
                ],
            )?;
            if changed == 0 {
                return Ok(TaskCasOutcome::Lost);
            }
            crate::task_run_observation::remember_structure(
                &tx,
                background_task_id,
                &crate::task_run_observation::structural_digest(fresh.as_deref()),
            )?;
            crate::mason_report_retry::clear_accepted_submission(&tx, background_task_id, None)?;
            crate::mason_report_retry::replace(&tx, background_task_id, retries.as_ref(), now)?;
            crate::task_run_observation::replace(
                &tx,
                background_task_id,
                observations.as_deref(),
                now,
            )?;
            crate::task_run_heartbeat::write_activity(&tx, background_task_id, activity, now)?;
            crate::task_run_heartbeat::write_control_activity(
                &tx,
                background_task_id,
                control,
                now,
            )?;
            // The retired session is no longer revivable even though its task is.
            // A bound key keeps its end receipt separate from the live task's receipt.
            let old_binding = if old_session_id.starts_with("alfonso:") {
                old_session_id.to_owned()
            } else {
                format!("alfonso:{old_session_id}")
            };
            tx.execute(
                "INSERT INTO entorhinal_session_sync (background_task_id, op, updated_at)
                 VALUES (?1, 'end', ?2) ON CONFLICT(background_task_id, op) DO NOTHING",
                params![old_binding, now],
            )?;
            tx.execute(
                "UPDATE effect_intent SET status='superseded', settled_at=?3
                 WHERE task_id=?1 AND target_session=?2 AND effect_type='prompt_session'
                    AND status IN ('sent_pending','outcome_unknown','not_sent','waiting_on_run')",
                params![background_task_id, old_session_id, now],
            )?;
            crate::session_scope::refresh_task_scope_tx(&tx, background_task_id, now)?;
            crate::attribution::record_task(
                &tx,
                background_task_id,
                Some(substrate_run_json),
                now,
            )?;
            insert_prompt_intent(&tx, background_task_id, prompt_intent, now)?;
            let row_version = read_row_version(&tx, background_task_id)?;
            tx.commit()?;
            Ok(TaskCasOutcome::Applied { row_version })
        })
        .map_err(err)
    }

    fn claim_resume(
        &self,
        background_task_id: &str,
        expected_row_version: i64,
        prompt_intent: &FinalizationIntentSpec,
        now: i64,
    ) -> Result<TaskCasOutcome, ManagerStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            // Resume CAS: detached-with-session → running (the caller host-validated the session is
            // alive). No terminal-field clearing: a detached task is not terminal.
            let changed = tx.execute(
                "UPDATE manager_task SET
                    task_state = 'running',
                    status_snapshot = 'running',
                    recovery_state = 'live',
                    started_at = ?3,
                    progress_json = CASE WHEN json_valid(progress_json)
                        THEN json_remove(progress_json, '$.slot_prompt') ELSE progress_json END,
                    row_version = row_version + 1,
                    time_updated = ?3
                 WHERE background_task_id = ?1 AND row_version = ?2
                   AND task_state IN ('detached_running','detached_pending')
                   AND session_id IS NOT NULL AND session_id != ''",
                params![background_task_id, expected_row_version, now],
            )?;
            if changed == 0 {
                return Ok(TaskCasOutcome::Lost);
            }
            insert_prompt_intent(&tx, background_task_id, prompt_intent, now)?;
            let row_version = read_row_version(&tx, background_task_id)?;
            tx.commit()?;
            Ok(TaskCasOutcome::Applied { row_version })
        })
        .map_err(err)
    }

    fn record_evaluation(
        &self,
        input: &RecordTaskEvaluationInput,
    ) -> Result<TaskEvaluationRecord, ManagerStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            record_evaluation_tx(&tx, input)?;
            let saved = tx
                .query_row(
                    "SELECT * FROM manager_task_evaluation WHERE background_task_id = ?1",
                    params![input.background_task_id],
                    row_to_eval,
                )
                .optional()?;
            tx.commit()?;
            saved.ok_or_else(|| {
                rusqlite::Error::InvalidParameterName(format!(
                    "Failed to read back evaluation for {}",
                    input.background_task_id
                ))
            })
        })
        .map_err(err)
    }

    fn get_evaluation(
        &self,
        background_task_id: &str,
    ) -> Result<Option<TaskEvaluationRecord>, ManagerStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT * FROM manager_task_evaluation WHERE background_task_id = ?1",
                params![background_task_id],
                row_to_eval,
            )
            .optional()
        })
        .map_err(err)
    }

    fn record_session_deleted_tombstone(
        &self,
        session_id: &str,
        now: i64,
    ) -> Result<(), ManagerStoreError> {
        self.with_conn(|c| {
            c.execute(
                "INSERT OR IGNORE INTO manager_session_deleted_tombstone (session_id, created_at) VALUES (?1, ?2)",
                params![session_id, now],
            )?;
            Ok(())
        })
        .map_err(err)
    }

    fn clear_session_deleted_tombstone(&self, session_id: &str) -> Result<(), ManagerStoreError> {
        self.with_conn(|c| {
            c.execute(
                "DELETE FROM manager_session_deleted_tombstone WHERE session_id = ?1",
                params![session_id],
            )?;
            Ok(())
        })
        .map_err(err)
    }

    fn list_session_deleted_tombstones(&self) -> Result<Vec<String>, ManagerStoreError> {
        self.with_conn(|c| {
            let mut stmt = c.prepare(
                "SELECT session_id FROM manager_session_deleted_tombstone ORDER BY created_at ASC",
            )?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            let mut out = Vec::new();
            for r in rows {
                out.push(r?);
            }
            Ok(out)
        })
        .map_err(err)
    }

    fn session_has_deleted_tombstone(&self, session_id: &str) -> Result<bool, ManagerStoreError> {
        self.with_conn(|c| {
            c.query_row(
                "SELECT 1 FROM manager_session_deleted_tombstone WHERE session_id = ?1",
                params![session_id],
                |_| Ok(()),
            )
            .optional()
            .map(|o| o.is_some())
        })
        .map_err(err)
    }

    fn record_terminal_child_cascade(
        &self,
        parent_task_id: &str,
        parent_session_id: &str,
        now: i64,
    ) -> Result<(), ManagerStoreError> {
        self.with_conn(|c| {
            c.execute(
                "INSERT OR IGNORE INTO manager_terminal_child_cascade
                    (parent_task_id, parent_session_id, created_at)
                 VALUES (?1, ?2, ?3)",
                params![parent_task_id, parent_session_id, now],
            )?;
            Ok(())
        })
        .map_err(err)
    }

    fn list_terminal_child_cascades(&self) -> Result<Vec<TerminalChildCascade>, ManagerStoreError> {
        self.with_conn(|c| {
            let mut stmt = c.prepare(
                "SELECT parent_task_id, parent_session_id, created_at
                   FROM manager_terminal_child_cascade
                  ORDER BY created_at ASC",
            )?;
            let rows = stmt.query_map([], |r| {
                Ok(TerminalChildCascade {
                    parent_task_id: r.get(0)?,
                    parent_session_id: r.get(1)?,
                    created_at: r.get(2)?,
                })
            })?;
            let mut out = Vec::new();
            for r in rows {
                out.push(r?);
            }
            Ok(out)
        })
        .map_err(err)
    }

    fn get_terminal_child_cascade(
        &self,
        parent_task_id: &str,
    ) -> Result<Option<TerminalChildCascade>, ManagerStoreError> {
        self.with_conn(|c| {
            c.query_row(
                "SELECT parent_task_id, parent_session_id, created_at
                   FROM manager_terminal_child_cascade
                  WHERE parent_task_id = ?1",
                params![parent_task_id],
                |r| {
                    Ok(TerminalChildCascade {
                        parent_task_id: r.get(0)?,
                        parent_session_id: r.get(1)?,
                        created_at: r.get(2)?,
                    })
                },
            )
            .optional()
        })
        .map_err(err)
    }

    fn try_clear_terminal_child_cascade(
        &self,
        parent_task_id: &str,
    ) -> Result<bool, ManagerStoreError> {
        self.with_conn(|c| {
            let changed = c.execute(
                TRY_CLEAR_TERMINAL_CHILD_CASCADE_SQL,
                params![parent_task_id],
            )?;
            Ok(changed == 1)
        })
        .map_err(err)
    }
}

#[cfg(test)]
#[path = "manager_nodark_tests.rs"]
mod nodark_tests;

#[cfg(test)]
mod worker_catalog_records_tests;

/// The two parts of a worker's progress that hold its prompts and its stopped turn while
/// the runner's model catalog is withdrawn. `None` means the key is absent.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct WorkerCatalogRecords {
    /// `$.slot_prompt`
    pub slot_prompt: Option<Value>,
    /// `$.workerCatalogTurn`
    pub stopped_turn: Option<Value>,
}

impl WorkerCatalogRecords {
    pub fn from_progress(progress_json: Option<&str>) -> Self {
        let mut progress = progress_json
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .unwrap_or(Value::Null);
        let mut take = |key: &str| {
            progress
                .get_mut(key)
                .map(Value::take)
                .filter(|value| !value.is_null())
        };
        Self {
            slot_prompt: take("slot_prompt"),
            stopped_turn: take("workerCatalogTurn"),
        }
    }
}

impl AlfonsoCoreStore {
    /// Replace both records in one UPDATE, if both still hold what the caller read. False
    /// means either changed meanwhile, or the task is gone, and nothing was written.
    ///
    /// [`ManagerTaskStore::update_task_state`] always keeps the stored slot prompt and
    /// [`ManagerTaskStore::update_slot_prompt`] writes only that one, so neither can move a
    /// prompt's hold to the turn it started.
    pub fn update_worker_catalog_records(
        &self,
        task_id: &str,
        expected: &WorkerCatalogRecords,
        next: &WorkerCatalogRecords,
        now: i64,
    ) -> Result<bool, ManagerStoreError> {
        let text = |value: &Option<Value>| value.as_ref().map(Value::to_string);
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(
                c,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            let stored: Option<Option<String>> = tx
                .query_row(
                    "SELECT progress_json FROM manager_task WHERE background_task_id=?1",
                    [task_id],
                    |row| row.get(0),
                )
                .optional()?;
            let unchanged = stored.is_some_and(|progress| {
                WorkerCatalogRecords::from_progress(progress.as_deref()) == *expected
            });
            if !unchanged {
                return Ok(false);
            }
            tx.execute(
                "WITH kept(p) AS (
                    SELECT json_remove(CASE WHEN json_valid(progress_json) THEN progress_json ELSE '{}' END,
                        '$.slot_prompt','$.workerCatalogTurn')
                    FROM manager_task WHERE background_task_id=?1
                 ), slot(p) AS (
                    SELECT CASE WHEN ?2 IS NULL THEN p ELSE json_set(p,'$.slot_prompt',json(?2)) END FROM kept
                 )
                 UPDATE manager_task SET
                    progress_json=(SELECT CASE WHEN ?3 IS NULL THEN p
                        ELSE json_set(p,'$.workerCatalogTurn',json(?3)) END FROM slot),
                    row_version=row_version+1, time_updated=?4
                 WHERE background_task_id=?1",
                params![task_id, text(&next.slot_prompt), text(&next.stopped_turn), now],
            )?;
            tx.commit_input()?;
            Ok(true)
        })
        .map_err(err)
    }

    /// Close a resultless, unbound launch failure without accepting, rejecting
    /// or discarding a delivery. The task's terminal reason must match the
    /// caller's reason; a bound session or a result makes this a no-op.
    /// Work items and dispatch intents are deliberately left for their owner.
    pub fn finalize_unlaunched(
        &self,
        background_task_id: &str,
        reason: &str,
        now: i64,
    ) -> Result<bool, ManagerStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let changed = tx.execute(
                "UPDATE manager_task SET finalized_at=?3,worktree_reclaimed_at=NULL,time_updated=?3
                 WHERE background_task_id=?1 AND terminal_reason=?2 AND task_state='error'
                   AND session_id IS NULL AND finalized_at IS NULL
                   AND NOT EXISTS(SELECT 1 FROM manager_task_result WHERE background_task_id=?1)",
                params![background_task_id, reason, now],
            )?;
            if changed > 0 {
                crate::session_scope::refresh_task_scope_tx(&tx, background_task_id, now)?;
                run_close::settle_finished_task_tx(&tx, background_task_id, now)?;
            }
            tx.commit()?;
            Ok(changed > 0)
        })
        .map_err(err)
    }

    fn mark_finalized_if_terminal_inner(
        &self,
        background_task_id: &str,
        disposition: FinalizeDisposition,
        now: i64,
        reviewed_run: Option<Option<i64>>,
    ) -> Result<FinalizeLatchResult, ManagerStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            if let Some(refusal) = run_close::changed_run(&tx, background_task_id, reviewed_run)? {
                return Ok(refusal);
            }
            // Stamp only while the task remains terminal and unfinalized. A concurrent follow-up
            // changes it to `running`, so this update loses. Apply the disposition-dependent graph
            // transition here so finalization and its accepted or negative state cannot commit
            // separately.
            let changed = tx.execute(
                "UPDATE manager_task
                 SET finalized_at = ?2, worktree_reclaimed_at = NULL, time_updated = ?2,
                     progress_json=CASE WHEN json_valid(progress_json) AND json_type(progress_json, '$.slot_prompt') = 'object' THEN json_remove(progress_json, '$.slot_prompt', '$.startupSteers') ELSE progress_json END
                 WHERE background_task_id = ?1 AND finalized_at IS NULL
                    AND task_state IN ('completed','error','cancelled','interrupt')",
                params![background_task_id, now],
            )?;
            if changed > 0 {
                crate::entorhinal_session_sync::queue_ended_session_end_tx(&tx, background_task_id, now)?;
                let completed: bool = tx.query_row(
                    "SELECT task_state='completed' AND status_snapshot='completed'
                      FROM manager_task WHERE background_task_id=?1",
                    params![background_task_id],
                    |row| row.get(0),
                )?;
                let mut result = FinalizeLatchResult::new(FinalizeLatchOutcome::Latched);
                match disposition {
                    FinalizeDisposition::Accept if completed => {
                        if let Some(item) = tx.query_row(
                            "UPDATE work_items
                             SET status='done',completed_at=?1,updated_at=?1,delivery_execution_id=?2
                             WHERE id=(SELECT item_id FROM work_dispatch_intent WHERE bg_task_id=?2)
                             RETURNING id",
                            params![now, background_task_id],
                            |row| row.get::<_, String>(0),
                        ).optional()? {
                            attempt_finalization::finish_item_attempts_tx(&tx, &item, now)?;
                        }
                        tx.execute(
                            "UPDATE work_dispatch_intent SET state='settled',settled_at=?1
                             WHERE bg_task_id=?2",
                            params![now, background_task_id],
                        )?;
                    }
                    FinalizeDisposition::Accept => {}
                    FinalizeDisposition::Reject { notes, demand } if completed => {
                        let (outcome, next_slice_iq) = reject_campaign_delivery_tx(
                            &tx,
                            background_task_id,
                            &notes,
                            demand.as_ref(),
                            now,
                        )?;
                        result.next_slice_iq = next_slice_iq;
                        if matches!(
                            outcome,
                            prefrontal_core::work_graph::types::CampaignDeliveryRejectionOutcome::NotCampaignDelivery
                        ) {
                            settle_dispatch_negative_tx(
                                &tx,
                                background_task_id,
                                "delivery_rejected",
                                now,
                            )?;
                        }
                        result.rejection = Some(outcome);
                    }
                    FinalizeDisposition::Reject { demand, .. } => {
                        if let Some(demand) = &demand {
                            result.next_slice_iq =
                                reject_unfinished_slice_tx(&tx, background_task_id, demand, now)?;
                        }
                        settle_dispatch_negative_tx(
                            &tx,
                            background_task_id,
                            "delivery_rejected",
                            now,
                        )?;
                        result.rejection = Some(
                            prefrontal_core::work_graph::types::CampaignDeliveryRejectionOutcome::NotCampaignDelivery,
                        );
                    }
                    FinalizeDisposition::Discard => {
                        use crate::work_graph::dispatch_discard::{reopen_discarded_dispatch_tx, DISCARDED};
                        settle_dispatch_negative_tx(&tx, background_task_id, DISCARDED, now)?;
                        result.slice_reopened = reopen_discarded_dispatch_tx(&tx, background_task_id, now)?;
                    }
                    FinalizeDisposition::Cancel => {
                        settle_dispatch_negative_tx(
                            &tx,
                            background_task_id,
                            "cancelled",
                            now,
                        )?;
                    }
                }
                // Finalizing records no runner session release: a worker's session
                // is kept for days so its transcript stays readable after it ends.
                // Settling, rejecting, discarding or cancelling ends the worker's
                // session: its scope is removed in the same commit as the latch.
                crate::session_scope::refresh_task_scope_tx(&tx, background_task_id, now)?;
                run_close::settle_finished_task_tx(&tx, background_task_id, now)?;
                tx.commit()?;
                return Ok(result);
            }
            let already: Option<i64> = tx
                .query_row(
                    "SELECT finalized_at FROM manager_task WHERE background_task_id = ?1",
                    params![background_task_id],
                    |row| row.get(0),
                )
                .optional()?
                .flatten();
            let outcome = if already.is_some() {
                FinalizeLatchOutcome::AlreadyFinalized
            } else {
                FinalizeLatchOutcome::TaskActive
            };
            tx.commit()?;
            Ok(FinalizeLatchResult::new(outcome))
        })
        .map_err(err)
    }

    /// The most recently updated live, running Broca task whose progress JSON holds both
    /// `(path, value)` pairs, each path in SQLite JSON path syntax (`$.key.sub`). Core uses
    /// it to find the task a session was replaced in, from the record the replacement left
    /// in the task's progress. The query starts from the (recovery_state, task_state) index,
    /// so only running tasks' progress is read, never the retained history.
    pub fn find_running_broca_task_by_progress(
        &self,
        first: (&str, &str),
        second: (&str, &str),
    ) -> Result<Option<ManagerTaskRecord>, ManagerStoreError> {
        self.with_read(|c| {
            let task = c
                .query_row(
                    RUNNING_BROCA_TASK_BY_PROGRESS_SQL,
                    params![first.0, first.1, second.0, second.1],
                    row_to_task_projection,
                )
                .optional()?;
            task.map(|task| crate::task_run_heartbeat::hydrate(c, task))
                .transpose()
        })
        .map_err(err)
    }

    /// Revive a terminal task as [`Self::claim_follow_up`] does, but in a new session:
    /// the row moves to `fresh.session_id` with the given run state and progress, the old
    /// session's unsent prompts are superseded, and the prompt intent (which must target
    /// the new session) is journaled in the same transaction. Core uses it when the
    /// retained session can no longer take a message, such as one that overflowed its
    /// model context, so a crash can never leave the prompt aimed at the old session.
    pub fn claim_follow_up_in_fresh_session(
        &self,
        background_task_id: &str,
        expected_row_version: i64,
        fresh: &FreshSessionFollowUp<'_>,
        prompt_intent: &FinalizationIntentSpec,
        now: i64,
    ) -> Result<TaskCasOutcome, ManagerStoreError> {
        if prompt_intent.target_session.as_deref() != Some(fresh.session_id) {
            return Err(ManagerStoreError(format!(
                "fresh-session follow-up for {background_task_id} must target its new session {}",
                fresh.session_id
            )));
        }
        self.claim_follow_up_inner(
            background_task_id,
            expected_row_version,
            prompt_intent,
            now,
            Some(fresh),
            None,
        )
    }

    fn claim_follow_up_inner(
        &self,
        background_task_id: &str,
        expected_row_version: i64,
        prompt_intent: &FinalizationIntentSpec,
        now: i64,
        fresh: Option<&FreshSessionFollowUp<'_>>,
        infrastructure_dispatch: Option<&str>,
    ) -> Result<TaskCasOutcome, ManagerStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let task = tx
                .query_row(
                    "SELECT * FROM manager_task WHERE background_task_id = ?1",
                    params![background_task_id],
                    |row| row_to_task(&tx, row),
                )
                .optional()?;
            let old_session = task.as_ref().and_then(|task| task.session_id.clone());
            if let Some(intent) = infrastructure_dispatch {
                if !task.as_ref().is_some_and(campaign_infrastructure_failure) {
                    return Ok(TaskCasOutcome::Lost);
                }
                let live: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM work_dispatch_intent WHERE item_id=(SELECT item_id FROM work_dispatch_intent WHERE intent_id=?1) AND intent_id!=?1 AND state IN ('pending','launched') AND superseded_at IS NULL)", [intent], |row| row.get(0))?;
                if live { return Ok(TaskCasOutcome::Lost); }
                // A later refused launch has no session to continue. Retire it
                // while reopening the last admitted attempt, in the same commit.
                tx.execute("UPDATE work_dispatch_intent SET superseded_at=?2 WHERE item_id=(SELECT item_id FROM work_dispatch_intent WHERE intent_id=?1) AND intent_id!=?1 AND state='failed' AND superseded_at IS NULL", params![intent, now])?;
                let changed = tx.execute("UPDATE work_dispatch_intent SET state='launched',settled_at=NULL,superseded_at=NULL WHERE intent_id=?1 AND bg_task_id=?2 AND state='failed'", params![intent, background_task_id])?;
                if changed != 1 { return Ok(TaskCasOutcome::Lost); }
                if tx.execute("UPDATE work_items SET status='in_progress',state_version=state_version+1,updated_at=?2 WHERE id=(SELECT item_id FROM work_dispatch_intent WHERE intent_id=?1) AND status='open'", params![intent, now])? != 1 { return Ok(TaskCasOutcome::Lost); }
                // Reopened work must be the latest visible execution when a
                // newer refused launch never created a session of its own.
                tx.execute("UPDATE work_item_executions SET terminal_state=NULL,terminalized_at=NULL,created_at=?2 WHERE background_task_id=?1", params![background_task_id,now])?;
            }
            // Infrastructure resumes admit outage interrupts; ordinary follow-ups do not.
            // The transaction and row version fence both admission checks.
            if !task.is_some_and(|task| task.can_follow_up() || (infrastructure_dispatch.is_some() && campaign_infrastructure_failure(&task))) {
                return Ok(TaskCasOutcome::Lost);
            }
            if crate::delivery_snapshot::capture_pending(&tx, background_task_id)?
                || !follow_up_cas_tx(&tx, background_task_id, expected_row_version, now)? {
                return Ok(TaskCasOutcome::Lost);
            }
            crate::held_worker_ask::supersede_unanswered_for_task_conn(&tx, background_task_id, now)?;
            if let Some(fresh) = fresh {
                // Same transaction as the revival above: the row is never running on the
                // old session, and a lost write rolls the revival back with it.
                let (run_json, retries) = crate::mason_report_retry::split(Some(fresh.substrate_run_json));
                let (run_json, activity, control) = crate::task_run_heartbeat::split_run_json(run_json.as_deref());
                let (run_json, observations, first_send_confirmed) =
                    crate::task_run_observation::split_with_first_send_confirmation(run_json.as_deref());
                let changed = tx.execute(
                    "UPDATE manager_task SET session_id=?2, substrate_run_json=?3,
                        substrate_run_archive_sha256=NULL,substrate_run_scan_json=NULL,
                        first_send_confirmed=?5,
                        progress_json=CASE WHEN json_valid(?4)
                            THEN json_remove(?4, '$.slot_prompt', '$.runnerCauses', '$.sessionErrorAutoResume.pendingRunnerFailure',
                                '$.brocaProviderRetry.pending.runner_causes', '$.brocaQuotaExhausted.runnerCauses') ELSE ?4 END
                     WHERE background_task_id=?1 AND ?2 != '' AND ?2 != session_id",
                    params![
                        background_task_id,
                        fresh.session_id,
                        run_json,
                        fresh.progress_json,
                        first_send_confirmed,
                    ],
                )?;
                if changed == 0 {
                    return Ok(TaskCasOutcome::Lost);
                }
                crate::task_run_observation::remember_structure(&tx, background_task_id,
                    &crate::task_run_observation::structural_digest(run_json.as_deref()))?;
                crate::mason_report_retry::replace(&tx, background_task_id, retries.as_ref(), now)?;
                crate::task_run_observation::replace(&tx, background_task_id, observations.as_deref(), now)?;
                crate::task_run_heartbeat::write_activity(&tx, background_task_id, activity, now)?;
                crate::task_run_heartbeat::write_control_activity(&tx, background_task_id, control, now)?;
                crate::attribution::record_task(&tx, background_task_id, Some(fresh.substrate_run_json), now)?;
                tx.execute(
                    "UPDATE effect_intent SET status='superseded', settled_at=?3
                     WHERE task_id=?1 AND target_session=?2 AND effect_type='prompt_session'
                        AND status IN ('sent_pending','outcome_unknown','not_sent','waiting_on_run')",
                    params![background_task_id, old_session, now],
                )?;
            }
            // The only cancelled task a follow-up may revive is one the task
            // circuit breaker stopped, and that cancel removed its scope. It
            // comes back under the same ref at the next epoch, in this commit.
            crate::session_scope::refresh_task_scope_tx(&tx, background_task_id, now)?;
            // Keep the prior declaration while the worker revises it. The reset
            // `started_at` boundary lets snapshot_result append the follow-up after
            // completion, and lets work.show explain that review is waiting meanwhile.
            // RETIRE the PRIOR runs' finalization intents (notify-/abort-{task_id}-r{run}, plus the
            // legacy un-scoped ids). The next terminal mints RUN-SCOPED fresh ids (started_at is
            // reset by this claim), so re-arming is not the concern; this retire is (a) stale-wake
            // suppression: an UNSETTLED old-run notify must not deliver a "finished" wake for a task
            // the parent just revived, and (b) ledger hygiene so the reconciler never redrives an
            // old run's side effects. The `-r%` pattern cannot collide with abort-orphan-{task}-{ses}
            // ids (those start with "abort-orphan-", not "abort-{task}"). The retire is
            // additionally fenced on the row's task_id: LIKE treats the `_` in every task id
            // as a wildcard and `-r%` is open-ended, so the id patterns alone can reach
            // another task's pending finalization rows.
            // A notify the Pi plugin has reported as held in Pi's own queue is NOT retired: Pi
            // will print it when the running turn ends and core cannot take it back. Retiring
            // it anyway only made its acknowledgement unsettleable, and the next run's notify
            // (same text when the run ends the same way) went out as a second copy. It stays
            // pending until Pi reports it landed or dropped, or its session ends.
            tx.execute(
                "UPDATE effect_intent SET status = 'superseded', settled_at = ?1
                 WHERE task_id = ?6
                   AND (effect_id IN (?2, ?3) OR effect_id LIKE ?4 OR effect_id LIKE ?5)
                   AND status IN ('sent_pending','outcome_unknown')
                   AND host_queued_at IS NULL",
                params![
                    now,
                    format!("notify-{background_task_id}"),
                    format!("abort-{background_task_id}"),
                    format!("notify-{background_task_id}-r%"),
                    format!("abort-{background_task_id}-r%"),
                    background_task_id,
                ],
            )?;
            insert_prompt_intent(&tx, background_task_id, prompt_intent, now)?;
            let row_version = read_row_version(&tx, background_task_id)?;
            tx.commit()?;
            Ok(TaskCasOutcome::Applied { row_version })
        })
        .map_err(err)
    }

    pub fn claim_campaign_infrastructure_resume(
        &self,
        background_task_id: &str,
        expected_row_version: i64,
        prompt_intent: &FinalizationIntentSpec,
        now: i64,
        dispatch: &str,
    ) -> Result<TaskCasOutcome, ManagerStoreError> {
        self.claim_follow_up_inner(
            background_task_id,
            expected_row_version,
            prompt_intent,
            now,
            None,
            Some(dispatch),
        )
    }
}

impl AlfonsoCoreStore {
    pub fn record_backfilled_delivery(
        &self,
        background_task_id: &str,
        result_text: &str,
        source_session_id: &str,
        now: i64,
    ) -> Result<bool, ManagerStoreError> {
        self.append_terminal_delivery(
            background_task_id,
            result_text,
            source_session_id,
            now,
            true,
        )
    }

    fn append_terminal_delivery(
        &self,
        background_task_id: &str,
        result_text: &str,
        source_session_id: &str,
        now: i64,
        capture: bool,
    ) -> Result<bool, ManagerStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            // Transcript harvests and cancellation captures are declarations too. Preserve
            // earlier declarations for review, but don't append an exact retry.
            let changed = tx.execute(
                "INSERT INTO manager_task_result(
                   background_task_id,declaration_ordinal,result_text,result_summary,
                   output_file_path,snapshot_error,snapshotted_at,source_session_id
                 )
                 SELECT ?1,
                         COALESCE((SELECT MAX(result.declaration_ordinal)+1
                                   FROM manager_task_result result
                                   WHERE result.background_task_id=?1),1),
                         ?2,NULL,NULL,NULL,?3,?4
                  WHERE EXISTS (
                    SELECT 1 FROM manager_task
                    WHERE background_task_id=?1
                      AND task_state IN ('completed','error','cancelled','interrupt')
                  )
                    AND (SELECT newest.result_text
                         FROM manager_task_result newest
                         WHERE newest.background_task_id=?1
                         ORDER BY newest.declaration_ordinal DESC LIMIT 1) IS NOT ?2",
                params![background_task_id, result_text, now, source_session_id],
            )?;
            if changed > 0 {
                tx.execute(
                    "UPDATE manager_task SET time_updated=MAX(time_updated,?2)
                     WHERE background_task_id=?1",
                    params![background_task_id, now],
                )?;
                delivery_backfill::refresh_candidate(&tx, background_task_id)?;
                if capture {
                    crate::delivery_snapshot::request_capture(&tx, background_task_id)?;
                }
            }
            tx.commit()?;
            Ok(changed > 0)
        })
        .map_err(err)
    }

    /// `terminalize_with_intents`, also inserting the worker's completion
    /// notice for its parent into the inbox in the same transaction. The
    /// notice's outcome is returned with the CAS outcome; no inbox outcome
    /// fails the terminal transition.
    #[allow(clippy::too_many_arguments)]
    pub fn terminalize_with_completion(
        &self,
        background_task_id: &str,
        update: &TaskStateUpdate,
        expected_row_version: i64,
        intents: &[FinalizationIntentSpec],
        completion: Option<&crate::inbox::WorkerCompletionNotice>,
        require_unbound: bool,
        forbid_if_result: bool,
        now: i64,
    ) -> Result<(TaskCasOutcome, Option<crate::inbox::CoreNoticeOutcome>), ManagerStoreError> {
        self.terminalize_with_completion_at_run_revision(
            background_task_id,
            update,
            expected_row_version,
            intents,
            completion,
            require_unbound,
            forbid_if_result,
            now,
            None,
        )
    }

    pub fn terminalize_with_completion_at_run_revision(
        &self,
        background_task_id: &str,
        update: &TaskStateUpdate,
        expected_row_version: i64,
        intents: &[FinalizationIntentSpec],
        completion: Option<&crate::inbox::WorkerCompletionNotice>,
        require_unbound: bool,
        forbid_if_result: bool,
        now: i64,
        run_revision: Option<&crate::task_read::TaskReadRevision>,
    ) -> Result<(TaskCasOutcome, Option<crate::inbox::CoreNoticeOutcome>), ManagerStoreError> {
        let mut notice_outcome = None;
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            if let Some(expected) = run_revision {
                use crate::task_read::{read_revision, TaskReadKey};
                if read_revision(&tx, TaskReadKey::Id(background_task_id))?.as_ref() != Some(expected) {
                    return Ok(TaskCasOutcome::Lost);
                }
            }
            // The terminal CAS. Same COALESCE-partial-update + row_version guard as
            // update_task_state, but in a transaction with the intent inserts below. When
            // require_unbound, the CAS ALSO requires the session to be unbound so a racing reconcile
            // bind makes the unbound-failure terminal LOSE (no abort intent would be written).
            // UNBOUND = NULL OR '' : the runtime treats both as unbound (set_task_session now
            // normalizes "" → NULL, but a legacy/migrated row may already hold "" on disk), so the
            // guard must accept both: else such a row fails every unbound terminalization and
            // strands its slot. When forbid_if_result (the SnapshotFailed recovery give-up), the CAS
            // ALSO requires NO result row exists, so a SLOW live finalizer that wrote a real result
            // wins, and recovery does NOT terminalize it SnapshotFailed over a successful result.
            let unbound_guard = if require_unbound { " AND (session_id IS NULL OR session_id = '')" } else { "" };
            // ATOMIC landed-create guard. When terminalizing UNBOUND, the caller derived whether a
            // create intent already settled WITH a sessionId (the orphan to abort) by a read taken
            // BEFORE this transaction. If a create settles in the window between that read and this
            // CAS, the caller built NO abort-orphan intent, and without this guard the terminal would
            // commit with a live landed runner and no abort (the reaper eventually catches it, but the
            // terminal+required-intents atomicity is momentarily violated). When the caller built no
            // orphan-abort (no intent id starts with "abort-orphan-"), make the CAS LOSE if a
            // completed create with a non-empty sessionId now exists → the caller re-reads next pass
            // and includes the abort atomically. It converges in one retry (the next read returns
            // Some → the abort IS built → this guard is disabled because an abort-orphan- intent is
            // present). json_valid-guarded (a corrupt result is handled by the discover_orphan path).
            let has_orphan_abort = intents
                .iter()
                .any(|s| s.effect_id.starts_with("abort-orphan-"));
            let landed_create_guard = if require_unbound && !has_orphan_abort {
                " AND NOT EXISTS (SELECT 1 FROM effect_intent i WHERE i.task_id = manager_task.background_task_id \
                  AND i.effect_type = 'create_session' AND i.status = 'completed' \
                  AND (CASE WHEN json_valid(i.result_json) THEN json_extract(i.result_json, '$.sessionId') END) IS NOT NULL \
                  AND (CASE WHEN json_valid(i.result_json) THEN json_extract(i.result_json, '$.sessionId') END) != '')"
            } else {
                ""
            };
            let result_guard = if forbid_if_result {
                // Guard on a NON-EMPTY result, not mere row existence: a NULL/empty result row must
                // NOT block the SnapshotFailed give-up CAS (that would pin the row in `completing`
                // forever). A real completion always writes non-empty text (snapshot_result rejects
                // None), so this only widens the give-up to the genuine no-usable-result case.
                // Scoped to the CURRENT run: claim_follow_up keeps the prior run's declaration for
                // review and resets started_at, so a result snapshotted before this run began is
                // the old run's and must not immunize the revived worker against cancellation.
                " AND NOT EXISTS (SELECT 1 FROM manager_task_result r WHERE r.background_task_id = manager_task.background_task_id AND r.result_text IS NOT NULL AND r.result_text != '' AND r.snapshotted_at >= COALESCE(manager_task.started_at, 0))"
            } else {
                ""
            };
            // Nobody asked for a change of model, so a pause recorded in the meantime wins.
            let pause_guard = if matches!(update.terminal_reason.as_deref(), Some("quota_model_move" | prefrontal_core::manager::SPEND_CONTINUATION_MODEL_UNAVAILABLE)) {
                " AND NOT EXISTS (SELECT 1 FROM manager_task_pause p WHERE p.background_task_id = manager_task.background_task_id AND p.resumed_at IS NULL)"
            } else {
                ""
            };
            let capture_delivery = update.task_state.as_deref() == Some("completed")
                && tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM manager_task WHERE background_task_id=?1 AND status_snapshot<>'completed')",
                    [background_task_id], |r| r.get::<_, bool>(0),
                )?;
            let changed = tx.execute(
                &format!("UPDATE manager_task SET
                    task_state = COALESCE(?1, task_state),
                    status_snapshot = COALESCE(?2, status_snapshot),
                    recovery_state = COALESCE(?3, recovery_state),
                    terminal_reason = COALESCE(?4, terminal_reason),
                    last_error = COALESCE(?5, last_error),
                    progress_json = CASE WHEN ?6 IS NULL THEN progress_json
                        WHEN json_valid(progress_json) AND json_type(progress_json, '$.slot_prompt') = 'object'
                        THEN json_set(?6, '$.slot_prompt', json_extract(progress_json, '$.slot_prompt'),
                            '$.startupSteers', COALESCE(json_extract(?6, '$.startupSteers'), json_extract(progress_json, '$.startupSteers'), json('[]')))
                        ELSE ?6 END,
                    owner_provider_id = COALESCE(?7, owner_provider_id),
                    started_at = COALESCE(?8, started_at),
                    completed_at = COALESCE(?9, completed_at),
                    finalized_at = COALESCE(?10, finalized_at),
                    row_version = row_version + 1,
                    time_updated = ?11
                 WHERE background_task_id = ?12 AND row_version = ?13{unbound_guard}{landed_create_guard}{result_guard}{pause_guard}"),
                params![
                    update.task_state,
                    update.status_snapshot,
                    update.recovery_state,
                    update.terminal_reason,
                    update.last_error,
                    update.progress_json,
                    update.owner_provider_id,
                    update.started_at,
                    update.completed_at,
                    update.finalized_at,
                    now,
                    background_task_id,
                    expected_row_version,
                ],
            )?;
            // CAS lost → write NO intents and roll back (the side effects belong to whoever
            // won the terminal transition). The whole transaction is dropped without commit.
            if changed == 0 {
                return Ok(TaskCasOutcome::Lost);
            }
            delivery_backfill::refresh_after_state_update(&tx, background_task_id, update)?;
            crate::entorhinal_session_sync::queue_ended_session_end_tx(&tx, background_task_id, now)?;
            // The CAS won: insert the required finalization intents in the SAME transaction.
            // Idempotent on effect_id so a recovery re-terminalize never duplicates. They are
            // born `sent_pending` with next_reconcile_at SET (NOT NULL) so the finalization
            // reconciler's due-query finds them if this process never eagerly dispatches.
            for spec in intents {
                tx.execute(
                    "INSERT INTO effect_intent
                        (effect_id, task_id, effect_type, target_session, owner_provider,
                         intent_epoch, transport, payload_json, status, next_reconcile_at,
                         reconcile_deadline, created_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'sent_pending', ?9, ?10, ?11)
                     ON CONFLICT(effect_id) DO UPDATE SET
                        task_id = excluded.task_id,
                        effect_type = excluded.effect_type,
                        target_session = excluded.target_session,
                        owner_provider = excluded.owner_provider,
                        intent_epoch = excluded.intent_epoch,
                        transport = excluded.transport,
                        payload_json = excluded.payload_json,
                        status = 'sent_pending',
                        result_json = NULL, error_code = NULL, error_json = NULL,
                        terminal_reason = NULL, settled_at = NULL,
                        reconcile_attempts = 0,
                        next_reconcile_at = excluded.next_reconcile_at,
                        reconcile_deadline = excluded.reconcile_deadline
                      WHERE effect_intent.status IN ('superseded', 'not_sent')",
                    params![
                        spec.effect_id,
                        background_task_id,
                        spec.effect_type,
                        spec.target_session,
                        spec.owner_provider,
                        spec.intent_epoch,
                        spec.transport,
                        spec.payload_json,
                        spec.next_reconcile_at,
                        spec.reconcile_deadline,
                        now,
                    ],
                )?;
                // READ-BACK assert (hardening): confirm the required intent is in a REDRIVABLE-OR-
                // SETTLED state: i.e. NOT a RETIRED (`superseded`/`not_sent`) row. The upsert above
                // re-arms exactly the retired states to `sent_pending`, so post-upsert a retired row
                // is unreachable for an id this terminal is responsible for; the assert is a fail-
                // closed guard that aborts the whole terminal txn if it is ever somehow reached
                // (committing a terminal whose side effect is parked un-redrivable would strand it).
                //
                // ACCEPT `completed`/`terminal`/`outcome_unknown`, NOT just `sent_pending`. A
                // `completed` row is SAFE: the side effect ALREADY FIRED. This is REACHABLE and
                // legitimate for the SHARED `abort-orphan-{task}-{session}` id: the orphan reaper /
                // bind path settles that abort `completed` WHILE the task is still non-terminal, and
                // a later recovery re-terminalize of the unbound-with-landed-session row rebuilds the
                // same id here. Requiring strictly `sent_pending` (an earlier over-tightening) wrongly
                // rejected that already-completed abort → aborted the WHOLE terminal txn → STRANDED
                // the task non-terminal holding its slot (the orphan was already aborted, so the
                // terminal is correct). The notify-/abort-{task_id} ids cannot be pre-`completed`
                // here (a completed one implies a prior committed terminal → this CAS lost first), so
                // the broader predicate never weakens those.
                let actionable: i64 = tx.query_row(
                    "SELECT COUNT(*) FROM effect_intent
                     WHERE effect_id = ?1 AND status NOT IN ('superseded', 'not_sent')",
                    params![spec.effect_id],
                    |r| r.get(0),
                )?;
                if actionable == 0 {
                    // INVARIANT VIOLATION: the required intent is RETIRED (superseded/not_sent)
                    // despite the upsert that should have re-armed it. Abort the whole terminal txn
                    // rather than commit a terminal with an un-redrivable side effect. The closure
                    // must return a rusqlite::Error; QueryReturnedNoRows is the carrier (NOT a
                    // literal empty-query result; this is a COUNT(*) that always returns one row),
                    // so the WARN below records the REAL meaning for an operator, and `err()` maps it
                    // to a ManagerStoreError the caller treats as a failed terminalize. (rusqlite's
                    // descriptive ModuleError variant is feature-gated; not worth enabling for one
                    // call site: the log carries the semantics.)
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: terminalize read-back invariant violated for effect_id={} (required intent is retired/un-redrivable): aborting terminal txn",
                        spec.effect_id
                    );
                    return Err(rusqlite::Error::QueryReturnedNoRows);
                }
            }
            if let Some(state) = update.task_state.as_deref() {
                if matches!(state, "completed" | "error" | "cancelled" | "interrupt") {
                    settle_moot_task_intents_tx(&tx, background_task_id, state, now)?;
                    record_terminal_child_cascade_tx(&tx, background_task_id, now)?;
                    // Closing asks here prevents a follow-up from opening new asks before the old run closes its own.
                    let resolution = if update.last_error.as_deref().is_some_and(|error| {
                        error.starts_with(prefrontal_core::manager::task_record::SUPERSEDED_BY_RETRY)
                    }) {
                        "execution_superseded".to_owned()
                    } else {
                        format!("execution_{}", update.terminal_reason.as_deref().unwrap_or(state))
                    };
                    crate::ask::cancel_open_task_asks(&tx, background_task_id, now, &resolution)?;
                    crate::worker_escape::cancel_for_task_conn(&tx, background_task_id, "task_ended", now)?;
                }
            }
            // A terminal the worker cannot resume from retires its pending
            // inbox items in this commit; the counts go on its completion notice.
            let counts = run_close::settle_task_state_update_tx(&tx, background_task_id, update, now)?;
            if capture_delivery {
                crate::delivery_snapshot::request_capture(&tx, background_task_id)?;
            }
            // The parent's completion notice is an inbox item committed with
            // the terminal row. It carries the counts above, taken now and
            // never corrected later.
            if let Some(completion) = completion {
                notice_outcome = Some(crate::inbox::insert_worker_completion_tx(
                    &tx,
                    background_task_id,
                    completion,
                    counts.as_ref(),
                    now,
                )?);
            }
            // End the worker's scope unless a runner abort still needs it to
            // inspect an admitted send. Both decisions see the new intents.
            crate::session_scope::refresh_task_scope_tx(&tx, background_task_id, now)?;
            let outcome = cas_outcome(&tx, background_task_id, changed)?;
            tx.commit()?;
            Ok(outcome)
        })
        .map(|outcome| (outcome, notice_outcome))
        .map_err(err)
    }
}
