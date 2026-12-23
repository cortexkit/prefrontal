//! Narrow reads of a few task columns that skip the run document and other payload.

use rusqlite::OptionalExtension;

use crate::{AlfonsoCoreStore, CoreStoreError};

// The COALESCE predicate matches the partial index. It does not further restrict a
// row with task_state = 'starting', so the recovery-state filter matches the live census.
pub const STARTING_WORKTREE_CHECKOUTS_SQL: &str = "SELECT worktree_json
     FROM manager_task INDEXED BY ownership_live_tasks
     WHERE task_state = 'starting' AND recovery_state != 'terminal'
       AND COALESCE(task_state, status_snapshot) NOT IN ('completed','error','cancelled','interrupt')
       AND worktree_json IS NOT NULL";

impl AlfonsoCoreStore {
    /// Check whether the session needs the full run read to verify a latched refusal.
    /// Neither refusal is part of the run observation overlay. Archived run projections
    /// omit both fields, so an archived run always needs verification.
    pub fn task_session_open_refusal_candidate(
        &self,
        session: &str,
        latched_scope_code: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            let candidate = c
                .prepare_cached(
                    "SELECT CASE
                         WHEN substrate_run_archive_sha256 IS NOT NULL THEN 1
                         WHEN json_valid(substrate_run_json) THEN
                             COALESCE((substrate_run_json ->> '$.scope_send_refusal.code') = ?2, 0)
                             OR COALESCE(json_type(substrate_run_json, '$.wal_newer_writer') <> 'null', 0)
                         ELSE 0 END
                     FROM manager_task WHERE session_id=?1",
                )?
                .query_row([session, latched_scope_code], |row| row.get::<_, bool>(0))
                .optional()?;
            Ok(candidate.unwrap_or(false))
        })
    }

    /// Fetch only the checkout documents for starting tasks, without hydrating run data.
    pub fn starting_worktree_checkouts(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare_cached(STARTING_WORKTREE_CHECKOUTS_SQL)?
                .query_map([], |row| row.get(0))?
                .collect()
        })
    }

    /// Read substrates for a captured worker set without copying task payloads.
    pub fn task_substrates(
        &self,
        task_ids: &[&str],
    ) -> Result<std::collections::HashMap<String, Option<String>>, CoreStoreError> {
        if task_ids.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        // Pass the captured IDs, rather than joining the current live scope set:
        // a concurrent scope removal must not change a captured worker's runner.
        // One JSON parameter also avoids SQLite's bound-variable limit.
        let task_ids = serde_json::to_string(task_ids)
            .map_err(|error| CoreStoreError::new(error.to_string()))?;
        self.with_read(|c| {
            c.prepare(
                "SELECT background_task_id,substrate FROM manager_task
                 WHERE background_task_id IN (SELECT value FROM json_each(?1))",
            )?
            .query_map([task_ids], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
        })
    }

    /// For each task bound to one of `sessions`, the columns that say whether the
    /// task is retired, without its run document or any other payload. The row
    /// stores all four ahead of the run document and the initial prompt, so this
    /// read never walks their overflow pages; the full task projection copies
    /// every column and hydrates every run document.
    pub fn task_retirement_by_sessions(
        &self,
        sessions: &[String],
    ) -> Result<Vec<SessionTaskRetirement>, CoreStoreError> {
        if sessions.is_empty() {
            return Ok(Vec::new());
        }
        // One JSON parameter avoids SQLite's bound-variable limit.
        let sessions = serde_json::to_string(sessions)
            .map_err(|error| CoreStoreError::new(error.to_string()))?;
        self.with_read(|c| {
            c.prepare_cached(TASK_RETIREMENT_BY_SESSIONS_SQL)?
                .query_map([sessions], |row| {
                    Ok(SessionTaskRetirement {
                        session_id: row.get(0)?,
                        finalized_at: row.get(1)?,
                        recovery_state: row.get(2)?,
                        terminal_reason: row.get(3)?,
                    })
                })?
                .collect()
        })
    }
}

impl AlfonsoCoreStore {
    /// For each of `task_ids` that still has a row, its recovery state and
    /// session. The slot reconciler needs only these two columns, and both sit
    /// ahead of the routing JSON, the initial prompt and the run document, so
    /// this read never walks their overflow pages or hydrates a run. A task
    /// with no row is absent from the map.
    pub fn task_slot_states(
        &self,
        task_ids: &[String],
    ) -> Result<std::collections::HashMap<String, TaskSlotState>, CoreStoreError> {
        if task_ids.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        // One JSON parameter avoids SQLite's bound-variable limit.
        let task_ids = serde_json::to_string(task_ids)
            .map_err(|error| CoreStoreError::new(error.to_string()))?;
        self.with_read(|c| {
            c.prepare_cached(TASK_SLOT_STATES_SQL)?
                .query_map([task_ids], |row| {
                    Ok((
                        row.get(0)?,
                        TaskSlotState {
                            recovery_state: row.get(1)?,
                            session_id: row.get(2)?,
                        },
                    ))
                })?
                .collect()
        })
    }
}

pub(crate) const TASK_SLOT_STATES_SQL: &str =
    "SELECT background_task_id, recovery_state, session_id FROM manager_task
     WHERE background_task_id IN (SELECT value FROM json_each(?1))";

/// One task's slot-release columns, read by [`AlfonsoCoreStore::task_slot_states`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskSlotState {
    pub recovery_state: String,
    pub session_id: Option<String>,
}

pub(crate) const TASK_RETIREMENT_BY_SESSIONS_SQL: &str =
    "SELECT session_id, finalized_at, recovery_state, terminal_reason FROM manager_task
     WHERE session_id IN (SELECT value FROM json_each(?1))";

/// One task's retirement columns, read by [`AlfonsoCoreStore::task_retirement_by_sessions`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionTaskRetirement {
    pub session_id: String,
    pub finalized_at: Option<i64>,
    pub recovery_state: String,
    pub terminal_reason: Option<String>,
}
