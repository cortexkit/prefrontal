//! Read-side decision facts that do not reconstruct task run observations or retries.

use prefrontal_core::manager::store::ManagerStoreError;
use rusqlite::{OptionalExtension, Row};
use serde::Deserialize;

use crate::AlfonsoCoreStore;

#[path = "task_recovery_reads.rs"]
mod task_recovery_reads;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskIdentity {
    pub background_task_id: String,
    pub agent: Option<String>,
}

#[derive(Debug, Clone)]
pub struct TaskRouting {
    pub session_id: Option<String>,
    pub substrate: Option<String>,
    pub directory: Option<String>,
}

#[derive(Debug, Clone)]
pub struct TaskProgress {
    pub task_state: Option<String>,
    pub session_id: Option<String>,
    pub substrate: Option<String>,
    pub owner_provider_id: Option<String>,
    pub progress_json: Option<String>,
}

pub struct AwaitedWorkerCandidate {
    pub session_id: String,
    pub substrate: Option<String>,
    pub model_json: Option<String>,
    pub progress_json: Option<String>,
}

impl TaskProgress {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            task_state: row.get(0)?,
            session_id: row.get(1)?,
            substrate: row.get(2)?,
            owner_provider_id: row.get(3)?,
            progress_json: row.get(4)?,
        })
    }
}

#[derive(Debug, Clone)]
pub struct TaskRunRevision {
    pub session_id: Option<String>,
    pub revision: Option<Vec<u8>>,
}

// Keep the plus on the bound key: SQLite otherwise recompiles this LEFT JOIN
// USING query when rusqlite clears the cached statement's bindings.
const TASK_RUN_REVISION_SQL: &str = "SELECT t.session_id,s.revision
    FROM manager_task t LEFT JOIN manager_task_run_structure s USING(background_task_id)
    WHERE t.background_task_id=+?1";

// Most tasks that still have a live scope are unfinalized. Their partial index
// holds the session ID itself. Keep the second arm for a finalized task whose
// scope has not been removed yet; LIMIT 1 skips that arm on an unfinalized hit.
const SCOPE_TASK_RUN_REVISION_SQL: &str = "SELECT t.session_id,s.revision
    FROM manager_task t INDEXED BY manager_task_owned_stall_source_idx
    LEFT JOIN manager_task_run_structure s USING(background_task_id)
    WHERE t.background_task_id=+?1 AND t.finalized_at IS NULL
    UNION ALL SELECT t.session_id,s.revision
    FROM manager_task t LEFT JOIN manager_task_run_structure s USING(background_task_id)
    WHERE t.background_task_id=+?1 AND t.finalized_at IS NOT NULL
    LIMIT 1";

// Order the effects so publishing the post-start index cannot change the hash.
pub(crate) const GATE_HOLD_TOKEN_SQL: &str =
    "SELECT t.background_task_id, r.revision, h.active_run_id, h.run_observation_json,
        (SELECT json_group_array(json_array(p.paused_at, p.resumed_at))
            FROM manager_task_pause p WHERE p.background_task_id=t.background_task_id),
        (SELECT json_group_array(json_array(i.effect_id, i.status, i.created_at, i.error_json) ORDER BY i.effect_id)
            FROM effect_intent i WHERE i.status IN ('sent_pending','outcome_unknown')
            AND i.task_id=t.background_task_id),
        (SELECT json_group_array(
            json_array(w.state, w.delivered_at_ms, w.result_consumed_at_ms, w.result_dropped_at_ms)
            ORDER BY w.module_id, w.work_key)
            FROM awaited_work w WHERE w.owner_kind='worker' AND w.owner_id=t.background_task_id)
     FROM manager_task t JOIN manager_task_read_revision r USING(background_task_id)
     LEFT JOIN manager_task_run_heartbeat h USING(background_task_id)
     WHERE t.session_id=?1";

fn read_task_run_revision(
    conn: &rusqlite::Connection,
    task_id: &str,
    sql: &str,
) -> rusqlite::Result<Option<TaskRunRevision>> {
    conn.prepare_cached(sql)?
        .query_row([task_id], |row| {
            Ok(TaskRunRevision {
                session_id: row.get(0)?,
                revision: row.get(1)?,
            })
        })
        .optional()
}

#[derive(Debug, Clone)]
pub struct TaskRecordedPlan {
    pub session_id: Option<String>,
    pub plan_json: Option<String>,
}

/// What [`AlfonsoCoreStore::session_scope_tokens`] read, keyed so a caller can
/// tell a session the read covered from one it didn't.
#[derive(Debug, Default)]
pub struct SessionScopeTokens {
    /// [`AlfonsoCoreStore::task_run_revision`] by task id.
    pub task_revisions: std::collections::HashMap<String, Option<TaskRunRevision>>,
    /// [`AlfonsoCoreStore::runner_head_plan_key`] by head agent id.
    pub head_plan_keys:
        std::collections::HashMap<String, Option<crate::runner_head::RunnerHeadPlanKey>>,
    /// [`AlfonsoCoreStore::pending_head_scope_registration`] by head scope ref.
    pub pending_head_registrations:
        std::collections::HashMap<String, Option<crate::session_scope::HeadScopeRegistration>>,
    /// [`AlfonsoCoreStore::head_scope_bind_proof_sha256`] by head scope ref and
    /// the epoch it was read at.
    pub head_bind_proofs: std::collections::HashMap<(String, u64), Option<String>>,
}

/// The task columns a `work wait` decision reads while the task runs: who may
/// see it, and its lifecycle state and status. While these stay the same, a
/// fresh read of the whole task record would lead the wait to the same
/// decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskWaitToken {
    pub parent_session_id: Option<String>,
    pub task_state: Option<String>,
    pub status_snapshot: String,
}

/// The task fields used by the work prompt adapter before manager admission.
pub struct TaskPromptInput {
    pub parent_session_id: Option<String>,
    pub parent_message_id: Option<String>,
    pub description: Option<String>,
    pub worktree_json: Option<String>,
}

/// Canonical state for named prompt selection and the post-admission receipt.
pub struct TaskPromptStatus {
    pub task_state: Option<String>,
    pub status_snapshot: String,
    pub finalized: bool,
    pub has_session: bool,
}

const TASK_RECORDED_PLAN_SQL: &str = "WITH task AS (
    SELECT session_id,COALESCE(substrate_run_scan_json,substrate_run_json) AS run
    FROM manager_task WHERE background_task_id=?1
)
SELECT session_id,CASE WHEN json_valid(run) THEN COALESCE(
    NULLIF(run -> '$.refreshed_plan','null'),
    NULLIF(run -> '$.last_send.request.plan','null'),
    (SELECT NULLIF(value -> '$.request.plan','null')
     FROM json_each(run,'$.run_sends') WHERE type='object'
        AND NULLIF(value -> '$.request.plan','null') IS NOT NULL
     ORDER BY CAST(key AS TEXT) COLLATE BINARY LIMIT 1)
) END FROM task";

impl AlfonsoCoreStore {
    pub fn task_prompt_input(
        &self,
        task_id: &str,
    ) -> Result<Option<TaskPromptInput>, crate::CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT parent_session_id,parent_message_id,description,worktree_json
                 FROM manager_task WHERE background_task_id=?1",
            )?
            .query_row([task_id], |row| {
                Ok(TaskPromptInput {
                    parent_session_id: row.get(0)?,
                    parent_message_id: row.get(1)?,
                    description: row.get(2)?,
                    worktree_json: row.get(3)?,
                })
            })
            .optional()
        })
    }

    pub fn task_prompt_status(
        &self,
        task_id: &str,
    ) -> Result<Option<TaskPromptStatus>, crate::CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT task_state,status_snapshot,finalized_at IS NOT NULL,
                        COALESCE(session_id<>'',0)
                 FROM manager_task WHERE background_task_id=?1",
            )?
            .query_row([task_id], |row| {
                Ok(TaskPromptStatus {
                    task_state: row.get(0)?,
                    status_snapshot: row.get(1)?,
                    finalized: row.get(2)?,
                    has_session: row.get(3)?,
                })
            })
            .optional()
        })
    }

    pub fn awaited_worker_candidate(
        &self,
        task_id: &str,
    ) -> Result<Option<AwaitedWorkerCandidate>, crate::CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT session_id,substrate,model_json,progress_json FROM manager_task t
                 WHERE background_task_id=?1 AND session_id<>'' AND finalized_at IS NULL
                 AND COALESCE(task_state,status_snapshot) IN ('running','starting')
                 AND NOT EXISTS(SELECT 1 FROM manager_task_pause p
                     WHERE p.background_task_id=t.background_task_id AND p.resumed_at IS NULL)",
            )?
            .query_row([task_id], |row| {
                Ok(AwaitedWorkerCandidate {
                    session_id: row.get(0)?,
                    substrate: row.get(1)?,
                    model_json: row.get(2)?,
                    progress_json: row.get(3)?,
                })
            })
            .optional()
        })
    }

    pub fn is_task_session_paused(&self, session: &str) -> Result<bool, crate::CoreStoreError> {
        self.with_read(|conn| conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM manager_task_pause p WHERE p.background_task_id = \
             (SELECT background_task_id FROM manager_task WHERE session_id=?1 AND finalized_at IS NULL) AND p.resumed_at IS NULL)",
            [session], |row| row.get(0),
        ))
    }

    /// The agent column follows the prompt. On wide rows SQLite has to walk the
    /// prompt's overflow pages to read it, even when the caller only needs a lock key.
    pub fn task_id_by_session(
        &self,
        session_id: &str,
    ) -> Result<Option<String>, ManagerStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached("SELECT background_task_id FROM manager_task WHERE session_id=?1")?
                .query_row([session_id], |row| row.get(0))
                .optional()
        })
        .map_err(|error| ManagerStoreError(error.to_string()))
    }

    pub fn task_identity_by_session(
        &self,
        session_id: &str,
    ) -> Result<Option<TaskIdentity>, ManagerStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT background_task_id,agent FROM manager_task WHERE session_id=?1",
            )?
            .query_row([session_id], |row| {
                Ok(TaskIdentity {
                    background_task_id: row.get(0)?,
                    agent: row.get(1)?,
                })
            })
            .optional()
        })
        .map_err(|error| ManagerStoreError(error.to_string()))
    }

    pub fn task_exists(&self, task_id: &str) -> Result<bool, crate::CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM manager_task WHERE background_task_id=?1)",
                [task_id],
                |row| row.get(0),
            )
        })
    }

    /// `None` means no task; `Some(None)` means a task with no recorded state.
    pub fn task_state(
        &self,
        task_id: &str,
    ) -> Result<Option<Option<String>>, crate::CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached("SELECT task_state FROM manager_task WHERE background_task_id=?1")?
                .query_row([task_id], |row| row.get(0))
                .optional()
        })
    }

    pub fn task_routing_by_session(
        &self,
        session_id: &str,
    ) -> Result<Option<TaskRouting>, crate::CoreStoreError> {
        self.with_read(|conn| conn.query_row(
            "SELECT session_id,substrate,parent_directory,worktree_json FROM manager_task WHERE session_id=?1",
            [session_id], |row| {
                #[derive(Deserialize)]
                struct WorktreePath {
                    #[serde(deserialize_with = "prefrontal_core::stored_path::deserialize")]
                    path: String,
                }
                let worktree: Option<String> = row.get(3)?;
                let path = worktree.as_deref()
                    .and_then(|raw| serde_json::from_str::<WorktreePath>(raw).ok())
                    .map(|worktree| worktree.path);
                Ok(TaskRouting {
                    session_id: row.get(0)?, substrate: row.get(1)?,
                    directory: path.or(row.get(2)?),
                })
            },
        ).optional())
    }

    pub fn task_progress(
        &self,
        task_id: &str,
    ) -> Result<Option<TaskProgress>, crate::CoreStoreError> {
        self.with_read(|conn| conn.query_row(
            "SELECT task_state,session_id,substrate,owner_provider_id,progress_json FROM manager_task WHERE background_task_id=?1",
            [task_id], TaskProgress::from_row,
        ).optional())
    }

    /// Return only candidates for the recovery drain, not their progress bodies.
    pub fn tasks_with_queued_startup_steers<'a>(
        &self,
        task_ids: impl Iterator<Item = &'a str>,
    ) -> Result<std::collections::HashSet<String>, crate::CoreStoreError> {
        let task_ids = task_ids.collect::<Vec<_>>();
        if task_ids.is_empty() {
            return Ok(Default::default());
        }
        let ids = serde_json::json!(task_ids).to_string();
        self.with_read(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT background_task_id FROM manager_task
                 WHERE background_task_id IN (SELECT value FROM json_each(?1))
                   AND task_state='running' AND session_id<>''
                   AND EXISTS (
                       SELECT 1 FROM json_each(CASE WHEN json_valid(progress_json) THEN
                           CASE WHEN json_type(progress_json,'$.startupSteers')='array'
                               THEN progress_json END END,'$.startupSteers') AS steer
                       WHERE json_extract(CASE WHEN steer.type='object' THEN steer.value END,
                                          '$.state')='queued'
                   )",
            )?;
            let rows = stmt.query_map([ids], |row| row.get(0))?;
            rows.collect()
        })
    }

    /// The progress document and CAS version, without reconstructing the run.
    pub fn running_task_progress_version(
        &self,
        task_id: &str,
        only_with_key: Option<&str>,
    ) -> Result<Option<(Option<String>, i64)>, crate::CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT progress_json,row_version FROM manager_task WHERE background_task_id=?1
                 AND task_state='running' AND finalized_at IS NULL
                 AND (?2 IS NULL OR json_type(CASE WHEN json_valid(progress_json) THEN progress_json END, ?2) IS NOT NULL)",
            )?
            .query_row(rusqlite::params![task_id, only_with_key.map(|key| format!("$.{key}"))], |row| Ok((row.get(0)?, row.get(1)?)))
            .optional()
        })
    }

    /// A hash of the stored inputs to completion-gate holds for the task bound to
    /// `session`: the task row (through its read revision, which any write to the row
    /// moves), the run's observed active and latest runs, the pause rows, unsettled
    /// effect intents that can carry an account wait, and the worker's awaited result
    /// states. The heartbeat's clocks are left out; no hold check reads them.
    /// `None` when no task has that session.
    pub fn task_gate_hold_token(
        &self,
        session: &str,
    ) -> Result<Option<[u8; 32]>, crate::CoreStoreError> {
        self.with_read(|conn| {
            let mut statement = conn.prepare_cached(GATE_HOLD_TOKEN_SQL)?;
            let mut rows = statement.query([session])?;
            let Some(row) = rows.next()? else {
                return Ok(None);
            };
            let mut hasher = blake3::Hasher::new();
            for column in 0..row.as_ref().column_count() {
                let value: rusqlite::types::Value = row.get(column)?;
                hasher.update(format!("{value:?}\u{0}").as_bytes());
            }
            Ok(Some(*hasher.finalize().as_bytes()))
        })
    }

    /// [`TaskWaitToken`] for one task, or `None` when no task has that id. The
    /// `work wait` loop reads this once a second instead of the whole record.
    pub fn task_wait_token(
        &self,
        task_id: &str,
    ) -> Result<Option<TaskWaitToken>, crate::CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT parent_session_id,task_state,status_snapshot FROM manager_task
                 WHERE background_task_id=?1",
            )?
            .query_row([task_id], |row| {
                Ok(TaskWaitToken {
                    parent_session_id: row.get(0)?,
                    task_state: row.get(1)?,
                    status_snapshot: row.get(2)?,
                })
            })
            .optional()
        })
    }

    /// Runner readability clears a wait from progress; retained run bodies and
    /// heartbeat hydration do not participate in that decision.
    pub fn task_progress_identity_by_session(
        &self,
        session: &str,
    ) -> Result<Option<(String, TaskProgress)>, crate::CoreStoreError> {
        self.with_read(|conn| conn.query_row(
            "SELECT task_state,session_id,substrate,owner_provider_id,progress_json,background_task_id
             FROM manager_task WHERE session_id=?1",
            [session], |row| Ok((row.get(5)?, TaskProgress::from_row(row)?)),
        ).optional())
    }

    pub fn task_progress_by_session(
        &self,
        session_id: &str,
    ) -> Result<Option<TaskProgress>, crate::CoreStoreError> {
        self.with_read(|conn| conn.query_row(
            "SELECT task_state,session_id,substrate,owner_provider_id,progress_json FROM manager_task WHERE session_id=?1",
            [session_id], TaskProgress::from_row,
        ).optional())
    }

    /// Read the plan cache's change token without decoding the retained run body.
    /// Migration 503's trigger gives the token a new value whenever a task's
    /// `substrate_run_json`, `substrate_run_archive_sha256` (the run moved to the
    /// archive) or `substrate_run_scan_json` (its kept summary) changes.
    pub fn task_run_revision(
        &self,
        task_id: &str,
    ) -> Result<Option<TaskRunRevision>, crate::CoreStoreError> {
        self.with_read(|conn| read_task_run_revision(conn, task_id, TASK_RUN_REVISION_SQL))
    }

    /// The plan-cache change tokens of several live session scopes in one read:
    /// [`Self::task_run_revision`] for each task and
    /// [`Self::runner_head_plan_key`] for each head agent. For each head scope
    /// in `head_scopes` (ref and stored epoch) it also reads
    /// [`Self::pending_head_scope_registration`] and
    /// [`Self::head_scope_bind_proof_sha256`]. A scope sync asks for these for
    /// every live session several times a pass; one read for all of them
    /// replaces a read per session.
    pub fn session_scope_tokens(
        &self,
        tasks: &[&str],
        heads: &[&str],
        head_scopes: &[(&str, u64)],
    ) -> Result<SessionScopeTokens, crate::CoreStoreError> {
        self.with_read(|conn| {
            let mut tokens = SessionScopeTokens::default();
            for task in tasks {
                tokens.task_revisions.insert(
                    (*task).to_owned(),
                    read_task_run_revision(conn, task, SCOPE_TASK_RUN_REVISION_SQL)?,
                );
            }
            for agent in heads {
                tokens.head_plan_keys.insert(
                    (*agent).to_owned(),
                    crate::runner_head::read_runner_head_plan_key(conn, agent)?,
                );
            }
            for (scope_ref, epoch) in head_scopes {
                tokens.pending_head_registrations.insert(
                    (*scope_ref).to_owned(),
                    crate::session_scope::read_pending_head_scope_registration(conn, scope_ref)?,
                );
                tokens.head_bind_proofs.insert(
                    ((*scope_ref).to_owned(), *epoch),
                    crate::session_scope::read_head_scope_bind_proof_sha256(
                        conn, scope_ref, *epoch,
                    )?,
                );
            }
            Ok(tokens)
        })
    }

    pub fn task_recorded_plan(
        &self,
        task_id: &str,
    ) -> Result<Option<TaskRecordedPlan>, crate::CoreStoreError> {
        self.with_read(|conn| {
            #[cfg(feature = "test-support")]
            self.task_recorded_plan_reads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            conn.query_row(TASK_RECORDED_PLAN_SQL, [task_id], |row| {
                Ok(TaskRecordedPlan {
                    session_id: row.get(0)?,
                    plan_json: row.get(1)?,
                })
            })
            .optional()
        })
    }

    #[cfg(feature = "test-support")]
    pub fn task_recorded_plan_read_count(&self) -> usize {
        self.task_recorded_plan_reads
            .load(std::sync::atomic::Ordering::Relaxed)
    }
}

#[cfg(test)]
mod scope_tokens_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
    use serde_json::{json, Value};
    use std::sync::atomic::{AtomicUsize, Ordering};
    static DENIED: AtomicUsize = AtomicUsize::new(0);

    fn store() -> AlfonsoCoreStore {
        let scratch = crate::ScratchDir::new("task-projection");
        let descriptor = crate::dev_descriptor(
            "task-projection",
            scratch.path().join("store.db").to_string_lossy(),
        );
        crate::open_migrated_for_tests(&descriptor)
            .unwrap()
            .with_test_scratch(scratch)
    }

    fn task(store: &AlfonsoCoreStore) {
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_projection".into(),
                    parent_session_id: Some("head".into()),
                    parent_directory: Some("/parent".into()),
                    agent: Some("mason".into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        store
            .set_task_session("bg_projection", "session-exact", 1, 1)
            .unwrap();
    }

    #[test]
    fn identity_routing_and_progress_never_read_run_overlays() {
        let store = store();
        task(&store);
        store.deny_sql_table_read("manager_task_run_heartbeat", &DENIED);
        assert!(
            store.get_task_by_session("session-exact").is_err(),
            "control must reach the hydration seam"
        );
        let denied_before = DENIED.load(Ordering::SeqCst);
        assert_eq!(
            store.task_identity_by_session("session-exact").unwrap(),
            Some(TaskIdentity {
                background_task_id: "bg_projection".into(),
                agent: Some("mason".into()),
            })
        );
        assert_eq!(
            store
                .task_identity_by_session("alfonso:session-exact")
                .unwrap(),
            None
        );
        assert!(store.task_identity_by_session("").unwrap().is_none());
        assert_eq!(
            store
                .task_id_by_session("session-exact")
                .unwrap()
                .as_deref(),
            Some("bg_projection")
        );
        assert_eq!(
            store.task_id_by_session("alfonso:session-exact").unwrap(),
            None
        );
        assert_eq!(store.task_id_by_session("").unwrap(), None);
        assert!(store.task_exists("bg_projection").unwrap());
        assert!(!store.task_exists("missing").unwrap());
        assert_eq!(
            store
                .task_routing_by_session("session-exact")
                .unwrap()
                .unwrap()
                .directory
                .as_deref(),
            Some("/parent")
        );
        assert_eq!(
            store
                .task_progress("bg_projection")
                .unwrap()
                .unwrap()
                .task_state
                .as_deref(),
            Some("running")
        );
        assert_eq!(
            store
                .task_progress_by_session("session-exact")
                .unwrap()
                .unwrap()
                .session_id
                .as_deref(),
            Some("session-exact")
        );
        assert!(store.task_progress_by_session("missing").unwrap().is_none());
        assert_eq!(DENIED.load(Ordering::SeqCst), denied_before);
        store.clear_sql_fault();
        store.with_conn(|conn| conn.execute("UPDATE manager_task SET worktree_json=?1 WHERE background_task_id='bg_projection'", [json!({"path":"/worktree","branch":"b","baseSha":"s","repoRoot":"/repo"}).to_string()])).unwrap();
        assert_eq!(
            store
                .task_routing_by_session("session-exact")
                .unwrap()
                .unwrap()
                .directory
                .as_deref(),
            Some("/worktree")
        );
        store.with_conn(|conn| conn.execute("UPDATE manager_task SET worktree_json='malformed',parent_directory=NULL WHERE background_task_id='bg_projection'", [])).unwrap();
        assert!(store
            .task_routing_by_session("session-exact")
            .unwrap()
            .unwrap()
            .directory
            .is_none());
    }

    #[test]
    fn run_revision_projection_is_indexed_and_tracks_plan_bearing_writes() {
        static JSON_READS: AtomicUsize = AtomicUsize::new(0);
        let store = store();
        task(&store);
        let snapshot = || store.task_run_revision("bg_projection").unwrap().unwrap();
        let initial = snapshot();
        assert_eq!(initial.session_id.as_deref(), Some("session-exact"));
        assert_eq!(initial.revision.as_ref().unwrap().len(), 16);
        assert!(store.task_run_revision("missing").unwrap().is_none());
        store
            .with_read(|conn| {
                let mut statement =
                    conn.prepare(&format!("EXPLAIN QUERY PLAN {TASK_RUN_REVISION_SQL}"))?;
                let steps = statement
                    .query_map(["bg_projection"], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert_eq!(steps.len(), 2, "{steps:?}");
                assert!(
                    steps.iter().all(|step| step.starts_with("SEARCH ")),
                    "{steps:?}"
                );
                Ok(())
            })
            .unwrap();
        store.deny_sql_function("json_valid", &JSON_READS);
        assert_eq!(snapshot().revision, initial.revision);
        assert_eq!(JSON_READS.load(Ordering::SeqCst), 0);
        store.clear_sql_fault();

        store
            .set_task_substrate_run_json(
                "bg_projection",
                Some(r#"{"refreshed_plan":{"id":"first"}}"#),
                2,
            )
            .unwrap();
        let plan_revision = snapshot().revision;
        assert_ne!(plan_revision, initial.revision);
        store
            .set_task_substrate_run_json(
                "bg_projection",
                Some(r#"{"refreshed_plan":{"id":"first"},"last_active_status_at":3}"#),
                3,
            )
            .unwrap();
        assert_eq!(snapshot().revision, plan_revision);

        store.with_conn(|conn| conn.execute(
            "UPDATE manager_task SET substrate_run_scan_json=?1 WHERE background_task_id='bg_projection'",
            [r#"{"refreshed_plan":{"id":"scan"}}"#],
        )).unwrap();
        let scan_revision = snapshot().revision;
        assert_ne!(scan_revision, plan_revision);
        store.with_conn(|conn| conn.execute(
            "UPDATE manager_task SET session_id='replacement' WHERE background_task_id='bg_projection'", [],
        )).unwrap();
        let replacement = snapshot();
        assert_eq!(replacement.session_id.as_deref(), Some("replacement"));
        assert_eq!(replacement.revision, scan_revision);
    }

    #[test]
    fn recorded_plan_preserves_precedence_and_ignores_hot_overlays() {
        let store = store();
        task(&store);
        let plan = |raw: &str| {
            store
                .set_task_substrate_run_json("bg_projection", Some(raw), 2)
                .unwrap();
            let snapshot = store.task_recorded_plan("bg_projection").unwrap().unwrap();
            snapshot
                .plan_json
                .map(|raw| serde_json::from_str::<Value>(&raw).unwrap())
        };
        assert_eq!(plan("{}"), None);
        assert_eq!(
            plan(r#"{"refreshed_plan":null,"last_send":{"request":{"plan":"null"}}}"#),
            Some(json!("null"))
        );
        assert_eq!(
            plan(
                r#"{"run_sends":{"10":{"request":{"plan":0}},"2":{"request":{"plan":"later"}},"0":{"request":{"plan":null}},"1":"not an object"}}"#
            ),
            Some(json!(0))
        );
        assert_eq!(
            plan(
                r#"{"refreshed_plan":{"id":"refresh"},"last_send":{"request":{"plan":{"id":"last"}}}}"#
            ),
            Some(json!({"id":"refresh"}))
        );
        assert_eq!(
            plan(
                r#"{"last_send":{"request":{"plan":null}},"run_sends":{"z":{"request":{"plan":"z"}},"a":{"request":{"plan":"a"}}}}"#
            ),
            Some(json!("a"))
        );
        assert_eq!(
            plan(
                r#"{"last_send":{"request":{"plan":false}},"run_sends":{"a":{"request":{"plan":{}}}}}"#
            ),
            Some(json!(false))
        );
        assert_eq!(plan("not-json"), None);
        plan(r#"{"refreshed_plan":{"id":"retained"}}"#);
        store.deny_sql_table_read("manager_task_run_heartbeat", &DENIED);
        assert_eq!(
            store
                .task_recorded_plan("bg_projection")
                .unwrap()
                .unwrap()
                .plan_json
                .as_deref(),
            Some(r#"{"id":"retained"}"#)
        );
    }

    #[test]
    fn session_pause_projection_observes_replacement_resume_and_read_errors() {
        let store = store();
        task(&store);
        assert!(!store.is_task_session_paused("session-exact").unwrap());
        assert!(store
            .record_task_pause("bg_projection", "head", "reason", None, 2)
            .unwrap());
        store.deny_sql_table_read("manager_task_run_heartbeat", &DENIED);
        assert!(store.is_task_session_paused("session-exact").unwrap());
        assert!(!store.is_task_session_paused("missing").unwrap());
        assert!(!store
            .is_task_session_paused("alfonso:session-exact")
            .unwrap());
        store.clear_sql_fault();
        store.with_conn(|conn| conn.execute("UPDATE manager_task SET session_id='replacement' WHERE background_task_id='bg_projection'", [])).unwrap();
        assert!(!store.is_task_session_paused("session-exact").unwrap());
        assert!(store.is_task_session_paused("replacement").unwrap());
        store.with_conn(|conn| conn.execute("UPDATE manager_task_pause SET resumed_at=3 WHERE background_task_id='bg_projection'", [])).unwrap();
        assert!(!store.is_task_session_paused("replacement").unwrap());
        store.deny_sql_table_read("manager_task_pause", &DENIED);
        assert!(store.is_task_session_paused("replacement").is_err());
    }

    /// The hold token moves with every input a completion-gate hold check reads, and
    /// stays put for heartbeat clock writes, which a live worker makes constantly.
    #[test]
    fn gate_hold_token_moves_with_hold_inputs_but_not_heartbeat_clocks() {
        let store = store();
        task(&store);
        assert_eq!(store.task_gate_hold_token("missing").unwrap(), None);
        store.with_conn(|conn| conn.execute(
            "INSERT INTO manager_task_run_heartbeat(background_task_id,time_updated,run_observation_json,last_active_status_at,active_run_id,active_at)
             VALUES('bg_projection',10,'{\"latest_run_id\":\"run\"}',5,'run',6)", [])).unwrap();
        let mut token = store
            .task_gate_hold_token("session-exact")
            .unwrap()
            .unwrap();
        for (sql, moves) in [
            ("UPDATE manager_task_run_heartbeat SET last_active_status_at=20,active_at=21,last_control_event_at=22,time_updated=22 WHERE background_task_id='bg_projection'", false),
            ("UPDATE manager_task SET description='unrelated' WHERE background_task_id<>'bg_projection'", false),
            ("UPDATE manager_task SET progress_json='{\"runner_outage\":{}}' WHERE background_task_id='bg_projection'", true),
            ("UPDATE manager_task_run_heartbeat SET run_observation_json='{\"latest_run_id\":\"next\"}' WHERE background_task_id='bg_projection'", true),
            ("UPDATE manager_task_run_heartbeat SET active_run_id='next' WHERE background_task_id='bg_projection'", true),
        ] {
            store.with_conn(|conn| conn.execute(sql, [])).unwrap();
            let next = store.task_gate_hold_token("session-exact").unwrap().unwrap();
            assert_eq!(next != token, moves, "{sql}");
            token = next;
        }
        assert!(store
            .record_task_pause("bg_projection", "head", "held", None, 2)
            .unwrap());
        let paused = store
            .task_gate_hold_token("session-exact")
            .unwrap()
            .unwrap();
        assert_ne!(paused, token, "a pause moves the token");
        store.with_conn(|conn| conn.execute("UPDATE manager_task_pause SET resumed_at=3 WHERE background_task_id='bg_projection'", [])).unwrap();
        assert_ne!(
            store
                .task_gate_hold_token("session-exact")
                .unwrap()
                .unwrap(),
            paused,
            "a resume moves the token"
        );
    }
}
