//! Durable intents to cancel runs or release sessions core has finished with.
//!
//! A runner that declares llm-runner's `session_retention` group keeps a
//! session until its policy expires unless the session's starter releases it
//! sooner with `session.release`, and a released session's transcript can no
//! longer be read. Core releases terminal agents' runner sessions,
//! replaced fresh scenario probe sessions and
//! the sessions it starts with policy
//! `keep: "none"` (sidekick leads and readers, gather sessions); which
//! sessions those are is decided in the core module, from the same mapping
//! that picks the policy it sends. Sessions kept for days or forever
//! (workers, spec campaign sessions, consult and panel seats, and live heads) stay readable
//! until their policy expires. For a kept worker the store records only the
//! run it owned at the terminal transition, without releasing the session.
//!
//! Sidekick lane drops record session releases; terminal request writes and
//! startup recovery also record cleanup for any still-observed run. A row
//! stays due until the pass settles it, so a crash between the row and the
//! call only delays cleanup. Both canceling a known ended run and releasing
//! an absent session are safe to repeat.

use prefrontal_core::manager::substrate::WorkerPlacement;
use rusqlite::{params, Connection, OptionalExtension};

use crate::runner_history_release::ARRIVING;
use crate::{AlfonsoCoreStore, CoreStoreError};

mod startup;

/// Why core recorded cleanup. Task termination requests cancellation only,
/// unlike ephemeral request completion, which can also release the session.
pub mod reason {
    pub const REQUEST_FINISHED: &str = "request_finished";
    pub const PROBE_REPLACED: &str = "probe_replaced";
    pub const AGENT_TERMINAL: &str = "agent_terminal";
    pub const SWITCH_SOURCE: &str = "switch_source";
    pub const TASK_ENDED: &str = "task_ended";
    /// A session that a retired agent's chat left when it switched harness.
    pub const LEFT_SESSION: &str = "left_session";
    /// The new session of a harness switch that was undone before it lived there.
    pub const UNUSED_DESTINATION: &str = "unused_destination";
    /// The copy of a chat that its runner kept hidden here after an archive or a
    /// move. Recorded only once the agent has ended: until then it is the second
    /// copy of the chat.
    pub const HIDDEN_COPY: &str = "hidden_copy";
    /// A worker, consult or sidekick of a head agent excluded from the restored store.
    pub const FONSO_RESTORED_AWAY: &str = "fonso_restored_away";
}

/// The runner's refusal while a sealed part still holds messages of a session,
/// or while a chat still names a part. Both end by themselves once the other is
/// released. Kept as the row's error so that the other row can see the wait.
pub const SEALED_PART_IN_USE: &str = "sealed_part_in_use";

/// One release core still owes, or has made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunnerSessionRelease {
    pub placement: WorkerPlacement,
    pub project_root: String,
    pub session_id: String,
    /// Empty for a session-release intent; otherwise only this run may be canceled.
    pub run_id: String,
    pub reason: String,
    pub requested_at_ms: i64,
    pub attempts: i64,
    pub next_attempt_at_ms: i64,
    pub last_error: Option<String>,
    /// For former heads only: the last run whose cancel was acknowledged.
    pub acknowledged_cancel_run_id: Option<String>,
    /// The retired agent whose chat left sealed parts, when the session is one
    /// of that chat. Its messages can go only together with those parts, so
    /// this release never expires.
    pub history_agent_id: Option<String>,
    pub finished_at_ms: Option<i64>,
    /// The runner's answer (`pending`, `deleted` or `absent`), or `expired`
    /// when core gave up because the runner had deleted the session by its
    /// own policy anyway.
    pub outcome: Option<String>,
}

const COLUMNS: &str = "project_root, session_id, reason, requested_at_ms, attempts,
     next_attempt_at_ms, last_error, finished_at_ms, outcome, runner, harness, run_id,
     acknowledged_cancel_run_id, history_agent_id";

fn row_to_release(row: &rusqlite::Row<'_>) -> rusqlite::Result<RunnerSessionRelease> {
    let module: String = row.get("runner")?;
    let harness: String = row.get("harness")?;
    Ok(RunnerSessionRelease {
        placement: WorkerPlacement::new(&module, Some(&harness)),
        project_root: row.get("project_root")?,
        session_id: row.get("session_id")?,
        run_id: row.get("run_id")?,
        reason: row.get("reason")?,
        requested_at_ms: row.get("requested_at_ms")?,
        attempts: row.get("attempts")?,
        next_attempt_at_ms: row.get("next_attempt_at_ms")?,
        last_error: row.get("last_error")?,
        acknowledged_cancel_run_id: row.get("acknowledged_cancel_run_id")?,
        history_agent_id: row.get("history_agent_id")?,
        finished_at_ms: row.get("finished_at_ms")?,
        outcome: row.get("outcome")?,
    })
}

/// Record that `session_id`, bound under `project_root`, is to be released.
/// A session already recorded keeps its first row, so writing the intent
/// again changes nothing.
pub(crate) fn insert_release_intent(
    conn: &Connection,
    project_root: &str,
    session_id: &str,
    reason: &str,
    now_ms: i64,
) -> rusqlite::Result<()> {
    insert_placed_release_intent(
        conn,
        project_root,
        session_id,
        reason,
        now_ms,
        &WorkerPlacement::default(),
    )
}

pub(crate) fn insert_placed_release_intent(
    conn: &Connection,
    project_root: &str,
    session_id: &str,
    reason: &str,
    now_ms: i64,
    placement: &WorkerPlacement,
) -> rusqlite::Result<()> {
    if project_root.is_empty() || session_id.is_empty() {
        return Ok(());
    }
    conn.execute(
        "INSERT OR IGNORE INTO runner_session_release
         (project_root, session_id, reason, requested_at_ms, next_attempt_at_ms, runner, harness)
         VALUES (?1, ?2, ?3, ?4, ?4, ?5, ?6)",
        params![
            project_root,
            session_id,
            reason,
            now_ms,
            placement.module,
            placement.harness
        ],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn owned_unended_run(&self, session: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT run_id FROM owned_execution_runner WHERE session_id=?1
                   AND state IN ('active','paused','waiting') AND ended_at_ms IS NULL",
                [session],
                |row| row.get(0),
            )
            .optional()
        })
    }

    pub fn owned_run_ended(&self, session: &str, run: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM owned_execution_runner
              WHERE session_id=?1 AND run_id=?2 AND ended_at_ms IS NOT NULL)",
                params![session, run],
                |row| row.get(0),
            )
        })
    }

    /// A delayed acknowledgement must not end the run of a revived worker.
    pub fn mark_owned_run_cancelled(
        &self,
        session: &str,
        run: &str,
        now_ms: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE owned_execution_runner SET state='cancelled', ended_at_ms=?3,
                    movement='run_cancelled', moved_at_ms=max(moved_at_ms,?3)
                 WHERE session_id=?1 AND run_id=?2 AND ended_at_ms IS NULL",
                params![session, run, now_ms],
            )?;
            Ok(())
        })
    }

    pub fn record_placed_runner_session_releases(
        &self,
        sessions: &[(String, String, WorkerPlacement)],
        reason: &str,
        now_ms: i64,
    ) -> Result<(), CoreStoreError> {
        if sessions.is_empty() {
            return Ok(());
        }
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            for (root, session, placement) in sessions {
                insert_placed_release_intent(&tx, root, session, reason, now_ms, placement)?;
            }
            tx.commit()
        })
    }
    /// Record a release on its own, for an event that has no other store
    /// write (a foreground request that finished in memory). The store does
    /// not know session policies: core writes intents only for sessions it
    /// started with `keep: "none"`, and its release pass drops any other.
    pub fn record_runner_session_release(
        &self,
        project_root: &str,
        session_id: &str,
        reason: &str,
        now_ms: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| insert_release_intent(conn, project_root, session_id, reason, now_ms))
    }

    /// Releases due at `now_ms`, oldest due first. An open app move owns its
    /// source until abort thaws it or publication permits switch-source release.
    /// A chat's current session, or the hidden copy of it, comes before the ones
    /// it left, which the runner may keep until the chat is gone.
    pub fn due_runner_session_releases(
        &self,
        now_ms: i64,
        limit: i64,
    ) -> Result<Vec<RunnerSessionRelease>, CoreStoreError> {
        let retired = crate::runner_head::switch_harness::app::retired_switch_agent(
            self.is_agent_identity_cut(),
        );
        self.with_conn(|conn| {
            let mut statement = conn.prepare(&format!(
                "SELECT {COLUMNS} FROM runner_session_release AS release
                 WHERE finished_at_ms IS NULL AND next_attempt_at_ms <= ?1
                   AND NOT (reason='switch_source' AND run_id='' AND EXISTS (
                     SELECT 1 FROM module_config c JOIN runner_head_harness_switch s
                       ON s.origin='app' AND s.history='copy' AND s.phase IN ('open','committed')
                       AND json_extract(s.source_binding_json,'$.runner_module')=release.runner
                       AND json_extract(s.source_binding_json,'$.harness')=release.harness
                       AND json_extract(s.source_binding_json,'$.native_session')=release.session_id
                     WHERE c.key='restored' AND NOT EXISTS (
                       SELECT 1 FROM json_each(c.value_json,'$.done') WHERE value='chats')
                       AND ((s.phase='open' AND json_extract(s.abort_detail_json,'$.reason')='computer_replaced')
                            OR (s.phase='committed' AND EXISTS (SELECT 1 FROM agent a
                                WHERE a.agent_id=s.agent_id AND a.terminal_reason IS NULL
                                  AND a.residence_harness=s.target_harness
                                  AND json_extract(a.residence_address_json,'$.session')=
                                      json_extract(s.destination_binding_json,'$.native_session'))))
                       AND NOT EXISTS (SELECT 1 FROM json_each(c.value_json,'$.chats.switches') p
                                        WHERE p.key=s.switch_id)))
                   AND NOT (reason IN ('agent_terminal','left_session','hidden_copy') AND run_id='' AND EXISTS (
                     SELECT 1 FROM runner_head_harness_switch AS s
                     WHERE s.phase='open' AND s.origin='app' AND {retired}
                       AND json_extract(s.source_binding_json,'$.native_session')=release.session_id
                       AND json_extract(s.source_binding_json,'$.harness')=release.harness
                       AND json_extract(s.source_binding_json,'$.runner_module')=release.runner))
                   AND NOT EXISTS ({ARRIVING} AND i.agent_id=release.history_agent_id)
                   ORDER BY next_attempt_at_ms, reason='left_session', project_root, session_id, run_id LIMIT ?2"
            ))?;
            let rows = statement.query_map(params![now_ms, limit.clamp(1, 500)], row_to_release)?;
            rows.collect()
        })
    }

    /// Whether the release of a session of a deleted or departed chat is still
    /// wanted. A pass takes many rows at once and then calls runners for a while,
    /// and the chat can come back to this computer meanwhile.
    pub fn history_session_release_waits(
        &self,
        project_root: &str,
        session_id: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                &format!(
                    "SELECT EXISTS(SELECT 1 FROM runner_session_release AS release
                     WHERE project_root=?1 AND session_id=?2 AND run_id='' AND finished_at_ms IS NULL
                       AND NOT EXISTS ({ARRIVING} AND i.agent_id=release.history_agent_id))"
                ),
                params![project_root, session_id],
                |row| row.get(0),
            )
        })
    }

    /// The release row for one session, if any.
    pub fn runner_session_release(
        &self,
        project_root: &str,
        session_id: &str,
    ) -> Result<Option<RunnerSessionRelease>, CoreStoreError> {
        self.with_conn(|conn| {
            conn.query_row(
                &format!(
                    "SELECT {COLUMNS} FROM runner_session_release
                     WHERE project_root = ?1 AND session_id = ?2 AND run_id = ''"
                ),
                params![project_root, session_id],
                row_to_release,
            )
            .optional()
        })
    }

    /// Every release row, oldest first (diagnostics and tests).
    pub fn list_runner_session_releases(
        &self,
    ) -> Result<Vec<RunnerSessionRelease>, CoreStoreError> {
        self.with_conn(|conn| {
            let mut statement = conn.prepare(&format!(
                "SELECT {COLUMNS} FROM runner_session_release
                  ORDER BY requested_at_ms, project_root, session_id, run_id"
            ))?;
            let rows = statement.query_map([], row_to_release)?;
            rows.collect()
        })
    }

    /// Mark a release done with the runner's answer. Returns false when the
    /// row was already finished or never written.
    pub fn finish_runner_session_release(
        &self,
        project_root: &str,
        session_id: &str,
        outcome: &str,
        now_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        self.settle_runner_session_cleanup(project_root, session_id, "", outcome, None, now_ms)
    }

    pub fn settle_runner_session_cleanup(
        &self,
        project_root: &str,
        session_id: &str,
        run_id: &str,
        outcome: &str,
        error: Option<&str>,
        now_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let changed = tx.execute(
                "UPDATE runner_session_release
                  SET finished_at_ms = ?3, outcome = ?4, attempts = attempts + 1,
                      last_error = COALESCE(?5, last_error)
                   WHERE project_root = ?1 AND session_id = ?2 AND finished_at_ms IS NULL AND run_id=?6",
                params![project_root, session_id, now_ms, outcome, error, run_id],
            )?;
            if changed == 1 && run_id.is_empty() && matches!(outcome, "deleted" | "absent") {
                crate::sidekick_journal_retention::queue_released_journals(
                    &tx, project_root, session_id,
                )?;
            }
            tx.commit()?;
            Ok(changed == 1)
        })
    }

    /// Record a failed release call and when to try again.
    pub fn defer_runner_session_release(
        &self,
        project_root: &str,
        session_id: &str,
        error: &str,
        next_attempt_at_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        self.defer_runner_session_cleanup(project_root, session_id, "", error, next_attempt_at_ms)
    }

    pub fn defer_runner_session_cleanup(
        &self,
        project_root: &str,
        session_id: &str,
        run_id: &str,
        error: &str,
        next_attempt_at_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        self.defer_runner_session_cleanup_with_cancel(
            project_root,
            session_id,
            run_id,
            error,
            next_attempt_at_ms,
            None,
        )
    }

    /// Move a due row behind other releases, keeping any previously acknowledged cancel.
    pub fn defer_runner_session_cleanup_with_cancel(
        &self,
        project_root: &str,
        session_id: &str,
        run_id: &str,
        error: &str,
        next_attempt_at_ms: i64,
        acknowledged_cancel_run_id: Option<&str>,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let changed = conn.execute(
                "UPDATE runner_session_release
                 SET attempts = attempts + 1, last_error = ?3, next_attempt_at_ms = ?4,
                     acknowledged_cancel_run_id = COALESCE(?6, acknowledged_cancel_run_id)
                  WHERE project_root = ?1 AND session_id = ?2 AND finished_at_ms IS NULL AND run_id=?5",
                params![project_root, session_id, error, next_attempt_at_ms, run_id, acknowledged_cancel_run_id],
            )?;
            Ok(changed == 1)
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;
    use crate::{dev_descriptor, open_migrated_for_tests};

    static NEXT_DATABASE: AtomicU64 = AtomicU64::new(1);

    pub(super) fn fresh_store() -> AlfonsoCoreStore {
        let id = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
        let scratch = crate::ScratchDir::new("prefrontal-runner-session-release");
        let root = scratch.path();
        open_migrated_for_tests(&dev_descriptor(
            &format!("runner-session-release-{id}"),
            root.join("core.sqlite").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch)
    }

    #[test]
    fn intent_is_written_once_and_finishes_once() {
        let store = fresh_store();
        store
            .with_conn(|conn| {
                insert_release_intent(conn, "/root", "sidekick-1", reason::REQUEST_FINISHED, 10)
            })
            .unwrap();
        store
            .with_conn(|conn| insert_release_intent(conn, "/root", "sidekick-1", "replayed", 20))
            .unwrap();
        let rows = store.list_runner_session_releases().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].reason, reason::REQUEST_FINISHED);
        assert_eq!(rows[0].requested_at_ms, 10);

        assert_eq!(store.due_runner_session_releases(9, 10).unwrap(), vec![]);
        assert_eq!(store.due_runner_session_releases(10, 10).unwrap().len(), 1);

        assert!(store
            .defer_runner_session_release("/root", "sidekick-1", "transport", 100)
            .unwrap());
        assert!(store
            .due_runner_session_releases(99, 10)
            .unwrap()
            .is_empty());
        let deferred = store
            .runner_session_release("/root", "sidekick-1")
            .unwrap()
            .unwrap();
        assert_eq!(deferred.attempts, 1);
        assert_eq!(deferred.last_error.as_deref(), Some("transport"));

        assert!(store
            .finish_runner_session_release("/root", "sidekick-1", "absent", 120)
            .unwrap());
        assert!(!store
            .finish_runner_session_release("/root", "sidekick-1", "deleted", 130)
            .unwrap());
        let done = store
            .runner_session_release("/root", "sidekick-1")
            .unwrap()
            .unwrap();
        assert_eq!(done.outcome.as_deref(), Some("absent"));
        assert!(store
            .due_runner_session_releases(i64::MAX, 10)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn empty_root_or_session_writes_nothing() {
        let store = fresh_store();
        store
            .with_conn(|conn| {
                insert_release_intent(conn, "", "sidekick-1", reason::REQUEST_FINISHED, 1)
            })
            .unwrap();
        store
            .with_conn(|conn| insert_release_intent(conn, "/root", "", reason::REQUEST_FINISHED, 1))
            .unwrap();
        assert!(store.list_runner_session_releases().unwrap().is_empty());
    }

    #[test]
    fn startup_and_terminal_sidekick_status_enqueue_only_the_owned_run() {
        let store = fresh_store();
        store.with_conn(|conn| conn.execute_batch(
            "INSERT INTO agent_sidekick_work(request_id,title,status,started_at_ms,ended_at_ms,module_id,caller_session)
               VALUES ('old','old','answered',1,2,'caller','head'), ('live','live','running',1,NULL,'caller','head');
             INSERT INTO agent_sidekick_task_session(request_id,session_id,task_position,model_json,resume_json)
               VALUES ('old','sidekick-old',1,'{}','{\"root\":\"/old\"}'),
                      ('live','sidekick-live',1,'{}','{\"root\":\"/live\"}');
             INSERT INTO owned_execution_runner(session_id,run_id,state,moved_at_ms,movement)
               VALUES ('sidekick-old','old-run','paused',1,'created'), ('sidekick-live','live-run','active',1,'created'),
                      ('head','head-run','active',1,'created');"
        )).unwrap();
        assert_eq!(store.enqueue_terminal_runner_cleanup(3).unwrap(), 1);
        assert_eq!(store.enqueue_terminal_runner_cleanup(4).unwrap(), 0);
        let first = store.due_runner_session_releases(4, 10).unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].run_id, "old-run");
        assert_eq!(first[0].project_root, "/old");
        store.with_conn(|conn| conn.execute(
            "UPDATE agent_sidekick_work SET status='timed_out',ended_at_ms=5 WHERE request_id='live'", [],
        )).unwrap();
        let both = store.due_runner_session_releases(5, 10).unwrap();
        assert_eq!(
            both.iter()
                .map(|intent| intent.run_id.as_str())
                .collect::<Vec<_>>(),
            ["old-run", "live-run"]
        );
    }
}
