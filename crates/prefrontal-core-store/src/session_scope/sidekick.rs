//! The worker scope a sidekick map or explore session runs under, and what
//! that scope stands for (migration 348).
//!
//! Core opens these Broca sessions itself, with no manager task behind them.
//! Each gets a worker scope of its own, parented to the scope of the head or
//! worker that called sidekick, so Broca stamps the session's tool calls with
//! it and codemode can tell a sidekick task's program runs from its caller's.
//! The binding row says which request and task position the scope answers,
//! the one checkout it may read, which provider serves each of its reader
//! tools, and any independent scope expiry.

use rusqlite::{params, Connection, OptionalExtension};

use super::{load_by, mark_removed, SessionScopeRow};
use crate::{AlfonsoCoreStore, CoreStoreError};

/// What one sidekick session's scope stands for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SidekickScopeBinding {
    pub scope_ref: String,
    /// The Broca session core minted for the task (`sidekick-<uuid>`).
    pub session: String,
    pub request_id: String,
    /// One-based position of the task in its call.
    pub task_position: u32,
    /// The one checkout the session reads.
    pub binding_root: String,
    /// JSON object: reader tool name to the module id that serves it.
    pub tools_json: String,
    pub expires_at_ms: Option<i64>,
}

/// A sidekick session scope to register.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewSidekickScope {
    pub session: String,
    pub request_id: String,
    pub task_position: u32,
    pub binding_root: String,
    pub tools_json: String,
    /// The calling head's or worker's scope ref. A module lane uses the
    /// request's live work record instead of a daemon scope parent.
    pub parent_ref: Option<String>,
    pub expires_at_ms: Option<i64>,
}

const BINDING_COLUMNS: &str =
    "scope_ref, session, request_id, task_position, binding_root, tools_json, expires_at_ms";

fn read_binding(row: &rusqlite::Row<'_>) -> rusqlite::Result<SidekickScopeBinding> {
    Ok(SidekickScopeBinding {
        scope_ref: row.get(0)?,
        session: row.get(1)?,
        request_id: row.get(2)?,
        task_position: row.get(3)?,
        binding_root: row.get(4)?,
        tools_json: row.get(5)?,
        expires_at_ms: row.get(6)?,
    })
}

/// Live sidekick scopes that have lost a parent or usable binding.
pub(super) fn expired(connection: &Connection, now: i64) -> rusqlite::Result<Vec<String>> {
    // Removed scopes stay in the table, so read only the live ones: the
    // live-deadline index holds just those, which keeps this scan small.
    let mut statement = connection.prepare(
        "SELECT s.scope_ref FROM session_scope s INDEXED BY session_scope_live_deadline_idx
           LEFT JOIN sidekick_session_binding b ON b.scope_ref = s.scope_ref
          WHERE s.sidekick_session IS NOT NULL AND s.removed_at IS NULL
            AND (b.scope_ref IS NULL OR b.expires_at_ms <= ?1
              OR (s.parent_ref IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM session_scope parent WHERE parent.scope_ref=s.parent_ref AND parent.removed_at IS NULL
              )))",
    )?;
    let rows = statement
        .query_map(params![now], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>();
    rows
}

impl AlfonsoCoreStore {
    /// At boot, only a durable resumable request can still own a reader scope.
    /// End its orphaned siblings without ending an admitted run we can reattach.
    pub fn close_orphaned_sidekick_scopes_on_boot(
        &self,
        now: i64,
    ) -> Result<usize, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let scopes = {
                let mut statement = tx.prepare(
                    "SELECT s.scope_ref FROM session_scope s INDEXED BY session_scope_live_deadline_idx
                       LEFT JOIN sidekick_session_binding b ON b.scope_ref=s.scope_ref
                      WHERE s.sidekick_session IS NOT NULL AND s.removed_at IS NULL
                        AND (s.parent_ref IS NULL OR NOT EXISTS (
                               SELECT 1 FROM session_scope parent WHERE parent.scope_ref=s.parent_ref AND parent.removed_at IS NULL
                             ) OR NOT EXISTS (
                               SELECT 1 FROM awaited_work r WHERE r.module_id='prefrontal' AND r.work_key=b.request_id
                                 AND r.state='open' AND json_valid(r.request_json)
                                 AND r.caller_directory IS NOT NULL
                             ))",
                )?;
                let rows = statement.query_map([], |row| row.get::<_, String>(0))?;
                rows.collect::<rusqlite::Result<Vec<_>>>()?
            };
            for scope in &scopes {
                mark_removed(&tx, scope, now)?;
            }
            tx.commit()?;
            Ok(scopes.len())
        })
    }

    /// Reattach only the same live binding; never resurrect or reparent a scope.
    pub fn reattach_sidekick_session_scope(
        &self,
        scope: &NewSidekickScope,
        now: i64,
    ) -> Result<Option<SessionScopeRow>, CoreStoreError> {
        self.with_read(|conn| {
            let Some(row) = load_by(conn, "sidekick_session", &scope.session)? else { return Ok(None); };
            let matches: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM sidekick_session_binding b JOIN session_scope s ON s.scope_ref=b.scope_ref WHERE b.scope_ref=?1 AND request_id=?2 AND task_position=?3 AND binding_root=?4 AND tools_json=?5 AND (expires_at_ms IS NULL OR expires_at_ms>?6) AND s.parent_ref IS ?7)", params![row.scope_ref,scope.request_id,scope.task_position,scope.binding_root,scope.tools_json,now,scope.parent_ref], |r| r.get(0))?;
            Ok((matches && row.removed_at.is_none()).then_some(row))
        }).map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn sidekick_session_scope_is_live(&self, session: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            Ok(load_by(conn, "sidekick_session", session)?
                .is_some_and(|row| row.removed_at.is_none()))
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    /// Register the worker scope of one sidekick session under its caller's
    /// scope, with its binding, in one transaction. Answers `None` and writes
    /// nothing while the caller's scope is not live: the session must wait.
    pub fn register_sidekick_session_scope(
        &self,
        scope: &NewSidekickScope,
        now: i64,
    ) -> Result<Option<SessionScopeRow>, CoreStoreError> {
        self.register_placed_sidekick_session_scope(scope, &Default::default(), now)
    }

    pub fn register_placed_sidekick_session_scope(
        &self,
        scope: &NewSidekickScope,
        placement: &prefrontal_core::manager::substrate::WorkerPlacement,
        now: i64,
    ) -> Result<Option<SessionScopeRow>, CoreStoreError> {
        self.with_conn(|connection| {
            let tx = connection.unchecked_transaction()?;
            let parent_live: bool = match &scope.parent_ref {
                Some(parent) => tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM session_scope WHERE scope_ref = ?1 AND removed_at IS NULL)",
                    [parent], |row| row.get(0),
                )?,
                None => tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM agent_sidekick_work WHERE request_id = ?1 AND module_id IS NOT NULL AND status = 'running')",
                    [&scope.request_id], |row| row.get(0),
                )?,
            };
            if !parent_live || load_by(&tx, "sidekick_session", &scope.session)?.is_some() {
                // Sessions are minted fresh for each task, so an existing row
                // means the id was reused; never rebind it to another task.
                return Ok(None);
            }
            let project = tx.query_row(
                "SELECT COALESCE(w.caller_project_id,a.project_id) FROM agent_sidekick_work w
                  LEFT JOIN agent a USING(agent_id) WHERE w.request_id=?1",
                [&scope.request_id], |r| r.get::<_, Option<String>>(0),
            ).optional()?.flatten();
            crate::folder_change::admit_folder(&tx, project.as_deref(), &scope.binding_root)?;
            tx.execute(
                "INSERT INTO session_scope
                    (scope_ref, kind, scope_epoch, harness, agent_id, task_id, v2_session,
                     sidekick_session, bound_session, parent_ref, workdir, removed_at,
                     created_at, updated_at, worker_runner)
                 VALUES (lower(hex(randomblob(16))), 'worker', 1, ?5, NULL, NULL, NULL,
                     ?1, ?1, ?2, ?3, NULL, ?4, ?4, ?6)",
                params![scope.session, scope.parent_ref, scope.binding_root, now, placement.harness, placement.module],
            )?;
            tx.execute(
                &format!(
                    "INSERT INTO sidekick_session_binding ({BINDING_COLUMNS})
                     SELECT scope_ref, ?1, ?2, ?3, ?4, ?5, ?6 FROM session_scope
                      WHERE sidekick_session = ?1"
                ),
                params![
                    scope.session,
                    scope.request_id,
                    scope.task_position,
                    scope.binding_root,
                    scope.tools_json,
                    scope.expires_at_ms
                ],
            )?;
            let row = load_by(&tx, "sidekick_session", &scope.session)?;
            tx.commit()?;
            Ok(row)
        })
    }

    /// End one sidekick session's scope, keeping its row and epoch. Answers
    /// whether a live scope was ended.
    pub fn release_sidekick_session_scope(
        &self,
        session: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|connection| {
            let Some(row) = load_by(connection, "sidekick_session", session)? else {
                return Ok(false);
            };
            if row.removed_at.is_some() {
                return Ok(false);
            }
            mark_removed(connection, &row.scope_ref, now)?;
            Ok(true)
        })
    }

    /// The binding of the sidekick session scope `scope_ref`, live or ended.
    /// `None` for any scope that is not a sidekick session's.
    pub fn sidekick_scope_binding(
        &self,
        scope_ref: &str,
    ) -> Result<Option<SidekickScopeBinding>, CoreStoreError> {
        self.with_read(|connection| {
            connection
                .query_row(
                    &format!(
                        "SELECT {BINDING_COLUMNS} FROM sidekick_session_binding WHERE scope_ref = ?1"
                    ),
                    params![scope_ref],
                    read_binding,
                )
                .optional()
        })
    }

    /// Record the source reads one successful relayed program call returned
    /// for a sidekick task.
    pub fn record_sidekick_relay_read(
        &self,
        request_id: &str,
        task_position: u32,
        run_id: &str,
        reads_json: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|connection| {
            connection.execute(
                "INSERT INTO sidekick_relay_read (request_id, task_position, run_id, reads_json)
                 VALUES (?1, ?2, ?3, ?4)",
                params![request_id, task_position, run_id, reads_json],
            )?;
            Ok(())
        })
    }

    /// Every relayed read recorded for one sidekick task, oldest first.
    pub fn sidekick_relay_reads(
        &self,
        request_id: &str,
        task_position: u32,
    ) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|connection| {
            let mut statement = connection.prepare(
                "SELECT reads_json FROM sidekick_relay_read
                  WHERE request_id = ?1 AND task_position = ?2 ORDER BY seq",
            )?;
            let rows = statement
                .query_map(params![request_id, task_position], |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<rusqlite::Result<Vec<_>>>();
            rows
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

    fn store() -> (ScratchDir, AlfonsoCoreStore, String) {
        let scratch = ScratchDir::new("sidekick-session-scope");
        let path = scratch.path().join("core.db");
        let store = open_migrated_for_tests(&dev_descriptor(
            prefrontal_core::MODULE_ID,
            path.to_str().unwrap(),
        ))
        .unwrap();
        rusqlite::Connection::open(&path).unwrap().execute_batch(
            "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at)
             VALUES ('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','head',3,'opencode','agent_head','opencode:ses_head',1,1)",
        ).unwrap();
        (scratch, store, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into())
    }

    fn new(parent: &str, session: &str, expires: i64) -> NewSidekickScope {
        NewSidekickScope {
            session: session.into(),
            request_id: "sk_1".into(),
            task_position: 2,
            binding_root: "/checkout".into(),
            tools_json: r#"{"read":"aft"}"#.into(),
            parent_ref: Some(parent.into()),
            expires_at_ms: Some(expires),
        }
    }

    #[test]
    fn a_sidekick_scope_is_a_worker_under_its_callers_scope_with_a_durable_binding() {
        let (_scratch, store, head) = store();
        let row = store
            .register_sidekick_session_scope(&new(&head, "sidekick-1", 500), 10)
            .unwrap()
            .unwrap();
        assert_eq!(row.kind, super::super::SessionScopeKind::Worker);
        assert_eq!(row.harness, super::super::ScopeHarness::Broca);
        assert_eq!(row.agent_id, None);
        assert_eq!(row.task_id, None);
        assert_eq!(row.bound_session.as_deref(), Some("sidekick-1"));
        assert_eq!(row.parent.as_ref().unwrap().scope_ref, head);
        assert_eq!(row.parent.as_ref().unwrap().scope_epoch, 3);
        let binding = store
            .sidekick_scope_binding(&row.scope_ref)
            .unwrap()
            .unwrap();
        assert_eq!(binding.session, "sidekick-1");
        assert_eq!(binding.request_id, "sk_1");
        assert_eq!(binding.task_position, 2);
        assert_eq!(binding.binding_root, "/checkout");
        assert_eq!(binding.expires_at_ms, Some(500));
        assert!(store.sidekick_scope_binding(&head).unwrap().is_none());
        assert_eq!(
            store
                .session_scope_workdir(&row.scope_ref)
                .unwrap()
                .as_deref(),
            Some("/checkout")
        );
        // The same session never binds a second time.
        assert!(store
            .register_sidekick_session_scope(&new(&head, "sidekick-1", 500), 11)
            .unwrap()
            .is_none());
    }

    #[test]
    fn no_scope_is_registered_under_a_caller_scope_that_is_not_live() {
        let (_scratch, store, head) = store();
        assert!(store
            .register_sidekick_session_scope(
                &new("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "sidekick-1", 500),
                10
            )
            .unwrap()
            .is_none());
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE session_scope SET removed_at=5 WHERE scope_ref=?1",
                    [&head],
                )
            })
            .unwrap();
        assert!(store
            .register_sidekick_session_scope(&new(&head, "sidekick-1", 500), 10)
            .unwrap()
            .is_none());
    }

    #[test]
    fn release_and_expiry_end_the_scope_but_keep_the_binding() {
        let (_scratch, store, head) = store();
        let first = store
            .register_sidekick_session_scope(&new(&head, "sidekick-1", 500), 10)
            .unwrap()
            .unwrap();
        let second = store
            .register_sidekick_session_scope(&new(&head, "sidekick-2", 500), 10)
            .unwrap()
            .unwrap();
        assert!(store
            .release_sidekick_session_scope("sidekick-1", 20)
            .unwrap());
        assert!(!store
            .release_sidekick_session_scope("sidekick-1", 21)
            .unwrap());
        let live = store.list_live_session_scopes().unwrap();
        assert!(!live.iter().any(|row| row.scope_ref == first.scope_ref));
        assert!(live.iter().any(|row| row.scope_ref == second.scope_ref));
        // Before its expiry the reconcile pass leaves a live sidekick scope alone.
        store.reconcile_session_scopes(499, 99_999).unwrap();
        assert!(store
            .list_live_session_scopes()
            .unwrap()
            .iter()
            .any(|row| row.scope_ref == second.scope_ref));
        store.reconcile_session_scopes(500, 99_999).unwrap();
        assert!(!store
            .list_live_session_scopes()
            .unwrap()
            .iter()
            .any(|row| row.scope_ref == second.scope_ref));
        assert!(store
            .sidekick_scope_binding(&second.scope_ref)
            .unwrap()
            .is_some());
    }

    #[test]
    fn relay_reads_are_kept_per_task_in_order() {
        let (_scratch, store, _) = store();
        store
            .record_sidekick_relay_read("sk_1", 1, "run-a", "[1]")
            .unwrap();
        store
            .record_sidekick_relay_read("sk_1", 2, "run-b", "[2]")
            .unwrap();
        store
            .record_sidekick_relay_read("sk_1", 1, "run-c", "[3]")
            .unwrap();
        assert_eq!(
            store.sidekick_relay_reads("sk_1", 1).unwrap(),
            vec!["[1]", "[3]"]
        );
        assert_eq!(store.sidekick_relay_reads("sk_1", 2).unwrap(), vec!["[2]"]);
        assert!(store.sidekick_relay_reads("sk_2", 1).unwrap().is_empty());
    }
}
