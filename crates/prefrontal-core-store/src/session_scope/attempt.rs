//! Durable worker scopes for repository-reading consult attempts.
use super::{load_by, refresh_agent_scope_tx, resolve_worker_parent, SessionScopeRow};
use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, Connection, OptionalExtension};

/// Terminal attempts cannot send again. Reconciliation also handles a core
/// restart between settling an attempt and withdrawing its scope.
pub(super) fn ended(connection: &Connection) -> rusqlite::Result<Vec<String>> {
    // Avoid fetching every retained attempt scope merely to check removed_at.
    let mut statement = connection.prepare(
        "SELECT s.scope_ref FROM session_scope s INDEXED BY session_scope_live_deadline_idx
         WHERE s.removed_at IS NULL AND (
           (s.attempt_session IS NOT NULL AND NOT EXISTS (SELECT 1 FROM llm_attempt a
             WHERE a.session_id = s.attempt_session AND a.state IN ('prepared','sent','canceling')))
           OR (s.consult_read_session IS NOT NULL AND NOT EXISTS (
             SELECT 1 FROM consult_follow_up_scope r JOIN consult c ON c.consult_id=r.consult_id
             WHERE r.session=s.consult_read_session AND c.phase NOT IN ('done','failed','superseded'))))",
    )?;
    let rows = statement.query_map([], |row| row.get(0))?.collect();
    rows
}

impl AlfonsoCoreStore {
    /// Reuse one consult-owned worker scope for each exact evidence checkout.
    pub fn register_consult_follow_up_scope_at(
        &self,
        consult_id: &str,
        workdir: &str,
        now: i64,
    ) -> Result<Option<SessionScopeRow>, CoreStoreError> {
        self.with_conn(|connection| {
            let tx = connection.unchecked_transaction()?;
            let consult: Option<(Option<String>, Option<String>, Option<String>)> = tx.query_row(
                "SELECT COALESCE(o.agent_id,po.agent_id),COALESCE(c.caller_session,p.caller_session),c.caller_project_id
                 FROM consult c LEFT JOIN work_owner o ON o.kind='consult' AND o.id=c.consult_id
                 LEFT JOIN consult p ON c.consult_role='partition_child' AND p.consult_id=c.parent_consult_id
                 LEFT JOIN work_owner po ON po.kind='consult' AND po.id=p.consult_id
                 WHERE c.consult_id=?1 AND c.phase NOT IN ('done','failed','superseded')",
                [consult_id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
            ).optional()?;
            let Some((owner, caller, project_id)) = consult else { return Ok(None); };
            let parent = if let Some(owner) = owner {
                refresh_agent_scope_tx(&tx, &owner, now)?;
                load_by(&tx, "agent_id", &owner)?.filter(|row| row.removed_at.is_none()).map(|row| row.scope_ref)
            } else { resolve_worker_parent(&tx, caller.as_deref(), now)? };
            let Some(parent) = parent else { return Ok(None); };
            tx.execute("INSERT INTO consult_follow_up_scope(consult_id,workdir,session,project_id)
                VALUES(?1,?2,'consult-read-'||lower(hex(randomblob(16))),?3)
                ON CONFLICT(consult_id,workdir) DO NOTHING", params![consult_id,workdir,project_id])?;
            let session: String = tx.query_row("SELECT session FROM consult_follow_up_scope WHERE consult_id=?1 AND workdir=?2",
                params![consult_id,workdir], |row| row.get(0))?;
            match load_by(&tx, "consult_read_session", &session)? {
                Some(row) if row.removed_at.is_some() => return Ok(None),
                Some(row) => { tx.execute("UPDATE session_scope SET parent_ref=?2,updated_at=?3 WHERE scope_ref=?1 AND parent_ref IS NOT ?2",
                    params![row.scope_ref,parent,now])?; }
                None => { tx.execute("INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,consult_read_session,bound_session,parent_ref,workdir,created_at,updated_at)
                    VALUES(lower(hex(randomblob(16))),'worker',1,'broca',?1,?1,?2,?3,?4,?4)",params![session,parent,workdir,now])?; }
            }
            let row = load_by(&tx, "consult_read_session", &session)?;
            tx.commit()?;
            Ok(row)
        })
    }

    /// The consult's project stamp stays fixed even when its read checkout differs.
    pub fn consult_follow_up_scope_location(
        &self,
        scope_ref: &str,
    ) -> Result<Option<(String, Option<String>)>, CoreStoreError> {
        self.with_read(|connection| connection.query_row(
            "SELECT r.workdir,r.project_id FROM consult_follow_up_scope r JOIN session_scope s ON s.consult_read_session=r.session WHERE s.scope_ref=?1",
            [scope_ref], |row| Ok((row.get(0)?,row.get(1)?)),
        ).optional())
    }

    /// Withdraw read scopes left behind by terminal or pruned consults at boot.
    pub fn recover_terminal_consult_follow_up_scopes(
        &self,
        now: i64,
    ) -> Result<usize, CoreStoreError> {
        let candidates = self.with_read(|connection| {
            let mut statement = connection.prepare("SELECT s.scope_ref FROM session_scope s
                WHERE s.consult_read_session IS NOT NULL AND s.removed_at IS NULL
                AND NOT EXISTS(SELECT 1 FROM consult_follow_up_scope r JOIN consult c ON c.consult_id=r.consult_id
                    WHERE r.session=s.consult_read_session AND c.phase NOT IN ('done','failed','superseded'))")?;
            let rows = statement.query_map([], |row| row.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>();
            rows
        })?;
        if candidates.is_empty() {
            return Ok(0);
        }
        self.with_conn(|connection| {
            let tx = connection.unchecked_transaction()?;
            let mut changed = 0;
            for scope in candidates {
                changed += tx.execute("UPDATE session_scope SET removed_at=?2,updated_at=?2 WHERE scope_ref=?1 AND removed_at IS NULL",params![scope,now])?;
            }
            tx.commit()?;
            Ok(changed)
        })
    }

    /// First composition wins. Recovery repeats the same provider plan rather
    /// than rebuilding it against a changed catalog.
    pub fn record_repository_session_plan(
        &self,
        attempt: &str,
        plan: &str,
    ) -> Result<String, CoreStoreError> {
        self.with_conn(|connection| {
            connection.execute("UPDATE llm_attempt SET registry_context_json=json_set(registry_context_json,'$.repositorySession.plan',json(?2))
                WHERE attempt_id=?1 AND state='prepared' AND json_type(registry_context_json,'$.repositorySession.plan') IS NULL", params![attempt, plan])?;
            connection.query_row("SELECT json_extract(registry_context_json,'$.repositorySession.plan') FROM llm_attempt WHERE attempt_id=?1", [attempt], |row| row.get(0))
        })
    }

    /// Mark an attempt that hasn't sent anything to get a plan with the hooks of
    /// allowed modules. Returns its context as it is then, or `None` when it was
    /// sent or ended meanwhile.
    pub fn mark_attempt_for_module_hooks(
        &self,
        attempt: &str,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_conn(|connection| {
            connection
                .query_row(
                    "UPDATE llm_attempt SET registry_context_json=json_set(COALESCE(registry_context_json,'{}'),
                       '$.repositorySession',json_patch(
                         COALESCE(json_extract(registry_context_json,'$.repositorySession'),'{\"version\":1}'),
                         '{\"moduleHooks\":true}'))
                     WHERE attempt_id=?1 AND state='prepared' AND sent_at IS NULL
                       AND json_extract(COALESCE(registry_context_json,'{}'),'$.brocaSend.sendId') IS NULL
                     RETURNING registry_context_json",
                    [attempt],
                    |row| row.get(0),
                )
                .optional()
        })
    }

    /// Register an attempt's session under its owning agent's primary-session
    /// scope, storing its checkout in the same transaction. A missing parent
    /// returns `None`; callers must wait rather than send without a scope.
    /// Reopening the store preserves the live session's ref and epoch.
    pub fn register_attempt_session_scope_at(
        &self,
        attempt_id: &str,
        workdir: &str,
        now: i64,
    ) -> Result<Option<SessionScopeRow>, CoreStoreError> {
        self.with_conn(|connection| {
            let tx = connection.unchecked_transaction()?;
            // Internal partitions have no caller session of their own. Their
            // repository readers still belong to the parent consult's owner.
            let attempt: Option<(String, Option<String>, Option<String>, String, String)> = tx.query_row(
                "SELECT a.session_id, COALESCE(o.agent_id, po.agent_id),
                        COALESCE(c.caller_session, p.caller_session),
                        COALESCE(json_extract(a.registry_context_json,'$.workerPlacement.harness'),'broca'),
                        COALESCE(json_extract(a.registry_context_json,'$.workerPlacement.module'),'broca') FROM llm_attempt a
                 JOIN consult c ON c.consult_id = a.consult_id
                 LEFT JOIN work_owner o ON o.kind = 'consult' AND o.id = c.consult_id
                 LEFT JOIN consult p ON c.consult_role = 'partition_child' AND p.consult_id = c.parent_consult_id
                 LEFT JOIN work_owner po ON po.kind = 'consult' AND po.id = p.consult_id
                 WHERE a.attempt_id = ?1 AND a.state IN ('prepared','sent','canceling')",
                [attempt_id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
            ).optional()?;
            let Some((session, owner, caller, harness, runner)) = attempt else { return Ok(None); };
            let placement = prefrontal_core::manager::substrate::WorkerPlacement::new(&runner, Some(&harness));
            let harness = super::ScopeHarness::parse_worker(&placement.harness)?;
            let parent = if let Some(owner) = owner {
                refresh_agent_scope_tx(&tx, &owner, now)?;
                load_by(&tx, "agent_id", &owner)?.filter(|row| row.removed_at.is_none()).map(|row| row.scope_ref)
            } else {
                resolve_worker_parent(&tx, caller.as_deref(), now)?
            };
            let Some(parent) = parent else { return Ok(None); };
            match load_by(&tx, "attempt_session", &session)? {
                Some(row) if row.removed_at.is_some() => return Ok(None),
                Some(row) if row.harness != harness => {
                    super::begin_next_epoch(&tx, &row.scope_ref, harness, Some(&session), Some(&parent), now)?;
                }
                Some(row) => {
                    tx.execute("UPDATE session_scope SET parent_ref=?2, updated_at=?3 WHERE scope_ref=?1 AND parent_ref IS NOT ?2", params![row.scope_ref, parent, now])?;
                }
                None => {
                    tx.execute(
                        "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,attempt_session,bound_session,parent_ref,workdir,created_at,updated_at)
                         VALUES(lower(hex(randomblob(16))),'worker',1,?5,?1,?1,?2,?3,?4,?4)",
                        params![session, parent, workdir, now, harness.as_str()],
                    )?;
                }
            }
            tx.execute("UPDATE session_scope SET worker_runner=?2 WHERE attempt_session=?1 AND worker_runner IS NOT ?2", params![session, runner])?;
            let row = load_by(&tx, "attempt_session", &session)?;
            tx.commit()?;
            Ok(row)
        })
    }

    /// The scope of an attempt session, including its terminal tombstone.
    pub fn session_scope_for_attempt_session(
        &self,
        session: &str,
    ) -> Result<Option<SessionScopeRow>, CoreStoreError> {
        self.with_read(|connection| load_by(connection, "attempt_session", session))
    }

    /// The attempt session associated with a scope, including removed scopes
    /// whose identity is still needed when diagnosing a refused notice.
    pub fn attempt_session_for_scope_ref(
        &self,
        scope_ref: &str,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|connection| {
            connection
                .query_row(
                    "SELECT attempt_session FROM session_scope WHERE scope_ref = ?1",
                    [scope_ref],
                    |row| row.get(0),
                )
                .optional()
                .map(Option::flatten)
        })
    }
}
