use prefrontal_core::manager::substrate::WorkerPlacement;
use rusqlite::{params, Connection, OptionalExtension};

use crate::runner_session_release::{insert_placed_release_intent, reason};
use crate::{AlfonsoCoreStore, CoreStoreError};

pub(super) fn end(tx: &rusqlite::Transaction<'_>, agent: &str, now: i64) -> rusqlite::Result<()> {
    let local = tx
        .prepare_cached(
            "SELECT r.residence_harness,r.residence_address_json FROM agent_residence r
             JOIN machine_binding m ON m.machine_id=r.residence_machine_id
             WHERE r.agent_id=?1 AND m.binding_kind='local'",
        )?
        .query_row([agent], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .optional()?;
    let current = local.and_then(|(harness, address)| {
        let session = crate::residence_session::address_session_text(&address)?;
        Some((harness, address, session))
    });
    if let Some((harness, address, session)) = &current {
        queue_release(tx, agent, (harness, address, session), now)?;
    }
    // A survivor that keeps the session keeps the whole chat with it.
    let kept = match &current {
        Some((harness, _, session)) => session_has_live_residence(tx, harness, session)?,
        None => false,
    };
    if !kept {
        let current = current
            .as_ref()
            .map(|(harness, _, session)| (harness.as_str(), session.as_str()));
        crate::runner_history_release::record(tx, agent, current, now)?;
    }
    tx.execute(
        "UPDATE agent_residence SET residence_machine_id=NULL,residence_harness=NULL,
         residence_address_json=NULL,residence_epoch=NULL,residence_state=NULL,updated_at_ms=?2
         WHERE agent_id=?1 AND residence_state IS NOT NULL",
        params![agent, now],
    )?;
    Ok(())
}

fn queue_release(
    tx: &rusqlite::Transaction<'_>,
    agent: &str,
    (harness, address, session): (&str, &str, &str),
    now: i64,
) -> rusqlite::Result<()> {
    let (runner, root): (Option<String>, Option<String>) = tx
        .prepare_cached(
            "SELECT COALESCE(NULLIF(b.runner_module,''),NULLIF(r.runner,'')),
                COALESCE(NULLIF(b.project_root,''),NULLIF(r.project_root,''),NULLIF(e.directory,''))
           FROM (SELECT ?1 AS agent_id) a
           LEFT JOIN runner_head_binding b ON b.agent_id=a.agent_id
                  AND b.harness=?2 AND b.native_session=?3
           LEFT JOIN entorhinal_head_registration r ON r.agent_id=a.agent_id
                  AND r.harness=?2 AND r.native_session=?3
           LEFT JOIN primary_session_evidence e ON e.session_id=?3",
        )?
        .query_row(params![agent, harness, session], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
    let runner = runner.as_deref().or(match harness {
        "opencode2" | "claude-code" | "antigravity" => Some("thalamus-harness"),
        "broca" => Some("broca"),
        _ => None,
    });
    let Some(runner) = runner else { return Ok(()) };
    let Some(root) = super::project_working_root(Some(address), root) else {
        tracing::warn!(
            agent_id = agent,
            session_id = session,
            "retired agent's residence ended, but its runner session was not released: no recorded folder proves which session to release"
        );
        return Ok(());
    };
    // A merge or a rebind can leave the survivor using the same runner session.
    if !session_has_live_residence(tx, harness, session)? {
        insert_placed_release_intent(
            tx,
            &root,
            session,
            reason::AGENT_TERMINAL,
            now,
            &WorkerPlacement::new(runner, Some(harness)),
        )?;
    }
    Ok(())
}

fn session_has_live_residence(
    conn: &Connection,
    harness: &str,
    session: &str,
) -> rusqlite::Result<bool> {
    conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM agent r WHERE r.terminal_reason IS NULL
          AND r.residence_harness=?1 AND json_extract(r.residence_address_json,'$.session')=?2)",
    )?
    .query_row(params![harness, session], |row| row.get(0))
}

impl AlfonsoCoreStore {
    /// Recheck a terminal release before contacting the runner: the session may
    /// have acquired a different live owner since the intent was recorded.
    pub fn terminal_release_session_reused(
        &self,
        harness: &str,
        session: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| session_has_live_residence(conn, harness, session))
    }
}
