use prefrontal_core::manager::substrate::WorkerPlacement;
use rusqlite::{params, Connection, OptionalExtension};

use crate::runner_session_release::{insert_placed_release_intent, reason};
use crate::{AlfonsoCoreStore, CoreStoreError};

/// How long the chat of an agent stays when its end isn't certain. See [`end_is_uncertain`].
pub(crate) const UNCERTAIN_END_MS: i64 = 7 * 24 * 60 * 60 * 1000;

/// The session of an ended agent that this computer still has.
struct EndedSession {
    harness: String,
    address: String,
    session: String,
    /// The runner, when the record of the session names it.
    runner: Option<String>,
    reason: &'static str,
}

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
    let residence_session = local.as_ref().and_then(|(harness, address)| {
        crate::residence_session::address_session_text(address)
            .map(|session| (harness.clone(), session))
    });
    let current = match local {
        Some((harness, address)) => {
            crate::residence_session::address_session_text(&address).map(|session| EndedSession {
                harness,
                address,
                session,
                runner: None,
                reason: reason::AGENT_TERMINAL,
            })
        }
        None => hidden_copy(tx, agent)?,
    };
    // A merge or a rebind can leave a survivor using the same runner session. It
    // keeps the whole chat then.
    let kept = match &current {
        Some(current) => session_has_live_residence(tx, &current.harness, &current.session)?,
        None => false,
    };
    if !kept {
        if let Some(current) = &current {
            queue_release(tx, agent, current, now)?;
        }
        let current = current
            .as_ref()
            .map(|current| (current.harness.as_str(), current.session.as_str()));
        crate::runner_history_release::record(tx, agent, current, now)?;
    }
    // An import can have installed its chat on the runner before record gave the
    // agent a residence session for it. Once the agent ends, that staged copy is
    // nobody's chat either, unless it already is the residence's chat or another
    // live agent uses the session.
    if let Some(staged) = crate::import_run::staged_import_chat(tx, agent)? {
        let is_residence = residence_session
            .as_ref()
            .is_some_and(|(harness, session)| {
                harness == &staged.harness && session == &staged.session
            });
        if !is_residence && !session_has_live_residence(tx, &staged.harness, &staged.session)? {
            // queue_release reads the folder from a session address or an
            // existing binding; a staged import has neither, so name its folder
            // in an address object and its runner directly.
            let ended = EndedSession {
                harness: staged.harness,
                address: serde_json::json!({"project_root": staged.project_root}).to_string(),
                session: staged.session,
                runner: Some(staged.runner),
                reason: reason::AGENT_TERMINAL,
            };
            queue_release(tx, agent, &ended, now)?;
        }
    }
    tx.execute(
        "UPDATE agent_residence SET residence_machine_id=NULL,residence_harness=NULL,
         residence_address_json=NULL,residence_epoch=NULL,residence_state=NULL,updated_at_ms=?2
         WHERE agent_id=?1 AND residence_state IS NOT NULL",
        params![agent, now],
    )?;
    crate::restored::forget_head_folder(tx, agent)?;
    if end_is_uncertain(tx, agent)? {
        hold_releases(tx, agent, now)?;
    }
    Ok(())
}

/// Whether the registry may have ended an agent that nobody wanted to end. The runner deletes a
/// released chat for good, and a registry that starts over after its computer was replaced, or is
/// used again, can report agents as ended that are only missing from it. An end that was asked for
/// on this computer has its request here.
fn end_is_uncertain(conn: &Connection, agent: &str) -> rusqlite::Result<bool> {
    if crate::replaced_computer::read(conn)?.is_none() {
        return Ok(false);
    }
    conn.query_row(
        "SELECT NOT EXISTS(SELECT 1 FROM agent_identity_relay
          WHERE op='agent.dispose' AND json_extract(frozen_body_json,'$.agent_id')=?1)",
        [agent],
        |row| row.get(0),
    )
}

/// Ask the runners for none of the releases that this agent's end recorded before the time is
/// over. A release looks for a new owner of its session right before it's made, so a chat that an
/// agent has again by then stays.
fn hold_releases(tx: &rusqlite::Transaction<'_>, agent: &str, now: i64) -> rusqlite::Result<()> {
    let until = now.saturating_add(UNCERTAIN_END_MS);
    let sessions = tx.execute(
        "UPDATE runner_session_release SET next_attempt_at_ms=?2
          WHERE requested_at_ms=?1 AND next_attempt_at_ms=?1 AND finished_at_ms IS NULL
            AND run_id='' AND reason IN ('agent_terminal','left_session','hidden_copy')",
        params![now, until],
    )?;
    let parts = tx.execute(
        "UPDATE runner_history_part_release SET next_attempt_at_ms=?2
          WHERE agent_id=?1 AND finished_at_ms IS NULL AND next_attempt_at_ms<?2",
        params![agent, until],
    )?;
    if sessions + parts > 0 {
        tracing::warn!(
            agent_id = agent,
            "a Fonso was reported as ended on a computer that was replaced before, and nobody asked for it here: its chat stays for seven days"
        );
    }
    Ok(())
}

/// The session that this computer gave up when the agent was archived or moved
/// away. The runner keeps it as a hidden second copy of the chat, and nobody
/// needs that copy once the agent has ended. The row in `agent_move_tombstone` is
/// deleted when the agent comes back, so it always names the latest departure.
fn hidden_copy(
    tx: &rusqlite::Transaction<'_>,
    agent: &str,
) -> rusqlite::Result<Option<EndedSession>> {
    tx.prepare_cached(
        "SELECT c.header_json->>'$.harness', c.header_json->>'$.native_session',
                COALESCE(c.header_json->>'$.residence_address','{}'),
                NULLIF(c.header_json->>'$.runner_module','')
         FROM agent_move_tombstone t JOIN agent_move_cut c USING(cut_id,agent_id)
         WHERE t.agent_id=?1 AND c.header_json->>'$.harness'<>''
           AND c.header_json->>'$.native_session'<>''",
    )?
    .query_row([agent], |row| {
        Ok(EndedSession {
            harness: row.get(0)?,
            session: row.get(1)?,
            address: row.get(2)?,
            runner: row.get(3)?,
            reason: reason::HIDDEN_COPY,
        })
    })
    .optional()
}

fn queue_release(
    tx: &rusqlite::Transaction<'_>,
    agent: &str,
    ended: &EndedSession,
    now: i64,
) -> rusqlite::Result<()> {
    let EndedSession {
        harness, session, ..
    } = ended;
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
    let runner = ended.runner.as_deref().or(runner.as_deref());
    let runner = runner.or(match harness.as_str() {
        "opencode2" | "claude-code" | "antigravity" => Some("thalamus-harness"),
        "broca" => Some("broca"),
        _ => None,
    });
    let Some(runner) = runner else { return Ok(()) };
    let Some(root) = super::project_working_root(Some(&ended.address), root) else {
        tracing::warn!(
            agent_id = agent,
            session_id = session,
            "retired agent's residence ended, but its runner session was not released: no recorded folder proves which session to release"
        );
        return Ok(());
    };
    insert_placed_release_intent(
        tx,
        &root,
        session,
        ended.reason,
        now,
        &WorkerPlacement::new(runner, Some(harness)),
    )
}

pub(crate) fn session_has_live_residence(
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
