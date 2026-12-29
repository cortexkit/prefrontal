use rusqlite::{params, Connection, OptionalExtension};

use crate::{
    entorhinal_residence,
    replaced_computer::{self, ReplacementState},
    restored::{self, RestoreAbortAnswer},
    AlfonsoCoreStore, CoreStoreError,
};

mod read_status;
pub(crate) use read_status::AdmissionMarkers;

pub const WAIT_CODE: &str = "fonso_admission_wait";
pub(crate) const FONSO_ROLE_SQL: &str =
    concat!("role IN ", crate::agent_registry::fonso_roles_sql!());

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FonsoWait {
    Replaced,
    Residence,
    NotHere,
    ReplacementSummary,
    Folder,
    Chat,
    ChatMissing,
}

impl FonsoWait {
    pub fn reason(self) -> &'static str {
        match self {
            Self::Replaced => "computer_replaced",
            Self::Residence => "residence_pending",
            Self::NotHere => "not_here",
            Self::ReplacementSummary => "replacement_summary_pending",
            Self::Folder => "folder_not_approved",
            Self::Chat => "restored_chat_pending",
            Self::ChatMissing => "restored_chat_missing",
        }
    }
}

pub(crate) fn residence_since(
    conn: &Connection,
    agent: &str,
    since: i64,
) -> rusqlite::Result<Option<FonsoWait>> {
    match observed_residence_since(conn, agent, since)? {
        None if entorhinal_residence::not_held_here(conn, agent)? => Ok(Some(FonsoWait::Residence)),
        wait => Ok(wait),
    }
}

pub(crate) fn observed_residence_since(
    conn: &Connection,
    agent: &str,
    since: i64,
) -> rusqlite::Result<Option<FonsoWait>> {
    let claim = conn
        .query_row(
            "SELECT status,epoch,coalesce(moving,0) FROM entorhinal_residence
         WHERE agent_id=?1 AND observed_at_ms>?2",
            params![agent, since],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, bool>(2)?,
                ))
            },
        )
        .optional()?;
    Ok(observed_wait(claim.as_ref().map(
        |(status, epoch, moving)| (status.as_str(), *epoch, *moving),
    )))
}

fn observed_wait(claim: Option<(&str, i64, bool)>) -> Option<FonsoWait> {
    match claim {
        Some(("held_elsewhere" | "archived", _, _)) => Some(FonsoWait::NotHere),
        Some(("held_here", epoch, false)) if epoch > 0 => None,
        _ => Some(FonsoWait::Residence),
    }
}

// Used both by delivery and by the batched app read, after the store records
// that this computer was replaced or restored.
fn missing_local_chat_sql() -> String {
    let recoverable_hire = crate::hire_request::CATALOG_HIRE_RECOVERY_PENDING;
    format!(
        "{FONSO_ROLE_SQL} AND a.terminal_reason IS NULL
         AND e.status='held_here' AND e.epoch>0 AND NOT coalesce(e.moving,0)
         AND a.residence_address_json IS NULL
         AND NOT EXISTS(SELECT 1 FROM runner_head_binding b WHERE b.agent_id=a.agent_id
                        AND NOT EXISTS(SELECT 1 FROM entorhinal_head_session_end s WHERE s.agent_id=b.agent_id
                          AND s.harness=b.harness AND s.native_session=b.native_session
                          AND s.release_reason IN ('retired','deleted','merged')))
         AND NOT EXISTS(SELECT 1 FROM hire_requests h WHERE h.agent_id=a.agent_id
                        AND (h.state='pending' OR ({recoverable_hire})))
         AND NOT EXISTS(SELECT 1 FROM catalog_hire_deferred_start d WHERE d.agent_id=a.agent_id AND d.state='waiting')
         AND NOT EXISTS(SELECT 1 FROM import_run_row r JOIN import_run ir USING(import_id)
                        WHERE r.agent_id=a.agent_id AND r.state IN ('waiting','pending','running') AND ir.state='running')
         AND NOT EXISTS(SELECT 1 FROM agent_move_incoming i WHERE i.agent_id=a.agent_id AND i.phase<>'done')
         AND NOT EXISTS(SELECT 1 FROM agent_move_tombstone t WHERE t.agent_id=a.agent_id)"
    )
}

fn missing_local_chat(conn: &Connection, agent: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached(&format!(
        "SELECT EXISTS(SELECT 1 FROM agent a JOIN entorhinal_residence e USING(agent_id)
         WHERE a.agent_id=?1 AND {})",
        missing_local_chat_sql()
    ))?
    .query_row([agent], |row| row.get(0))
}

pub(crate) fn wait(conn: &Connection, agent: &str) -> rusqlite::Result<Option<FonsoWait>> {
    let replacement = replaced_computer::read(conn)?;
    if let Some(row) = &replacement {
        if row.replacement.state == ReplacementState::Replaced {
            return Ok(Some(FonsoWait::Replaced));
        }
        if let Some(wait) = residence_since(conn, agent, row.seen_at_ms)? {
            return Ok(Some(wait));
        }
        if conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM inbox_move_hold_claim WHERE agent_id=?1 AND claim='replaced')",
            [agent], |r| r.get::<_, bool>(0),
        )? {
            return Ok(Some(if missing_local_chat(conn, agent)? {
                FonsoWait::ChatMissing
            } else {
                FonsoWait::ReplacementSummary
            }));
        }
    }
    let restore = restored::read_marker(conn)?;
    if let Some(marker) = restore.as_ref().filter(|m| m.fonsos.contains(agent)) {
        if marker.deleted_fonsos.contains(agent) {
            return Ok(Some(FonsoWait::NotHere));
        }
        if marker.chats.agents.get(agent) == Some(&RestoreAbortAnswer::SessionUnknown)
            && restored::adopting_cut(conn, marker, agent)?.is_some()
            && restored::home_wait(conn, marker, agent)?.is_none()
        {
            return Ok(Some(FonsoWait::ChatMissing));
        }
        if let Some(wait) = residence_since(conn, agent, marker.restored_at_ms)? {
            return Ok(Some(wait));
        }
        if missing_local_chat(conn, agent)? {
            return Ok(Some(FonsoWait::ChatMissing));
        }
        if conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM module_config WHERE key='restore_head_folder:' || ?1)",
            [agent],
            |r| r.get::<_, bool>(0),
        )? {
            return Ok(Some(FonsoWait::Folder));
        }
        return Ok(match marker.chats.agents.get(agent) {
            None => Some(FonsoWait::Chat),
            Some(RestoreAbortAnswer::SessionUnknown) => Some(FonsoWait::ChatMissing),
            _ => None,
        });
    }
    if (replacement.is_some() || restore.is_some()) && missing_local_chat(conn, agent)? {
        return Ok(Some(FonsoWait::ChatMissing));
    }
    Ok(None)
}

impl AlfonsoCoreStore {
    pub fn fonso_wait(&self, agent: &str) -> Result<Option<FonsoWait>, CoreStoreError> {
        self.with_read(|conn| wait(conn, agent))
    }
}
