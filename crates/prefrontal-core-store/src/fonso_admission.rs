use rusqlite::{params, Connection, OptionalExtension};

use crate::{
    entorhinal_residence,
    replaced_computer::{self, ReplacementState},
    restored::{self, RestoreAbortAnswer},
    AlfonsoCoreStore, CoreStoreError,
};

pub const WAIT_CODE: &str = "fonso_admission_wait";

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
    match claim
        .as_ref()
        .map(|(status, epoch, moving)| (status.as_str(), *epoch, *moving))
    {
        Some(("held_elsewhere" | "archived", _, _)) => Ok(Some(FonsoWait::NotHere)),
        Some(("held_here", epoch, false)) if epoch > 0 => Ok(None),
        _ => Ok(Some(FonsoWait::Residence)),
    }
}

pub(crate) fn wait(conn: &Connection, agent: &str) -> rusqlite::Result<Option<FonsoWait>> {
    if let Some(row) = replaced_computer::read(conn)? {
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
            return Ok(Some(FonsoWait::ReplacementSummary));
        }
    }
    if let Some(marker) = restored::read_marker(conn)?.filter(|m| m.fonsos.contains(agent)) {
        if marker.deleted_fonsos.contains(agent) {
            return Ok(Some(FonsoWait::NotHere));
        }
        if marker.chats.agents.get(agent) == Some(&RestoreAbortAnswer::SessionUnknown)
            && restored::adopting_cut(conn, &marker, agent)?.is_some()
            && restored::home_wait(conn, &marker, agent)?.is_none()
        {
            return Ok(Some(FonsoWait::ChatMissing));
        }
        if let Some(wait) = residence_since(conn, agent, marker.restored_at_ms)? {
            return Ok(Some(wait));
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
    Ok(None)
}

impl AlfonsoCoreStore {
    pub fn fonso_wait(&self, agent: &str) -> Result<Option<FonsoWait>, CoreStoreError> {
        self.with_read(|conn| wait(conn, agent))
    }
}
