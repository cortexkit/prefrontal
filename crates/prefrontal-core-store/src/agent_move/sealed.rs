//! Chats whose older messages exist only in sealed parts. The package of a move
//! names the parts but doesn't hold their messages. Unless each part travels on
//! its own, a move or an archive would silently leave those messages out.

use rusqlite::{Connection, OptionalExtension};

use crate::runner_head::switch_harness::app::chat_depends_on_parts;
use crate::sealed_part_registration::{parts_of_a_move, PartsOfAMove};
use crate::{AlfonsoCoreStore, CoreStoreError};

/// From our own records alone, so the answer comes before anything is frozen
/// and whatever the runner declares. `registry_takes_parts` says whether Agents
/// and Projects can have sealed parts on its list of a Fonso's data right now.
///
/// Core can't ask whether the modules that own the parts can carry them: they
/// describe that only to Agents and Projects. Two others check it. Agents and
/// Projects refuses a move or an archive before the first `prepare` when nobody
/// declares the kind of a listed part. And the runner of the chat refuses its
/// own `prepare` unless the cut holds every part of the chat; a runner that
/// can't tell always refuses.
pub(super) fn leaves_messages_behind(
    c: &Connection,
    agent: &str,
    registry_takes_parts: bool,
) -> rusqlite::Result<bool> {
    match parts_of_a_move(c, agent)? {
        PartsOfAMove::Registered => return Ok(!registry_takes_parts),
        PartsOfAMove::Missing => return Ok(true),
        PartsOfAMove::None => {}
    }
    // The chat can still have parts that core has no list of.
    let chat: Option<(String, String)> = c
        .prepare_cached("SELECT harness,native_session FROM runner_head_binding WHERE agent_id=?1")?
        .query_row([agent], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?;
    let (harness, session) = chat.unwrap_or_default();
    chat_depends_on_parts(c, agent, &harness, &session)
}

impl AlfonsoCoreStore {
    /// Whether moving or archiving the agent would lose its older messages.
    pub fn agent_move_leaves_messages_behind(
        &self,
        agent: &str,
        registry_takes_parts: bool,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|c| leaves_messages_behind(c, agent, registry_takes_parts))
    }
}
