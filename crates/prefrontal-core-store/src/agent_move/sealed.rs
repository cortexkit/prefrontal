//! Chats that can't be carried: their older messages exist only in sealed parts
//! in another module's store on this computer. A move or an archive takes the
//! current session, so it would silently leave those messages out.

use rusqlite::{Connection, OptionalExtension};

use crate::runner_head::switch_harness::app::chat_depends_on_parts;
use crate::{AlfonsoCoreStore, CoreStoreError};

/// From our own records alone, so the answer comes before anything is frozen
/// and whatever the runner declares.
pub(super) fn leaves_messages_behind(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    let chat: Option<(String, String)> = c
        .prepare_cached("SELECT harness,native_session FROM runner_head_binding WHERE agent_id=?1")?
        .query_row([agent], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?;
    let (harness, session) = chat.unwrap_or_default();
    chat_depends_on_parts(c, agent, &harness, &session)
}

impl AlfonsoCoreStore {
    /// Whether moving or archiving the agent would lose its older messages.
    pub fn agent_move_leaves_messages_behind(&self, agent: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|c| leaves_messages_behind(c, agent))
    }
}
