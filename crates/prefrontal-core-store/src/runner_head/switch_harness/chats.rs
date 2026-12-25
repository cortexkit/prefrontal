//! Which chats of a Fonso followed one another when its harness changed.

use rusqlite::Row;
use serde::Serialize;

use crate::{AlfonsoCoreStore, CoreStoreError};

/// A chat by the names its runner and the apps know it by.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SwitchedChat {
    pub runner: String,
    pub harness: String,
    pub session: String,
}

/// One change of harness that a Fonso made.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ChatSwitch {
    pub from: SwitchedChat,
    pub to: SwitchedChat,
    pub committed_at_ms: i64,
}

fn chat(row: &Row<'_>, first: usize) -> rusqlite::Result<SwitchedChat> {
    Ok(SwitchedChat {
        runner: row.get(first)?,
        harness: row.get(first + 1)?,
        session: row.get(first + 2)?,
    })
}

impl AlfonsoCoreStore {
    /// Every change of harness since which `agent` has lived in the new chat,
    /// oldest first. A switch counts from the write that makes the new chat its
    /// residence; the last steps after it can't call the switch off any more.
    pub fn agent_chat_switches(&self, agent: &str) -> Result<Vec<ChatSwitch>, CoreStoreError> {
        self.with_read(|c| {
            let mut query = c.prepare_cached(
                "SELECT source_binding_json->>'$.runner_module', source_binding_json->>'$.harness',
                        source_binding_json->>'$.native_session',
                        destination_binding_json->>'$.runner_module', destination_binding_json->>'$.harness',
                        destination_binding_json->>'$.native_session',
                        destination_binding_json->>'$.adopted_at_ms'
                 FROM runner_head_harness_switch
                 WHERE agent_id=?1 AND phase<>'aborted'
                   AND destination_binding_json->>'$.adopted_at_ms' IS NOT NULL
                 ORDER BY source_epoch, rowid",
            )?;
            let rows = query.query_map([agent], |row| {
                Ok(ChatSwitch {
                    from: chat(row, 0)?,
                    to: chat(row, 3)?,
                    committed_at_ms: row.get(6)?,
                })
            })?;
            rows.collect()
        })
    }
}
