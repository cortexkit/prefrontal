//! Durable terminal proof used by compaction and retention.

use rusqlite::{params, OptionalExtension};

use crate::AlfonsoCoreStore;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TerminalTombstone {
    pub consult_id: String,
    pub terminal_phase: String,
    pub terminal_reason: String,
    pub terminal_at: i64,
    pub created_at: i64,
}

impl AlfonsoCoreStore {
    pub fn get_consult_terminal_tombstone(
        &self,
        consult_id: &str,
    ) -> Result<Option<TerminalTombstone>, String> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT consult_id,terminal_phase,terminal_reason,terminal_at,created_at
                 FROM consult_terminal_tombstone WHERE consult_id=?1",
                params![consult_id],
                |row| {
                    Ok(TerminalTombstone {
                        consult_id: row.get(0)?,
                        terminal_phase: row.get(1)?,
                        terminal_reason: row.get(2)?,
                        terminal_at: row.get(3)?,
                        created_at: row.get(4)?,
                    })
                },
            )
            .optional()
        })
        .map_err(|error| error.to_string())
    }
}
