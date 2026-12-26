//! Local purpose keyed by the Entorhinal agent id.

use rusqlite::{params, OptionalExtension};

use crate::{AlfonsoCoreStore, CoreStoreError};

pub const MAX_PURPOSE_SCALARS: usize = 500;

#[derive(Debug, Default, PartialEq, Eq)]
pub struct AgentHireMetadata {
    pub purpose: Option<String>,
    pub supervisor_agent_id: Option<String>,
}

#[derive(Debug)]
pub enum AgentPurposeError {
    TooLong,
    Required,
    AgentNotFound,
    Store(CoreStoreError),
}

pub fn normalize_purpose(purpose: Option<&str>) -> Result<Option<&str>, AgentPurposeError> {
    let purpose = purpose.map(str::trim).filter(|text| !text.is_empty());
    if purpose.is_some_and(|text| text.chars().count() > MAX_PURPOSE_SCALARS) {
        return Err(AgentPurposeError::TooLong);
    }
    Ok(purpose)
}

impl AlfonsoCoreStore {
    pub fn agent_hire_metadata(&self, agent_id: &str) -> Result<AgentHireMetadata, CoreStoreError> {
        self.with_read(|conn| {
            // Read-only startup skips migrations, so an older store can lack this table.
            let has_metadata = !self.is_read_only()
                || conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'agent_purpose' AND type = 'table')",
                    [],
                    |row| row.get::<_, bool>(0),
                )?;
            let purpose = if has_metadata {
                conn.query_row(
                    "SELECT purpose FROM agent_purpose WHERE agent_id = ?1",
                    [agent_id],
                    |row| row.get(0),
                )
                .optional()?
                .flatten()
            } else {
                None
            };
            let supervisor_agent_id = if self.is_agent_identity_cut() {
                conn.query_row(
                    "SELECT supervisor_agent_id FROM agent_identity_replica_agent WHERE agent_id = ?1",
                    [agent_id],
                    |row| row.get(0),
                )
                .optional()?
                .flatten()
            } else {
                None
            };
            Ok(AgentHireMetadata {
                purpose,
                supervisor_agent_id,
            })
        })
    }

    pub fn set_agent_purpose<'a>(
        &self,
        agent_id: &str,
        purpose: Option<&'a str>,
    ) -> Result<Option<&'a str>, AgentPurposeError> {
        let purpose = normalize_purpose(purpose)?;
        // Check the current role in the same transaction as the write, so clearing
        // a purpose cannot race a change of identity state.
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let role = tx
                .query_row(
                    "SELECT role FROM agent WHERE agent_id = ?1 AND terminal_reason IS NULL",
                    [agent_id],
                    |row| row.get::<_, String>(0),
                )
                .optional()?;
            let Some(role) = role else {
                return Ok(Err(AgentPurposeError::AgentNotFound));
            };
            // While the Fonso moves, its purpose is already on the way. Once it lives
            // on another computer, only that one can change it.
            crate::agent_move::agent_write(&tx, agent_id)?;
            if role == "hiree" && purpose.is_none() {
                return Ok(Err(AgentPurposeError::Required));
            }
            // A cleared purpose keeps its row: when the Fonso moves, that row tells the
            // other computer to clear its own copy. Without a purpose there's no row.
            let sql = if purpose.is_some() {
                "INSERT INTO agent_purpose (agent_id, purpose) VALUES (?1, ?2)
                 ON CONFLICT(agent_id) DO UPDATE SET purpose = excluded.purpose"
            } else {
                "UPDATE agent_purpose SET purpose = ?2 WHERE agent_id = ?1"
            };
            tx.execute(sql, params![agent_id, purpose])?;
            tx.commit()?;
            Ok(Ok(purpose))
        })
        .map_err(AgentPurposeError::Store)?
    }
}
