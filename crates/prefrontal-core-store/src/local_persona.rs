//! Immutable private persona packages and their agent pins.

use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::{AlfonsoCoreStore, CoreStoreError};

mod authoring;
mod records;
pub mod release;
mod requests;
mod upgrade;
mod users;

pub use authoring::{
    AuthoringRefusal, Offer, Renewal, SaveForAgent, SavePersona, SavedLayer, SAVE_FOR_AGENT,
};
pub use records::{message_tools, LocalPersonaOrigin, LocalPersonaRow, MessageToolSnapshot};
pub use requests::RequestReceipt;
pub use users::{
    PrivatePersonaAgentUse, PrivatePersonaSlotUse, PrivatePersonaUsers, LIST_INPUT_TABLES,
};

#[cfg(test)]
mod for_agent_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod users_tests;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalPersona {
    pub name: String,
    pub title: String,
    pub summary: String,
    pub prompt: String,
    pub body: Value,
    pub closure: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalPersonaBytes {
    pub digest: String,
    pub package_json: String,
}

pub struct RetiredLocalPersona {
    pub name: String,
    pub bytes: LocalPersonaBytes,
}

pub struct LocalPersonaPinSnapshot {
    pub agent: String,
    pub active_revision: Option<String>,
}

pub(crate) fn private_persona_by_digest(
    conn: &Connection,
    digest: &str,
) -> rusqlite::Result<Option<LocalPersonaRow>> {
    records::private_persona(conn, digest)
}

pub fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub fn local_name(slug: &str) -> Option<String> {
    (!slug.is_empty()
        && slug.len() <= 114
        && slug.split('-').all(|segment| {
            !segment.is_empty()
                && segment
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        }))
    .then(|| format!("local:persona-{slug}"))
}

impl LocalPersonaBytes {
    pub fn from_package(package: &LocalPersona) -> Result<Self, serde_json::Error> {
        let package_json = serde_json::to_string(package)?;
        Ok(Self {
            digest: digest(package_json.as_bytes()),
            package_json,
        })
    }

    pub fn checked_package(&self) -> Option<LocalPersona> {
        if digest(self.package_json.as_bytes()) != self.digest {
            return None;
        }
        let package: LocalPersona = serde_json::from_str(&self.package_json).ok()?;
        let slug = package.name.strip_prefix("local:persona-")?;
        local_name(slug)?;
        Some(package)
    }
}

impl LocalPersona {
    pub fn extends_retired_head(&self) -> bool {
        self.body["extends"]
            .as_str()
            .is_some_and(is_retired_head_role)
    }
}

pub fn is_retired_head_role(role: &str) -> bool {
    matches!(role, "alfonso" | "alfonso-say")
}

fn invalid() -> rusqlite::Error {
    rusqlite::Error::InvalidQuery
}

fn pin_digest(conn: &Connection, agent: &str, digest: &str) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO private_persona_pin (agent_id,digest)
         VALUES (?1,?2) ON CONFLICT (agent_id) DO NOTHING",
        params![agent, digest],
    )?;
    let matches: bool = conn.query_row(
        "SELECT digest=?2 FROM private_persona_pin WHERE agent_id=?1",
        params![agent, digest],
        |r| r.get(0),
    )?;
    if !matches {
        return Err(invalid());
    }
    Ok(())
}

pub(crate) fn import_pin(
    conn: &Connection,
    agent: &str,
    bytes: &LocalPersonaBytes,
    now: i64,
) -> rusqlite::Result<()> {
    records::import_package(conn, bytes, now)?;
    pin_digest(conn, agent, &bytes.digest)
}

#[derive(Debug)]
pub enum HireLocalPersonaRefusal {
    Missing,
    Ambiguous(Vec<String>),
    MessageToolOption,
}

pub(crate) fn hire_pin(
    conn: &Connection,
    agent: &str,
    bytes: &LocalPersonaBytes,
    compose: bool,
    now: i64,
) -> rusqlite::Result<Result<(), HireLocalPersonaRefusal>> {
    use HireLocalPersonaRefusal::*;

    let package = bytes.checked_package().ok_or_else(invalid)?;
    let stored = records::private_persona(conn, &bytes.digest)?;
    if let Some(row) = stored {
        if row.bytes.package_json != bytes.package_json || row.name != package.name {
            return Err(invalid());
        }
    } else if compose {
        if !records::snapshot(&package).is_empty() {
            return Ok(Err(MessageToolOption));
        }
        let tips = records::lineage_tips(conn, &package.name)?;
        if tips.len() > 1 {
            return Ok(Err(Ambiguous(tips)));
        }
        records::import_package(conn, bytes, now)?;
    } else {
        return Ok(Err(Missing));
    }
    pin_digest(conn, agent, &bytes.digest)?;
    Ok(Ok(()))
}

pub(crate) fn agent_has_pin(conn: &Connection, agent: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM private_persona_pin WHERE agent_id=?1)",
        [agent],
        |r| r.get(0),
    )
}

impl AlfonsoCoreStore {
    pub fn agent_has_local_persona(&self, agent: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| agent_has_pin(conn, agent))
    }

    #[cfg(any(test, feature = "fault-seams"))]
    pub fn seed_disjoint_migrated_persona_for_test(
        &self,
        bytes: &LocalPersonaBytes,
    ) -> Result<(), CoreStoreError> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let package = bytes.checked_package().filter(|package| !package.extends_retired_head()).ok_or_else(invalid)?;
            let lineage: String = tx.query_row(
                "INSERT INTO private_persona_lineage (id,name,high_water)
                 VALUES (lower(hex(randomblob(16))),?1,1) RETURNING id",
                [&package.name],
                |row| row.get(0),
            )?;
            let snapshot = serde_json::to_string(&records::snapshot(&package))
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            tx.execute(
                "INSERT INTO private_persona (digest,name,package_json,lineage,version,message_tool_snapshot_json,created_at_ms,updated_at_ms)
                 VALUES (?1,?2,?3,?4,1,?5,1,1)",
                params![bytes.digest, package.name, bytes.package_json, lineage, snapshot],
            )?;
            tx.commit()
        })
    }

    #[cfg(any(test, feature = "fault-seams"))]
    pub fn import_local_persona_pin_for_test(
        &self,
        agent: &str,
        bytes: &LocalPersonaBytes,
    ) -> Result<(), CoreStoreError> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            crate::agent_move::agent_write(&tx, agent)?;
            import_pin(&tx, agent, bytes, crate::now_ms())?;
            tx.commit()
        })
    }

    /// Simulate an edit repoint in tests without changing the saved configuration
    /// or the applied plan. Both the pin and its replacement digest must exist.
    #[cfg(any(test, feature = "fault-seams"))]
    pub fn repoint_local_persona_pin_for_test(
        &self,
        agent: &str,
        digest: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            crate::agent_move::agent_write(&tx, agent)?;
            if tx.execute(
                "UPDATE private_persona_pin SET digest=?2 WHERE agent_id=?1",
                params![agent, digest],
            )? != 1
            {
                return Err(invalid());
            }
            tx.commit()
        })
    }

    pub fn agent_local_persona(
        &self,
        agent: &str,
    ) -> Result<Option<LocalPersonaBytes>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT p.digest,p.package_json FROM private_persona_pin a
                 JOIN private_persona p USING (digest) WHERE a.agent_id=?1",
                [agent],
                |r| {
                    Ok(LocalPersonaBytes {
                        digest: r.get(0)?,
                        package_json: r.get(1)?,
                    })
                },
            )
            .optional()
        })
    }
}
