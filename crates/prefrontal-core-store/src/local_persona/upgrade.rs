use rusqlite::{Connection, TransactionBehavior};

use super::{invalid, records, LocalPersonaBytes, LocalPersonaPinSnapshot, RetiredLocalPersona};
use crate::{AlfonsoCoreStore, CoreStoreError};

fn insert_replacement(
    conn: &Connection,
    old: &RetiredLocalPersona,
    replacement: &LocalPersonaBytes,
) -> rusqlite::Result<()> {
    if !old
        .bytes
        .checked_package()
        .is_some_and(|p| p.name == old.name && p.extends_retired_head())
        || !replacement
            .checked_package()
            .is_some_and(|p| p.name == old.name && p.body["extends"] == "swe-head")
    {
        return Err(invalid());
    }
    records::import_package(conn, replacement, crate::now_ms())
}

impl AlfonsoCoreStore {
    pub fn retired_local_personas(&self) -> Result<Vec<RetiredLocalPersona>, CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare_cached(
                "SELECT name,digest,package_json FROM private_persona
                 WHERE lineage IS NULL ORDER BY name,digest",
            )?;
            let rows = query.query_map([], |row| {
                Ok(RetiredLocalPersona {
                    name: row.get(0)?,
                    bytes: LocalPersonaBytes {
                        digest: row.get(1)?,
                        package_json: row.get(2)?,
                    },
                })
            })?;
            rows.collect()
        })
    }

    pub fn local_persona_upgrade_pins(
        &self,
        old: &RetiredLocalPersona,
    ) -> Result<Vec<LocalPersonaPinSnapshot>, CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare_cached(
                "SELECT pin.agent_id,active.source_revision_hash FROM private_persona_pin pin
                 LEFT JOIN persona_active_revision active ON active.target='agent:' || pin.agent_id
                 WHERE pin.digest=?1 ORDER BY pin.agent_id",
            )?;
            let rows = query.query_map([&old.bytes.digest], |row| {
                Ok(LocalPersonaPinSnapshot {
                    agent: row.get(0)?,
                    active_revision: row.get(1)?,
                })
            })?;
            rows.collect()
        })
    }

    pub fn finish_local_persona_upgrade(
        &self,
        old: &RetiredLocalPersona,
        replacement: &LocalPersonaBytes,
    ) -> Result<(), CoreStoreError> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let deleted = tx.execute(
                "DELETE FROM private_persona WHERE digest=?1 AND lineage IS NULL
                 AND NOT EXISTS (SELECT 1 FROM private_persona_pin WHERE digest=?1)",
                [&old.bytes.digest],
            )?;
            if deleted > 0 {
                insert_replacement(&tx, old, replacement)?;
            }
            tx.commit()
        })
    }
}
