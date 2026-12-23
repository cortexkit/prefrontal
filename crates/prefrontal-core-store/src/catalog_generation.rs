//! Records revoked and tombstoned catalog digests so later install reads never serve them.
use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, OptionalExtension};
use std::collections::{BTreeSet, HashMap};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockedCatalogPin {
    pub archive_sha256: String,
    pub name: String,
    pub version: String,
    pub state: String,
    pub reason: Option<String>,
}

impl AlfonsoCoreStore {
    pub fn catalog_observe_blocked(
        &self,
        pins: &[BlockedCatalogPin],
    ) -> Result<(), CoreStoreError> {
        if pins.is_empty() {
            return Ok(());
        }
        self.with_conn(|conn| {
            let transaction = conn.unchecked_transaction()?;
            for pin in pins {
                transaction.execute("INSERT INTO catalog_blocked_pin(archive_sha256,name,version,state,reason) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(archive_sha256) DO UPDATE SET state=excluded.state,reason=excluded.reason WHERE catalog_blocked_pin.state='revoked' AND excluded.state='tombstoned'", params![pin.archive_sha256, pin.name, pin.version, pin.state, pin.reason])?;
            }
            transaction.commit()?;
            Ok(())
        })
    }

    pub fn catalog_blocked_pin(
        &self,
        sha256: &str,
    ) -> Result<Option<BlockedCatalogPin>, CoreStoreError> {
        self.with_read(|conn| conn.query_row("SELECT archive_sha256,name,version,state,reason FROM catalog_blocked_pin WHERE archive_sha256=?1", [sha256], |row| Ok(BlockedCatalogPin { archive_sha256: row.get(0)?, name: row.get(1)?, version: row.get(2)?, state: row.get(3)?, reason: row.get(4)? })).optional()).map_err(CoreStoreError::from)
    }

    /// Read all observed blocks for a generation in one reader snapshot.
    pub fn catalog_blocked_pins<'a>(
        &self,
        digests: impl IntoIterator<Item = &'a str>,
    ) -> Result<HashMap<String, BlockedCatalogPin>, CoreStoreError> {
        let digests = digests
            .into_iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        if digests.is_empty() {
            return Ok(HashMap::new());
        }
        self.with_read(|conn| {
            let mut blocked = HashMap::new();
            for chunk in digests.chunks(500) {
                let placeholders = std::iter::repeat_n("?", chunk.len())
                    .collect::<Vec<_>>()
                    .join(",");
                let mut statement = conn.prepare_cached(&format!(
                    "SELECT archive_sha256,name,version,state,reason FROM catalog_blocked_pin
                     WHERE archive_sha256 IN ({placeholders})"
                ))?;
                let mut rows = statement.query(rusqlite::params_from_iter(chunk))?;
                while let Some(row) = rows.next()? {
                    let pin = BlockedCatalogPin {
                        archive_sha256: row.get(0)?,
                        name: row.get(1)?,
                        version: row.get(2)?,
                        state: row.get(3)?,
                        reason: row.get(4)?,
                    };
                    blocked.insert(pin.archive_sha256.clone(), pin);
                }
            }
            Ok(blocked)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn terminal_catalog_status_survives_reopen() {
        let scratch = crate::ScratchDir::new("catalog-generation-store");
        let descriptor = crate::dev_descriptor(
            "catalog-store-test",
            scratch.path().join("store.db").to_string_lossy(),
        );
        {
            let store = crate::open_migrated_for_tests(&descriptor).unwrap();
            for state in ["revoked", "tombstoned", "revoked"] {
                store
                    .catalog_observe_blocked(&[BlockedCatalogPin {
                        archive_sha256: "a".repeat(64),
                        name: "@example/hello".into(),
                        version: "1.0.0".into(),
                        state: state.into(),
                        reason: Some("unsafe".into()),
                    }])
                    .unwrap();
            }
        }
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        assert_eq!(
            store
                .catalog_blocked_pin(&"a".repeat(64))
                .unwrap()
                .unwrap()
                .state,
            "tombstoned"
        );
    }
}
