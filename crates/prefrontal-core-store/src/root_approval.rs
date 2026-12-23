use std::collections::BTreeSet;

use crate::{AlfonsoCoreStore, CoreStoreError};

impl AlfonsoCoreStore {
    /// These flags record that approval became mandatory, not when it was last checked.
    pub fn remember_root_approval_markers(
        &self,
        keys: &BTreeSet<String>,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        if keys.is_empty() {
            return Ok(());
        }
        let missing = self.with_read(|conn| {
            let mut check =
                conn.prepare_cached("SELECT EXISTS(SELECT 1 FROM module_config WHERE key=?1)")?;
            let mut missing = Vec::new();
            for key in keys {
                if !check.query_row([key], |row| row.get::<_, bool>(0))? {
                    missing.push(key);
                }
            }
            Ok(missing)
        })?;
        if missing.is_empty() {
            return Ok(());
        }
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            {
                let mut insert = tx.prepare_cached(
                    "INSERT INTO module_config (key, value_json, updated_at) VALUES (?1, 'true', ?2)
                     ON CONFLICT(key) DO NOTHING",
                )?;
                for key in missing {
                    insert.execute(rusqlite::params![key, now])?;
                }
            }
            tx.commit()
        })
    }
}
