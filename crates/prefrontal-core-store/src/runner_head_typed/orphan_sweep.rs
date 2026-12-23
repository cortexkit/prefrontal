use super::{content, transaction};
use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, Connection};

pub(super) const CHUNK: usize = 64;

#[derive(Clone, Copy, Default)]
enum Table {
    #[default]
    Plans,
    Texts,
    Bundles,
    Done,
}

#[derive(Default)]
pub(crate) struct Cursor {
    table: Table,
    next_key: String,
}

impl AlfonsoCoreStore {
    /// Repair legacy runner-head content leaks one bounded page at a time.
    /// Returns true once all three content tables have been visited.
    pub fn sweep_runner_head_orphan_chunk(&self) -> Result<bool, CoreStoreError> {
        let mut cursor = self
            .runner_head_orphan_cursor
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        type Delete = fn(&Connection, &str) -> rusqlite::Result<()>;
        let (table, next_table, delete): (_, _, Delete) = match cursor.table {
            Table::Plans => (
                "runner_head_plan",
                Table::Texts,
                content::delete_unreferenced_plan,
            ),
            Table::Texts => (
                "runner_head_text_item",
                Table::Bundles,
                content::delete_unreferenced_text,
            ),
            // Deleting an orphan plan can drop the last edge to a bundle.
            Table::Bundles => (
                "runner_head_template_bundle",
                Table::Done,
                content::delete_unreferenced_bundle,
            ),
            Table::Done => return Ok(true),
        };
        let sql = format!(
            "SELECT content_key FROM {table} WHERE content_key >= ?1 ORDER BY content_key LIMIT ?2"
        );
        let next_key = self.with_conn(|conn| {
            let tx = transaction(conn)?;
            let mut keys = tx
                .prepare_cached(&sql)?
                .query_map(params![cursor.next_key, (CHUNK + 1) as i64], |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let next_key = (keys.len() > CHUNK).then(|| keys.pop().unwrap());
            for key in keys {
                delete(&tx, &key)?;
            }
            tx.commit()?;
            Ok(next_key)
        })?;
        if let Some(key) = next_key {
            cursor.next_key = key;
        } else {
            cursor.table = next_table;
            cursor.next_key.clear();
        }
        Ok(matches!(cursor.table, Table::Done))
    }
}
