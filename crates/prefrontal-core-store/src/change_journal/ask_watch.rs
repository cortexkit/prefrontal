use std::collections::{BTreeSet, HashMap};

use prefrontal_core::ask::store::AskStoreError;
use rusqlite::params;
use serde_json::Value;

use super::{
    hash_row_values, ASK_TOKEN_SELECT, PENDING_ASK_KEYED_INPUTS, PENDING_ASK_RECEIPT_INPUTS,
};
use crate::{AlfonsoCoreStore, AppAskScope, APP_ASK_PAGE_SIZE};

pub struct WatchAskRow {
    pub id: String,
    pub token: blake3::Hash,
    pub projected: Option<Value>,
    /// The ask has a parent session, so its served record also reads the
    /// receipt inputs (`PENDING_ASK_RECEIPT_INPUTS`), which its token leaves out.
    pub reads_receipts: bool,
}

impl AlfonsoCoreStore {
    /// Read the same window as `list_app_asks_latest`. Membership, tokens, and
    /// changed projections come from one snapshot, including after a window shift.
    pub fn pending_ask_watch_page(
        &self,
        scope: AppAskScope<'_>,
        previous: &HashMap<String, blake3::Hash>,
        changed_tables: &BTreeSet<String>,
        include_hire_change_titles: bool,
    ) -> Result<Vec<WatchAskRow>, AskStoreError> {
        let all_changed = changed_tables.iter().any(|table| {
            !PENDING_ASK_KEYED_INPUTS.contains(&table.as_str())
                && !PENDING_ASK_RECEIPT_INPUTS.contains(&table.as_str())
        });
        let receipts_changed = changed_tables
            .iter()
            .any(|table| PENDING_ASK_RECEIPT_INPUTS.contains(&table.as_str()));
        let (predicate, session, is_head, state) = scope.query_filter();
        #[cfg(feature = "test-support")]
        self.ask_watch_page_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.with_read(|conn| {
            let mut statement = conn.prepare_cached(&format!(
                "WITH ask_window AS (
                    SELECT request_id FROM ask_requests WHERE ({predicate})
                    ORDER BY asked_at DESC, request_id DESC LIMIT +?4
                 ) {ASK_TOKEN_SELECT}
                 WHERE a.request_id IN (SELECT request_id FROM ask_window)
                 ORDER BY a.asked_at, a.request_id"
            ))?;
            let parent_index = statement.column_index("parent_session_id")?;
            let columns = statement.column_count();
            let keys = statement
                .query_map(
                    params![session, is_head, state, APP_ASK_PAGE_SIZE as i64],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            hash_row_values(row, columns)?,
                            !matches!(row.get_ref(parent_index)?, rusqlite::types::ValueRef::Null),
                        ))
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut stale = Vec::new();
            let mut stale_positions = Vec::new();
            let mut result = Vec::with_capacity(keys.len());
            for (id, token, reads_receipts) in keys {
                if all_changed
                    || (receipts_changed && reads_receipts)
                    || previous.get(&id) != Some(&token)
                {
                    stale.push(
                        crate::ask::ask_by_id_in(conn, &id)?
                            .ok_or(rusqlite::Error::QueryReturnedNoRows)?,
                    );
                    stale_positions.push(result.len());
                }
                result.push(WatchAskRow {
                    id,
                    token,
                    projected: None,
                    reads_receipts,
                });
            }
            #[cfg(feature = "test-support")]
            self.ask_list_projected_rows
                .fetch_add(stale.len(), std::sync::atomic::Ordering::Relaxed);
            for (index, row) in
                stale_positions
                    .into_iter()
                    .zip(crate::ask::ask_wire_projections_in(
                        conn,
                        &stale,
                        include_hire_change_titles,
                    )?)
            {
                result[index].projected = Some(row);
            }
            Ok(result)
        })
        .map_err(|error| AskStoreError(error.to_string()))
    }

    #[cfg(feature = "test-support")]
    pub fn ask_watch_page_read_count(&self) -> usize {
        self.ask_watch_page_reads
            .load(std::sync::atomic::Ordering::Relaxed)
    }
}
