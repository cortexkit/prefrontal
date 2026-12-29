use std::collections::{BTreeSet, HashMap};

use prefrontal_core::ask::{store::AskStoreError, types::AskRequest};
use rusqlite::{params, Connection};
use serde_json::Value;

use super::{
    ask_token_select, hash_row_values, PENDING_ASK_RECEIPT_INPUTS, PENDING_ASK_TOKEN_INPUTS,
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
    /// Read the same window as the pending list's legacy array. Membership, tokens, and
    /// changed projections come from one snapshot, including after a window shift.
    pub fn pending_ask_watch_page(
        &self,
        scope: AppAskScope<'_>,
        previous: &HashMap<String, blake3::Hash>,
        changed_tables: &BTreeSet<String>,
        include_hire_change_titles: bool,
    ) -> Result<Vec<WatchAskRow>, AskStoreError> {
        let all_changed = changed_tables.iter().any(|table| {
            !PENDING_ASK_TOKEN_INPUTS.contains(&table.as_str())
                && !PENDING_ASK_RECEIPT_INPUTS.contains(&table.as_str())
        });
        let receipts_changed = changed_tables
            .iter()
            .any(|table| PENDING_ASK_RECEIPT_INPUTS.contains(&table.as_str()));
        #[cfg(feature = "test-support")]
        self.ask_watch_page_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.with_read(|conn| {
            let (mut result, stale, stale_positions) =
                watch_window_in(conn, scope, previous, all_changed, receipts_changed)?;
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

type WatchWindow = (Vec<WatchAskRow>, Vec<AskRequest>, Vec<usize>);

fn watch_window_sql(predicate: &str) -> String {
    format!(
        "WITH ask_window AS (
        SELECT request_id FROM ask_requests WHERE ({predicate})
        ORDER BY asked_at DESC, request_id DESC LIMIT +?4
      ) {select}
     WHERE a.request_id IN (SELECT request_id FROM ask_window)
      ORDER BY a.asked_at, a.request_id",
        select = ask_token_select(),
    )
}

fn watch_window_in(
    conn: &Connection,
    scope: AppAskScope<'_>,
    previous: &HashMap<String, blake3::Hash>,
    all_changed: bool,
    receipts_changed: bool,
) -> rusqlite::Result<WatchWindow> {
    let (predicate, session, is_head, state) = scope.query_filter();
    let mut statement = conn.prepare_cached(&watch_window_sql(predicate))?;
    let parent_index = statement.column_index("parent_session_id")?;
    let columns = statement.column_count();
    let mut keys = statement.query(params![session, is_head, state, APP_ASK_PAGE_SIZE as i64])?;
    let mut stale = Vec::new();
    let mut stale_positions = Vec::new();
    let mut result = Vec::new();
    while let Some(row) = keys.next()? {
        let id = row.get::<_, String>(0)?;
        let token = hash_row_values(row, columns)?;
        let reads_receipts = !matches!(row.get_ref(parent_index)?, rusqlite::types::ValueRef::Null);
        if all_changed || (receipts_changed && reads_receipts) || previous.get(&id) != Some(&token)
        {
            // The token already reads the ask's columns. Decode a changed
            // ask from that row instead of seeking its body again.
            stale.push(crate::ask::row_to_ask(row)?);
            stale_positions.push(result.len());
        }
        result.push(WatchAskRow {
            id,
            token,
            projected: None,
            reads_receipts,
        });
    }
    Ok((result, stale, stale_positions))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app_read_pages_tests::{cold_read, migrated_store, print_plan, traced};

    #[test]
    fn pending_ask_watch_projects_the_token_row_without_another_seek() {
        let store = migrated_store();
        store
            .with_conn(|conn| {
                conn.execute_batch(
                    "WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<199)
             INSERT INTO ask_requests (request_id,recipient_kind,asker_session_id,parent_session_id,
                                       question,asked_at)
             SELECT printf('ask-%03d',i),CASE WHEN i%2=0 THEN 'user' ELSE 'parent_session' END,
               'session',CASE WHEN i%2=1 THEN 'session' END,printf('%.*c',9500,'q'),i/2 FROM n;",
                )
            })
            .unwrap();
        store
            .with_read(|conn| {
                let scope = || AppAskScope::PendingUser {
                    asker_session: Some("session"),
                };
                let (predicate, session, is_head, state) = scope().query_filter();
                let sql = watch_window_sql(predicate);
                print_plan(conn, &sql, params![session, is_head, state, 200i64]);
                let ((old, old_statements), old_pages) = cold_read(conn, || {
                    traced(conn, || {
                        let mut statement = conn.prepare_cached(&sql).unwrap();
                        let columns = statement.column_count();
                        let keys = statement
                            .query_map(params![session, is_head, state, 200i64], |row| {
                                Ok((row.get::<_, String>(0)?, hash_row_values(row, columns)?))
                            })
                            .unwrap()
                            .collect::<rusqlite::Result<Vec<_>>>()
                            .unwrap();
                        let bodies = keys
                            .iter()
                            .map(|(id, _)| crate::ask::ask_by_id_in(conn, id).unwrap().unwrap())
                            .collect::<Vec<_>>();
                        (keys, bodies)
                    })
                });
                let ((new, new_statements), new_pages) = cold_read(conn, || {
                    traced(conn, || {
                        watch_window_in(conn, scope(), &HashMap::new(), false, false).unwrap()
                    })
                });
                assert_eq!(new_statements.len(), 1, "{new_statements:?}");
                let ((page, page_statements), page_misses) = cold_read(conn, || {
                    traced(conn, || {
                        let (_, requests, _) =
                            watch_window_in(conn, scope(), &HashMap::new(), false, false).unwrap();
                        // Plain asks have no receipt reads or associated files.
                        let requests: Vec<_> = requests
                            .into_iter()
                            .filter(|ask| ask.parent_session_id.is_none())
                            .collect();
                        crate::ask::ask_wire_projections_in(conn, &requests, false).unwrap()
                    })
                });
                assert_eq!(page.len(), 100);
                assert!(
                    page_statements.len() <= 12,
                    "{} statements for a cold page projection, {page_misses} page misses",
                    page_statements.len()
                );
                assert_eq!(
                    new.0
                        .iter()
                        .map(|row| (row.id.clone(), row.token))
                        .collect::<Vec<_>>(),
                    old.0
                );
                assert_eq!(new.2, (0..200).collect::<Vec<_>>());
                let bytes = |asks: &[AskRequest]| {
                    serde_json::to_vec(
                        &crate::ask::ask_wire_projections_in(conn, asks, false).unwrap(),
                    )
                    .unwrap()
                };
                assert_eq!(bytes(&new.1), bytes(&old.1));
                let held = old.0.into_iter().collect();
                let quiet = watch_window_in(conn, scope(), &held, false, false)?;
                assert_eq!(quiet.0.len(), 200);
                assert!(quiet.1.is_empty());
                let receipts = watch_window_in(conn, scope(), &held, false, true)?;
                assert_eq!(receipts.1.len(), 100);
                assert_eq!(receipts.2, (1..200).step_by(2).collect::<Vec<_>>());
                eprintln!(
                    "200 asks: {old_pages} -> {new_pages} pages, {} -> {} window statements",
                    old_statements.len(),
                    new_statements.len()
                );
                Ok(())
            })
            .unwrap();
    }
}
