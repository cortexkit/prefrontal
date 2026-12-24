//! Batch existence checks for work-item, worker and ask ids in a message's text.

use std::collections::HashSet;

use rusqlite::Connection;

use crate::{AlfonsoCoreStore, CoreStoreError};

const WI_SQL: &str = "SELECT id FROM work_items WHERE id IN (SELECT value FROM json_each(?1))";
const ASK_SQL: &str =
    "SELECT request_id FROM ask_requests WHERE request_id IN (SELECT value FROM json_each(?1))";
// A worker's manager_task row can be pruned while its work-item execution link or
// its declared result rows still record that the worker ran on this computer.
// Both of those tables key or index their rows by background_task_id and have no
// cascading foreign key from manager_task, so one query checks all three.
const BG_SQL: &str = "SELECT background_task_id FROM manager_task
     WHERE background_task_id IN (SELECT value FROM json_each(?1))
     UNION
     SELECT background_task_id FROM work_item_executions
     WHERE background_task_id IN (SELECT value FROM json_each(?1))
     UNION
     SELECT background_task_id FROM manager_task_result
     WHERE background_task_id IN (SELECT value FROM json_each(?1))";

fn collect_present(
    conn: &Connection,
    sql: &str,
    ids_json: &str,
    found: &mut HashSet<String>,
) -> rusqlite::Result<()> {
    let mut statement = conn.prepare_cached(sql)?;
    let rows = statement.query_map([ids_json], |row| row.get::<_, String>(0))?;
    for row in rows {
        found.insert(row?);
    }
    Ok(())
}

impl AlfonsoCoreStore {
    /// Which of `ids` this store knows, reading pooled readers in one snapshot
    /// and running at most one SQL query per id prefix (`wi_`, `bg_`, `ask_`).
    pub fn existing_work_ids(&self, ids: &[&str]) -> Result<HashSet<String>, CoreStoreError> {
        let mut wi = HashSet::new();
        let mut bg = HashSet::new();
        let mut ask = HashSet::new();
        for &id in ids {
            if id.starts_with("wi_") {
                wi.insert(id);
            } else if id.starts_with("bg_") {
                bg.insert(id);
            } else if id.starts_with("ask_") {
                ask.insert(id);
            }
        }
        // One JSON parameter per list avoids SQLite's bound-variable limit and
        // keeps every query a single prepared statement regardless of list size.
        let encode = |list: &HashSet<&str>| -> Result<String, CoreStoreError> {
            serde_json::to_string(&list.iter().collect::<Vec<_>>())
                .map_err(|error| CoreStoreError::new(error.to_string()))
        };
        let wi_json = encode(&wi)?;
        let bg_json = encode(&bg)?;
        let ask_json = encode(&ask)?;

        self.with_read(|conn| {
            let mut found = HashSet::new();
            if !wi.is_empty() {
                collect_present(conn, WI_SQL, &wi_json, &mut found)?;
            }
            if !bg.is_empty() {
                collect_present(conn, BG_SQL, &bg_json, &mut found)?;
            }
            if !ask.is_empty() {
                collect_present(conn, ASK_SQL, &ask_json, &mut found)?;
            }
            Ok(found)
        })
    }
}

#[cfg(test)]
mod tests {
    use rusqlite::params;
    use serde_json::json;

    use super::*;
    use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};
    use prefrontal_core::ask::store::AskStore as _;
    use prefrontal_core::ask::types::RecordAskInput;

    const WI_KNOWN: &str = "wi_00000000000000a1";
    const BG_KNOWN: &str = "bg_00000000000000a1";
    const ASK_KNOWN: &str = "ask_00000000000000a1";
    const BG_EXEC_ONLY: &str = "bg_00000000000000b2";
    const BG_RESULT_ONLY: &str = "bg_00000000000000c3";
    const WI_MISSING: &str = "wi_00000000000000f1";
    const BG_MISSING: &str = "bg_00000000000000f2";
    const ASK_MISSING: &str = "ask_00000000000000f3";

    fn fresh_store(label: &str) -> AlfonsoCoreStore {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let scratch = ScratchDir::new(label);
        let path = scratch.path().join("store.sqlite");
        open_migrated_for_tests(&dev_descriptor(
            &format!("work-id-presence-{label}-{}-{nanos}", std::process::id()),
            path.to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch)
    }

    fn seed_known_rows(store: &AlfonsoCoreStore) {
        store
            .with_conn(|c| {
                c.execute(
                    "INSERT INTO work_items(id,type,title,status,created_at,updated_at)
                     VALUES(?1,'task','Known item','open',1,1)",
                    [WI_KNOWN],
                )?;
                c.execute(
                    "INSERT INTO manager_task(background_task_id,status_snapshot,time_created,time_updated)
                     VALUES(?1,'completed',1,1)",
                    [BG_KNOWN],
                )?;
                Ok(())
            })
            .unwrap();
        let input: RecordAskInput = serde_json::from_value(json!({
            "requestID": ASK_KNOWN,
            "recipientKind": "user",
            "askerSessionID": "ses_owner",
            "question": "Proceed?"
        }))
        .unwrap();
        store.record(&input).unwrap();

        // Two old workers whose manager_task rows are gone: one survives only in
        // work_item_executions, the other only in manager_task_result.
        store
            .with_conn(|c| {
                c.execute(
                    "INSERT INTO manager_task(background_task_id,status_snapshot,time_created,time_updated)
                     VALUES(?1,'completed',1,1)",
                    [BG_EXEC_ONLY],
                )?;
                c.execute(
                    "INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at)
                     VALUES('wex_00000000000000b2',?1,?2,1)",
                    params![WI_KNOWN, BG_EXEC_ONLY],
                )?;
                c.execute("DELETE FROM manager_task WHERE background_task_id=?1", [BG_EXEC_ONLY])?;
                c.execute(
                    "INSERT INTO manager_task_result(background_task_id,declaration_ordinal,snapshotted_at,source_session_id)
                     VALUES(?1,1,2,'ses_old')",
                    [BG_RESULT_ONLY],
                )?;
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn existing_work_ids_finds_known_rows_and_surviving_worker_records() {
        let store = fresh_store("lookup");
        seed_known_rows(&store);
        let all = [
            WI_KNOWN,
            BG_KNOWN,
            ASK_KNOWN,
            BG_EXEC_ONLY,
            BG_RESULT_ONLY,
            WI_MISSING,
            BG_MISSING,
            ASK_MISSING,
        ];
        let found = store.existing_work_ids(&all).unwrap();
        for known in [WI_KNOWN, BG_KNOWN, ASK_KNOWN, BG_EXEC_ONLY, BG_RESULT_ONLY] {
            assert!(found.contains(known), "{known} should be known: {found:?}");
        }
        assert_eq!(found.len(), 5, "{found:?}");
        for missing in [WI_MISSING, BG_MISSING, ASK_MISSING] {
            assert!(!found.contains(missing), "{missing} should be missing");
        }
        assert!(store.existing_work_ids(&[]).unwrap().is_empty());
    }

    #[cfg(feature = "test-support")]
    #[test]
    fn existing_work_ids_uses_one_reader_snapshot_and_never_the_writer() {
        let store = fresh_store("reader-only");
        seed_known_rows(&store);
        let mut candidates: Vec<String> = (0..40).map(|n| format!("wi_{n:016x}")).collect();
        candidates.extend((0..40).map(|n| format!("bg_{:016x}", n + 100)));
        candidates.extend((0..40).map(|n| format!("ask_{:016x}", n + 200)));
        candidates.push(WI_KNOWN.to_owned());
        candidates.push(ASK_KNOWN.to_owned());
        let refs: Vec<&str> = candidates.iter().map(String::as_str).collect();

        let writer_before = store
            .writer_access_calls
            .load(std::sync::atomic::Ordering::Relaxed);
        let reads_before = store
            .connection_access_calls
            .load(std::sync::atomic::Ordering::Relaxed);
        let found = store.existing_work_ids(&refs).unwrap();
        let writer_after = store
            .writer_access_calls
            .load(std::sync::atomic::Ordering::Relaxed);
        let reads_after = store
            .connection_access_calls
            .load(std::sync::atomic::Ordering::Relaxed);

        assert_eq!(writer_after, writer_before, "check entered the writer");
        assert_eq!(
            reads_after - reads_before,
            1,
            "expected one pooled-reader acquisition for all kinds, not one per id or kind"
        );
        assert!(found.contains(WI_KNOWN) && found.contains(ASK_KNOWN));
    }

    #[test]
    fn existing_work_ids_queries_use_primary_keys_and_indexes() {
        let store = fresh_store("query-plan");
        let ids = json!(["wi_00000000000000a1"]).to_string();
        store
            .with_conn(|c| {
                for (sql, tables) in [
                    (WI_SQL, &["work_items"][..]),
                    (ASK_SQL, &["ask_requests"][..]),
                    (
                        BG_SQL,
                        &[
                            "manager_task",
                            "work_item_executions",
                            "manager_task_result",
                        ][..],
                    ),
                ] {
                    let mut stmt = c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                    let details: Vec<String> = stmt
                        .query_map([ids.as_str()], |row| row.get::<_, String>(3))?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    for table in tables {
                        for detail in &details {
                            if let Some(rest) = detail.strip_prefix("SCAN ") {
                                let scanned = rest.split_whitespace().next().unwrap_or("");
                                assert_ne!(
                                    scanned, *table,
                                    "full table scan in {table}: {details:?}"
                                );
                            }
                        }
                        assert!(
                            details
                                .iter()
                                .any(|detail| detail.starts_with(&format!("SEARCH {table} "))),
                            "expected indexed lookup on {table}: {details:?}"
                        );
                    }
                }
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn existing_work_ids_reports_read_errors_instead_of_guessing() {
        let store = fresh_store("read-error");
        seed_known_rows(&store);
        store
            .with_conn(|c| {
                c.execute_batch("ALTER TABLE work_items RENAME TO work_items_unreadable")
                    .map(|_| ())
            })
            .unwrap();
        assert!(store.existing_work_ids(&[WI_MISSING]).is_err());
        store
            .with_conn(|c| {
                c.execute_batch("ALTER TABLE work_items_unreadable RENAME TO work_items")
                    .map(|_| ())
            })
            .unwrap();
        assert!(store
            .existing_work_ids(&[WI_KNOWN])
            .unwrap()
            .contains(WI_KNOWN));
    }
}
