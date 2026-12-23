//! Durable worker tool-call receipts and the historical sidekick schema lineage.

use rusqlite::{params, OptionalExtension};

use crate::AlfonsoCoreStore;

/// One call a Broca worker made to a tool core serves, as core admitted it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerToolCallRow {
    pub session_id: String,
    pub call_key: String,
    pub tool_call_id: Option<String>,
    pub tool: String,
    pub request_id: String,
    /// The reply core gave in the foreground, once the call settled there.
    pub reply_json: Option<String>,
    pub admitted_at_ms: i64,
}

const WORKER_TOOL_CALL_COLUMNS: &str =
    "session_id, call_key, tool_call_id, tool, request_id, reply_json, admitted_at_ms";

fn row_to_worker_tool_call(row: &rusqlite::Row<'_>) -> rusqlite::Result<WorkerToolCallRow> {
    Ok(WorkerToolCallRow {
        session_id: row.get("session_id")?,
        call_key: row.get("call_key")?,
        tool_call_id: row.get("tool_call_id")?,
        tool: row.get("tool")?,
        request_id: row.get("request_id")?,
        reply_json: row.get("reply_json")?,
        admitted_at_ms: row.get("admitted_at_ms")?,
    })
}

impl AlfonsoCoreStore {
    /// Admit a worker's call to a tool core serves. The first admission under a
    /// (session, call key) pair records `request_id` and answers `None`; a later one
    /// changes nothing and answers the row the first admission wrote, so the caller
    /// returns that call's outcome instead of starting the work again.
    pub fn admit_worker_tool_call(
        &self,
        session_id: &str,
        call_key: &str,
        tool_call_id: Option<&str>,
        tool: &str,
        request_id: &str,
        now: i64,
    ) -> Result<Option<WorkerToolCallRow>, String> {
        self.with_conn(|conn| {
            let inserted = conn.execute(
                "INSERT OR IGNORE INTO worker_tool_call
                 (session_id, call_key, tool_call_id, tool, request_id, admitted_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![session_id, call_key, tool_call_id, tool, request_id, now],
            )?;
            if inserted == 1 {
                return Ok(None);
            }
            conn.query_row(
                &format!(
                    "SELECT {WORKER_TOOL_CALL_COLUMNS} FROM worker_tool_call
                     WHERE session_id = ?1 AND call_key = ?2"
                ),
                params![session_id, call_key],
                row_to_worker_tool_call,
            )
            .optional()
        })
        .map_err(|error| error.to_string())
    }

    /// Record the reply a worker's call got in the foreground. Only the first reply
    /// is kept.
    pub fn settle_worker_tool_call(
        &self,
        session_id: &str,
        call_key: &str,
        reply_json: &str,
        now: i64,
    ) -> Result<(), String> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE worker_tool_call SET reply_json = ?3, settled_at_ms = ?4
                 WHERE session_id = ?1 AND call_key = ?2 AND reply_json IS NULL",
                params![session_id, call_key, reply_json, now],
            )?;
            Ok(())
        })
        .map_err(|error| error.to_string())
    }

    /// The admitted call a worker's session made under the model's tool call id.
    pub fn worker_tool_call_by_tool_call_id(
        &self,
        session_id: &str,
        tool_call_id: &str,
    ) -> Result<Option<WorkerToolCallRow>, String> {
        self.with_conn(|conn| {
            conn.query_row(
                &format!(
                    "SELECT {WORKER_TOOL_CALL_COLUMNS} FROM worker_tool_call
                     WHERE session_id = ?1 AND tool_call_id = ?2
                     ORDER BY admitted_at_ms DESC LIMIT 1"
                ),
                params![session_id, tool_call_id],
                row_to_worker_tool_call,
            )
            .optional()
        })
        .map_err(|error| error.to_string())
    }

    /// Drop call records admitted before `before_ms`.
    pub fn prune_worker_tool_calls(&self, before_ms: i64) -> Result<usize, String> {
        self.with_conn(|conn| {
            conn.execute(
                "DELETE FROM worker_tool_call WHERE admitted_at_ms < ?1",
                [before_ms],
            )
        })
        .map_err(|error| error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{dev_descriptor, open_migrated_for_tests};

    #[test]
    fn stop_session_receipt_replays_first_bytes_after_restart_and_isolates_principals() {
        let scratch = crate::ScratchDir::new("stop-session-receipt");
        let descriptor = dev_descriptor(
            "stop-session-receipt",
            scratch.path().join("core.sqlite").to_string_lossy(),
        );
        let first =
            "{\"items\":[{\"kind\":\"worker\",\"label\":\"worker\",\"outcome\":\"paused\"}]}";
        {
            let store = open_migrated_for_tests(&descriptor).unwrap();
            assert_eq!(
                store
                    .record_tool_stop_session_receipt(
                        "reserved:runner",
                        "pi",
                        "session",
                        "retry",
                        first
                    )
                    .unwrap(),
                first
            );
        }
        let store = open_migrated_for_tests(&descriptor).unwrap();
        assert_eq!(
            store
                .tool_stop_session_receipt("reserved:runner", "pi", "session", "retry")
                .unwrap()
                .as_deref(),
            Some(first)
        );
        assert_eq!(
            store
                .record_tool_stop_session_receipt(
                    "reserved:runner",
                    "pi",
                    "session",
                    "retry",
                    "{\"items\":[]}"
                )
                .unwrap(),
            first
        );
        for (principal, harness, session) in [
            ("reserved:other", "pi", "session"),
            ("reserved:runner", "opencode", "session"),
            ("reserved:runner", "pi", "other"),
        ] {
            assert!(store
                .tool_stop_session_receipt(principal, harness, session, "retry")
                .unwrap()
                .is_none());
        }
    }

    #[test]
    #[ignore = "requires a local copy-on-write clone of the supplied store copy"]
    fn rehearse_stop_session_migration_on_store_copy() {
        let path = std::env::var("CK_STOP_SESSION_REHEARSAL_DB")
            .expect("name the clone, never the source database");
        assert!(path.contains("target/scratch/"));
        assert!(!path.contains("store-copy/"));
        let descriptor = dev_descriptor(prefrontal_core::MODULE_ID, &path);
        let before = rusqlite::Connection::open_with_flags(
            &path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let receipt_tables: i64 = before.query_row("SELECT count(*) FROM sqlite_schema WHERE type='table' AND name='tool_stop_session_receipt'", [], |row| row.get(0)).unwrap();
        assert_eq!(receipt_tables, 0, "use a fresh clone for each rehearsal");
        drop(before);
        let opened = std::time::Instant::now();
        let store = AlfonsoCoreStore::open_cut_release(&descriptor).unwrap();
        let open_ms = opened.elapsed().as_millis();
        let reply = "{\"items\":[]}";
        assert_eq!(
            store
                .record_tool_stop_session_receipt(
                    "reserved:rehearsal",
                    "rehearsal",
                    "rehearsal",
                    "rehearsal",
                    reply
                )
                .unwrap(),
            reply
        );
        drop(store);
        let store = AlfonsoCoreStore::open_cut_release(&descriptor).unwrap();
        assert_eq!(
            store
                .tool_stop_session_receipt(
                    "reserved:rehearsal",
                    "rehearsal",
                    "rehearsal",
                    "rehearsal"
                )
                .unwrap()
                .as_deref(),
            Some(reply)
        );
        let check: String = store
            .with_read(|conn| conn.query_row("PRAGMA quick_check", [], |row| row.get(0)))
            .unwrap();
        assert_eq!(check, "ok");
        let violations = store
            .with_read(|conn| {
                let mut query = conn.prepare("PRAGMA foreign_key_check")?;
                let count = query
                    .query_map([], |_| Ok(()))?
                    .collect::<rusqlite::Result<Vec<_>>>()?
                    .len();
                Ok(count)
            })
            .unwrap();
        assert_eq!(violations, 0);
        println!("stop-session migration rehearsal: production_open_ms={open_ms}, opened twice, receipt persisted, quick_check=ok, foreign_key_check={violations}");
    }
}

impl crate::AlfonsoCoreStore {
    pub fn tool_stop_session_receipt(
        &self,
        principal: &str,
        harness: &str,
        session: &str,
        request_id: &str,
    ) -> Result<Option<String>, crate::CoreStoreError> {
        self.with_read(|conn| conn.query_row(
            "SELECT reply_json FROM tool_stop_session_receipt WHERE principal=?1 AND harness=?2 AND session=?3 AND request_id=?4",
            rusqlite::params![principal, harness, session, request_id], |row| row.get(0),
        ).optional())
    }

    /// Keep the first reply even if a caller loses the response and retries after restart.
    pub fn record_tool_stop_session_receipt(
        &self,
        principal: &str,
        harness: &str,
        session: &str,
        request_id: &str,
        reply: &str,
    ) -> Result<String, crate::CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "INSERT OR IGNORE INTO tool_stop_session_receipt (principal,harness,session,request_id,reply_json) VALUES (?1,?2,?3,?4,?5)",
                rusqlite::params![principal, harness, session, request_id, reply],
            )?;
            conn.query_row(
                "SELECT reply_json FROM tool_stop_session_receipt WHERE principal=?1 AND harness=?2 AND session=?3 AND request_id=?4",
                rusqlite::params![principal, harness, session, request_id], |row| row.get(0),
            )
        })
    }
}

impl crate::AlfonsoCoreStore {
    /// The consults and campaigns a session started that may still be
    /// running. Finished, cancelled and parked ones are left out: a stop has
    /// nothing to do with them, and a long-lived head has hundreds. A consult
    /// that records no harness, as a head's do, is matched by its session.
    pub fn session_consult_stop_items(
        &self,
        harness: &str,
        session: &str,
    ) -> Result<Vec<(String, String, String)>, crate::CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare("SELECT consult_id, consult_kind, phase FROM consult WHERE caller_session=?1 AND (COALESCE(caller_harness,'')='' OR caller_harness=?2) AND consult_role!='partition_child' AND phase NOT IN ('done','superseded','failed','cancelled','parked') ORDER BY 1")?;
            let rows = query.query_map(rusqlite::params![session,harness], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)))?.collect();
            rows
        })
    }
}
