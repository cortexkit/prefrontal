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

    /// Reread a dispatch receipt after its live request has changed state.
    pub fn worker_tool_call_by_key(
        &self,
        session_id: &str,
        call_key: &str,
    ) -> Result<Option<WorkerToolCallRow>, crate::CoreStoreError> {
        self.with_read(|conn| conn.query_row(
            &format!("SELECT {WORKER_TOOL_CALL_COLUMNS} FROM worker_tool_call WHERE session_id=?1 AND call_key=?2"),
            params![session_id, call_key],
            row_to_worker_tool_call,
        ).optional())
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
}

/// What one stop of a session applies to. A stop can be cut off and asked again after
/// the session has started new work, and must not reach that.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SessionStopTargets {
    /// The keys of the tool calls that were waiting.
    pub calls: Vec<String>,
    pub research: Vec<String>,
    pub workers: Vec<String>,
    /// Consults and campaigns, each with its consult kind.
    pub consults: Vec<(String, String)>,
}

impl crate::AlfonsoCoreStore {
    /// Fix what the stop `request_id` applies to, before it stops anything. The first call
    /// records `found`; a later one returns what the first recorded. The flag says whether
    /// this was the first.
    pub fn fix_session_stop_targets(
        &self,
        principal: &str,
        harness: &str,
        session: &str,
        request_id: &str,
        found: &SessionStopTargets,
    ) -> Result<(SessionStopTargets, bool), crate::CoreStoreError> {
        // The record lies beside the stop's receipt. A request ID is printable text, so
        // the line break keeps this key apart from that of every receipt.
        let key = format!("targets\n{request_id}");
        let json = serde_json::to_string(found)
            .map_err(|error| crate::CoreStoreError::new(error.to_string()))?;
        let first = self.with_conn(|conn| {
            Ok(conn.execute(
                "INSERT OR IGNORE INTO tool_stop_session_receipt (principal,harness,session,request_id,reply_json) VALUES (?1,?2,?3,?4,?5)",
                rusqlite::params![principal, harness, session, key, json],
            )? == 1)
        })?;
        if first {
            return Ok((found.clone(), true));
        }
        let recorded = self
            .tool_stop_session_receipt(principal, harness, session, &key)?
            .ok_or_else(|| crate::CoreStoreError::new("the stop's targets are gone".into()))?;
        serde_json::from_str(&recorded)
            .map(|targets| (targets, false))
            .map_err(|error| crate::CoreStoreError::new(error.to_string()))
    }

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
