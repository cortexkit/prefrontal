//! One durable custody record per onward call. Its database-generated id is
//! also the invocation id; recovery reads outcomes, never dispatches intents.

use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;

mod late_results;
pub(crate) mod retention;
pub use late_results::LateApply;
pub use retention::{
    RELAY_RESULT_REPLAY_WINDOW_MS, RELAY_RESULT_SWEEP_BATCH_SIZE, RESULT_NO_LONGER_HELD,
};

use crate::{AlfonsoCoreStore, CoreStoreError};

pub const CUSTODIAN: &str = prefrontal_core::module_name!("reserved:", "");
const CEREBELLUM: &str = "cerebellum";
const RETIRED_AT_CUTOVER: &str = "retired_at_cutover";

// A head can move to a different harness or session without changing its scope
// ref. Only an epoch change on the original binding re-registers the same session.
const SAME_RELAY_HEAD_SCOPE: &str = "s.kind='head'
    AND s.bound_session=json_extract(relay_record.context_json,'$.harness') || ':' || json_extract(relay_record.context_json,'$.session')
    AND json_extract(relay_record.context_json,'$.scope.kind')='head'
    AND json_extract(relay_record.context_json,'$.scope.owner.kind')='reserved'
    AND json_extract(relay_record.context_json,'$.scope.owner.module_id') IN (?2,?3)";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RelayContext {
    pub session: String,
    pub harness: String,
    pub project_root: String,
    /// The caller's project id when core knew it as the call was saved.
    /// Records saved before this field existed carry none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    pub facts: Value,
    pub scope: Option<Value>,
    pub origin: Option<Value>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RelayRecord {
    pub id: String,
    pub custodian: String,
    pub provider: String,
    pub tool: String,
    pub context: RelayContext,
    pub request: Value,
    pub outcome: String,
    pub result: Option<Value>,
    /// The stored body was cleared; `result` is a refusal, never the metadata stub.
    pub result_cleared: bool,
    pub withdrawal: Option<Value>,
    pub delivered: bool,
    pub open: bool,
    pub cancel_sent_at: Option<i64>,
    pub cancel_reason: Option<String>,
}

impl RelayRecord {
    pub fn call_key(&self) -> String {
        format!("pf:{}", self.id)
    }

    pub fn frame(&self) -> Value {
        let mut frame = self.request.clone();
        frame["call_key"] = Value::String(self.call_key());
        if let Some(origin) = &self.context.origin {
            frame["origin"] = origin.clone();
        }
        frame
    }
}

pub(crate) const SELECT: &str = "SELECT id, provider, tool, context_json, request_json, outcome,
 result_json, withdrawal_json, delivered, custodian, open, cancel_sent_at, cancel_reason, result_cleared FROM relay_record";

fn row(row: &rusqlite::Row<'_>) -> rusqlite::Result<RelayRecord> {
    fn decode<T: serde::de::DeserializeOwned>(text: String) -> rusqlite::Result<T> {
        serde_json::from_str(&text)
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
    }
    Ok(RelayRecord {
        id: row.get(0)?,
        provider: row.get(1)?,
        tool: row.get(2)?,
        context: decode(row.get(3)?)?,
        request: decode(row.get(4)?)?,
        outcome: row.get(5)?,
        // Decode the marker at the store boundary so every consumer, including
        // recovery and compatibility relays, sees a refusal instead of a reply.
        result: if row.get::<_, bool>(13)? {
            Some(retention::cleared_result_refusal())
        } else {
            row.get::<_, Option<String>>(6)?.map(decode).transpose()?
        },
        result_cleared: row.get(13)?,
        withdrawal: row.get::<_, Option<String>>(7)?.map(decode).transpose()?,
        delivered: row.get(8)?,
        custodian: row.get(9)?,
        open: row.get(10)?,
        cancel_sent_at: row.get(11)?,
        cancel_reason: row.get(12)?,
    })
}

// The saved scope identifies head calls even after the session ends. The
// browser relay also stamped admission facts, and only the head relay wrote
// code_search. Unscoped Plexus web_search calls share both tool and facts with
// reader calls, so the absence of a reader registration does not prove a head.
impl AlfonsoCoreStore {
    /// Retrieve server-filled arguments already chosen for a host invocation.
    /// Retries of that call key must not select a different template version.
    pub fn relay_record_for_origin(
        &self,
        context: &RelayContext,
    ) -> Result<Option<RelayRecord>, CoreStoreError> {
        let origin_key = context.origin.as_ref().and_then(|o| o["call_key"].as_str());
        if origin_key.is_none() {
            return Ok(None);
        }
        self.with_conn(|conn| {
            let carrier = context.origin.as_ref().map(|o| o["carrier"].to_string());
            let reference = context.scope.as_ref().and_then(|s| s["ref"].as_str());
            let epoch = context.scope.as_ref().and_then(|s| s["scope_epoch"].as_u64());
            conn.query_row(&format!("{SELECT} WHERE origin_carrier IS ?1 AND origin_key IS ?2 AND scope_ref IS ?3 AND scope_epoch IS ?4"),params![carrier,origin_key,reference,epoch.map(crate::sql_int::bind).transpose()?],row).optional()
        })
    }

    /// FULL synchronous commit is the send fence, scoped to this operation
    /// while the shared connection is locked. An existing record is a replay
    /// unless transport previously proved that its request was not sent.
    pub fn begin_relay(
        &self,
        provider: &str,
        tool: &str,
        context: &RelayContext,
        request: &Value,
        now: i64,
    ) -> Result<(RelayRecord, bool), CoreStoreError> {
        self.with_conn(|conn| {
            let previous: i64 = conn.pragma_query_value(None, "synchronous", |row| row.get(0))?;
            conn.pragma_update(None, "synchronous", "FULL")?;
            let result = (|| {
            let tx = conn.unchecked_transaction()?;
            let origin_carrier = context.origin.as_ref().map(|o| o["carrier"].to_string());
            let origin_key = context.origin.as_ref().and_then(|o| o["call_key"].as_str());
            let scope_ref = context.scope.as_ref().and_then(|s| s["ref"].as_str());
            let scope_epoch = context.scope.as_ref().and_then(|s| s["scope_epoch"].as_u64());
            if origin_key.is_some() {
                let existing = tx.query_row(&format!("{SELECT} WHERE origin_carrier IS ?1 AND origin_key IS ?2 AND scope_ref IS ?3 AND scope_epoch IS ?4"),
                    params![origin_carrier, origin_key, scope_ref, scope_epoch.map(crate::sql_int::bind).transpose()?], row).optional()?;
                if let Some(mut existing) = existing {
                    // Reusing a key for different bytes is not a new call.
                    // A record saved before contexts carried a project id
                    // still matches a retry of the same call that has one.
                    let same_context = existing.context == *context
                        || (existing.context.project_id.is_none()
                            && existing.context == RelayContext { project_id: None, ..context.clone() });
                    if existing.request != *request || existing.provider != provider || !same_context {
                        return Err(rusqlite::Error::InvalidParameterName("relay_call_key_conflict".into()));
                    }
                    if existing.outcome == "not_sent" && !existing.result_cleared
                        && !existing.withdrawal.as_ref().is_some_and(|answer| answer["answer"] == RETIRED_AT_CUTOVER)
                    {
                        // Re-arm the same durable invocation only after proof
                        // that no request reached the provider. Commit the
                        // uncertain send fence again before granting a retry.
                        tx.execute("UPDATE relay_record SET outcome='outcome_unknown', result_json=NULL, result_stub_json=NULL, result_delivered_at=NULL, result_retired_at=NULL, result_cleared=0, delivered=0, open=1, withdrawal_claimed_at=NULL, withdrawal_json=NULL WHERE id=?1", [&existing.id])?;
                        tx.commit()?;
                        existing.outcome = "outcome_unknown".into();
                        existing.result = None;
                        existing.withdrawal = None;
                        existing.delivered = false;
                        existing.open = true;
                        return Ok((existing, true));
                    }
                    return Ok((existing, false));
                }
            }
             tx.execute("INSERT INTO relay_record(provider, tool, context_json, origin_carrier, origin_key, scope_ref, scope_epoch, request_json, created_at, custodian) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
                 params![provider, tool, serde_json::to_string(context).unwrap(), origin_carrier, origin_key, scope_ref, scope_epoch.map(crate::sql_int::bind).transpose()?, request.to_string(), now, CUSTODIAN])?;
            let record = tx.query_row(&format!("{SELECT} WHERE rowid=last_insert_rowid()"), [], row)?;
            tx.commit()?;
            Ok((record, true))
            })();
            // The transaction has committed or rolled back before restoring
            // the pragma, including replay and conflicting-key error paths.
            conn.pragma_update(None, "synchronous", previous)?;
            result
        })
    }

    pub fn relay_record(&self, id: &str) -> Result<Option<RelayRecord>, CoreStoreError> {
        self.with_conn(|conn| {
            conn.query_row(&format!("{SELECT} WHERE id=?1"), [id], row)
                .optional()
        })
    }

    pub fn finish_relay(
        &self,
        id: &str,
        outcome: &str,
        result: &Value,
        open: bool,
    ) -> Result<(), CoreStoreError> {
        let body = result.to_string();
        let stub = retention::result_stub(outcome, result, body.len());
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            tx.execute(
                // A pulled settlement may win the race with the initial held
                // reply; a terminal record must never be reopened by that reply.
                "UPDATE relay_record SET outcome=?2, result_json=?3, open=?4, result_stub_json=?5, result_cleared=0, delivered=0, result_delivered_at=NULL, result_retired_at=?6 WHERE id=?1 AND open=1",
                params![id, outcome, body, open, stub, (outcome == "expired").then(crate::now_ms)],
            )?;
            tx.commit()
        })
    }

    pub fn mark_relay_delivered(&self, id: &str) -> Result<(), CoreStoreError> {
        self.mark_relay_delivered_at(id, crate::now_ms())
    }

    fn mark_relay_delivered_at(&self, id: &str, now: i64) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute("UPDATE relay_record SET delivered=1, result_delivered_at=COALESCE(result_delivered_at,?2) WHERE id=?1", params![id, now])?;
            Ok(())
        })
    }

    /// Close intake before sending Cancel: the head no longer awaits this
    /// invocation, even if the provider finishes before processing the frame.
    pub fn stop_relay_for_turn(&self, id: &str) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            tx.execute("UPDATE relay_record SET cancel_reason='turn_stopped', outcome='turn_stopped', open=0 WHERE id=?1 AND open=1", [id])?;
            tx.commit()
        })
    }

    pub fn mark_relay_cancel_sent(&self, id: &str, now: i64) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute("UPDATE relay_record SET cancel_sent_at=COALESCE(cancel_sent_at,?2) WHERE id=?1 AND cancel_reason='turn_stopped'", params![id, now])?;
            Ok(())
        })
    }

    /// Retain a stopped call's terminal bytes for inspection, not head delivery.
    pub fn record_cancelled_relay_result(
        &self,
        id: &str,
        result: &Value,
    ) -> Result<(), CoreStoreError> {
        let body = result.to_string();
        self.with_conn(|conn| {
            conn.execute("UPDATE relay_record SET result_json=?2, result_stub_json=json_set(?3,'$.outcome',outcome), result_cleared=0, delivered=0, result_delivered_at=NULL WHERE id=?1 AND cancel_reason='turn_stopped'", params![id, body, retention::result_stub("turn_stopped", result, body.len())])?;
            Ok(())
        })
    }

    /// Claim open calls whose scope epoch ended or whose program run (a
    /// codemode run scope) was stopped.
    /// A move to another harness or session still ends the old epoch. For a
    /// re-registered head session, leave held Cerebellum calls for the late-result poller.
    /// A lease permits retry after a crash or lost answer; a recorded final
    /// answer is never sent again.
    pub fn claim_ended_relays(&self, now: i64) -> Result<Vec<RelayRecord>, CoreStoreError> {
        let eligible = format!("open=1 AND withdrawal_json IS NULL AND (withdrawal_claimed_at IS NULL OR withdrawal_claimed_at <= ?1)
            AND scope_ref IS NOT NULL AND (cancel_reason='turn_stopped' OR NOT EXISTS (
                SELECT 1 FROM session_scope s WHERE s.scope_ref=relay_record.scope_ref AND s.removed_at IS NULL
                AND (s.scope_epoch=relay_record.scope_epoch OR
                    (provider='{CEREBELLUM}' AND outcome='held' AND s.scope_epoch>relay_record.scope_epoch AND {SAME_RELAY_HEAD_SCOPE}))))");
        let binds = params![
            now - 60_000,
            prefrontal_core::MODULE_ID,
            prefrontal_core::identity::LEGACY_MODULE_ID
        ];
        let due = self.with_read(|conn| {
            conn.query_row(
                &format!("SELECT EXISTS(SELECT 1 FROM relay_record WHERE {eligible})"),
                binds,
                |row| row.get::<_, bool>(0),
            )
        })?;
        if !due {
            return Ok(Vec::new());
        }
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let records = {
                // Recheck inside the transaction: another pass may have claimed the
                // same calls since the read-only no-work probe.
                // Calls never claimed before come first, then the longest
                // waiting: a call whose provider just failed to answer was
                // claimed most recently, so it can't hold up the others.
                let mut stmt = tx.prepare(&format!(
                    "{SELECT} WHERE {eligible} ORDER BY withdrawal_claimed_at IS NOT NULL, withdrawal_claimed_at, id"
                ))?;
                let records = stmt
                    .query_map(binds, row)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                records
            };
            for record in &records {
                tx.execute(
                    "UPDATE relay_record SET withdrawal_claimed_at=?2 WHERE id=?1",
                    params![record.id, now],
                )?;
            }
            tx.commit()?;
            Ok(records)
        })
    }

    /// Give back the claims of ended calls a withdrawal pass did not reach,
    /// so the next pass sends them first instead of waiting out the lease.
    /// Only a claim still held from `claimed_at` is given back.
    pub fn release_relay_withdrawal_claims(
        &self,
        ids: &[String],
        claimed_at: i64,
    ) -> Result<(), CoreStoreError> {
        if ids.is_empty() {
            return Ok(());
        }
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            for id in ids {
                tx.execute(
                    "UPDATE relay_record SET withdrawal_claimed_at=NULL
                     WHERE id=?1 AND withdrawal_claimed_at=?2 AND withdrawal_json IS NULL",
                    params![id, claimed_at],
                )?;
            }
            tx.commit()
        })
    }

    /// A held codemode reply ends the original tool request while its run goes
    /// on. Interrupting the head must instead send tool.withdraw with that
    /// call's key. Persist the cancellation intent and lease the send so a lost
    /// withdrawal reply can be retried without concurrent duplicate sends.
    pub fn claim_running_codemode_relays(
        &self,
        session: &str,
        now: i64,
    ) -> Result<Vec<RelayRecord>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let records = {
                let mut stmt = tx.prepare(&format!("{SELECT} WHERE tool='codemode' AND outcome='held' AND open=1 AND withdrawal_json IS NULL AND json_extract(context_json,'$.session')=?1 AND (withdrawal_claimed_at IS NULL OR withdrawal_claimed_at<=?2)"))?;
                let records = stmt.query_map(params![session, now - 60_000], row)?.collect::<rusqlite::Result<Vec<_>>>()?;
                records
            };
            for record in &records {
                tx.execute("UPDATE relay_record SET cancel_reason='turn_stopped',withdrawal_claimed_at=?2 WHERE id=?1", params![record.id,now])?;
            }
            tx.commit()?;
            Ok(records)
        })
    }

    pub fn record_relay_withdrawal(&self, id: &str, answer: &Value) -> Result<(), CoreStoreError> {
        self.record_relay_withdrawal_at(id, answer, crate::now_ms())
    }

    fn record_relay_withdrawal_at(
        &self,
        id: &str,
        answer: &Value,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let retired = matches!(answer["answer"].as_str(), Some("withdrawn" | "expired"));
        self.with_conn(|conn| {
            // unknown_call is not proof of non-execution: retain the relay's
            // uncertain outcome separately from the provider's answer.
            conn.execute(
                "UPDATE relay_record SET withdrawal_json=?2, open=0, result_retired_at=COALESCE(result_retired_at,?3) WHERE id=?1",
                params![id, answer.to_string(), retired.then_some(now)],
            )?;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::path::PathBuf;

    // cortexkit-store keeps one single-writer lease per (directory, module id), so
    // every test store gets its own directory: under `cargo test` all tests share
    // one process scratch root and would otherwise refuse each other's opens.
    fn path(label: &str) -> PathBuf {
        let dir = crate::scratch_root().join(format!(
            "relay-record-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("store.sqlite")
    }
    fn open(path: &std::path::Path) -> AlfonsoCoreStore {
        crate::open_migrated_for_tests(&crate::dev_descriptor(
            "relay-record-test",
            path.to_string_lossy(),
        ))
        .unwrap()
    }
    fn context() -> RelayContext {
        RelayContext {
            session: "worker".into(),
            harness: "opencode".into(),
            project_root: "/tmp/project".into(),
            project_id: None,
            facts: Value::Null,
            scope: Some(
                json!({"owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},"ref":"test-scope","scope_epoch":1}),
            ),
            origin: Some(
                json!({"carrier":{"kind":"reserved","module_id":"broca"},"call_key":"lineage:42"}),
            ),
        }
    }
    fn request() -> Value {
        json!({"name":"computer_use","arguments":{"action":"click"}})
    }

    #[test]
    fn running_codemode_withdrawal_is_scoped_leased_and_durable() {
        let store = open(&path("codemode-withdrawal"));
        let mut head = context();
        head.session = "head".into();
        let (record, _) = store
            .begin_relay(
                "basal",
                "codemode",
                &head,
                &json!({"name":"codemode","arguments":{}}),
                1,
            )
            .unwrap();
        let answer = json!({"outcome":"reply","replyJson":json!({"content":[{"type":"text","text":"still running"}],"held":{"reason":"running"}}).to_string()});
        store
            .finish_relay(&record.id, "held", &answer, true)
            .unwrap();
        assert!(store
            .late_result_providers()
            .unwrap()
            .contains(&"basal".into()));
        assert!(store
            .claim_running_codemode_relays("other", 2)
            .unwrap()
            .is_empty());
        let claimed = store.claim_running_codemode_relays("head", 2).unwrap();
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].call_key(), record.call_key());
        assert_eq!(claimed[0].context.scope, record.context.scope);
        assert!(store
            .claim_running_codemode_relays("head", 3)
            .unwrap()
            .is_empty());
        assert_eq!(
            store
                .relay_record(&record.id)
                .unwrap()
                .unwrap()
                .cancel_reason
                .as_deref(),
            Some("turn_stopped")
        );
        assert!(store.claim_ended_relays(3).unwrap().is_empty());
        assert_eq!(store.claim_ended_relays(60_002).unwrap().len(), 1);
        store
            .record_relay_withdrawal(&record.id, &json!({"answer":"withdrawn"}))
            .unwrap();
        assert!(store
            .claim_running_codemode_relays("head", 120_002)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn begin_relay_restores_synchronous_on_insert_replay_and_error() {
        let store = open(&path("synchronous"));
        store
            .with_conn(|c| c.pragma_update(None, "synchronous", "NORMAL"))
            .unwrap();
        let synchronous = || {
            store
                .with_conn(|c| c.pragma_query_value(None, "synchronous", |r| r.get::<_, i64>(0)))
                .unwrap()
        };
        let before = synchronous();
        assert_eq!(before, 1, "the test must start below FULL");
        let (record, fresh) = store
            .begin_relay("cerebellum", "computer_use", &context(), &request(), 1)
            .unwrap();
        assert!(fresh);
        assert_eq!(synchronous(), before);
        assert!(
            !store
                .begin_relay("cerebellum", "computer_use", &context(), &request(), 2)
                .unwrap()
                .1
        );
        assert_eq!(synchronous(), before);
        assert!(store
            .begin_relay(
                "cerebellum",
                "computer_use",
                &context(),
                &json!({"name":"computer_use","arguments":{"action":"different"}}),
                3
            )
            .is_err());
        assert_eq!(synchronous(), before);
        store
            .finish_relay(
                &record.id,
                "not_sent",
                &json!({"outcome":"not_sent"}),
                false,
            )
            .unwrap();
        assert!(
            store
                .begin_relay("cerebellum", "computer_use", &context(), &request(), 4)
                .unwrap()
                .1
        );
        assert_eq!(synchronous(), before);
    }

    #[test]
    fn only_a_not_sent_record_can_rearm_the_same_durable_invocation() {
        let path = path("not-sent-retry");
        let store = open(&path);
        let (record, _) = store
            .begin_relay("cerebellum", "computer_use", &context(), &request(), 1)
            .unwrap();
        store
            .finish_relay(
                &record.id,
                "not_sent",
                &json!({"outcome":"not_sent"}),
                false,
            )
            .unwrap();
        assert!(store.claim_ended_relays(2).unwrap().is_empty());
        drop(store);
        let store = open(&path);
        let (retry, fresh) = store
            .begin_relay("cerebellum", "computer_use", &context(), &request(), 3)
            .unwrap();
        assert!(
            fresh,
            "transport-proven non-send permits retry after restart"
        );
        assert_eq!(retry.call_key(), record.call_key());
        assert_eq!(
            retry.outcome, "outcome_unknown",
            "a retry must establish the crash fence again"
        );
        assert!(retry.result.is_none());
        assert!(
            !store
                .begin_relay("cerebellum", "computer_use", &context(), &request(), 4)
                .unwrap()
                .1,
            "concurrent or uncertain repeats cannot re-arm"
        );
        drop(store);
        let store = open(&path);
        assert!(
            !store
                .begin_relay("cerebellum", "computer_use", &context(), &request(), 5)
                .unwrap()
                .1,
            "crashing after re-arm does not permit another send"
        );
    }
    fn crash_child(path: &std::path::Path, cut: &str, receipt: &std::path::Path) {
        let output =
            std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
                .args([
                    "--exact",
                    "relay_record::tests::relay_crash_child",
                    "--ignored",
                    "--nocapture",
                ])
                .env("PF_RELAY_CRASH_DB", path)
                .env("PF_RELAY_CRASH_CUT", cut)
                .env("PF_RELAY_CRASH_RECEIPT", receipt)
                .output()
                .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    #[test]
    #[ignore = "subprocess crash fixture"]
    fn relay_crash_child() {
        let path = std::env::var_os("PF_RELAY_CRASH_DB").expect("crash fixture env");
        let store = open(std::path::Path::new(&path));
        let cut = std::env::var("PF_RELAY_CRASH_CUT").unwrap();
        if cut.starts_with("after_sync") {
            let mut context = context();
            if cut == "after_sync_second" {
                context.origin.as_mut().unwrap()["call_key"] = json!("lineage:43");
            }
            let (record, fresh) = store
                .begin_relay("cerebellum", "computer_use", &context, &request(), 1)
                .unwrap();
            assert!(fresh);
            std::fs::write(
                std::env::var_os("PF_RELAY_CRASH_RECEIPT").unwrap(),
                json!({"id":record.id,"key":record.call_key()}).to_string(),
            )
            .unwrap();
        }
        // Exit without destructors, just as a process killed at the fence.
        std::process::exit(0);
    }
    #[test]
    fn crash_after_record_sync_recovers_uncertainty_not_send_permission() {
        let path = path("after-sync");
        let receipt = path.with_extension("receipt");
        crash_child(&path, "after_sync", &receipt);
        let store = open(&path);
        let (record, fresh) = store
            .begin_relay("cerebellum", "computer_use", &context(), &request(), 2)
            .unwrap();
        assert!(!fresh, "recovery is never a new dispatch");
        let old: Value = serde_json::from_slice(&std::fs::read(receipt).unwrap()).unwrap();
        assert_eq!(record.call_key(), old["key"]);
        assert_eq!(record.outcome, "outcome_unknown");
        assert!(record.result.is_none());
    }
    #[test]
    fn crash_before_record_leaves_no_intent() {
        let path = path("before-record");
        crash_child(&path, "before_record", &path.with_extension("receipt"));
        let store = open(&path);
        let count = store
            .with_conn(|c| {
                c.query_row("SELECT count(*) FROM relay_record", [], |r| {
                    r.get::<_, i64>(0)
                })
            })
            .unwrap();
        assert_eq!(count, 0);
    }
    #[test]
    fn restart_never_reuses_a_relay_key() {
        // Separate processes prove that a volatile key counter cannot satisfy
        // the contract, even when every individual process uses distinct keys.
        let db = path("restart-key");
        let a = db.with_extension("first-receipt");
        let b = db.with_extension("second-receipt");
        crash_child(&db, "after_sync", &a);
        crash_child(&db, "after_sync_second", &b);
        let read =
            |p: &PathBuf| -> Value { serde_json::from_slice(&std::fs::read(p).unwrap()).unwrap() };
        let (a, b) = (read(&a), read(&b));
        assert_ne!(a["key"], b["key"], "restart reused a volatile key");
        assert_eq!(a["key"], format!("pf:{}", a["id"].as_str().unwrap()));
        assert_eq!(b["key"], format!("pf:{}", b["id"].as_str().unwrap()));
    }
    #[test]
    fn held_result_and_unknown_withdraw_answer_share_the_relay_record() {
        let store = open(&path("held"));
        let (record, _) = store
            .begin_relay("cerebellum", "computer_use", &context(), &request(), 1)
            .unwrap();
        let held = json!({"outcome":"decision_pending", "request_id":"approval"});
        store.finish_relay(&record.id, "held", &held, true).unwrap();
        assert_eq!(store.claim_ended_relays(2).unwrap().len(), 1);
        assert!(store.claim_ended_relays(3).unwrap().is_empty());
        let answer =
            json!({"answer":"future_answer", "outcome":"future_outcome", "reason":"future_reason"});
        store.record_relay_withdrawal(&record.id, &answer).unwrap();
        let record = store.relay_record(&record.id).unwrap().unwrap();
        assert_eq!(record.result, Some(held));
        assert_eq!(record.withdrawal, Some(answer));
        assert!(store.claim_ended_relays(100_000).unwrap().is_empty());
    }
}
