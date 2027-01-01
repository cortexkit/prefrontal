use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;

use super::{decode, decode_target, encode, AttemptPhase};
use crate::inbox::{ClaimTrigger, InboxTarget};
use crate::{AlfonsoCoreStore, CoreStoreError};

/// Send identity and routing evidence, without rendered bytes or a wire request.
pub struct InboxSendMetadata {
    pub attempt_id: String,
    pub target: InboxTarget,
    pub address: Value,
    pub residence_epoch: i64,
    pub delivery_mode: String,
    pub created_at_ms: i64,
    pub runner_run_id: Option<String>,
}

impl AlfonsoCoreStore {
    pub fn inbox_send_metadata(
        &self,
        send_id: &str,
    ) -> Result<Option<InboxSendMetadata>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT attempt_id,target_kind,target_id,address_json,residence_epoch,delivery_mode,
                        created_at_ms,runner_run_id
                 FROM inbox_attempt WHERE send_id=?1",
            )?
            .query_row([send_id], |row| {
                Ok(InboxSendMetadata {
                    attempt_id: row.get("attempt_id")?,
                    target: decode_target(row)?,
                    address: decode(row.get("address_json")?)?,
                    residence_epoch: row.get("residence_epoch")?,
                    delivery_mode: row.get("delivery_mode")?,
                    created_at_ms: row.get("created_at_ms")?,
                    runner_run_id: row.get("runner_run_id")?,
                })
            })
            .optional()
        })
    }
}

/// A head send's current identity and state. Only replay and attribution need
/// the saved wire request; neither needs the separately rendered bytes.
pub struct HeadSendAttempt {
    pub attempt_id: String,
    pub send_id: String,
    pub actual_send_id: String,
    pub target: InboxTarget,
    pub adapter: String,
    pub address: Value,
    pub residence_epoch: i64,
    pub phase: AttemptPhase,
    pub body_cleared: bool,
    pub sending_at_ms: Option<i64>,
    pub expires_at_ms: Option<i64>,
    pub runner_run_id: Option<String>,
    pub wire_request: Option<Value>,
    pub(in crate::inbox) catalog_hold_id: Option<String>,
}

const HEAD_SEND_PROJECTION: &str =
    "SELECT attempt_id,send_id,target_kind,target_id,adapter,address_json,
    residence_epoch,phase,body_cleared,sending_at_ms,runner_run_id,catalog_hold_id,
    CASE WHEN json_type(wire_request_json,'$._core_media.fallback_reason')='text'
         THEN send_id || '-text' ELSE send_id END AS actual_send_id,
    CASE WHEN json_type(wire_request_json,'$.expires_at_ms')='integer'
         THEN json_extract(wire_request_json,'$.expires_at_ms') END AS expires_at_ms,
    CASE WHEN ?2 THEN wire_request_json END AS wire_request_json
    FROM inbox_attempt";

fn head_send_attempt(
    conn: &Connection,
    by: &str,
    id: &str,
    wire: bool,
) -> rusqlite::Result<Option<HeadSendAttempt>> {
    conn.prepare_cached(&format!("{HEAD_SEND_PROJECTION} WHERE {by}=?1"))?
        .query_row(params![id, wire], |row| {
            #[cfg(any(test, feature = "test-support"))]
            crate::inbox::read_metrics::record_row("attempt_send_projection");
            Ok(HeadSendAttempt {
                attempt_id: row.get("attempt_id")?,
                send_id: row.get("send_id")?,
                actual_send_id: row.get("actual_send_id")?,
                target: decode_target(row)?,
                adapter: row.get("adapter")?,
                address: decode(row.get("address_json")?)?,
                residence_epoch: row.get("residence_epoch")?,
                phase: decode(encode(&row.get::<_, String>("phase")?)?)?,
                body_cleared: row.get("body_cleared")?,
                sending_at_ms: row.get("sending_at_ms")?,
                expires_at_ms: row.get("expires_at_ms")?,
                runner_run_id: row.get("runner_run_id")?,
                wire_request: row
                    .get::<_, Option<String>>("wire_request_json")?
                    .map(decode)
                    .transpose()?,
                catalog_hold_id: row.get("catalog_hold_id")?,
            })
        })
        .optional()
}

pub(in crate::inbox) fn get_head_send_attempt(
    conn: &Connection,
    id: &str,
) -> rusqlite::Result<Option<HeadSendAttempt>> {
    head_send_attempt(conn, "attempt_id", id, false)
}

impl AlfonsoCoreStore {
    pub fn inbox_head_send_by_id(
        &self,
        send_id: &str,
        wire: bool,
    ) -> Result<Option<HeadSendAttempt>, CoreStoreError> {
        self.with_inbox_reader("head_send_by_id", |conn| {
            head_send_attempt(conn, "send_id", send_id, wire)
        })
    }

    pub fn inbox_freeze_runner_marks(
        &self,
        id: &str,
        send_id: &str,
        marks: &Value,
    ) -> Result<Option<Value>, CoreStoreError> {
        self.with_inbox_writer("runner_message_marks", |conn| {
            // Write only the marks; an upload or pin may have saved other fields.
            conn.query_row(
                "UPDATE inbox_attempt SET wire_request_json=CASE
                    WHEN json_type(wire_request_json,'$._core_inbox_message_marks')='null'
                    THEN json_set(wire_request_json,'$._core_inbox_message_marks',json(?4))
                    ELSE wire_request_json END
                 WHERE attempt_id=?1 AND send_id=?2 AND adapter=?3 AND phase='sending' AND body_cleared=0
                 RETURNING json_extract(wire_request_json,'$._core_inbox_message_marks')",
                params![id, send_id, crate::inbox::RUNNER_HEAD_ADAPTER, encode(marks)?],
                |row| row.get::<_, Option<String>>(0)?.map(decode).transpose(),
            ).optional().map(Option::flatten)
        })
    }
}

pub(in crate::inbox) struct ReceiptAttempt {
    pub attempt_id: String,
    pub send_id: String,
    pub target: InboxTarget,
    pub trigger: ClaimTrigger,
    pub adapter: String,
    pub residence_epoch: i64,
    pub phase: AttemptPhase,
    pub sending_at_ms: Option<i64>,
}

pub(in crate::inbox) fn get_receipt_attempt(
    conn: &Connection,
    id: &str,
) -> rusqlite::Result<Option<ReceiptAttempt>> {
    conn.prepare_cached(
        "SELECT attempt_id,send_id,target_kind,target_id,trigger,adapter,residence_epoch,phase,sending_at_ms
         FROM inbox_attempt WHERE attempt_id=?1",
    )?
    .query_row([id], |row| {
        Ok(ReceiptAttempt {
            attempt_id: row.get("attempt_id")?,
            send_id: row.get("send_id")?,
            target: decode_target(row)?,
            trigger: decode(encode(&row.get::<_, String>("trigger")?)?)?,
            adapter: row.get("adapter")?,
            residence_epoch: row.get("residence_epoch")?,
            phase: decode(encode(&row.get::<_, String>("phase")?)?)?,
            sending_at_ms: row.get("sending_at_ms")?,
        })
    })
    .optional()
}
