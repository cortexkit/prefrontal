use rusqlite::{Connection, OptionalExtension};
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
