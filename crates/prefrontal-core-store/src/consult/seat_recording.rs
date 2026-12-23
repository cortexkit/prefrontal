use prefrontal_core::consult::store::ConsultStoreResult;
use prefrontal_core::consult::types::{
    ConsultKind, ConsultPhase, LlmAttemptRecord, LlmAttemptState,
};
use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::Value;

use super::{err, get_attempt_by_session_conn, invariant};
use crate::AlfonsoCoreStore;

const MAX_ITEMS: i64 = 64;
const MAX_ITEM_BYTES: usize = 8192;
const MAX_REASON_BYTES: usize = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeatRecordTool {
    Claim,
    Finding,
}

impl SeatRecordTool {
    pub fn tool_name(self) -> &'static str {
        match self {
            Self::Claim => "record_claim",
            Self::Finding => "record_finding",
        }
    }

    fn kind(self) -> &'static str {
        match self {
            Self::Claim => "claim",
            Self::Finding => "finding",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SeatRecordInput {
    Record { item_id: String, body_json: String },
    Withdraw { item_id: String, reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SeatRecordRefusal {
    NotCallerAttempt,
    RecordingNotOffered,
    WrongToolForSeat,
    SendNotConfirmed,
    AttemptSettled,
    IdMissing,
    ItemInvalid { field: String },
    ReasonMissing,
    ReasonWithoutWithdraw,
    IdUnknown,
    ItemTooLarge,
    ReasonTooLarge,
    IdCapReached,
}

impl SeatRecordRefusal {
    pub fn code(&self) -> &'static str {
        match self {
            Self::NotCallerAttempt => "not_caller_attempt",
            Self::RecordingNotOffered => "recording_not_offered",
            Self::WrongToolForSeat => "wrong_tool_for_seat",
            Self::SendNotConfirmed => "send_not_confirmed",
            Self::AttemptSettled => "attempt_settled",
            Self::IdMissing => "id_missing",
            Self::ItemInvalid { .. } => "item_invalid",
            Self::ReasonMissing => "reason_missing",
            Self::ReasonWithoutWithdraw => "reason_without_withdraw",
            Self::IdUnknown => "id_unknown",
            Self::ItemTooLarge => "item_too_large",
            Self::ReasonTooLarge => "reason_too_large",
            Self::IdCapReached => "id_cap_reached",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeatRecordAck {
    pub item_id: String,
    pub live_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeatRecordItem {
    pub consult_id: String,
    pub attempt_id: String,
    pub item_id: String,
    pub seq: i64,
    pub kind: SeatRecordTool,
    pub body_json: String,
    pub withdrawn: bool,
    pub reason: Option<String>,
    pub recorded_at: i64,
    pub updated_at: i64,
}

impl AlfonsoCoreStore {
    /// Record on the Fanout attempt bound to the daemon's transcript session.
    /// A continued seat round and a same-model reseat share their session with an
    /// earlier attempt; the lookup takes the session's current attempt, so the
    /// live one records and an answered predecessor cannot refuse it.
    /// `decode` runs after admission while holding the store writer. It must do
    /// only bounded CPU work on the received payload (the normalized item limit
    /// is 8 KiB), with no I/O, locking, or store access. Return the first input
    /// validation refusal, or the compact serialization of the typed item.
    pub fn record_seat_item_by_session(
        &self,
        session: &str,
        tool: SeatRecordTool,
        now_ms: i64,
        decode: impl FnOnce() -> Result<SeatRecordInput, SeatRecordRefusal>,
    ) -> ConsultStoreResult<Result<SeatRecordAck, SeatRecordRefusal>> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let attempt = match admit_recording(&tx, session, tool)? {
                Ok(attempt) => attempt,
                Err(refusal) => return Ok(Err(refusal)),
            };
            let input = match decode() {
                Ok(input) => input,
                Err(refusal) => return Ok(Err(refusal)),
            };
            let outcome = write_item(&tx, &attempt, tool, input, now_ms)?;
            if outcome.is_ok() {
                tx.commit()?;
            }
            Ok(outcome)
        })
        .map_err(err)
    }

    /// Freeze the record before merging it with the seat's reply.
    /// Closing again keeps the first close time.
    pub fn close_seat_record(&self, attempt_id: &str, now_ms: i64) -> ConsultStoreResult<()> {
        self.with_conn(|conn| {
            conn.execute(
                "INSERT INTO seat_record_close (attempt_id,closed_at) VALUES (?1,?2)
                 ON CONFLICT(attempt_id) DO NOTHING",
                params![attempt_id, now_ms],
            )?;
            Ok(())
        })
        .map_err(err)
    }

    /// Return all items, including withdrawn ones, in first-recorded order.
    pub fn list_seat_record_items(
        &self,
        attempt_id: &str,
    ) -> ConsultStoreResult<Vec<SeatRecordItem>> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT consult_id,attempt_id,item_id,seq,kind,body_json,withdrawn,reason,recorded_at,updated_at
                 FROM seat_record_item WHERE attempt_id=?1 ORDER BY seq",
            )?
            .query_map([attempt_id], |row| {
                let kind = match row.get::<_, String>(4)?.as_str() {
                    "claim" => SeatRecordTool::Claim,
                    "finding" => SeatRecordTool::Finding,
                    other => return Err(invariant(format!("unknown seat record kind: {other}"))),
                };
                Ok(SeatRecordItem {
                    consult_id: row.get(0)?,
                    attempt_id: row.get(1)?,
                    item_id: row.get(2)?,
                    seq: row.get(3)?,
                    kind,
                    body_json: row.get(5)?,
                    withdrawn: row.get(6)?,
                    reason: row.get(7)?,
                    recorded_at: row.get(8)?,
                    updated_at: row.get(9)?,
                })
            })?
            .collect()
        })
        .map_err(err)
    }
}

pub(super) fn carry_live_items(
    tx: &Transaction<'_>,
    predecessor_id: &str,
    successor_id: &str,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO seat_record_item
           (consult_id,attempt_id,item_id,seq,kind,body_json,withdrawn,reason,recorded_at,updated_at)
         SELECT consult_id,?2,item_id,seq,kind,body_json,withdrawn,reason,recorded_at,updated_at
         FROM seat_record_item WHERE attempt_id=?1 AND withdrawn=0 ORDER BY seq",
        params![predecessor_id, successor_id],
    )?;
    Ok(())
}

/// Copy the whole record, withdrawals included, to a replacement that takes over
/// the same strike. That replacement continues the same seat attempt after an
/// account limit or a provider wall, so its record must be the one the stopped
/// run left: a withdrawn id stays withdrawn unless the new run records it again.
pub(super) fn carry_all_items(
    tx: &Transaction<'_>,
    predecessor_id: &str,
    replacement_id: &str,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO seat_record_item
           (consult_id,attempt_id,item_id,seq,kind,body_json,withdrawn,reason,recorded_at,updated_at)
         SELECT consult_id,?2,item_id,seq,kind,body_json,withdrawn,reason,recorded_at,updated_at
         FROM seat_record_item WHERE attempt_id=?1 ORDER BY seq",
        params![predecessor_id, replacement_id],
    )?;
    Ok(())
}

fn admit_recording(
    tx: &Transaction<'_>,
    session: &str,
    tool: SeatRecordTool,
) -> rusqlite::Result<Result<LlmAttemptRecord, SeatRecordRefusal>> {
    use SeatRecordRefusal::*;

    let Some(attempt) = get_attempt_by_session_conn(tx, session)? else {
        return Ok(Err(NotCallerAttempt));
    };
    if attempt.phase != ConsultPhase::Fanout {
        return Ok(Err(NotCallerAttempt));
    }
    let kind = tx
        .query_row(
            "SELECT consult_kind FROM consult WHERE consult_id=?1",
            [&attempt.consult_id],
            |row| row.get::<_, String>(0),
        )
        .optional()?;
    let seat_tool = match kind.as_deref().and_then(ConsultKind::parse) {
        Some(ConsultKind::Verdict) => SeatRecordTool::Claim,
        Some(ConsultKind::Spec) => SeatRecordTool::Finding,
        None => return Ok(Err(NotCallerAttempt)),
    };
    let context = attempt
        .registry_context_json
        .as_deref()
        .and_then(|json| serde_json::from_str::<Value>(json).ok());
    let Some(stamp) = context
        .as_ref()
        .and_then(|context| context.get("seat_recording"))
        .and_then(Value::as_str)
    else {
        return Ok(Err(RecordingNotOffered));
    };
    if stamp != tool.tool_name() || seat_tool != tool {
        return Ok(Err(WrongToolForSeat));
    }
    if !matches!(
        attempt.state,
        LlmAttemptState::Prepared | LlmAttemptState::Sent | LlmAttemptState::Canceling
    ) || tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM seat_record_close WHERE attempt_id=?1)",
        [&attempt.attempt_id],
        |row| row.get::<_, bool>(0),
    )? {
        return Ok(Err(AttemptSettled));
    }
    if attempt.state == LlmAttemptState::Prepared {
        return Ok(Err(SendNotConfirmed));
    }
    Ok(Ok(attempt))
}

fn write_item(
    tx: &Transaction<'_>,
    attempt: &LlmAttemptRecord,
    tool: SeatRecordTool,
    input: SeatRecordInput,
    now_ms: i64,
) -> rusqlite::Result<Result<SeatRecordAck, SeatRecordRefusal>> {
    use SeatRecordInput::*;
    use SeatRecordRefusal::*;

    let attempt_id = &attempt.attempt_id;
    let item_id = match &input {
        Record { item_id, .. } | Withdraw { item_id, .. } => item_id,
    };
    if item_id.trim().is_empty() {
        return Ok(Err(IdMissing));
    }
    if matches!(&input, Withdraw { reason, .. } if reason.trim().is_empty()) {
        return Ok(Err(ReasonMissing));
    }
    let seq: Option<i64> = tx
        .query_row(
            "SELECT seq FROM seat_record_item WHERE attempt_id=?1 AND item_id=?2",
            params![attempt_id, item_id],
            |row| row.get(0),
        )
        .optional()?;
    let item_id = match input {
        Record { item_id, body_json } => {
            if body_json.len() > MAX_ITEM_BYTES {
                return Ok(Err(ItemTooLarge));
            }
            let seq = match seq {
                Some(seq) => seq,
                None => {
                    // Copying only live items to a successor can leave gaps in the sequence.
                    let (count, last): (i64, i64) = tx.query_row(
                        "SELECT count(*),coalesce(max(seq),0) FROM seat_record_item WHERE attempt_id=?1",
                        [attempt_id],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )?;
                    if count >= MAX_ITEMS {
                        return Ok(Err(IdCapReached));
                    }
                    last + 1
                }
            };
            tx.execute(
                "INSERT INTO seat_record_item
                   (consult_id,attempt_id,item_id,seq,kind,body_json,withdrawn,reason,recorded_at,updated_at)
                 VALUES (?1,?2,?3,?4,?5,?6,0,NULL,?7,?7)
                 ON CONFLICT(attempt_id,item_id) DO UPDATE SET
                   body_json=excluded.body_json,withdrawn=0,reason=NULL,updated_at=excluded.updated_at",
                params![attempt.consult_id, attempt_id, item_id, seq, tool.kind(), body_json, now_ms],
            )?;
            item_id
        }
        Withdraw { item_id, reason } => {
            if seq.is_none() {
                return Ok(Err(IdUnknown));
            }
            if reason.len() > MAX_REASON_BYTES {
                return Ok(Err(ReasonTooLarge));
            }
            tx.execute(
                "UPDATE seat_record_item SET withdrawn=1,reason=?3,updated_at=?4
                 WHERE attempt_id=?1 AND item_id=?2",
                params![attempt_id, item_id, reason, now_ms],
            )?;
            item_id
        }
    };
    let live_count: i64 = tx.query_row(
        "SELECT count(*) FROM seat_record_item WHERE attempt_id=?1 AND withdrawn=0",
        [attempt_id],
        |row| row.get(0),
    )?;
    Ok(Ok(SeatRecordAck {
        item_id,
        live_count: usize::try_from(live_count).map_err(invariant)?,
    }))
}

#[cfg(test)]
mod tests;
