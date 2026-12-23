//! Retention for held results after the inbox confirms landing or retirement.

use cortexkit_role_agent_inbox::post::{Content, Notice};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::{json, Value};

use crate::relay_record::retention::result_stub;

pub(super) fn prepare_item(
    conn: &Connection,
    id: &str,
    family: &str,
    source: &Value,
    notice: &Notice,
) -> rusqlite::Result<()> {
    if family != super::adopt_e::EXTERNAL_EVENT || source.get("result").is_none() {
        return Ok(());
    }
    let result = &source["result"];
    let outcome = result["outcome"]
        .as_str()
        .or(source["kind"].as_str())
        .unwrap_or("result");
    let mut stub: Value =
        serde_json::from_str(&result_stub(outcome, result, result.to_string().len()))
            .expect("result metadata is JSON");
    let mut source_stub = source.clone();
    source_stub["result"] = stub.clone();
    source_stub["full_text"] = json!("result no longer held");
    source_stub["notice_original_bytes"] = json!(serde_json::to_string(notice).unwrap().len());
    stub["original_bytes"] = json!(source.to_string().len());
    source_stub
        .as_object_mut()
        .expect("external event source is an object")
        .extend(stub.as_object().unwrap().clone());
    let mut notice_stub = notice.clone();
    match &mut notice_stub.content {
        Content::Text(text) => text.text = "result no longer held".into(),
        Content::Template(content) => {
            content.template.slots.clear();
            content
                .template
                .slots
                .insert("text".into(), json!("result no longer held"));
        }
    }
    conn.execute(
        "UPDATE inbox_item SET result_source_stub_json=?2,result_notice_stub_json=?3 WHERE item_id=?1",
        params![id, source_stub.to_string(), serde_json::to_string(&notice_stub).unwrap()],
    )?;
    Ok(())
}

pub(crate) const ITEM_CANDIDATE: &str =
    "SELECT item_id FROM inbox_item INDEXED BY inbox_held_result_retention_idx
     WHERE state IN ('landed','retired','delivered_remote') AND body_cleared=0 AND result_source_stub_json IS NOT NULL
      AND terminal_at_ms<=?1 ORDER BY terminal_at_ms,item_id LIMIT 1";

/// Clear both representations together; the intake identity remains available
/// for provider redelivery dedupe even after its result body has gone.
pub(crate) fn sweep_item(conn: &Connection, cutoff: i64) -> rusqlite::Result<usize> {
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let id: Option<String> = tx
        .query_row(ITEM_CANDIDATE, [cutoff], |r| r.get(0))
        .optional()?;
    let Some(id) = id else {
        return Ok(0);
    };
    tx.execute(
        "UPDATE relay_late_intake SET entry_json=entry_stub_json,body_cleared=1
        WHERE inbox_item_id=?1 AND entry_stub_json IS NOT NULL AND body_cleared=0",
        [&id],
    )?;
    let changed = tx.execute("UPDATE inbox_item SET source_json=result_source_stub_json,notice_json=result_notice_stub_json,body_cleared=1 WHERE item_id=?1", [&id])?;
    tx.commit()?;
    Ok(changed)
}

pub(super) fn prepare_attempt(
    conn: &Connection,
    id: &str,
    bytes: usize,
    wire_bytes: usize,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE inbox_attempt SET held_result=1,body_stub_json=?2
        WHERE attempt_id=?1 AND EXISTS(
            SELECT 1 FROM inbox_attempt_member m JOIN inbox_item i ON i.item_id=m.item_id
            WHERE m.attempt_id=?1 AND m.kept=1 AND i.result_source_stub_json IS NOT NULL)",
        params![
            id,
            json!({"original_bytes":bytes,"wire_original_bytes":wire_bytes,"body_cleared":true})
                .to_string()
        ],
    )?;
    Ok(())
}

// A settled phase can still own unconfirmed members. Every body member and
// every uncertainty notice in the composition must be terminal, not just the
// held result. Old abandoned sends wait for their returned items to settle too.
pub(crate) const ATTEMPT_CANDIDATE: &str = "SELECT a.attempt_id FROM inbox_attempt a INDEXED BY inbox_attempt_held_retention_idx
    WHERE a.held_result=1 AND a.body_cleared=0 AND a.phase IN ('settled','abandoned')
      AND a.settled_at_ms<=?1
      AND NOT EXISTS(SELECT 1 FROM inbox_attempt_member m JOIN inbox_item i ON i.item_id=m.item_id
          WHERE m.attempt_id=a.attempt_id AND m.kept=1
            AND (i.state NOT IN ('landed','retired') OR i.terminal_at_ms IS NULL OR i.terminal_at_ms>?1))
      AND NOT EXISTS(SELECT 1 FROM inbox_attempt_notice n JOIN inbox_item i ON i.item_id=n.item_id
          WHERE n.attempt_id=a.attempt_id
            AND (i.state NOT IN ('landed','retired') OR i.terminal_at_ms IS NULL OR i.terminal_at_ms>?1))
      AND NOT EXISTS(SELECT 1 FROM effect_intent e WHERE e.effect_id=a.attempt_id
          AND (e.effect_type!='prompt_session' OR e.status NOT IN ('completed','terminal','superseded','not_sent')
               OR e.settled_at IS NULL OR e.settled_at>?1))
    ORDER BY a.settled_at_ms,a.attempt_id LIMIT 1";

pub(crate) fn sweep_attempt(conn: &Connection, cutoff: i64) -> rusqlite::Result<usize> {
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let id: Option<String> = tx
        .query_row(ATTEMPT_CANDIDATE, [cutoff], |r| r.get(0))
        .optional()?;
    let Some(id) = id else {
        return Ok(0);
    };
    // Ordinary notices keep their item bodies and room-fold snapshots. Review
    // notices instead depend on review tables: after landing they need no
    // recovery body, and deleting a review must not be defeated by retaining a
    // frozen send or adding a new snapshot of its deleted content.
    tx.execute("UPDATE effect_intent SET payload_json=json_set(body_stub_json,'$.outcome',status,'$.error_code',error_code),
        host_effect_params_json=NULL,body_cleared=1 WHERE effect_id=?1 AND body_stub_json IS NOT NULL", [&id])?;
    let changed = tx.execute(
        "UPDATE inbox_attempt SET bytes=NULL,wire_request_json=NULL,wake_record=NULL,body_cleared=1,
        body_stub_json=json_set(body_stub_json,'$.outcome',phase) WHERE attempt_id=?1",
        [&id],
    )?;
    tx.commit()?;
    Ok(changed)
}

pub(crate) fn sweep_unfiled_intake(conn: &Connection, cutoff: i64) -> rusqlite::Result<usize> {
    // Unmatched entries for a known, already-delivered call and entries arriving
    // after cancellation have no inbox item. Only confirmed relay delivery or
    // retirement releases them; unknown calls and unconfirmed withdrawals stay.
    conn.execute("UPDATE relay_late_intake SET entry_json=entry_stub_json,body_cleared=1 WHERE id=(
        SELECT i.id FROM relay_late_intake i INDEXED BY relay_late_intake_unfiled_retention_idx
        JOIN relay_record r ON r.id=i.relay_record_id
        WHERE i.inbox_item_id IS NULL AND i.relay_record_id IS NOT NULL AND i.body_cleared=0 AND i.entry_stub_json IS NOT NULL
          AND ((r.delivered=1 AND r.open=0 AND r.cancel_reason IS NULL) OR r.result_retired_at IS NOT NULL)
          AND (CASE WHEN r.cancel_reason IS NOT NULL THEN r.result_retired_at
               ELSE COALESCE(r.result_delivered_at,r.result_retired_at) END)<=?1 ORDER BY i.id LIMIT 1)", [cutoff])
}

#[cfg(test)]
mod tests;
