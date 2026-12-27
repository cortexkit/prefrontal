//! Waits on an ask that the board's owner can't open.

use super::*;
use prefrontal_core::ask::types::AskRecipientKind;

/// Prepares a wait that the request supplies, and refuses a new one on an open question
/// to the person that another Fonso filed: its end would never reach this owner. A wait
/// that the board already holds stays, so a lane can be sent again as it is.
pub(super) fn prepare(op: &WriteOp<'_>, wait: &mut LaneWaitInput) -> rusqlite::Result<()> {
    label_board_wait(op.conn, wait)?;
    let reference = wait.r#ref.as_deref().unwrap_or_default();
    let Some(id) = reference.strip_prefix("ask:") else {
        return Ok(());
    };
    let Some(ask) = crate::ask::get_ask_conn(op.conn, id)? else {
        return Ok(());
    };
    if ask.recipient_kind != AskRecipientKind::User
        || lane_ref::ask(op.conn, id)?.state != BoardLaneRefState::Pending
        || crate::ask::ask_visible_to_head(op.conn, id, &op.owner.session_id, op.agent)?
            != Some(false)
        || blocked_item(op.conn, op.agent, reference)?.is_some()
    {
        return Ok(());
    }
    let filer: Option<String> = op.conn.query_row(
        "SELECT asker_agent_id FROM ask_requests WHERE request_id=?1",
        [id],
        |row| row.get(0),
    )?;
    // A worker of this owner filed it, so nobody else can be named to wait on.
    if filer.as_deref() == Some(op.agent) {
        return Ok(());
    }
    let instead = match filer {
        Some(filer) => {
            let name = agent_label(op.conn, &filer)?;
            match blocked_item(op.conn, &filer, reference)? {
                Some((item, text)) => format!(
                    "{name} filed it and has an item that waits for the answer: wait on item:{filer}/{item} ({text:?}) instead"
                ),
                None => format!(
                    "{name} filed it: wait on peer:{filer} instead, and tell {name} what you need from the answer"
                ),
            }
        }
        None => "Wait on what comes after the answer instead".to_owned(),
    };
    sql_bail(
        RoomStoreErrorCode::Validation,
        format!("you can't open {reference}, so its answer would never end your wait. {instead}."),
    )
}

/// The agent's open item that waits on `reference`.
fn blocked_item(
    conn: &Connection,
    agent: &str,
    reference: &str,
) -> rusqlite::Result<Option<(String, String)>> {
    conn.query_row(
        "SELECT id, text FROM board_item WHERE agent=?1 AND wait_ref=?2
           AND state='blocked' AND retired_at IS NULL AND wait_resolution IS NULL LIMIT 1",
        params![agent, reference],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .optional()
}
