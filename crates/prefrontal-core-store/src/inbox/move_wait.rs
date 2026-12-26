use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde_json::json;

use super::{InboxContext, InboxItem, InboxTarget};
use crate::runner_head::move_wait::MoveWaitEnd;

pub const FAMILY: &str = "runner_head_move_wait";
pub const TEXT: &str = "Your last turn was waiting for its plan's usage limit to reset when the person started to move you, so it was ended. Its work isn't finished: pick it up where it stopped.";
pub const DELAY_MS: u64 = 120_000;

pub(crate) fn file(
    tx: &Transaction<'_>,
    agent: &str,
    record: &MoveWaitEnd,
    now: i64,
) -> rusqlite::Result<()> {
    if superseded(tx, agent, record.requested_at_ms)? {
        return Ok(());
    }
    let key = format!("move-wait:{}:{}", record.native_session, record.run_id);
    let mut notice = Notice::new(key, Content::text(TEXT), Attention::Wake);
    // The computer-move preflight runs before prepare can freeze the inbox.
    notice.deliver_after_ms = Some((now.max(0) as u64).saturating_add(DELAY_MS));
    let context = InboxContext::core(FAMILY, Attention::Wake)
        .with_source(json!({"requested_at_ms": record.requested_at_ms}), false);
    super::item::insert_tx(
        tx,
        &context,
        &InboxTarget::Head(agent.into()),
        &notice,
        &[],
        now,
    )?
    .map_err(|refusal| {
        rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::other(format!(
            "move continuation refused: {refusal:?}"
        ))))
    })?;
    Ok(())
}

fn superseded(c: &Connection, agent: &str, requested_at: i64) -> rusqlite::Result<bool> {
    Ok(c.query_row(
        "SELECT coalesce(last_completed_turn_ms > ?2,0)
         FROM runner_head_observation WHERE agent_id=?1",
        params![agent, requested_at],
        |r| r.get(0),
    )
    .optional()?
    .unwrap_or(false))
}

pub(super) fn current(c: &Connection, item: &InboxItem) -> rusqlite::Result<bool> {
    let (InboxTarget::Head(agent), Some(requested_at)) =
        (&item.target, item.source["requested_at_ms"].as_i64())
    else {
        return Ok(false);
    };
    Ok(!superseded(c, agent, requested_at)?)
}
