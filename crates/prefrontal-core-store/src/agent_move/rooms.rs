use rusqlite::{params, Transaction};
use serde_json::Value;

pub(crate) fn is_room(family: &str, source: &Value) -> bool {
    matches!(family, "room_post" | "room_lifecycle" | "room_fold")
        || source.get("room_fold").is_some()
}

pub(crate) fn predicate(alias: &str) -> String {
    format!("({alias}.family IN ('room_post','room_lifecycle','room_fold') OR json_type({alias}.source_json,'$.room_fold') IS NOT NULL)")
}

/// Mark the released origin in the caller's release transaction. Activation
/// of a return cut deletes this marker in the same transaction as adoption.
pub fn record_move_tombstone(
    tx: &Transaction<'_>,
    agent: &str,
    cut: &str,
    destination_machine: &str,
) -> rusqlite::Result<()> {
    record_tombstone(tx, agent, cut, destination_machine, None)
}

pub(super) fn record_tombstone(
    tx: &Transaction<'_>,
    agent: &str,
    cut: &str,
    destination_machine: &str,
    archive_id: Option<&str>,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO agent_move_tombstone(agent_id,cut_id,destination_machine_id,archive_id) VALUES(?1,?2,?3,?4)
        ON CONFLICT(agent_id) DO UPDATE SET cut_id=excluded.cut_id,destination_machine_id=excluded.destination_machine_id,archive_id=excluded.archive_id",
        params![agent, cut, destination_machine, archive_id],
    )?;
    tx.execute(
        "DELETE FROM agent_move_incoming_fence WHERE agent_id=?1",
        [agent],
    )?;
    Ok(())
}

pub(super) fn retire_pending(
    tx: &Transaction<'_>,
    agent: &str,
    now: i64,
) -> rusqlite::Result<usize> {
    let room = predicate("inbox_item");
    tx.execute(
        &format!(
            "UPDATE inbox_item SET state='retired', retired_reason='obsolete', terminal_at_ms=?2
        WHERE target_kind='head' AND target_id=?1 AND state='pending' AND {room}"
        ),
        params![agent, now],
    )
}
