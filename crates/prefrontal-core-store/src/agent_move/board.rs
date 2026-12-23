use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde_json::Value;

use super::membership::{Row, Table};
use super::PrepareSource;

// Parent rows precede children on apply; release visits them in reverse.
pub(super) const TABLES: &[Table] = &[
    Table::all("board", "agent"),
    Table::all("board_seen", "agent"),
    Table::all("board_block", "agent,block_id"),
    Table::all("board_lane", "agent,id"),
    Table::all("board_item", "agent,id"),
    Table::all("board_reserved_id", "agent,id"),
    Table::all("board_lane_attachment", "agent,lane_id,position"),
    Table::all("board_held_post", "agent,op_seq"),
    Table::all("board_request_receipt", "agent,send_id"),
    Table::all(
        "board_cutover_identity",
        "agent,room_id,block_id,legacy_key,ordinal",
    ),
    Table::all("board_change_log", "agent,seq,ordinal"),
];

pub(super) fn unfinished_history(
    conn: &Connection,
    agent: &str,
) -> rusqlite::Result<Option<PrepareSource>> {
    // The prepare transaction holds the writer lock through the freeze. Once
    // all rooms are verified, the history worker has no more rows to append.
    if !crate::board_history::schema_installed(conn)? {
        let has_rooms = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM board_cutover_room WHERE agent=?1)",
            [agent],
            |r| r.get::<_, bool>(0),
        )?;
        return Ok(has_rooms.then_some(PrepareSource::BoardHistoryPending));
    }
    conn.prepare_cached(
        "SELECT r.room_id, h.status FROM board_cutover_room r
         LEFT JOIN board_history_room h USING (room_id)
         WHERE r.agent=?1 AND h.status IS NOT 'verified'
         ORDER BY h.status IS NOT 'opaque', r.room_id LIMIT 1",
    )?
    .query_row([agent], |r| {
        let status: Option<String> = r.get(1)?;
        Ok(if status.as_deref() == Some("opaque") {
            PrepareSource::BoardHistoryOpaque(r.get(0)?)
        } else {
            PrepareSource::BoardHistoryPending
        })
    })
    .optional()
}

pub(super) fn is_table(table: &str) -> bool {
    TABLES.iter().any(|spec| spec.name == table)
}

pub(super) fn parent(table: &str) -> Option<(&'static str, &'static str)> {
    match table {
        "board_item" | "board_lane_attachment" => Some(("board_lane", "agent,lane_id")),
        "board_seen"
        | "board_block"
        | "board_lane"
        | "board_reserved_id"
        | "board_held_post"
        | "board_request_receipt"
        | "board_cutover_identity" => Some(("board", "agent")),
        _ => None,
    }
}

pub(super) fn alternate_key(table: &str, row: &Row) -> Option<(&'static str, &'static str)> {
    match table {
        "board_block"
            if row.get("lane").and_then(Value::as_str) == Some("status")
                && row.get("kind").and_then(Value::as_str) == Some("status")
                && row.get("retired_at").is_some_and(Value::is_null) =>
        {
            Some((
                "agent",
                " AND lane='status' AND kind='status' AND retired_at IS NULL",
            ))
        }
        "board_reserved_id" if row.get("occurrence_key").is_some_and(|key| !key.is_null()) => {
            Some(("agent,occurrence_key", ""))
        }
        "board_cutover_identity" => Some(("agent,assigned_id", "")),
        "board_change_log" => Some(("agent,seq,subject_kind,subject_id", "")),
        _ => None,
    }
}

pub(super) fn exclusive_key(table: &str) -> Option<(&'static str, &'static str)> {
    match table {
        "board_lane" => Some(("board_block", "agent,id")),
        "board_block" => Some(("board_lane", "agent,block_id")),
        "board_item" => Some(("board_reserved_id", "agent,id")),
        "board_reserved_id" => Some(("board_item", "agent,id")),
        _ => None,
    }
}

pub(super) fn kept_child(c: &Connection, table: &str, row: &Row) -> rusqlite::Result<bool> {
    let agent = row.get("agent").and_then(Value::as_str);
    for child in TABLES {
        let Some((parent, columns)) = self::parent(child.name) else {
            continue;
        };
        if parent != table {
            continue;
        }
        let exists = if columns == "agent" {
            c.query_row(
                &format!("SELECT EXISTS(SELECT 1 FROM {} WHERE agent=?1)", child.name),
                [agent],
                |r| r.get::<_, bool>(0),
            )?
        } else {
            c.query_row(
                &format!(
                    "SELECT EXISTS(SELECT 1 FROM {} WHERE agent=?1 AND lane_id=?2)",
                    child.name
                ),
                params![agent, row["id"].as_str()],
                |r| r.get::<_, bool>(0),
            )?
        };
        if exists {
            return Ok(true);
        }
    }
    if table == "board" {
        // Retained history still needs the board's operation sequence.
        return c.query_row(
            "SELECT EXISTS(SELECT 1 FROM board_change_log WHERE agent=?1)",
            [agent],
            |r| r.get(0),
        );
    }
    Ok(false)
}

pub(super) fn history_release(
    tx: &Transaction<'_>,
    agent: &str,
    cut: &str,
    releasing: bool,
) -> rusqlite::Result<()> {
    if releasing {
        tx.execute(
            "INSERT INTO agent_move_board_release VALUES (?1,?2)",
            params![agent, cut],
        )?;
    } else {
        tx.execute(
            "DELETE FROM agent_move_board_release WHERE agent=?1 AND cut_id=?2",
            params![agent, cut],
        )?;
    }
    Ok(())
}
