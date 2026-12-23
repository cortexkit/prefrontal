use prefrontal_core::rooms::BoardLaneItemState;
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde::{Deserialize, Serialize};

use super::invalid_enum;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Wait {
    pub reference: Option<String>,
    pub on: String,
    pub since: i64,
    pub declined_by: Option<String>,
    pub declined_at: Option<i64>,
    pub declined_reason: Option<String>,
    pub resolution: Option<String>,
    pub resolution_note: Option<String>,
    pub resolved_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Item {
    pub id: String,
    pub lane_id: String,
    pub position: i64,
    pub text: String,
    pub state: BoardLaneItemState,
    pub eta_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub eta_pushback_count: u32,
    pub follow_up: Option<String>,
    pub note_ref: Option<String>,
    pub changed_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_changed_at: Option<i64>,
    pub owning_flow: Option<String>,
    pub retired_at: Option<i64>,
    pub wait: Option<Wait>,
}

fn is_zero(count: &u32) -> bool {
    *count == 0
}

pub fn put_item(conn: &Connection, agent: &str, item: &Item) -> rusqlite::Result<()> {
    let state = match item.state {
        BoardLaneItemState::Pending => "pending",
        BoardLaneItemState::Active => "active",
        BoardLaneItemState::Done => "done",
        BoardLaneItemState::Blocked => "blocked",
    };
    let wait = item.wait.as_ref();
    let writes = conn.prepare_cached(
        "INSERT INTO board_item (agent, id, lane_id, position, text, state, eta_ms, follow_up,
              note_ref, changed_at, owning_flow, retired_at, wait_ref, wait_on, wait_since,
              wait_declined_by, wait_declined_at, wait_declined_reason, wait_resolution,
               wait_resolution_note, wait_resolved_at, eta_pushback_count, content_changed_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16,
                  ?17, ?18, ?19, ?20, ?21, ?22, ?23)
         ON CONFLICT(agent, id) DO UPDATE SET
              position = excluded.position, text = excluded.text, state = excluded.state,
              eta_ms = excluded.eta_ms, follow_up = excluded.follow_up, note_ref = excluded.note_ref,
              changed_at = excluded.changed_at, owning_flow = excluded.owning_flow,
              retired_at = excluded.retired_at, wait_ref = excluded.wait_ref, wait_on = excluded.wait_on,
              wait_since = excluded.wait_since, wait_declined_by = excluded.wait_declined_by,
              wait_declined_at = excluded.wait_declined_at, wait_declined_reason = excluded.wait_declined_reason,
              wait_resolution = excluded.wait_resolution, wait_resolution_note = excluded.wait_resolution_note,
               wait_resolved_at = excluded.wait_resolved_at,
               eta_pushback_count = excluded.eta_pushback_count,
               content_changed_at = excluded.content_changed_at
         WHERE board_item.lane_id = excluded.lane_id",
    )?.execute(params![
        agent, item.id, item.lane_id, item.position, item.text, state, item.eta_ms, item.follow_up,
        item.note_ref, item.changed_at, item.owning_flow, item.retired_at,
        wait.and_then(|wait| wait.reference.as_deref()),
        wait.map(|wait| wait.on.as_str()),
        wait.map(|wait| wait.since),
        wait.and_then(|wait| wait.declined_by.as_deref()),
        wait.and_then(|wait| wait.declined_at),
        wait.and_then(|wait| wait.declined_reason.as_deref()),
        wait.and_then(|wait| wait.resolution.as_deref()),
        wait.and_then(|wait| wait.resolution_note.as_deref()),
        wait.and_then(|wait| wait.resolved_at),
        item.eta_pushback_count, item.content_changed_at,
    ])?;
    if writes == 0 {
        return Err(rusqlite::Error::QueryReturnedNoRows);
    }
    Ok(())
}

fn item_state(row: &Row<'_>, column: usize) -> rusqlite::Result<BoardLaneItemState> {
    let state: String = row.get(column)?;
    Ok(match state.as_str() {
        "pending" => BoardLaneItemState::Pending,
        "active" => BoardLaneItemState::Active,
        "done" => BoardLaneItemState::Done,
        "blocked" => BoardLaneItemState::Blocked,
        _ => return Err(invalid_enum(column, "item state", &state)),
    })
}

fn item_row(row: &Row<'_>) -> rusqlite::Result<Item> {
    let state = item_state(row, 4)?;
    let wait = if let Some(on) = row.get(12)? {
        Some(Wait {
            reference: row.get(11)?,
            on,
            since: row.get(13)?,
            declined_by: row.get(14)?,
            declined_at: row.get(15)?,
            declined_reason: row.get(16)?,
            resolution: row.get(17)?,
            resolution_note: row.get(18)?,
            resolved_at: row.get(19)?,
        })
    } else {
        None
    };
    Ok(Item {
        id: row.get(0)?,
        lane_id: row.get(1)?,
        position: row.get(2)?,
        text: row.get(3)?,
        state,
        eta_ms: row.get(5)?,
        eta_pushback_count: row.get(20)?,
        follow_up: row.get(6)?,
        note_ref: row.get(7)?,
        changed_at: row.get(8)?,
        content_changed_at: row.get(21)?,
        owning_flow: row.get(9)?,
        retired_at: row.get(10)?,
        wait,
    })
}

const ITEM_COLUMNS: &str = "id, lane_id, position, text, state, eta_ms, follow_up, note_ref,
    changed_at, owning_flow, retired_at, wait_ref, wait_on, wait_since, wait_declined_by,
    wait_declined_at, wait_declined_reason, wait_resolution, wait_resolution_note, wait_resolved_at,
    eta_pushback_count, content_changed_at";

pub fn get_item(conn: &Connection, agent: &str, id: &str) -> rusqlite::Result<Option<Item>> {
    conn.prepare_cached(&format!(
        "SELECT {ITEM_COLUMNS} FROM board_item WHERE agent = ?1 AND id = ?2"
    ))?
    .query_row(params![agent, id], item_row)
    .optional()
}

/// Resolve the target of an item wait, including items on retired lanes.
pub fn resolve_item(conn: &Connection, target: &str) -> rusqlite::Result<Option<Item>> {
    let Some((agent, id)) = super::item_wait_parts(target) else {
        return Ok(None);
    };
    if !crate::residence_session::board_resides_locally(conn, agent)? {
        return Ok(None);
    }
    get_item(conn, agent, id)
}

pub fn list_items(conn: &Connection, agent: &str, lane: &str) -> rusqlite::Result<Vec<Item>> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {ITEM_COLUMNS} FROM board_item
         WHERE agent = ?1 AND lane_id = ?2 ORDER BY position, id"
    ))?;
    let rows = stmt.query_map(params![agent, lane], item_row)?;
    rows.collect()
}

pub(crate) fn list_live_items(
    conn: &Connection,
    agent: &str,
    lane: &str,
) -> rusqlite::Result<Vec<Item>> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {ITEM_COLUMNS} FROM board_item
         WHERE agent = ?1 AND lane_id = ?2 AND retired_at IS NULL ORDER BY position, id"
    ))?;
    let rows = stmt.query_map(params![agent, lane], item_row)?;
    rows.collect()
}

/// A fleet count needs only the state and, for blocked items, a wait reference.
pub(crate) fn list_live_item_summary_inputs(
    conn: &Connection,
    agent: &str,
    lane: &str,
) -> rusqlite::Result<Vec<(BoardLaneItemState, Option<String>)>> {
    let mut stmt = conn.prepare_cached(
        "SELECT state, CASE WHEN state = 'blocked' AND wait_on IS NOT NULL THEN wait_ref END
         FROM board_item WHERE agent = ?1 AND lane_id = ?2 AND retired_at IS NULL",
    )?;
    let rows = stmt.query_map(params![agent, lane], |row| {
        Ok((item_state(row, 0)?, row.get(1)?))
    })?;
    rows.collect()
}

/// A local same-owner wait can follow an unretired blocked item even if its lane is retired.
pub(crate) fn local_blocked_wait_ref(
    conn: &Connection,
    agent: &str,
    target: &str,
) -> rusqlite::Result<Option<String>> {
    let Some((owner, id)) = super::item_wait_parts(target).filter(|(owner, _)| *owner == agent)
    else {
        return Ok(None);
    };
    conn.prepare_cached(
        "SELECT wait_ref FROM board_item
         WHERE agent = ?1 AND id = ?2 AND retired_at IS NULL AND state = 'blocked' AND wait_on IS NOT NULL",
    )?
    .query_row(params![owner, id], |row| row.get::<_, Option<String>>(0))
    .optional()
    .map(Option::flatten)
}
