//! Records keyed by agent, independent of its current session or any room.

mod changes;
mod ids;
mod item_wait;
mod items;

pub use changes::*;
pub use ids::*;
pub(crate) use item_wait::*;
pub use items::*;

use prefrontal_core::rooms::BoardLane;
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Board {
    pub op_seq: i64,
    pub turn_final_questions_without_ask: i64,
    pub nudges: i64,
    pub stale_chip_shown: i64,
    pub status_truncations: i64,
    pub health_present: bool,
}

pub fn get_board(conn: &Connection, agent: &str) -> rusqlite::Result<Option<Board>> {
    conn.query_row(
        "SELECT op_seq, turn_final_questions_without_ask, nudges, stale_chip_shown,
                status_truncations, health_present FROM board WHERE agent = ?1",
        [agent],
        |row| {
            Ok(Board {
                op_seq: row.get(0)?,
                turn_final_questions_without_ask: row.get(1)?,
                nudges: row.get(2)?,
                stale_chip_shown: row.get(3)?,
                status_truncations: row.get(4)?,
                health_present: row.get(5)?,
            })
        },
    )
    .optional()
}

pub fn put_board(conn: &Connection, agent: &str, board: &Board) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO board (agent, op_seq, turn_final_questions_without_ask, nudges,
                            stale_chip_shown, status_truncations, health_present)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(agent) DO UPDATE SET op_seq = excluded.op_seq,
             turn_final_questions_without_ask = excluded.turn_final_questions_without_ask,
             nudges = excluded.nudges, stale_chip_shown = excluded.stale_chip_shown,
             status_truncations = excluded.status_truncations, health_present = excluded.health_present",
        params![
            agent,
            board.op_seq,
            board.turn_final_questions_without_ask,
            board.nudges,
            board.stale_chip_shown,
            board.status_truncations,
            board.health_present,
        ],
    )?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Block {
    pub block_id: String,
    pub lane: BoardLane,
    pub kind: String,
    /// Opaque JSON text. Reading or writing the row does not normalize the payload.
    pub props: String,
    pub rev: i64,
    pub updated_at: i64,
    pub last_seq: i64,
    pub retired_at: Option<i64>,
}

pub fn put_block(conn: &Connection, agent: &str, block: &Block) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO board_block (agent, block_id, lane, kind, props, rev, updated_at, last_seq, retired_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
         ON CONFLICT(agent, block_id) DO UPDATE SET lane = excluded.lane, kind = excluded.kind,
             props = excluded.props, rev = excluded.rev, updated_at = excluded.updated_at,
             last_seq = excluded.last_seq, retired_at = excluded.retired_at",
        params![
            agent,
            block.block_id,
            block.lane.as_str(),
            block.kind,
            block.props,
            block.rev,
            block.updated_at,
            block.last_seq,
            block.retired_at,
        ],
    )?;
    Ok(())
}

fn block_row(row: &Row<'_>) -> rusqlite::Result<Block> {
    let lane: String = row.get(1)?;
    Ok(Block {
        block_id: row.get(0)?,
        lane: BoardLane::parse(&lane).ok_or_else(|| invalid_enum(1, "block lane", &lane))?,
        kind: row.get(2)?,
        props: row.get(3)?,
        rev: row.get(4)?,
        updated_at: row.get(5)?,
        last_seq: row.get(6)?,
        retired_at: row.get(7)?,
    })
}

pub fn get_block(conn: &Connection, agent: &str, id: &str) -> rusqlite::Result<Option<Block>> {
    conn.query_row(
        "SELECT block_id, lane, kind, props, rev, updated_at, last_seq, retired_at
           FROM board_block WHERE agent = ?1 AND block_id = ?2",
        params![agent, id],
        block_row,
    )
    .optional()
}

pub fn list_blocks(conn: &Connection, agent: &str) -> rusqlite::Result<Vec<Block>> {
    let mut stmt = conn.prepare_cached(
        "SELECT block_id, lane, kind, props, rev, updated_at, last_seq, retired_at
           FROM board_block WHERE agent = ?1 ORDER BY last_seq, block_id",
    )?;
    let rows = stmt.query_map([agent], block_row)?;
    rows.collect()
}

pub(crate) fn list_live_blocks(conn: &Connection, agent: &str) -> rusqlite::Result<Vec<Block>> {
    let mut stmt = conn.prepare_cached(
        "SELECT block_id, lane, kind, props, rev, updated_at, last_seq, retired_at
           FROM board_block WHERE agent = ?1 AND retired_at IS NULL ORDER BY last_seq, block_id",
    )?;
    let rows = stmt.query_map([agent], block_row)?;
    rows.collect()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lane {
    pub id: String,
    pub title: String,
    pub status: String,
    pub rev: i64,
    pub position: i64,
    pub updated_at: i64,
    pub last_seq: i64,
    pub owning_flow: Option<String>,
    pub retired_at: Option<i64>,
}

pub fn put_lane(conn: &Connection, agent: &str, lane: &Lane) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO board_lane (agent, id, title, status, rev, position, updated_at, last_seq, owning_flow, retired_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
         ON CONFLICT(agent, id) DO UPDATE SET title = excluded.title, status = excluded.status,
             rev = excluded.rev, position = excluded.position, updated_at = excluded.updated_at,
             last_seq = excluded.last_seq, owning_flow = excluded.owning_flow, retired_at = excluded.retired_at",
        params![
            agent,
            lane.id,
            lane.title,
            lane.status,
            lane.rev,
            lane.position,
            lane.updated_at,
            lane.last_seq,
            lane.owning_flow,
            lane.retired_at,
        ],
    )?;
    Ok(())
}

fn lane_row(row: &Row<'_>) -> rusqlite::Result<Lane> {
    Ok(Lane {
        id: row.get(0)?,
        title: row.get(1)?,
        status: row.get(2)?,
        rev: row.get(3)?,
        position: row.get(4)?,
        updated_at: row.get(5)?,
        last_seq: row.get(6)?,
        owning_flow: row.get(7)?,
        retired_at: row.get(8)?,
    })
}

pub fn get_lane(conn: &Connection, agent: &str, id: &str) -> rusqlite::Result<Option<Lane>> {
    conn.query_row(
        "SELECT id, title, status, rev, position, updated_at, last_seq, owning_flow, retired_at
           FROM board_lane WHERE agent = ?1 AND id = ?2",
        params![agent, id],
        lane_row,
    )
    .optional()
}

pub fn list_lanes(conn: &Connection, agent: &str) -> rusqlite::Result<Vec<Lane>> {
    let mut stmt = conn.prepare_cached(
        "SELECT id, title, status, rev, position, updated_at, last_seq, owning_flow, retired_at
           FROM board_lane WHERE agent = ?1 ORDER BY position, id",
    )?;
    let rows = stmt.query_map([agent], lane_row)?;
    rows.collect()
}

pub(crate) const LIVE_LANES_SQL: &str =
    "SELECT id, title, status, rev, position, updated_at, last_seq, owning_flow, retired_at
     FROM board_lane WHERE agent = ?1 AND retired_at IS NULL ORDER BY position, id";

pub(crate) fn list_live_lanes(conn: &Connection, agent: &str) -> rusqlite::Result<Vec<Lane>> {
    let mut stmt = conn.prepare_cached(LIVE_LANES_SQL)?;
    let rows = stmt.query_map([agent], lane_row)?;
    rows.collect()
}

pub fn list_attachments(
    conn: &Connection,
    agent: &str,
    lane: &str,
) -> rusqlite::Result<Vec<String>> {
    let mut stmt = conn.prepare_cached(
        "SELECT attachment_id FROM board_lane_attachment
         WHERE agent = ?1 AND lane_id = ?2 ORDER BY position",
    )?;
    let rows = stmt.query_map(params![agent, lane], |row| row.get(0))?;
    rows.collect()
}

/// Replace ordered attachment ids within the caller's lane write transaction.
pub fn replace_attachments(
    conn: &Connection,
    agent: &str,
    lane: &str,
    ids: &[String],
) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM board_lane_attachment WHERE agent = ?1 AND lane_id = ?2",
        params![agent, lane],
    )?;
    let mut stmt = conn.prepare_cached(
        "INSERT INTO board_lane_attachment (agent, lane_id, position, attachment_id)
         VALUES (?1, ?2, ?3, ?4)",
    )?;
    for (position, id) in ids.iter().enumerate() {
        stmt.execute(params![agent, lane, crate::sql_int::bind(position)?, id])?;
    }
    Ok(())
}

fn invalid_enum(column: usize, field: &str, value: &str) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(
        column,
        rusqlite::types::Type::Text,
        format!("unknown {field}: {value}").into(),
    )
}

#[cfg(test)]
mod tests;
