use prefrontal_core::rooms::BoardLane;
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::board_boot::source::{legacy_option, LanePayload};
use crate::board_manifest::{Disposition, RoomManifest};
use crate::board_records::{Actor, Block};

const EVENT_COLUMNS: &str = "seq, kind, lane, body_json, created_at,
    author_kind, author_harness, author_session_id";
// Match the predicate of room_events_block_lineage_idx, including its JSON guards.
const HAS_BLOCK: &str = "kind = 'block_post' AND json_valid(body_json)
    AND json_type(body_json, '$.blockId') = 'text'";

pub(super) struct Event {
    pub seq: i64,
    pub kind: String,
    pub lane: Option<String>,
    body: String,
    pub at: i64,
    actor: Actor,
}

fn event_row(row: &Row<'_>) -> rusqlite::Result<Event> {
    Ok(Event {
        seq: row.get(0)?,
        kind: row.get(1)?,
        lane: row.get(2)?,
        body: row.get(3)?,
        at: row.get(4)?,
        actor: Actor::Legacy {
            author_kind: row.get(5)?,
            author_harness: row.get(6)?,
            author_session_id: row.get(7)?,
        },
    })
}

pub(super) fn block_ids(
    conn: &Connection,
    room: &str,
    cutoff: i64,
) -> rusqlite::Result<Vec<String>> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT DISTINCT json_extract(body_json, '$.blockId') FROM room_events
         WHERE room_id = ?1 AND seq <= ?2 AND {HAS_BLOCK}
           AND json_extract(body_json, '$.blockId') > '' ORDER BY 1"
    ))?;
    let rows = stmt.query_map(params![room, cutoff], |row| row.get(0))?;
    rows.collect()
}

pub(super) fn block_events(
    conn: &Connection,
    room: &str,
    id: &str,
    cutoff: i64,
) -> rusqlite::Result<Vec<Event>> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {EVENT_COLUMNS} FROM room_events WHERE room_id = ?1
           AND json_extract(body_json, '$.blockId') = ?2 AND seq <= ?3 AND {HAS_BLOCK}
         ORDER BY seq"
    ))?;
    let rows = stmt.query_map(params![room, id, cutoff], event_row)?;
    rows.collect()
}

pub(super) fn previous(
    conn: &Connection,
    room: &str,
    manifest: &RoomManifest,
    id: &str,
    before: i64,
) -> rusqlite::Result<Option<Revision>> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {EVENT_COLUMNS} FROM room_events WHERE room_id = ?1
           AND json_extract(body_json, '$.blockId') = ?2 AND seq < ?3 AND {HAS_BLOCK}
         ORDER BY seq DESC"
    ))?;
    let mut rows = stmt.query(params![room, id, before])?;
    while let Some(row) = rows.next()? {
        let event = event_row(row)?;
        if let Some(body) = event.body().filter(|body| event.eligible(manifest, body)) {
            return Ok(Some(event.revision(&body).ok_or_else(|| {
                super::failure(format!(
                    "opaque previous revision in room {room:?} at seq {}",
                    event.seq
                ))
            })?));
        }
    }
    Ok(None)
}

pub(super) fn page(
    conn: &Connection,
    room: &str,
    cutoff: i64,
    after: i64,
) -> rusqlite::Result<Vec<Event>> {
    const SOURCE_PAGE_ROWS: usize = 128;
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {EVENT_COLUMNS} FROM room_events WHERE room_id = +?1 AND seq > ?2 AND seq <= ?3
         ORDER BY seq LIMIT +?4"
    ))?;
    let rows = stmt.query_map(
        params![room, after, cutoff, crate::sql_int::bind(SOURCE_PAGE_ROWS)?],
        event_row,
    )?;
    rows.collect()
}

pub(super) fn last_converted(conn: &Connection, room: &str) -> rusqlite::Result<i64> {
    Ok(conn
        .prepare_cached(
            "SELECT seq FROM board_history_ledger WHERE room_id = ?1 ORDER BY seq DESC LIMIT 1",
        )?
        .query_row([room], |row| row.get(0))
        .optional()?
        .unwrap_or(0))
}

pub(super) fn live_tips(
    conn: &Connection,
    room: &str,
    after: i64,
    cutoff: i64,
) -> rusqlite::Result<Vec<Event>> {
    let mut stmt = conn.prepare_cached(
        "SELECT e.seq, e.kind, e.lane, e.body_json, e.created_at,
                e.author_kind, e.author_harness, e.author_session_id
         FROM board_live_blocks AS b CROSS JOIN room_events AS e
           ON e.room_id = b.room_id AND e.seq = b.last_event_seq
         WHERE b.room_id = ?1 AND b.retired = 0 AND e.seq > ?2 AND e.seq <= ?3
         ORDER BY e.seq LIMIT 128",
    )?;
    let rows = stmt.query_map(params![room, after, cutoff], event_row)?;
    rows.collect()
}

#[derive(Deserialize)]
pub(super) struct Body<'a> {
    #[serde(default, rename = "blockId", deserialize_with = "legacy_option")]
    id: Option<String>,
    #[serde(default, deserialize_with = "present_kind")]
    kind: Option<Option<String>>,
    #[serde(default, rename = "blockType", deserialize_with = "legacy_option")]
    block_type: Option<String>,
    #[serde(default, deserialize_with = "legacy_option")]
    rev: Option<i64>,
    #[serde(borrow, default)]
    props: Option<&'a RawValue>,
    #[serde(default, deserialize_with = "legacy_option")]
    retired: Option<bool>,
    #[serde(default, deserialize_with = "legacy_option")]
    supersedes: Option<i64>,
    #[serde(default, rename = "sendId", deserialize_with = "legacy_option")]
    send_id: Option<String>,
}

fn present_kind<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Option<String>>, D::Error> {
    legacy_option(deserializer).map(Some)
}

impl Body<'_> {
    pub(super) fn id(&self) -> Option<&str> {
        self.id.as_deref().filter(|id| !id.is_empty())
    }

    pub(super) fn kind(&self) -> Option<&str> {
        self.kind
            .as_ref()
            .unwrap_or(&self.block_type)
            .as_deref()
            .filter(|kind| !kind.is_empty())
    }
}

#[derive(Deserialize)]
struct Producer {
    #[serde(default, deserialize_with = "legacy_option")]
    producer: Option<String>,
}

pub(super) struct Revision {
    pub block: Block,
    pub lane: Option<LanePayload>,
    pub supersedes: Option<i64>,
}

impl Event {
    pub fn body(&self) -> Option<Body<'_>> {
        (self.kind == "block_post")
            .then(|| serde_json::from_str(&self.body).ok())
            .flatten()
    }

    pub fn eligible(&self, manifest: &RoomManifest, body: &Body<'_>) -> bool {
        body.id().is_some()
            && manifest.inventory.iter().any(|entry| {
                entry.disposition == Disposition::Converted
                    && entry.event_kind == self.kind
                    && entry.lane == self.lane
                    && entry.block_kind.as_deref() == body.kind()
            })
    }

    pub fn revision(&self, body: &Body<'_>) -> Option<Revision> {
        let lane = BoardLane::parse(self.lane.as_deref()?)?;
        let props = body.props.map_or("null", RawValue::get);
        let lane_payload = if lane == BoardLane::Lanes {
            Some(serde_json::from_str(props).ok()?)
        } else {
            None
        };
        Some(Revision {
            block: Block {
                block_id: body.id()?.to_owned(),
                lane,
                kind: body.kind()?.to_owned(),
                props: props.to_owned(),
                rev: body.rev.filter(|rev| *rev > 0).unwrap_or(1),
                updated_at: self.at,
                last_seq: self.seq,
                retired_at: body.retired.unwrap_or(false).then_some(self.at),
            },
            lane: lane_payload,
            supersedes: body.supersedes,
        })
    }

    pub fn actor(&self, body: &Body<'_>) -> Actor {
        if body.send_id.as_deref().is_some_and(|id| {
            id.starts_with("board-status-single:") || id.starts_with("board-status-truncation-")
        }) {
            return Actor::System;
        }
        let flow_id = body
            .props
            .and_then(|raw| serde_json::from_str::<Producer>(raw.get()).ok())
            .and_then(|props| props.producer)
            .and_then(|producer| producer.strip_prefix("flow:").map(str::to_owned));
        flow_id.map_or_else(|| self.actor.clone(), |flow_id| Actor::Flow { flow_id })
    }
}
