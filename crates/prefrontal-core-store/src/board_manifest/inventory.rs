use std::collections::{BTreeMap, BTreeSet};

use prefrontal_core::rooms::{BoardLane, BoardLaneItemState};
use rusqlite::Connection;
use serde::Deserialize;
use serde_json::Value;

use super::RoomManifest;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Disposition {
    Converted,
    Folded,
    Dropped,
    Held,
}

#[derive(Debug, PartialEq, Eq)]
pub struct InventoryEntry {
    pub event_kind: String,
    pub lane: Option<String>,
    pub block_kind: Option<String>,
    pub disposition: Disposition,
    /// At least one held revision with this event kind, lane and block kind
    /// appears in the legacy reply when it includes retired blocks.
    pub render_visible: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    event_kind: String,
    lane: Option<String>,
    block_kind: Option<String>,
    disposition: Disposition,
}

pub(super) fn load(
    conn: &Connection,
    room: &str,
    entry: &mut RoomManifest,
    projection_exists: bool,
) -> rusqlite::Result<()> {
    let visible = if projection_exists {
        let mut stmt = conn.prepare_cached(
            "SELECT block_id, lane, last_event_seq FROM board_live_blocks WHERE room_id = ?1",
        )?;
        let mut rows = stmt.query([room])?;
        let mut visible = BTreeSet::new();
        while let Some(row) = rows.next()? {
            entry.has_blocks = true;
            let (id, lane): (String, String) = (row.get(0)?, row.get(1)?);
            if in_legacy_reply(&id, &lane) {
                visible.insert(row.get::<_, i64>(2)?);
            }
        }
        visible
    } else {
        BTreeSet::new()
    };

    let mut inventory = BTreeMap::new();
    let mut older_store_tips = BTreeMap::new();
    let mut stmt = conn.prepare_cached(
        "SELECT seq, kind, lane, body_json FROM room_events WHERE room_id = ?1 ORDER BY seq",
    )?;
    let mut rows = stmt.query([room])?;
    while let Some(row) = rows.next()? {
        let seq: i64 = row.get(0)?;
        let event_kind: String = row.get(1)?;
        let lane: Option<String> = row.get(2)?;
        let lane_name = lane.as_deref();
        let body = if event_kind == "block_post" {
            serde_json::from_str::<Value>(row.get_ref(3)?.as_str()?).ok()
        } else {
            None
        };
        let id = body.as_ref().and_then(|body| nonempty(body.get("blockId")));
        let block_kind = body
            .as_ref()
            .and_then(|body| nonempty(body.get("kind").or_else(|| body.get("blockType"))));
        let disposition = disposition(&event_kind, lane_name, block_kind, id);
        if disposition == Disposition::Converted
            && lane_name == Some("lanes")
            && lane_revision_is_opaque(body.as_ref().and_then(|body| body.get("props")))
        {
            entry.opaque_lane_revisions += 1;
        }
        let key = Key {
            event_kind,
            lane,
            block_kind: block_kind.map(str::to_owned),
            disposition,
        };
        let is_visible = disposition == Disposition::Held && visible.contains(&seq);
        if !projection_exists && block_kind.is_some() {
            if let Some((id, lane)) = id
                .zip(key.lane.as_deref())
                .filter(|(_, lane)| BoardLane::parse(lane).is_some())
            {
                // Before the projection migration, fold the same last valid
                // revision per block id that the projection would have kept.
                entry.has_blocks = true;
                let visible_held = disposition == Disposition::Held && in_legacy_reply(id, lane);
                older_store_tips.insert(id.to_owned(), visible_held.then(|| key.clone()));
            }
        }
        // The same event kind, lane and block kind can occur with and without
        // a block id. Keep both dispositions so neither hides the other.
        *inventory.entry(key).or_insert(false) |= is_visible;
        entry.cutoff = seq;
    }
    for key in older_store_tips.into_values().flatten() {
        inventory.insert(key, true);
    }
    entry.inventory = inventory
        .into_iter()
        .map(|(key, render_visible)| InventoryEntry {
            event_kind: key.event_kind,
            lane: key.lane,
            block_kind: key.block_kind,
            disposition: key.disposition,
            render_visible,
        })
        .collect();
    Ok(())
}

fn disposition(
    event_kind: &str,
    lane: Option<&str>,
    block_kind: Option<&str>,
    id: Option<&str>,
) -> Disposition {
    match (event_kind, lane, block_kind, id) {
        ("invite" | "rsvp" | "joined" | "enter" | "leave" | "seat_failed", _, _, _) => {
            Disposition::Dropped
        }
        ("block_post", Some("lanes"), Some("lane"), Some(_))
        | ("block_post", Some("status"), Some("status"), Some(_))
        | ("block_post", Some("artifacts"), Some(_), Some(_)) => Disposition::Converted,
        ("block_post", Some("status"), Some("health"), Some(_)) => Disposition::Folded,
        _ => Disposition::Held,
    }
}

fn in_legacy_reply(id: &str, lane: &str) -> bool {
    // board.state removes the reserved health block and the lanes lane from
    // its raw blocks; its lane projection only renders (lanes, lane).
    id != crate::rooms::BOARD_HEALTH_BLOCK_ID
        && BoardLane::parse(lane).is_some_and(|lane| lane != BoardLane::Lanes)
}

fn nonempty(value: Option<&Value>) -> Option<&str> {
    value
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
}

fn lane_revision_is_opaque(props: Option<&Value>) -> bool {
    // Match the legacy lane reader's shape checks without resolving waits or attachments.
    let Some(props) = props else { return true };
    if props.get("title").and_then(Value::as_str).is_none()
        || props.get("status").and_then(Value::as_str).is_none()
    {
        return true;
    }
    props
        .get("items")
        .and_then(Value::as_array)
        .is_none_or(|items| {
            items.iter().any(|item| {
                item.get("text").and_then(Value::as_str).is_none()
                    || item
                        .get("state")
                        .is_none_or(|state| BoardLaneItemState::deserialize(state).is_err())
                    || item
                        .get("wait")
                        .is_some_and(|wait| wait.get("on").and_then(Value::as_str).is_none())
            })
        })
}
