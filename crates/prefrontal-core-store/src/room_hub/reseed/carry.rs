use std::collections::BTreeMap;

use prefrontal_core::rooms::{
    framed_room_effect_id, RoomEventAuthor, RoomEventKind, RoomEventRecord, RoomIdentity,
    RoomPostInput,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

use super::super::{
    outbox, HubRoomMember, HubRoomPayload, HubRoomRecord, HubRoomReseed, HubRoomSnapshot,
};
use crate::rooms::{hub_apply, row_to_event};

pub(in crate::room_hub) fn carried_id(room: &str, hub: &str, event: &str) -> String {
    framed_room_effect_id("ev", &[room, hub, "carry", event])
}

pub(super) struct Carry<'a> {
    pub room: &'a str,
    pub hub: &'a str,
    pub previous_hub: &'a str,
    pub through: i64,
    pub read_seq: i64,
    pub now: i64,
}

pub(super) fn stage(
    tx: &Connection,
    carry: Carry<'_>,
    differences: Vec<String>,
) -> rusqlite::Result<()> {
    let Carry {
        room,
        hub,
        previous_hub,
        through,
        read_seq,
        now,
    } = carry;
    let origin: String = tx.query_row("SELECT box_id FROM room_hub_store", [], |r| r.get(0))?;
    let mut stmt = tx.prepare_cached(
        "SELECT * FROM room_events WHERE room_id=?1 AND seq>?2 AND kind='post'
         AND author_kind='member' AND coalesce(hub_state,'')<>'inert' ORDER BY seq",
    )?;
    let mut rows = stmt.query(params![room, through])?;
    while let Some(row) = rows.next()? {
        let event = row_to_event(row)?;
        let id: String = row.get("event_id")?;
        let agent: String = row.get("author_agent_id")?;
        let reply_event_id = match event.body["replyToSeq"].as_i64() {
            Some(seq) if seq < event.seq => target_id(tx, room, hub, through, seq)?,
            _ => None,
        };
        let author = event
            .author
            .as_member_key()
            .ok_or(rusqlite::Error::InvalidQuery)?;
        let record = HubRoomRecord {
            event_id: carried_id(room, hub, &id),
            room_id: room.into(),
            origin_box: origin.clone(),
            created_at: event.created_at,
            payload: HubRoomPayload::Post {
                author,
                author_agent_id: (!agent.is_empty()).then_some(agent),
                input: post_input(event.body["text"].as_str().unwrap_or_default().to_owned()),
                operator: None,
                urgent: event.body["urgent"].as_bool().unwrap_or(false),
                deliver: event.deliver,
                lane: event.lane,
                verified: Vec::new(),
                via_flow: None,
                reply_event_id: None,
                writer_sends_alerts: true,
            },
            reseed: Some(HubRoomReseed::CarriedPost {
                previous_hub_id: previous_hub.into(),
                event_id: id,
                reply_event_id,
            }),
        };
        outbox::enqueue_kind(tx, &record, "room_hub_carry")?;
    }
    if !differences.is_empty() {
        let digest = super::super::hub_room_message_id(&differences.join("\n"));
        let record = HubRoomRecord {
            event_id: framed_room_effect_id(
                "ev",
                &[room, hub, previous_hub, "omitted-state", &digest],
            ),
            room_id: room.into(),
            origin_box: origin,
            created_at: now,
            payload: HubRoomPayload::Post {
                author: RoomIdentity::new("system", "room-hub"),
                author_agent_id: None,
                input: post_input(String::new()),
                operator: None,
                urgent: false,
                deliver: None,
                lane: None,
                verified: Vec::new(),
                via_flow: None,
                reply_event_id: None,
                writer_sends_alerts: true,
            },
            reseed: Some(HubRoomReseed::OmittedState {
                count: differences.len(),
                differences: differences.into_iter().take(8).collect(),
            }),
        };
        outbox::enqueue_kind(tx, &record, "room_hub_carry")?;
    }
    let read = target_id(tx, room, hub, through, read_seq)?;
    tx.execute(
        "UPDATE room_hub_reseed SET carrying=1,read_event_id=?2 WHERE room_id=?1",
        params![room, read],
    )?;
    Ok(())
}

fn post_input(text: String) -> RoomPostInput {
    RoomPostInput {
        text,
        reply_to_seq: None,
        lease_generation: None,
        send_id: None,
        now: None,
    }
}

fn target_id(
    tx: &Connection,
    room: &str,
    hub: &str,
    through: i64,
    seq: i64,
) -> rusqlite::Result<Option<String>> {
    let target = tx.query_row(
        "SELECT event_id,kind='post' AND author_kind='member' AND coalesce(hub_state,'')<>'inert'
         FROM room_events WHERE room_id=?1 AND seq=?2",
        params![room, seq], |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?)),
    ).optional()?;
    Ok(target.and_then(|(id, carries)| {
        if seq <= through {
            Some(id)
        } else if carries {
            Some(carried_id(room, hub, &id))
        } else {
            None
        }
    }))
}

pub(crate) fn apply_post(
    tx: &Connection,
    record: &HubRoomRecord,
    seq: i64,
    hub_seq: u64,
) -> rusqlite::Result<bool> {
    let HubRoomPayload::Post {
        author,
        author_agent_id,
        input,
        urgent,
        deliver,
        lane,
        ..
    } = &record.payload
    else {
        return Ok(false);
    };
    let room = &record.room_id;
    let (author, agent, body) = match &record.reseed {
        Some(HubRoomReseed::CarriedPost {
            previous_hub_id,
            event_id,
            reply_event_id,
        }) => {
            // A carried post represents an already accepted historical post,
            // not a request to post as a current member of the room.
            let reply_to_seq = match reply_event_id {
                Some(id) => tx
                    .query_row(
                        "SELECT seq FROM room_events WHERE room_id=?1 AND event_id=?2",
                        params![room, id],
                        |r| r.get::<_, i64>(0),
                    )
                    .optional()?,
                None => None,
            };
            (
                RoomEventAuthor::member(author),
                author_agent_id.as_deref(),
                json!({
                    "text": input.text, "urgent": urgent, "replyToSeq": reply_to_seq,
                    "carried": {"previousHubId": previous_hub_id, "eventId": event_id,
                        "display": "Carried over from the previous hub"},
                }),
            )
        }
        Some(HubRoomReseed::OmittedState { count, differences }) => (
            RoomEventAuthor::System,
            None,
            json!({"text": format!("The hub moved, and {count} room change(s) made on one computer didn't reach the new hub: {}. Redo any that are still wanted.", differences.join("; ")),
                "notCarried": {"count": count, "differences": differences}}),
        ),
        _ => return Ok(false),
    };
    let event = RoomEventRecord {
        room_id: room.clone(),
        seq,
        kind: RoomEventKind::Post,
        author,
        lane: *lane,
        deliver: deliver.clone(),
        body,
        created_at: record.created_at,
    };
    hub_apply::insert_verbatim(tx, record, hub_seq, &event, agent, false)?;
    Ok(true)
}

pub(super) fn state_differences(
    local: &HubRoomSnapshot,
    landed: &HubRoomSnapshot,
) -> rusqlite::Result<Vec<String>> {
    let to_json = |error| rusqlite::Error::ToSqlConversionFailure(Box::new(error));
    let mut differences = Vec::new();
    fields(
        "room",
        &serde_json::to_value(&local.room).map_err(to_json)?,
        &serde_json::to_value(&landed.room).map_err(to_json)?,
        &mut differences,
    );
    let local_members = members(local);
    let mut landed_members = members(landed);
    for (key, left) in local_members {
        let label = member_label(left);
        if let Some(right) = landed_members.remove(&key) {
            fields(
                &label,
                &serde_json::to_value(left).map_err(to_json)?,
                &serde_json::to_value(right).map_err(to_json)?,
                &mut differences,
            );
        } else {
            differences.push(format!("{label}: present -> absent"));
        }
    }
    for right in landed_members.into_values() {
        differences.push(format!("{}: absent -> present", member_label(right)));
    }
    Ok(differences)
}

fn members(snapshot: &HubRoomSnapshot) -> BTreeMap<String, &HubRoomMember> {
    snapshot
        .members
        .iter()
        .map(|member| {
            let key = match &member.agent_id {
                Some(id) => framed_room_effect_id("agent", &[id]),
                None => framed_room_effect_id(
                    "session",
                    &[&member.identity.harness, &member.identity.session_id],
                ),
            };
            (key, member)
        })
        .collect()
}

fn member_label(member: &HubRoomMember) -> String {
    member
        .display_name
        .as_deref()
        .or(member.agent_id.as_deref())
        .unwrap_or(&member.identity.session_id)
        .chars()
        .take(48)
        .collect()
}

fn fields(label: &str, left: &Value, right: &Value, differences: &mut Vec<String>) {
    if let Some(left) = left.as_object() {
        for (field, from) in left {
            // A reverted change can still advance the bookkeeping timestamp.
            if matches!(field.as_str(), "updatedAt" | "updated_at") || *from == right[field] {
                continue;
            }
            let show = |v: &Value| {
                v.as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| v.to_string())
                    .chars()
                    .take(48)
                    .collect::<String>()
            };
            differences.push(format!(
                "{label}: {field} {} -> {}",
                show(from),
                show(&right[field])
            ));
        }
    }
}
