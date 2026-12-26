//! Flow posts in rooms shared across computers.
//!
//! A shared room takes its order from the hub, so a flow's post can't be
//! appended where it was written: that computer would count one event more than
//! the others. The post is reserved as a hub record instead, and every
//! computer, this one included, appends it when it comes back. The receipt
//! names the record's event, so a repeated request finds the post it already
//! sent; it gets its sequence number or its refusal in the transaction that
//! settles the record.
use super::*;
use crate::room_hub::{pending, HubFlowPost, HubRoomCommand, HubRoomPayload, HubRoomRecord};
use crate::rooms::post_mutation::PostCommitSnapshot;

/// The event body of a flow's post, the same in local and shared rooms.
pub(super) fn body(text: &str, targets: &[Value], flow_id: &str, version: i64) -> Value {
    json!({"text":text,"mentions":targets,"urgent":false,"via_flow":{"flow_id":flow_id,"version":version}})
}

/// The answer a shared post's receipt holds: `None` while the record is still
/// on its way, and an error once its refusal is final.
fn answer(stored: &str) -> rusqlite::Result<Option<Value>> {
    let reply: Value = serde_json::from_str(stored).map_err(json_err)?;
    if let Some(code) = reply["refused"].as_str() {
        return Err(flow_board_refuse(code));
    }
    Ok(reply["seq"].is_i64().then_some(reply))
}

/// What an earlier request with this key was told, if its post went to the hub.
pub(super) fn earlier(
    tx: &Connection,
    key: &str,
    digest: &str,
) -> rusqlite::Result<Option<FlowRoomPost>> {
    let saved: Option<(String, String)> = tx
        .query_row(
            "SELECT payload_digest,reply_json FROM flow_sink_receipt
             WHERE request_key=?1 AND hub_event_id IS NOT NULL",
            [key],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((hash, stored)) = saved else {
        return Ok(None);
    };
    if hash != digest {
        return Err(flow_board_refuse("receipt_mismatch"));
    }
    Ok(Some(match answer(&stored)? {
        Some(mut reply) => {
            reply["replayed"] = json!(true);
            FlowRoomPost::Answered(reply)
        }
        None => FlowRoomPost::Sent { replayed: true },
    }))
}

/// Whether an ordinary post can be written to a room in this hub mode. The
/// others are faults: nothing is written until the room is repaired.
pub(super) fn accepts_posts(mode: &str) -> bool {
    matches!(mode, "hub" | "seeding" | "creating")
}

/// The seats of a room whose create is still on its way to the hub. The room
/// has no rows here yet, so its members are the ones the create names.
pub(super) fn creating_seats(
    tx: &Connection,
    room_id: &str,
) -> rusqlite::Result<BTreeMap<String, RoomIdentity>> {
    let stored: String = tx.query_row(
        "SELECT payload_json FROM room_hub_pending WHERE room_id=?1 AND rejected=0
         AND json_extract(payload_json,'$.payload.command.command')='create'",
        [room_id],
        |row| row.get(0),
    )?;
    let record: HubRoomRecord = serde_json::from_str(&stored).map_err(json_err)?;
    let mut seats = BTreeMap::new();
    if let HubRoomPayload::State { command } = record.payload {
        if let HubRoomCommand::Create { chair, input, .. } = *command {
            let invited = input
                .invitees
                .into_iter()
                .map(|seat| (seat.identity, seat.agent_id));
            for (identity, agent) in std::iter::once((chair, input.chair_agent_id)).chain(invited) {
                if let Some(agent) = agent {
                    seats.insert(agent, identity);
                }
            }
        }
    }
    Ok(seats)
}

/// When this flow's posts that the hub hasn't returned yet were written.
pub(super) fn on_their_way(
    tx: &Connection,
    room_id: &str,
    flow_id: &str,
) -> rusqlite::Result<Vec<i64>> {
    tx.prepare_cached(
        "SELECT json_extract(payload_json,'$.created_at') FROM room_hub_pending
         WHERE room_id=?1 AND rejected=0
           AND json_extract(payload_json,'$.payload.via_flow.flow_id')=?2",
    )?
    .query_map(params![room_id, flow_id], |row| row.get(0))?
    .collect()
}

pub(super) struct Admitted<'a> {
    pub room_id: &'a str,
    pub mode: &'a str,
    pub origin: &'a str,
    pub author: RoomIdentity,
    pub agent: &'a str,
    pub text: &'a str,
    pub via_flow: HubFlowPost,
    pub key: &'a str,
    pub digest: &'a str,
    pub now: i64,
    pub sends_alerts: bool,
}

/// Queue an admitted post for the hub and save its receipt with it.
///
/// The record isn't tagged as a write of the agent: the agent didn't send it,
/// so it isn't listed among its pending posts, and no notice asks the agent to
/// send it again. The flow learns the outcome from the receipt.
pub(super) fn reserve(tx: &Connection, post: Admitted<'_>) -> rusqlite::Result<()> {
    let payload = HubRoomPayload::Post {
        author: post.author,
        author_agent_id: Some(post.agent.into()),
        input: RoomPostInput {
            text: post.text.into(),
            reply_to_seq: None,
            lease_generation: None,
            send_id: None,
            now: None,
        },
        operator: None,
        urgent: false,
        deliver: None,
        lane: None,
        verified: Vec::new(),
        via_flow: Some(post.via_flow),
        reply_event_id: None,
        writer_sends_alerts: post.sends_alerts,
    };
    let event_id = pending::reserve(
        tx,
        post.room_id,
        post.origin,
        post.now,
        payload,
        post.mode == "seeding",
    )?;
    tx.execute(
        "INSERT INTO flow_sink_receipt(request_key,payload_digest,reply_json,created_at,hub_event_id)
         VALUES(?1,?2,?3,?4,?5)",
        params![
            post.key,
            post.digest,
            json!({"room_id":post.room_id}).to_string(),
            crate::now_ms(),
            event_id
        ],
    )?;
    Ok(())
}

/// Append a flow's post at its place in the hub's order. Every computer runs
/// this against the same seats and events, so all of them write the same body.
///
/// A flow has its own limits and posts for a member that may never have opened
/// the room, so neither the channel's pace, presence nor the meeting stage
/// applies. The agent must still be a member that hasn't left, and the room
/// must be open.
pub(in crate::rooms) fn apply(
    tx: &Connection,
    room_id: &str,
    author_agent: Option<&str>,
    text: &str,
    flow: &HubFlowPost,
    now: i64,
    history: &mut Option<PreparedPostHistory>,
) -> rusqlite::Result<Option<PostCommitSnapshot>> {
    let room = require_room(tx, room_id)?;
    if matches!(room.state, RoomState::Adjourned | RoomState::Cancelled) {
        return sql_bail(RoomStoreErrorCode::Terminal, "the room is closed");
    }
    let events = post_history_in_tx(
        tx,
        room_id,
        history.as_mut().expect("post history prepared"),
    )?;
    let members = load_members(tx, room_id)?;
    let presence = fold_latest_member_presence(tx, room_id, events)?;
    let departed = departed_agents(&presence, &members);
    let seat = |agent: &str| {
        members
            .iter()
            .find(|member| member.agent_id.as_deref() == Some(agent))
            .map(|member| member.identity.clone())
    };
    let Some(author) = author_agent
        .filter(|agent| !departed.contains(*agent))
        .and_then(seat)
    else {
        return sql_bail(
            RoomStoreErrorCode::UnknownMember,
            "the flow's agent wasn't a member of this room at that point in its history",
        );
    };
    // A mentioned agent that was removed while the post was on its way has no
    // seat to name; the rest of the post still stands.
    let targets = flow
        .mentions
        .iter()
        .filter_map(|agent| seat(agent))
        .map(|identity| target_json(&identity))
        .collect::<Vec<_>>();
    let present = presence.into_values().flatten().collect();
    let snapshot = snapshot_from_records_with_presence(room, members, events, present);
    append_event(
        tx,
        room_id,
        RoomEventKind::Post,
        RoomEventAuthor::member(&author),
        body(text, &targets, &flow.flow_id, flow.version),
        now,
    )?;
    Ok(Some(PostCommitSnapshot { snapshot, departed }))
}

/// Give the receipt of a settled flow post its sequence number, or the refusal
/// that every later request with it gets.
///
/// A write can also be settled without a verdict on the post itself: a fault
/// in this computer's copy of the room, or a post the hub stored but this copy
/// hasn't applied. The receipt then stays open, and the post's own apply after
/// a repair completes it.
pub(crate) fn settle_receipt(
    tx: &Connection,
    record: &HubRoomRecord,
    reason: Option<&str>,
) -> rusqlite::Result<()> {
    if !matches!(
        &record.payload,
        HubRoomPayload::Post {
            via_flow: Some(_),
            ..
        }
    ) {
        return Ok(());
    }
    let reply = match reason {
        None => {
            let seq: Option<i64> = tx
                .query_row(
                    "SELECT seq FROM room_events WHERE room_id=?1 AND event_id=?2",
                    params![record.room_id, record.event_id],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(seq) = seq else { return Ok(()) };
            json!({"room_id":record.room_id,"seq":seq,"replayed":false})
        }
        Some(reason) => match parse_room_error_code(reason) {
            Some(RoomStoreErrorCode::UnknownMember) => json!({"refused":"room_author_not_member"}),
            Some(RoomStoreErrorCode::Terminal) => json!({"refused":"room_closed"}),
            _ => return Ok(()),
        },
    };
    tx.execute(
        "UPDATE flow_sink_receipt SET reply_json=?2 WHERE hub_event_id=?1",
        params![record.event_id, reply.to_string()],
    )?;
    Ok(())
}

/// Forget the receipt of a post that was withdrawn before the hub stored it.
/// The post exists nowhere, so the flow's next request may send it again once
/// the room is repaired.
pub(crate) fn release_receipt(tx: &Connection, event_id: &str) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM flow_sink_receipt WHERE hub_event_id=?1",
        [event_id],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    /// The reply for a flow post sent to the hub, or `None` while it is still
    /// on its way. A read only: callers wait for the post without holding the
    /// store's writer.
    pub fn flow_room_post_answer(&self, key: &str) -> Result<Option<Value>, FlowBoardStoreError> {
        self.with_flow_board_read(|conn| {
            // A withdrawn post has no receipt. That row error reaches the flow
            // as a storage failure, which it retries.
            let stored: String = conn.query_row(
                "SELECT reply_json FROM flow_sink_receipt WHERE request_key=?1",
                [key],
                |row| row.get(0),
            )?;
            answer(&stored)
        })
    }
}
