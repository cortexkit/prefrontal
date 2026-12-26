//! Approved flow posts share one transaction with their sink receipt, and in a
//! local room with the room event and wake outbox too. In a shared room the
//! post goes to the hub instead; see [`hub`].
use super::*;
use crate::flow_install::{FlowBoardStamp, FlowSinkAuthority};
use crate::room_hub::HubFlowPost;

#[path = "rooms_flow_post/hub.rs"]
pub(crate) mod hub;
#[cfg(test)]
#[path = "rooms_flow_post/tests.rs"]
mod tests;

/// Per approved flow and room: at most `cap` posts in any `window` milliseconds.
const FLOW_POST_RATE_LIMITS: [(usize, i64); 2] = [(4, 3_600_000), (24, 86_400_000)];
/// The largest cap: the most recent posts any window can count.
const FLOW_POST_HISTORY: usize = 24;

/// How far a flow's post got when its request returned from the store.
#[derive(Clone, Debug, PartialEq)]
pub enum FlowRoomPost {
    /// The post is in the room: the reply for the flow.
    Answered(Value),
    /// The post is on its way to the hub. Its answer appears in
    /// [`AlfonsoCoreStore::flow_room_post_answer`] when it comes back.
    Sent {
        /// An earlier request with the same receipt sent it.
        replayed: bool,
    },
}

impl AlfonsoCoreStore {
    #[allow(clippy::too_many_arguments)]
    pub fn commit_flow_room_post_with_authority(
        &self,
        stamp: &FlowBoardStamp,
        room_id: &str,
        text: &str,
        mentions: &[String],
        key: &str,
        digest: &str,
        now: i64,
        authority: FlowSinkAuthority<'_>,
    ) -> Result<FlowRoomPost, FlowBoardStoreError> {
        let _announce = crate::bus_outbox::RoomAnnounceScope::system("flow-room-post");
        let reply = self.with_flow_board_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let FlowSinkAuthority::Basal { agent_id, .. } = authority;
            let agent = agent_id.ok_or_else(|| flow_board_refuse("room_post_requires_agent_flow"))?;
            // A post that went to the hub was admitted once. Its outcome no
            // longer depends on who is a member now, so answer it first.
            if let Some(earlier) = hub::earlier(&tx, key, digest)? {
                return Ok(earlier);
            }
            let original: Option<(String, String)> = tx.query_row(
                "SELECT payload_digest,reply_json FROM flow_sink_receipt WHERE request_key=?1",
                [key], |r| Ok((r.get(0)?, r.get(1)?)),
            ).optional()?;
            let mode = hub_writes::hub_write_mode(&tx, room_id)?;
            if original.is_none() && mode.as_deref().is_some_and(|mode| !hub::accepts_posts(mode)) {
                // The fault passes once the room is repaired, and members read
                // from this copy may be wrong until then. Let the flow retry.
                return sql_bail(RoomStoreErrorCode::InvalidState, hub_apply::HUB_ONLY);
            }
            let creating = if mode.as_deref() == Some("creating") {
                Some(hub::creating_seats(&tx, room_id)?)
            } else {
                None
            };
            let seat = |agent: &str| match &creating {
                Some(seats) => Ok(seats.get(agent).cloned()),
                None => load_member_by_agent_id(&tx, room_id, agent)
                    .map(|member| member.map(|member| member.identity)),
            };
            let room = load_room(&tx, room_id)?;
            if room.is_none() && creating.is_none() {
                return Err(flow_board_refuse("room_not_found"));
            }
            if room.as_ref().is_some_and(|room| matches!(room.state, RoomState::Adjourned | RoomState::Cancelled)) {
                return Err(flow_board_refuse("room_closed"));
            }
            let author = seat(agent)?.ok_or_else(|| flow_board_refuse("room_author_not_member"))?;
            if original.as_ref().is_some_and(|(hash, _)| hash != digest) {
                return Err(flow_board_refuse("receipt_mismatch"));
            }
            if text.is_empty() || text.len() > 2000 || text.chars().any(|c| c.is_control() && c != '\n') {
                return Err(flow_board_refuse("text_invalid"));
            }
            if prefrontal_core::rooms::cadence::contains_all_mention(text) || mentions.iter().any(|m| m == "@all" || m == "all") {
                return Err(flow_board_refuse("room_all_mention_refused"));
            }
            let mut targets = Vec::new();
            for mention in mentions {
                let target = seat(mention)?.ok_or_else(|| flow_board_refuse("room_mention_not_granted"))?;
                targets.push(target_json(&target));
            }
            if let Some((_, reply)) = original {
                let mut reply: Value = serde_json::from_str(&reply).map_err(json_err)?;
                reply["replayed"] = json!(true);
                return Ok(FlowRoomPost::Answered(reply));
            }
            // Event history is durable across restarts and versions. Clamp each
            // elapsed interval like ordinary room posts when the clock steps back.
            // Read posts newest first and stop at the first one older than the
            // longest window: an older post can never make the flow wait, and
            // this bounds the scan by time instead of by the room's history.
            let longest_window = FLOW_POST_RATE_LIMITS.iter().map(|(_, window)| *window).max().unwrap_or(0);
            let cutoff = now.saturating_sub(longest_window);
            let mut stmt = tx.prepare_cached("SELECT created_at, json_extract(body_json,'$.via_flow.flow_id') IS ?2 FROM room_events WHERE room_id=?1 AND kind='post' ORDER BY seq DESC")?;
            let mut rows = stmt.query(params![room_id, stamp.flow_id])?;
            let mut times = Vec::new();
            while let Some(row) = rows.next()? {
                let at: i64 = row.get(0)?;
                if at < cutoff {
                    break;
                }
                if row.get::<_, bool>(1)? {
                    times.push(at);
                    if times.len() >= FLOW_POST_HISTORY {
                        break;
                    }
                }
            }
            drop(rows);
            drop(stmt);
            if mode.is_some() {
                times.extend(hub::on_their_way(&tx, room_id, &stamp.flow_id)?);
            }
            let mut retry = 0;
            for (cap, window) in FLOW_POST_RATE_LIMITS {
                let mut waits = times.iter().filter_map(|at| rate_limit_retry_after(window, *at, now)).collect::<Vec<_>>();
                if waits.len() >= cap {
                    waits.sort_unstable();
                    retry = retry.max(waits[waits.len() - cap]);
                }
            }
            if retry > 0 { return Err(flow_board_refuse(&format!("room_post_rate_limited: {retry}"))); }
            if let Some(mode) = &mode {
                let origin = crate::room_hub::outbox::box_id(&tx, self.local_machine_id_source(), now)?;
                let Some(origin) = origin else {
                    // Keep the incident that says this computer has no usable id.
                    tx.commit()?;
                    return sql_bail(RoomStoreErrorCode::InvalidState, hub_apply::HUB_ONLY);
                };
                hub::reserve(&tx, hub::Admitted {
                    room_id, mode, origin: &origin, author, agent, text, key, digest, now,
                    sends_alerts: self.alerts_about_own_posts(&tx, room_id)?,
                    via_flow: HubFlowPost {
                        flow_id: stamp.flow_id.clone(),
                        version: stamp.flow_version,
                        mentions: mentions.to_vec(),
                    },
                })?;
                tx.commit()?;
                return Ok(FlowRoomPost::Sent { replayed: false });
            }
            let room = room.ok_or_else(|| flow_board_refuse("room_not_found"))?;
            // The snapshot folds read control bodies only. A flow post never
            // replies, so its obligations need no post history either.
            let events = load_read_snapshot_events(&tx, room_id)?;
            let snapshot = snapshot_from_records(&tx, room, load_members(&tx, room_id)?, &events)?;
            let event = append_event(&tx, room_id, RoomEventKind::Post,
                RoomEventAuthor::member(&author),
                hub::body(text, &targets, &stamp.flow_id, stamp.flow_version), now)?;
            crate::wake_delivery::record_room_post_delivery_conn(&tx, &snapshot, &events, &event)?;
            let reply = json!({"room_id":room_id,"seq":event.seq,"replayed":false});
            tx.execute("INSERT INTO flow_sink_receipt(request_key,payload_digest,reply_json,created_at) VALUES(?1,?2,?3,?4)", params![key,digest,reply.to_string(),crate::now_ms()])?;
            tx.commit()?;
            Ok(FlowRoomPost::Answered(reply))
        })?;
        self.evict_cached_room_snapshot(room_id);
        Ok(reply)
    }
}
