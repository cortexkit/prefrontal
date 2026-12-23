use super::*;
use prefrontal_core::rooms::RoomEventKind;
use std::borrow::Borrow;

pub(super) struct WaitPage {
    pub read: (Vec<Value>, RoomSnapshot, i64),
    pub more_posts: bool,
    pub hub_copy: bool,
}

pub(super) fn read_wait_page(
    store: &SharedStore,
    room_id: &str,
    caller: &RoomIdentity,
    from: i64,
    offset: u64,
) -> Result<WaitPage, OpError> {
    let page = if offset == 0 {
        store.read_room_wait_page(room_id, caller, from, rooms_render::PAGE_POST_CAP)
    } else {
        store.peek_room_wait_page(room_id, caller, from)
    }
    .map_err(room_err)?;
    let events = page
        .read
        .events
        .into_iter()
        .map(|event| read_event_value(page.read.snapshot.room.mode, event))
        .collect::<Result<_, _>>()?;
    Ok(WaitPage {
        read: (events, page.read.snapshot, page.read.served_seq),
        more_posts: page.more_posts,
        hub_copy: page.hub_copy,
    })
}

pub(super) fn scan_wait_events(
    store: &SharedStore,
    room_id: &str,
    caller: &RoomIdentity,
    mut events: Vec<Value>,
    mut snapshot: RoomSnapshot,
    mut served_seq: i64,
    mut cursor: i64,
) -> Result<(Vec<Value>, RoomSnapshot, i64, i64), OpError> {
    const READ_CAP: usize = 2_000;
    while events.len() < READ_CAP {
        let limit = (READ_CAP - events.len()).min(500) as i64;
        let read = store
            .read(
                room_id,
                caller,
                &ReadRoomInput {
                    since_seq: cursor,
                    limit: Some(limit),
                },
            )
            .map_err(room_err)?;
        served_seq = read.served_seq;
        snapshot = read.snapshot;
        if read.events.is_empty() {
            break;
        }
        for event in read.events {
            cursor = cursor.max(event.seq);
            let value = read_event_value(snapshot.room.mode, event)?;
            if !events
                .iter()
                .any(|existing| existing.get("seq") == value.get("seq"))
            {
                events.push(value);
            }
        }
        if cursor >= snapshot.head_seq {
            break;
        }
    }
    Ok((events, snapshot, served_seq, cursor))
}

/// A few already-read posts preceding the unread transcript, without moving
/// the served cursor.
pub(super) fn context_posts(
    store: &SharedStore,
    snapshot: &RoomSnapshot,
    ack: i64,
) -> Result<Vec<Value>, OpError> {
    const LOOKBACK: i64 = 20;
    if ack <= 0 {
        return Ok(Vec::new());
    }
    store
        .room_wait_post_page(
            &snapshot.room.room_id,
            (ack - LOOKBACK).max(0),
            ack,
            rooms_render::CONTEXT_POST_CAP,
            false,
        )
        .map_err(room_err)?
        .into_iter()
        .rev()
        .map(|post| read_event_value(snapshot.room.mode, post.event))
        .collect()
}

#[derive(serde::Serialize)]
pub(super) struct UnreadTail {
    pub covered_through: i64,
    folded: Option<(i64, i64, i64)>,
    summaries_incomplete: bool,
}

pub(super) fn select_unread_tail(
    store: &SharedStore,
    snapshot: &RoomSnapshot,
    reader: &RoomMemberRecord,
    mut events: Vec<RoomEventRecord>,
) -> Result<(Vec<Value>, Vec<i64>, UnreadTail), OpError> {
    const CHUNK: usize = 500;
    const SCAN_CAP: usize = 20_000;
    let room_id = &snapshot.room.room_id;
    let ack = reader.ack_cursor;
    let covered_through = events.last().map_or(ack, |event| event.seq.max(ack));
    // Keep the recent non-post events, without letting them displace any of the
    // twenty newest posts (for example, when a join follows those posts).
    events.retain(|event| event.seq > ack && event.kind != RoomEventKind::Post);
    let eligible = eligible_members(store, snapshot, reader)?;
    let mut addressed = Vec::new();
    let mut shown = Vec::new();
    let mut through = covered_through;
    let mut scanned = 0;
    while through > ack && scanned < SCAN_CAP {
        let limit = if eligible.is_empty() {
            rooms_render::PAGE_POST_CAP
        } else {
            CHUNK
        };
        let mut page = store
            .room_wait_post_page(room_id, ack, through, limit, !eligible.is_empty())
            .map_err(room_err)?;
        let Some(oldest) = page.last() else { break };
        through = oldest.event.seq - 1;
        let page_len = page.len();
        scanned += page_len;
        if shown.is_empty() {
            for post in page.drain(..page.len().min(rooms_render::PAGE_POST_CAP)) {
                shown.push(post.event.seq);
                events.push(post.event);
            }
        }
        if eligible.is_empty() {
            break;
        }
        let matches = addressed_posts(store, snapshot, reader, &eligible, &page, |post| {
            Ok(reader.agent_id == post.author_agent_id)
        })?;
        for post in page {
            let post = post.event;
            if matches.contains(&post.seq) {
                addressed.push(post.seq);
                shown.push(post.seq);
                events.push(post);
                if addressed.len() == rooms_render::TRANSCRIPT_ONE_LINE_CAP {
                    break;
                }
            }
        }
        if addressed.len() == rooms_render::TRANSCRIPT_ONE_LINE_CAP || page_len < limit {
            break;
        }
    }
    let folded = store
        .room_wait_post_stats(room_id, ack, covered_through, &shown)
        .map_err(room_err)?;
    let summaries_incomplete = scanned == SCAN_CAP
        && addressed.len() < rooms_render::TRANSCRIPT_ONE_LINE_CAP
        && folded.is_some_and(|(_, first, _)| first <= through);
    events.sort_unstable_by_key(|event| event.seq);
    let events = events
        .into_iter()
        .map(|event| read_event_value(snapshot.room.mode, event))
        .collect::<Result<_, _>>()?;
    Ok((
        events,
        addressed,
        UnreadTail {
            covered_through,
            folded,
            summaries_incomplete,
        },
    ))
}

fn eligible_members<'a>(
    store: &SharedStore,
    snapshot: &'a RoomSnapshot,
    reader: &RoomMemberRecord,
) -> Result<Vec<&'a RoomMemberRecord>, OpError> {
    let mut eligible = Vec::new();
    for member in &snapshot.members {
        let Some(agent_id) = member.agent_id.as_deref() else {
            continue;
        };
        let live = store
            .get_agent_row(agent_id)
            .map_err(|error| store_err(error.to_string()))?
            .is_some_and(|row| row.terminal.is_none());
        if live {
            eligible.push(member);
        }
    }
    if !eligible
        .iter()
        .any(|member| member.identity == reader.identity)
    {
        // A seat with no live registry agent is not addressed by the wake rules.
        eligible.clear();
    }
    Ok(eligible)
}

pub(super) fn addressed_post_seqs(
    store: &SharedStore,
    snapshot: &RoomSnapshot,
    reader: &RoomMemberRecord,
    events: &[Value],
) -> Result<Vec<i64>, OpError> {
    if events.is_empty() {
        return Ok(Vec::new());
    }
    let eligible = eligible_members(store, snapshot, reader)?;
    if eligible.is_empty() {
        return Ok(Vec::new());
    }
    let served = events
        .iter()
        .filter_map(|value| serde_json::from_value::<RoomEventRecord>(value.clone()).ok())
        .collect::<Vec<_>>();
    addressed_posts(store, snapshot, reader, &eligible, &served, |event| {
        store
            .inbox_room_post_author(&snapshot.room.room_id, event.seq)
            .map(|author| reader.agent_id == author)
            .map_err(|error| store_err(error.to_string()))
    })
}

fn addressed_posts<P: Borrow<RoomEventRecord>>(
    store: &SharedStore,
    snapshot: &RoomSnapshot,
    reader: &RoomMemberRecord,
    eligible: &[&RoomMemberRecord],
    served: &[P],
    is_own_post: impl Fn(&P) -> Result<bool, OpError>,
) -> Result<Vec<i64>, OpError> {
    use prefrontal_core::rooms::cadence::{CadenceMember, CadencePost};
    use std::collections::HashMap;

    let room_id = snapshot.room.room_id.as_str();
    let mut known: HashMap<i64, Option<RoomEventRecord>> = served
        .iter()
        .map(P::borrow)
        .map(|event| (event.seq, Some(event.clone())))
        .collect();
    // Point reads retain known ancestors even when they predate the bounded
    // meeting history read, and give channels the immediate parent author.
    let mut chain =
        |event: &RoomEventRecord| -> Result<(Option<i64>, Vec<RoomEventRecord>), OpError> {
            prefrontal_core_module::post_thread_chain(event, |parent| {
                if !known.contains_key(&parent) {
                    let found = store.room_event(room_id, parent).map_err(room_err)?;
                    known.insert(parent, found);
                }
                Ok(known[&parent].clone())
            })
        };
    let mut threads = Vec::with_capacity(served.len());
    for event in served.iter().map(P::borrow) {
        threads.push(chain(event)?);
    }
    let mut addressed = Vec::new();
    for (index, post) in served.iter().enumerate() {
        let event = post.borrow();
        if event.kind != RoomEventKind::Post {
            continue;
        }
        if reader.agent_id.is_some() && is_own_post(post)? {
            continue;
        }
        let Some(author) = event.author.as_member_key() else {
            continue;
        };
        let (thread_root, ancestors) = &threads[index];
        let mut participants =
            match thread_root.filter(|_| snapshot.room.mode == RoomKind::Meeting) {
                None => Vec::new(),
                Some(root) => ancestors
                    .iter()
                    .chain(served.iter().map(P::borrow).enumerate().filter_map(
                        |(other, candidate)| {
                            (candidate.kind == RoomEventKind::Post
                                && candidate.seq <= event.seq
                                && (candidate.seq == root || threads[other].0 == Some(root)))
                            .then_some(candidate)
                        },
                    ))
                    .filter_map(|post| post.author.as_member_key())
                    .collect::<Vec<_>>(),
            };
        if let Some(reply_to) = event.body["replyToSeq"].as_i64().filter(|_| {
            snapshot.room.mode == RoomKind::Meeting && !participants.contains(&reader.identity)
        }) {
            // A sibling reply can establish participation even if the reader
            // has acknowledged it and it no longer appears in the batch.
            participants.extend(
                store
                    .room_meeting_thread_participants(room_id, event.seq, reply_to)
                    .map_err(|error| store_err(error.to_string()))?,
            );
        }
        let reply_to_author = ancestors
            .first()
            .filter(|parent| parent.kind == RoomEventKind::Post)
            .and_then(|parent| parent.author.as_member_key());
        let post = CadencePost {
            seq: event.seq,
            author: &author,
            room_mode: snapshot.room.mode,
            reply_to_author: reply_to_author.as_ref(),
            author_is_chair: snapshot
                .members
                .iter()
                .any(|m| m.identity == author && m.role == RoomMemberRole::Chair),
            text: event
                .body
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or_default(),
            thread_root: *thread_root,
            urgent: event
                .body
                .get("urgent")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        };
        let (mentions, broadcast) = post
            .canonical_mentions_with(eligible, prefrontal_core_store::canonical_room_mention_name);
        let addressing = post.addressing_with_mention(
            &CadenceMember {
                record: reader,
                resolves_to_live_agent: true,
            },
            &participants,
            snapshot.room.mode,
            mentions.contains(&reader.identity),
            broadcast,
        );
        if addressing.is_addressed() {
            addressed.push(event.seq);
        }
    }
    Ok(addressed)
}
