//! Room post production and wake-delivery composition.
//!
//! The room stream is the source of truth. This module translates each new post
//! into exactly one wake-plane representation per eligible member and renders
//! persisted fold state only when the shared wake arm is ready to deliver it.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

#[cfg(test)]
use chrono::{TimeZone, Utc};
#[cfg(test)]
use prefrontal_core::rooms::store::RoomStore;
use prefrontal_core::rooms::{
    RoomEventKind, RoomEventRecord, RoomIdentity, RoomMemberRecord, RoomSnapshot, SignalKind,
};
use prefrontal_core::wakes::render::{
    render_addressed_room_notice_group, AddressedRoomNoticeGroup, AddressedRoomPost, RenderMode,
    RoomDigest, RoomDigestPost,
};
use prefrontal_core_store::agent_registry::AgentRow;
use prefrontal_core_store::wake_delivery::{RoomPostFoldGeneration, WakeFireRow};
use prefrontal_core_store::wake_policy::WakeSourceKind;
use prefrontal_core_store::RoomWakeContext;
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use serde_json::{json, Value};

use super::commands::compose_wake_digest;
#[cfg(test)]
use super::commands::quiet_window_contains;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RoomPostProductionReport {
    pub wakes: usize,
}

fn storage_error(context: &str, error: impl std::fmt::Display) -> CoreStoreError {
    CoreStoreError::new(format!("{context}: {error}"))
}

fn event_reply_to_seq(event: &RoomEventRecord) -> Option<i64> {
    event
        .body
        .get("replyToSeq")
        .and_then(serde_json::Value::as_i64)
}

/// The root of a reply chain, walked one parent at a time through `lookup`:
/// a missing parent is the root, and a cycle ends at the first repeated seq.
fn post_thread_root<E>(
    event: &RoomEventRecord,
    lookup: impl FnMut(i64) -> Result<Option<RoomEventRecord>, E>,
) -> Result<Option<i64>, E> {
    post_thread_chain(event, lookup).map(|(root, _)| root)
}

/// The same walk as `post_thread_root`, also returning the ancestors that
/// exist, nearest first. Reads use the immediate parent for channel addressing
/// and the full chain for meeting addressing, matching the wake path.
pub fn post_thread_chain<E>(
    event: &RoomEventRecord,
    mut lookup: impl FnMut(i64) -> Result<Option<RoomEventRecord>, E>,
) -> Result<(Option<i64>, Vec<RoomEventRecord>), E> {
    let Some(mut parent) = event_reply_to_seq(event) else {
        return Ok((None, Vec::new()));
    };
    let mut ancestors = Vec::new();
    let mut visited = HashSet::new();
    while visited.insert(parent) {
        let Some(parent_event) = lookup(parent)? else {
            return Ok((Some(parent), ancestors));
        };
        let next = event_reply_to_seq(&parent_event);
        ancestors.push(parent_event);
        match next {
            Some(next) => parent = next,
            None => return Ok((Some(parent), ancestors)),
        }
    }
    Ok((Some(parent), ancestors))
}

fn meeting_hand_raiser(event: &RoomEventRecord) -> Option<RoomIdentity> {
    if event.kind == RoomEventKind::Signal
        && event.body.get("kind").and_then(serde_json::Value::as_str)
            == Some(SignalKind::RequestStage.as_str())
    {
        return event.author.as_member_key();
    }
    if event.kind != RoomEventKind::Minutes
        || event.body.get("reason").and_then(serde_json::Value::as_str)
            != Some("adjourn_deadline_extension")
    {
        return None;
    }
    let raiser = event
        .body
        .get("queuedHands")?
        .as_array()?
        .first()?
        .get("raiser")?;
    Some(RoomIdentity::new(
        raiser.get("harness")?.as_str()?.to_owned(),
        raiser.get("sessionId")?.as_str()?.to_owned(),
    ))
}

fn is_meeting_hand(event: &RoomEventRecord) -> bool {
    meeting_hand_raiser(event).is_some()
}

/// Drain queued post fanout and meeting hands even when a replay appends no events.
pub fn produce_room_posts(
    store: &AlfonsoCoreStore,
    snapshot: &RoomSnapshot,
) -> Result<RoomPostProductionReport, CoreStoreError> {
    drain_room_delivery(store, Some(&snapshot.room.room_id))
}

fn drain_room_delivery(
    store: &AlfonsoCoreStore,
    room_id: Option<&str>,
) -> Result<RoomPostProductionReport, CoreStoreError> {
    store.drain_room_post_fanout(64)?;
    Ok(RoomPostProductionReport {
        wakes: store.drain_room_hand_obligations(room_id)?,
    })
}

fn member_for_agent<'a>(
    members: &'a [RoomMemberRecord],
    agent_id: &str,
) -> Option<&'a RoomMemberRecord> {
    members
        .iter()
        .find(|member| member.agent_id.as_deref() == Some(agent_id))
}

fn display_name(members: &[RoomMemberRecord], identity: &RoomIdentity) -> String {
    members
        .iter()
        .find(|member| member.identity == *identity)
        .and_then(|member| member.display_name.clone())
        .unwrap_or_else(|| identity.session_id.clone())
}

fn render_meeting_hand(snapshot: &RoomWakeContext, event: &RoomEventRecord) -> Option<String> {
    let raiser = meeting_hand_raiser(event)?;
    Some(format!(
        "<system-reminder>\n{} raised a hand in meeting \"{}\" ({}). Grant the stage with meeting(action=\"grant_stage\", room_id=\"{}\", target_agent=\"{}\").\n</system-reminder>",
        display_name(&snapshot.members, &raiser),
        snapshot.room.title,
        snapshot.room.room_id,
        snapshot.room.room_id,
        raiser.session_id,
    ))
}

/// What one addressed room-post fire contributes to a delivery.
enum AddressedFire {
    /// A meeting hand keeps its own directed notice.
    MeetingHand(String),
    /// A post, rendered later together with every other post the same
    /// delivery carries for its room and thread.
    Post(AddressedPostLine),
}

#[derive(Clone)]
struct AddressedPostLine {
    room_id: String,
    room_name: String,
    thread_root: Option<i64>,
    reply_to_seq: Option<i64>,
    seq: i64,
    unread: i64,
    mention: bool,
    author: String,
    text: String,
    verified_words: Vec<prefrontal_core::attestation::VerifiedWords>,
}

impl AddressedPostLine {
    fn as_post(&self) -> AddressedRoomPost<'_> {
        AddressedRoomPost {
            seq: self.seq,
            reply_to_seq: self.reply_to_seq,
            author: &self.author,
            text: &self.text,
            verified_words: &self.verified_words,
        }
    }
}

struct LoadedRoomFold {
    generation: RoomPostFoldGeneration,
    room_name: String,
    authors: Vec<(i64, String)>,
    urgent_seqs: Vec<String>,
}

#[derive(Default)]
struct RoomWakeReadPass {
    rooms: HashMap<String, Option<Arc<RoomWakeContext>>>,
    #[cfg(test)]
    legacy: bool,
}

impl RoomWakeReadPass {
    fn room(
        &mut self,
        store: &AlfonsoCoreStore,
        room_id: &str,
    ) -> Result<Option<Arc<RoomWakeContext>>, CoreStoreError> {
        #[cfg(test)]
        if self.legacy {
            return store
                .get_room(room_id)
                .map(|room| room.map(|room| Arc::new(room.into())))
                .map_err(|error| storage_error("load legacy room notice", error));
        }
        if !self.rooms.contains_key(room_id) {
            let room = store
                .room_wake_context(room_id)
                .map_err(|error| storage_error("load room notice", error))?;
            self.rooms.insert(room_id.to_owned(), room.map(Arc::new));
        }
        Ok(self.rooms[room_id].clone())
    }

    fn events(
        &self,
        store: &AlfonsoCoreStore,
        room_id: &str,
        seqs: &[i64],
    ) -> Result<Vec<Arc<RoomEventRecord>>, CoreStoreError> {
        #[cfg(test)]
        if self.legacy {
            return match (seqs.iter().min(), seqs.iter().max()) {
                (Some(low), Some(high)) => store
                    .list_room_events_in_seq_range(room_id, *low, *high)
                    .map(|events| events.into_iter().map(Arc::new).collect())
                    .map_err(|error| storage_error("load legacy room posts", error)),
                _ => Ok(Vec::new()),
            };
        }
        store.room_wake_events(room_id, seqs)
    }

    fn event(
        &self,
        store: &AlfonsoCoreStore,
        room_id: &str,
        seq: i64,
    ) -> Result<Option<Arc<RoomEventRecord>>, CoreStoreError> {
        #[cfg(test)]
        if self.legacy {
            return store
                .room_event(room_id, seq)
                .map(|event| event.map(Arc::new))
                .map_err(|error| storage_error("load legacy room event", error));
        }
        Ok(store.room_wake_events(room_id, &[seq])?.pop())
    }
}

fn render_addressed_fire_in_pass(
    store: &AlfonsoCoreStore,
    agent_id: &str,
    fire: &WakeFireRow,
    pass: &mut RoomWakeReadPass,
) -> Result<Option<AddressedFire>, CoreStoreError> {
    let Some(snapshot) = pass.room(store, &fire.source_key)? else {
        return Ok(None);
    };
    let Some(seq) = fire
        .input_key
        .rsplit(':')
        .next()
        .and_then(|value| value.parse::<i64>().ok())
    else {
        return Ok(None);
    };
    // One notice needs one event plus its reply ancestry, not the whole room
    // history once per recipient per fire.
    let Some(event) = pass.event(store, &fire.source_key, seq)? else {
        return Ok(None);
    };
    let event = &event;
    if is_meeting_hand(event) {
        return Ok(render_meeting_hand(&snapshot, event).map(AddressedFire::MeetingHand));
    }
    if event.kind != RoomEventKind::Post {
        return Ok(None);
    }
    let Some(member) = member_for_agent(&snapshot.members, agent_id) else {
        return Ok(None);
    };
    // A queued wake is only a prompt to look at the room. Once the member has
    // acknowledged this post, replaying its old addressed line is misleading.
    if seq <= member.ack_cursor {
        return Ok(None);
    }
    let text = event
        .body
        .get("text")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    let facts = fire.machine_value()?;
    let mention = facts
        .get("mention")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let thread_root = post_thread_root(event, |parent| {
        pass.event(store, &fire.source_key, parent)
            .map(|event| event.map(|event| (*event).clone()))
    })
    .map_err(|error| storage_error("load addressed room thread", error))?;
    let author = event
        .author
        .as_member_key()
        .map(|author| display_name(&snapshot.members, &author))
        .unwrap_or_else(|| "unknown".to_owned());
    Ok(Some(AddressedFire::Post(AddressedPostLine {
        room_id: fire.source_key.clone(),
        room_name: snapshot.room.title.clone(),
        thread_root,
        reply_to_seq: event_reply_to_seq(event),
        seq,
        unread: snapshot.head_seq.saturating_sub(member.ack_cursor),
        mention,
        author,
        text: text.to_owned(),
        verified_words: event
            .body
            .get("verifiedWords")
            .cloned()
            .map(serde_json::from_value)
            .transpose()
            .map_err(|error| storage_error("decode room attestation", error))?
            .unwrap_or_default(),
    })))
}

/// Coalesce addressed posts into one notice per room, in the order
/// each room first appears among the delivery's fires. Inside a group posts
/// run in seq order, `mention` is true when any post mentions the member, and
/// `unread` comes from the latest post. Meeting hands stay separate notices at
/// their own position.
fn render_addressed_notices(
    fires: Vec<AddressedFire>,
    folds: &[LoadedRoomFold],
    mode: RenderMode,
) -> Vec<String> {
    enum Slot {
        Hand(String),
        Group(Vec<AddressedPostLine>),
    }
    let mut slots: Vec<Slot> = Vec::new();
    for fire in fires {
        match fire {
            AddressedFire::MeetingHand(text) => slots.push(Slot::Hand(text)),
            AddressedFire::Post(post) => {
                let existing = slots.iter_mut().find_map(|slot| match slot {
                    Slot::Group(group) if group[0].room_id == post.room_id => Some(group),
                    _ => None,
                });
                match existing {
                    Some(group) => group.push(post),
                    None => slots.push(Slot::Group(vec![post])),
                }
            }
        }
    }
    slots
        .into_iter()
        .map(|slot| match slot {
            Slot::Hand(text) => text,
            Slot::Group(mut group) => {
                let fold = folds
                    .iter()
                    .find(|fold| fold.generation.room_id == group[0].room_id);
                let live_count = group.len() as i64;
                let mut seqs = group.iter().map(|post| post.seq).collect::<Vec<_>>();
                if let Some(fold) = fold {
                    seqs.extend(&fold.generation.digest_folded_seqs);
                }
                seqs.sort_unstable();
                seqs.dedup();
                group.sort_by_key(|post| post.seq);
                group.dedup_by_key(|post| post.seq);
                let latest = &group[group.len() - 1];
                let posts = group
                    .iter()
                    .map(AddressedPostLine::as_post)
                    .collect::<Vec<_>>();
                let mut authors = group
                    .iter()
                    .map(|post| RoomDigestPost {
                        seq: post.seq,
                        author: &post.author,
                    })
                    .collect::<Vec<_>>();
                if let Some(fold) = fold {
                    authors.extend(
                        fold.authors
                            .iter()
                            .map(|(seq, author)| RoomDigestPost { seq: *seq, author }),
                    );
                }
                let mut count_line =
                    prefrontal_core::wakes::render::render_room_digest_line(&RoomDigest {
                        room_name: &latest.room_name,
                        digest_folded_seqs: &seqs,
                        digest_low_seq: seqs[0],
                        digest_high_seq: *seqs.last().expect("a notice contains a post"),
                        digest_addressed_count: live_count,
                        posts: &authors,
                    });
                if let Some(fold) = fold.filter(|fold| !fold.urgent_seqs.is_empty()) {
                    count_line
                        .push_str(&format!(", urgent posts: {}", fold.urgent_seqs.join(", ")));
                }
                render_addressed_room_notice_group(
                    &AddressedRoomNoticeGroup {
                        room_id: &latest.room_id,
                        unread: latest.unread,
                        mention: group.iter().any(|post| post.mention),
                        thread_root: latest.thread_root.filter(|root| {
                            group.iter().all(|post| post.thread_root == Some(*root))
                        }),
                        count_line: &count_line,
                        posts: &posts,
                    },
                    mode,
                )
            }
        })
        .collect()
}

fn load_room_folds_in_pass(
    store: &AlfonsoCoreStore,
    agent: &AgentRow,
    generations: &[RoomPostFoldGeneration],
    pass: &mut RoomWakeReadPass,
) -> Result<Vec<LoadedRoomFold>, CoreStoreError> {
    let mut loaded = Vec::new();
    for generation in generations {
        let Some(snapshot) = pass.room(store, &generation.room_id)? else {
            continue;
        };
        let Some(member) = member_for_agent(&snapshot.members, &agent.agent_id) else {
            continue;
        };
        let ack_cursor = member.ack_cursor;
        let mut generation = generation.clone();
        generation
            .digest_folded_seqs
            .retain(|seq| *seq > ack_cursor);
        if let (Some(low), Some(high)) = (
            generation.digest_folded_seqs.first().copied(),
            generation.digest_folded_seqs.last().copied(),
        ) {
            generation.digest_low_seq = low;
            generation.digest_high_seq = high;
        }
        // The acknowledgement cursor excludes already-read posts; exact folded
        // sequences also exclude gaps occupied by other wakes or room signals.
        let events = pass.events(store, &generation.room_id, &generation.digest_folded_seqs)?;
        let folded = generation
            .digest_folded_seqs
            .iter()
            .copied()
            .collect::<HashSet<_>>();
        let owned_posts = events
            .iter()
            .filter(|event| folded.contains(&event.seq))
            .filter_map(|event| {
                event
                    .author
                    .as_member_key()
                    .map(|author| (event.seq, display_name(&snapshot.members, &author)))
            })
            .collect::<Vec<_>>();
        loaded.push(LoadedRoomFold {
            generation,
            room_name: snapshot.room.title.clone(),
            authors: owned_posts,
            urgent_seqs: events
                .iter()
                .filter(|event| {
                    folded.contains(&event.seq)
                        && event.seq > ack_cursor
                        && event
                            .body
                            .get("urgent")
                            .and_then(serde_json::Value::as_bool)
                            == Some(true)
                })
                .map(|event| format!("[#{}]", event.seq))
                .collect(),
        });
    }
    Ok(loaded)
}

fn render_fold_block(folds: &[LoadedRoomFold], noticed_rooms: &HashSet<String>) -> Option<String> {
    let rendered = folds
        .iter()
        .filter(|fold| {
            !noticed_rooms.contains(&fold.generation.room_id)
                && !fold.generation.digest_folded_seqs.is_empty()
        })
        .map(|fold| {
            let generation = &fold.generation;
            let posts = fold
                .authors
                .iter()
                .map(|(seq, author)| RoomDigestPost { seq: *seq, author })
                .collect::<Vec<_>>();
            let mut line = prefrontal_core::wakes::render::render_room_digest_line(&RoomDigest {
                room_name: &fold.room_name,
                digest_folded_seqs: &generation.digest_folded_seqs,
                digest_low_seq: generation.digest_low_seq,
                digest_high_seq: generation.digest_high_seq,
                // Legacy fold generations don't carry per-post addressing facts.
                digest_addressed_count: 0,
                posts: &posts,
            });
            if !fold.urgent_seqs.is_empty() {
                line.push_str(&format!(", urgent posts: {}", fold.urgent_seqs.join(", ")));
            }
            line
        })
        .collect::<Vec<_>>();
    (!rendered.is_empty()).then(|| format!("Room posts\n{}", rendered.join("\n")))
}

/// Rebuild queued room notices and board-hygiene digests at the final delivery
/// boundary. Acknowledged posts and obsolete board claims are removed; unread
/// counts come from the member cursor in the current room snapshot.
pub fn render_room_notice_payload(
    store: &AlfonsoCoreStore,
    payload: &mut Value,
    now: i64,
) -> Result<bool, String> {
    let Some(metadata) = payload.get("room_notice").cloned() else {
        return Ok(true);
    };
    let agent_id = metadata
        .get("agent_id")
        .and_then(Value::as_str)
        .ok_or_else(|| "room notice render context has no agent id".to_owned())?;
    let fire_ids = metadata
        .get("fire_ids")
        .and_then(Value::as_array)
        .ok_or_else(|| "room notice render context has no fire ids".to_owned())?
        .iter()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let fold_fire_ids = metadata
        .get("fold_fire_ids")
        .and_then(Value::as_array)
        .ok_or_else(|| "room notice render context has no fold fire ids".to_owned())?
        .iter()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect::<HashSet<_>>();
    let mode = match metadata.get("mode").and_then(Value::as_str) {
        Some("idle") => RenderMode::Idle,
        Some("busy") => RenderMode::Busy,
        _ => return Err("room notice render context has an invalid mode".to_owned()),
    };
    let Some(agent) = store
        .get_agent_row(agent_id)
        .map_err(|error| error.to_string())?
        // Retirement retains the identity row but removes its live recipient.
        // Do not resolve wake policy or render a queued notice for that row.
        .filter(|agent| agent.terminal.is_none())
    else {
        if let Some(object) = payload.as_object_mut() {
            object.remove("room_notice");
        }
        payload["parts"][0]["text"] = json!("");
        return Ok(false);
    };
    let mut items = Vec::with_capacity(fire_ids.len());
    for fire_id in fire_ids {
        if let Some(fire) = store
            .bus_wake_fire(&fire_id)
            .map_err(|error| error.to_string())?
        {
            items.push(fire);
        }
    }
    let mut folds = store
        .live_fold_generations(agent_id)
        .map_err(|error| error.to_string())?
        .into_iter()
        .filter(|fold| fold_fire_ids.contains(&fold.fire.fire_id))
        .collect::<Vec<_>>();
    // Claiming a wake closes its folds before executor handoff. Rebuild those
    // exact generations from their durable claim snapshots, then apply the live
    // read cursor; a new fold opened while queued does not belong to this wake.
    let mut fold_effects = HashSet::new();
    for fire_id in &fold_fire_ids {
        if let Some(effect_id) = store
            .bus_wake_fire(fire_id)
            .map_err(|error| error.to_string())?
            .and_then(|fire| fire.effect_id)
        {
            fold_effects.insert(effect_id);
        }
    }
    for effect_id in fold_effects {
        folds.extend(
            store
                .attached_room_prompt_folds(&effect_id)
                .map_err(|error| error.to_string())?
                .into_iter()
                .filter(|fold| {
                    fold.agent_id == agent_id && fold_fire_ids.contains(&fold.fire.fire_id)
                }),
        );
    }
    folds.sort_by(|a, b| {
        (a.fold_opened_at, &a.room_id, &a.fire.fire_id).cmp(&(
            b.fold_opened_at,
            &b.room_id,
            &b.fire.fire_id,
        ))
    });
    folds.dedup_by(|a, b| a.fire.fire_id == b.fire.fire_id);
    let rendered = render_delivery(store, &agent, &items, &folds, now, mode)
        .map_err(|error| error.to_string())?;
    let Some(object) = payload.as_object_mut() else {
        return Err("room notice payload is not an object".to_owned());
    };
    object.remove("room_notice");
    payload["parts"][0]["text"] = json!(rendered);
    Ok(!payload["parts"][0]["text"]
        .as_str()
        .is_some_and(str::is_empty))
}

pub fn append_inside_system_reminder(base: &str, addition: &str) -> String {
    match base.strip_suffix("</system-reminder>") {
        Some(prefix) => format!("{}\n{}\n</system-reminder>", prefix.trim_end(), addition),
        // Preserve user-authored prompt text while framing the core-added material.
        None => format!("{base}\n<system-reminder>\n{addition}\n</system-reminder>"),
    }
}

fn render_delivery(
    store: &AlfonsoCoreStore,
    agent: &AgentRow,
    items: &[WakeFireRow],
    folds: &[RoomPostFoldGeneration],
    now: i64,
    mode: RenderMode,
) -> Result<String, CoreStoreError> {
    render_delivery_in_pass(
        store,
        agent,
        items,
        folds,
        now,
        mode,
        &mut RoomWakeReadPass::default(),
    )
}

fn render_delivery_in_pass(
    store: &AlfonsoCoreStore,
    agent: &AgentRow,
    items: &[WakeFireRow],
    folds: &[RoomPostFoldGeneration],
    now: i64,
    mode: RenderMode,
    pass: &mut RoomWakeReadPass,
) -> Result<String, CoreStoreError> {
    let items = super::commands::refresh_board_hygiene_items(store, agent, items, now)?;
    let items = items.as_slice();
    let mut addressed = Vec::new();
    for fire in items.iter().filter(|fire| {
        fire.source_kind == WakeSourceKind::RoomPost
            && fire.delivery_action == prefrontal_core_store::wake_policy::UrgencyAction::Wake
    }) {
        if let Some(fire) = render_addressed_fire_in_pass(store, &agent.agent_id, fire, pass)? {
            addressed.push(fire);
        }
    }
    // One room may carry both queued wakes and a held fold. Merge them before
    // applying the five-post cap so neither the count nor the body is duplicated.
    let noticed_rooms = addressed
        .iter()
        .filter_map(|fire| match fire {
            AddressedFire::Post(post) => Some(post.room_id.clone()),
            AddressedFire::MeetingHand(_) => None,
        })
        .collect::<HashSet<_>>();
    let loaded_folds = load_room_folds_in_pass(store, agent, folds, pass)?;
    let mut room_notices = render_addressed_notices(addressed, &loaded_folds, mode);
    let fold_block = render_fold_block(&loaded_folds, &noticed_rooms);
    let has_non_room = items
        .iter()
        .any(|fire| fire.source_kind != WakeSourceKind::RoomPost);
    // Test the actual rendered contributions, not their markup: meeting hands
    // have directed text rather than channel-notice or digest tags. A mixed wake
    // must retain its non-room content even when every room post has been read.
    if !has_non_room && room_notices.is_empty() && fold_block.is_none() {
        return Ok(String::new());
    }
    if !has_non_room && room_notices.len() == 1 && fold_block.is_none() {
        return Ok(room_notices.remove(0));
    }

    let mut digest = compose_wake_digest(items, mode);
    for notice in room_notices {
        let body = notice
            .strip_prefix("<system-reminder>\n")
            .and_then(|text| text.strip_suffix("\n</system-reminder>"))
            .unwrap_or(&notice);
        digest = append_inside_system_reminder(&digest, body);
    }
    if let Some(block) = fold_block {
        digest = append_inside_system_reminder(&digest, &block);
    }
    Ok(digest)
}

#[cfg(test)]
mod tests {
    #[test]
    fn appended_core_material_is_wrapped_without_relabeling_user_text() {
        assert_eq!(
            super::append_inside_system_reminder("User request", "Room digest"),
            "User request\n<system-reminder>\nRoom digest\n</system-reminder>"
        );
        assert_eq!(
            super::append_inside_system_reminder(
                "<system-reminder>\nNotice\n</system-reminder>",
                "Room digest"
            ),
            "<system-reminder>\nNotice\nRoom digest\n</system-reminder>"
        );
    }

    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;

    use cortexkit_role_agent_inbox::post::Attention;
    use prefrontal_core::rooms::{
        AckRoomInput, CreateRoomInput, EnterRoomInput, JoinPolicy, ReadRoomInput, RoomInviteeInput,
        RoomKind, RoomPostInput, RoomRsvp, RoomSignalInput, RoomState, RsvpRoomInput,
    };
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    use prefrontal_core_store::inbox::{
        ActivityObservation, ClaimReply, ClaimTrigger, ClaimedInbox, InboxClaim, InboxItem,
        InboxTarget,
    };
    use prefrontal_core_store::wake_delivery::CreateWakeFireInput;
    use prefrontal_core_store::wake_policy::{UpsertWakePolicyInput, UrgencyAction, WakeScopeKind};
    use serde_json::json;

    use super::*;

    static NEXT_STORE: AtomicU64 = AtomicU64::new(0);

    struct TestStore {
        store: std::sync::Arc<AlfonsoCoreStore>,
        root: PathBuf,
        machine_id: String,
    }

    impl Drop for TestStore {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    fn test_store(label: &str) -> TestStore {
        let serial = NEXT_STORE.fetch_add(1, Ordering::Relaxed);
        let root = prefrontal_test_support::scratch_root().join(format!(
            "prefrontal-room-posts-{label}-{}-{serial}",
            std::process::id()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let descriptor = prefrontal_core_store::dev_descriptor(
            &format!("room-posts-{label}-{serial}"),
            root.join("core.sqlite").to_string_lossy().to_string(),
        );
        let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap());
        let machine_id = store.ensure_local_machine_binding().unwrap().machine_id;
        TestStore {
            store,
            root,
            machine_id,
        }
    }

    fn add_agent(test: &TestStore, name: &str, session: &str, now: i64) -> AgentRow {
        let row = test
            .store
            .create_agent_row(&CreateAgentRow {
                name: name.to_owned(),
                tag: name.to_ascii_lowercase(),
                role: AgentRole::Head,
                project_id: Some(format!("project-{}", name.to_ascii_lowercase())),
                workspace_id: Some("workspace-room-tests".to_owned()),
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: test.machine_id.clone(),
                    harness: ResidenceHarness::OpenCode,
                    address_json: format!(
                        r#"{{"server":"room-tests","session":"{session}","version":1}}"#
                    ),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: now,
            })
            .unwrap();
        test.store.get_agent_row(&row.agent_id).unwrap().unwrap()
    }

    fn identity(session: &str) -> RoomIdentity {
        RoomIdentity::new("opencode", session)
    }

    fn invitee(agent: &AgentRow, session: &str) -> RoomInviteeInput {
        RoomInviteeInput {
            identity: identity(session),
            agent_id: Some(agent.agent_id.clone()),
            display_name: Some(agent.name.clone()),
            role: prefrontal_core::rooms::RoomMemberRole::Member,
            last_route: None,
        }
    }

    fn create_channel(
        test: &TestStore,
        room_id: &str,
        chair: (&AgentRow, &str),
        members: &[(&AgentRow, &str)],
        now: i64,
    ) -> RoomSnapshot {
        let mut input = CreateRoomInput::meeting(
            room_id,
            members
                .iter()
                .map(|(agent, session)| invitee(agent, session))
                .collect(),
        );
        input.room_id = Some(room_id.to_owned());
        input.mode = RoomKind::Channel;
        input.join_policy = JoinPolicy::InviteOnly;
        input.chair_display_name = Some(chair.0.name.clone());
        input.chair_agent_id = Some(chair.0.agent_id.clone());
        input.now = Some(now);
        let mut snapshot =
            prefrontal_core_store::bus_outbox::with_room_caller(&identity(chair.1), || {
                test.store.create_room(&identity(chair.1), &input)
            })
            .unwrap();
        for (offset, (_, session)) in members.iter().enumerate() {
            snapshot = test
                .store
                .enter(
                    room_id,
                    &identity(session),
                    &EnterRoomInput {
                        last_route: None,
                        send_id: None,
                        now: Some(now + 1 + offset as i64),
                    },
                )
                .unwrap();
        }
        snapshot
    }

    fn create_active_meeting(
        test: &TestStore,
        room_id: &str,
        chair: (&AgentRow, &str),
        member: (&AgentRow, &str),
        now: i64,
    ) -> RoomSnapshot {
        let mut input = CreateRoomInput::meeting(room_id, vec![invitee(member.0, member.1)]);
        input.room_id = Some(room_id.to_owned());
        input.min_quorum = Some(2);
        input.chair_display_name = Some(chair.0.name.clone());
        input.chair_agent_id = Some(chair.0.agent_id.clone());
        input.now = Some(now);
        prefrontal_core_store::bus_outbox::with_room_caller(&identity(chair.1), || {
            test.store.create_room(&identity(chair.1), &input)
        })
        .unwrap();
        test.store
            .rsvp(
                room_id,
                &identity(member.1),
                &RsvpRoomInput {
                    rsvp: RoomRsvp::Accepted,
                    now: Some(now + 1),
                },
            )
            .unwrap();
        test.store
            .enter(
                room_id,
                &identity(chair.1),
                &EnterRoomInput {
                    last_route: None,
                    send_id: None,
                    now: Some(now + 2),
                },
            )
            .unwrap();
        let snapshot = test
            .store
            .enter(
                room_id,
                &identity(member.1),
                &EnterRoomInput {
                    last_route: None,
                    send_id: None,
                    now: Some(now + 3),
                },
            )
            .unwrap();
        assert_eq!(snapshot.room.state, RoomState::Active);
        snapshot
    }

    fn post(
        test: &TestStore,
        room_id: &str,
        author: &str,
        text: &str,
        reply_to_seq: Option<i64>,
        urgent: bool,
        now: i64,
    ) -> RoomEventRecord {
        let outcome = test
            .store
            .post_with_events_with_urgent(
                room_id,
                &identity(author),
                &RoomPostInput {
                    text: text.to_owned(),
                    reply_to_seq,
                    lease_generation: None,
                    send_id: Some(format!("send-{room_id}-{now}")),
                    now: Some(now),
                },
                urgent,
            )
            .unwrap();
        let event = outcome
            .events
            .iter()
            .find(|event| event.kind == RoomEventKind::Post)
            .unwrap()
            .clone();
        produce_room_posts(&test.store, &outcome.snapshot).unwrap();
        event
    }

    fn room_policy(test: &TestStore, agent: &AgentRow, quiet: bool, break_through: bool, now: i64) {
        test.store
            .upsert_wake_policy(&UpsertWakePolicyInput {
                scope_kind: WakeScopeKind::Agent,
                scope_key: agent.agent_id.clone(),
                source_kind: WakeSourceKind::RoomPost,
                source_key: String::new(),
                urgency_action: None,
                min_interval_ms: Some(0),
                coalesce_window_ms: None,
                debounce_ms: Some(30 * 60_000),
                debounce_cap_ms: Some(60 * 60_000),
                quiet_start_local: quiet.then(|| "22:00".to_owned()),
                quiet_end_local: quiet.then(|| "00:00".to_owned()),
                quiet_zone: quiet.then(|| "UTC".to_owned()),
                break_through: Some(break_through),
                created_by: "test:room-cadence".to_owned(),
                now,
            })
            .unwrap();
    }

    fn at(hour: u32, minute: u32) -> i64 {
        Utc.with_ymd_and_hms(2026, 1, 2, hour, minute, 0)
            .single()
            .unwrap()
            .timestamp_millis()
    }

    #[test]
    fn replay_thread_scope_folds_nonparticipants_without_per_seq_rows() {
        let test = test_store("thread-scope");
        let base = at(10, 0);
        let pine = add_agent(&test, "PINE", "pine", base - 10);
        let willow = add_agent(&test, "WILLOW", "willow", base - 9);
        let outsider = add_agent(&test, "OUTSIDER", "outsider", base - 8);
        create_channel(
            &test,
            "fleet-notices",
            (&pine, "pine"),
            &[(&willow, "willow"), (&outsider, "outsider")],
            base - 7,
        );

        let root = post(
            &test,
            "fleet-notices",
            "pine",
            "debugging the wake stream",
            None,
            false,
            base,
        );
        let reply = post(
            &test,
            "fleet-notices",
            "willow",
            "confirmed",
            Some(root.seq),
            false,
            base + 3_000,
        );

        // Inbox: one fold item per recipient, no per-seq rows. The reply
        // answers pine's post, so only pine's item wakes; the other
        // recipients ride the next wake.
        for (agent, name, attention) in [
            (&outsider, "outsider", Attention::Ride),
            (&pine, "pine", Attention::Wake),
            (&willow, "willow", Attention::Ride),
        ] {
            let items = inbox_items(&test, &agent.agent_id);
            assert_eq!(
                items.len(),
                1,
                "{name} gets exactly one fold item, never one row per post"
            );
            assert_eq!(items[0].notice.attention, attention, "{name}");
        }
        let claim = claim_inbox(&test, &pine.agent_id, base + 4_000).unwrap();
        assert_eq!(
            snapshot_seqs(&claim),
            vec![reply.seq],
            "the addressed participant receives the reply, not its own root post"
        );
    }

    #[test]
    fn urgent_channel_post_shares_one_fold_with_ordinary_posts() {
        let test = test_store("a16-gap");
        let base = at(21, 0);
        let chair = add_agent(&test, "CHAIR", "chair", base - 10);
        let member = add_agent(&test, "MEMBER", "member", base - 9);
        let other = add_agent(&test, "OTHER", "other", base - 8);
        room_policy(&test, &member, true, true, base - 7);
        create_channel(
            &test,
            "gap-room",
            (&chair, "chair"),
            &[(&member, "member"), (&other, "other")],
            base - 6,
        );
        let seq1 = post(
            &test,
            "gap-room",
            "chair",
            "ordinary one",
            None,
            false,
            at(22, 10),
        );
        let seq2 = post(
            &test,
            "gap-room",
            "chair",
            "@all urgent two",
            None,
            true,
            at(22, 15),
        );
        let seq3 = post(
            &test,
            "gap-room",
            "other",
            "ordinary three",
            None,
            false,
            at(22, 20),
        );

        // One fold item carries all three posts: the urgent post wakes,
        // the ordinary posts ride it, and nothing is stored per seq.
        for (agent, count) in [(&member, 1), (&other, 1)] {
            let items = inbox_items(&test, &agent.agent_id);
            assert_eq!(items.len(), count);
        }
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        let claim = claim_inbox(&test, &member.agent_id, at(22, 20)).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![seq1.seq, seq2.seq, seq3.seq]);
        land_claim(&test, &claim, at(22, 20));
        assert!(inbox_items(&test, &member.agent_id).is_empty());
    }

    #[test]
    fn urgent_channel_post_wakes_through_quiet() {
        use crate::wake_external_events::evaluate_delivery_policy;
        let (test, _, member) = audit_fixture("window-urgent");
        // Quiet hours hold an ordinary post, but do not hold an urgent broadcast.
        test.store
            .upsert_wake_policy(&UpsertWakePolicyInput {
                scope_kind: WakeScopeKind::Agent,
                scope_key: member.agent_id.clone(),
                source_kind: WakeSourceKind::RoomPost,
                source_key: String::new(),
                urgency_action: None,
                min_interval_ms: None,
                coalesce_window_ms: None,
                debounce_ms: None,
                debounce_cap_ms: None,
                quiet_start_local: Some("22:00".into()),
                quiet_end_local: Some("00:00".into()),
                quiet_zone: Some("UTC".into()),
                break_through: None,
                created_by: "test".into(),
                now: at(21, 0),
            })
            .unwrap();
        let ordinary = post(
            &test,
            "audit-room",
            "chair",
            "@MEMBER ordinary",
            None,
            false,
            at(22, 5),
        );
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        let policy = crate::wake_external_events::effective_policy_for_agent(
            &test.store,
            &member,
            WakeSourceKind::RoomPost,
            "audit-room",
        )
        .unwrap();
        let held = evaluate_delivery_policy(&policy, at(22, 5), None, None, false, false);
        assert_eq!(held.action, UrgencyAction::Piggyback);
        assert_eq!(held.held_until_ms, Some(at(0, 0) + 86_400_000));
        let through = post(
            &test,
            "audit-room",
            "chair",
            "@all urgent",
            None,
            true,
            at(22, 6),
        );
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        let open = evaluate_delivery_policy(&policy, at(22, 6), None, None, false, true);
        assert_eq!(open.action, UrgencyAction::Wake);
        let claim = claim_inbox(&test, &member.agent_id, at(22, 6)).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![ordinary.seq, through.seq]);
        land_claim(&test, &claim, at(22, 6));
        assert!(inbox_items(&test, &member.agent_id).is_empty());
    }

    #[test]
    fn unrelated_wake_outside_quiet_piggybacks_the_live_room_fold() {
        let test = test_store("c12-piggyback");
        let base = at(10, 0);
        let chair = add_agent(&test, "CHAIR", "chair", base - 10);
        let member = add_agent(&test, "MEMBER", "member", base - 9);
        create_channel(
            &test,
            "piggyback-room",
            (&chair, "chair"),
            &[(&member, "member")],
            base - 8,
        );
        let folded = post(
            &test,
            "piggyback-room",
            "chair",
            "ordinary update",
            None,
            false,
            base,
        );
        test.store
            .enqueue_wake_fire(&CreateWakeFireInput {
                episode_key: None,
                origin_flow_id: None,
                origin_flow_version: None,
                claimed_kind: None,
                requested_action: None,
                action_cap: None,
                agent_id: member.agent_id.clone(),
                source_kind: WakeSourceKind::Schedule,
                source_key: "daily".to_owned(),
                input_key: "daily:one".to_owned(),
                user_prose: "Scheduled reminder".to_owned(),
                machine_value: json!({}),
                delivery_directory: None,
                delivery_action: UrgencyAction::Wake,
                due_at: base + 1_000,
                created_at: base + 1_000,
            })
            .unwrap();

        assert_eq!(inbox_items(&test, &member.agent_id).len(), 1);
        // The rider cannot anchor its own claim; the member's next wake
        // carries it. An addressed follow-up starts that wake.
        let addressed = post(
            &test,
            "piggyback-room",
            "chair",
            "@MEMBER heads up",
            None,
            false,
            base + 3_000,
        );
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        let claim = claim_inbox(&test, &member.agent_id, base + 3_000).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![folded.seq, addressed.seq]);
        land_claim(&test, &claim, base + 3_000);
        assert!(
            inbox_items(&test, &member.agent_id).is_empty(),
            "no remainder is left behind"
        );
    }

    fn unread_for(test: &TestStore, room_id: &str, member: &AgentRow) -> i64 {
        let snapshot = test.store.get_room(room_id).unwrap().unwrap();
        let record = member_for_agent(&snapshot.members, &member.agent_id).unwrap();
        snapshot.head_seq - record.ack_cursor
    }

    /// Pending room inbox items for one recipient, in insert order.
    fn inbox_items(test: &TestStore, agent_id: &str) -> Vec<InboxItem> {
        test.store
            .inbox_pending_items(&InboxTarget::Head(agent_id.to_owned()))
            .unwrap()
    }

    /// Claim one room-fold delivery for an idle head, as the scheduler would.
    /// Returns the claim; use its fold snapshots for the posts it carries.
    fn claim_inbox(test: &TestStore, agent_id: &str, now: i64) -> Option<ClaimedInbox> {
        let target = InboxTarget::Head(agent_id.to_owned());
        let ids: Vec<String> = test
            .store
            .inbox_pending_items(&target)
            .unwrap()
            .into_iter()
            .map(|item| item.item_id)
            .collect();
        if ids.is_empty() {
            return None;
        }
        match test
            .store
            .inbox_claim(&InboxClaim {
                target,
                candidate_ids: ids,
                trigger: ClaimTrigger::Wake,
                expected_residence_epoch: 0,
                observation: ActivityObservation {
                    boot_id: "boot".into(),
                    sequence: 1,
                    idle: true,
                    capabilities: json!({}),
                },
                ride_only_ids: vec![],
                now_ms: now,
            })
            .unwrap()
        {
            ClaimReply::Claimed(claimed) => Some(claimed),
            _ => None,
        }
    }

    /// The post seqs in a claimed fold snapshot, in post order.
    fn snapshot_seqs(claim: &ClaimedInbox) -> Vec<i64> {
        let mut seqs: Vec<i64> = claim
            .folds
            .iter()
            .flat_map(|fold| fold.posts.iter().map(|post| post.seq))
            .collect();
        seqs.sort_unstable();
        seqs
    }

    #[test]
    fn replies_in_one_thread_share_one_channel_notice() {
        let test = test_store("grouped-thread-notice");
        let base = at(10, 0);
        let chair = add_agent(&test, "CHAIR", "chair", base - 10);
        let member = add_agent(&test, "MEMBER", "member", base - 9);
        let willow = add_agent(&test, "WILLOW", "willow", base - 8);
        let lake = add_agent(&test, "LAKE", "lake", base - 7);
        create_channel(
            &test,
            "fleet-notices",
            (&chair, "chair"),
            &[(&member, "member"), (&willow, "willow"), (&lake, "lake")],
            base - 6,
        );
        let root = post(
            &test,
            "fleet-notices",
            "member",
            "does anyone see the stall?",
            None,
            false,
            base,
        );
        // Replies arrive out of author order; the notice lists them by seq.
        let first = post(
            &test,
            "fleet-notices",
            "lake",
            "not here",
            Some(root.seq),
            false,
            base + 1_000,
        );
        let second = post(
            &test,
            "fleet-notices",
            "willow",
            "@MEMBER yes, since 09:40",
            Some(root.seq),
            false,
            base + 2_000,
        );
        let third = post(
            &test,
            "fleet-notices",
            "chair",
            "looking",
            Some(root.seq),
            false,
            base + 3_000,
        );

        let claim = claim_inbox(&test, &member.agent_id, base + 4_000).unwrap();
        // One notice carries the other members' replies in seq order, never
        // the recipient's own root post.
        assert_eq!(
            snapshot_seqs(&claim),
            vec![first.seq, second.seq, third.seq],
        );
    }

    #[test]
    fn addressed_posts_in_two_rooms_render_two_notices() {
        let test = test_store("grouped-two-rooms");
        let base = at(10, 0);
        let chair = add_agent(&test, "CHAIR", "chair", base - 10);
        let member = add_agent(&test, "MEMBER", "member", base - 9);
        for (offset, room) in [(0, "room-a"), (1, "room-b")] {
            create_channel(
                &test,
                room,
                (&chair, "chair"),
                &[(&member, "member")],
                base - 8 + offset * 3,
            );
        }
        post(&test, "room-a", "chair", "@MEMBER a", None, false, base);
        post(
            &test,
            "room-b",
            "chair",
            "@MEMBER b",
            None,
            false,
            base + 2_000,
        );
        // One item per room; each snapshot carries its own room's post.
        assert_eq!(inbox_items(&test, &member.agent_id).len(), 2);
        let claim = claim_inbox(&test, &member.agent_id, base + 3_000).unwrap();
        assert_eq!(claim.items.len(), 2);
        let mut rooms: Vec<String> = claim
            .folds
            .iter()
            .map(|fold| fold.fold.room_id.clone())
            .collect();
        rooms.sort();
        assert_eq!(rooms, vec!["room-a", "room-b"]);
    }

    #[test]
    fn single_addressed_post_notice_carries_count_author_and_text() {
        let test = test_store("grouped-single");
        let base = at(10, 0);
        let chair = add_agent(&test, "CHAIR", "chair", base - 10);
        let member = add_agent(&test, "MEMBER", "member", base - 9);
        create_channel(
            &test,
            "fleet-notices",
            (&chair, "chair"),
            &[(&member, "member")],
            base - 8,
        );
        let event = post(
            &test,
            "fleet-notices",
            "chair",
            "@MEMBER please review",
            None,
            false,
            base,
        );
        // The mention reaches the member as one fold item carrying the post.
        assert_eq!(inbox_items(&test, &member.agent_id).len(), 1);
        let claim = claim_inbox(&test, &member.agent_id, base + 1_000).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![event.seq]);
        assert!(claim.folds[0].posts[0]
            .body
            .to_string()
            .contains("please review"));
        // One unread post: the setup events were read before it arrived.
        rusqlite::Connection::open(test.root.join("core.sqlite"))
            .unwrap()
            .execute(
                "UPDATE room_members SET ack_cursor=?1 WHERE room_id='fleet-notices' AND agent_id=?2",
                rusqlite::params![event.seq - 1, member.agent_id],
            )
            .unwrap();
        let unread = unread_for(&test, "fleet-notices", &member);
        assert_eq!(unread, 1);
    }

    #[test]
    fn queued_room_notice_is_suppressed_when_every_post_is_acknowledged() {
        let test = test_store("queued-notice-ack-all");
        let base = at(10, 0);
        let chair = add_agent(&test, "CHAIR", "chair", base - 10);
        let member = add_agent(&test, "MEMBER", "member", base - 9);
        create_channel(
            &test,
            "queued-room",
            (&chair, "chair"),
            &[(&member, "member")],
            base - 8,
        );
        let first = post(
            &test,
            "queued-room",
            "chair",
            "@MEMBER read before handoff",
            None,
            false,
            base,
        );
        let served = test
            .store
            .read(
                "queued-room",
                &identity("member"),
                &ReadRoomInput {
                    since_seq: 0,
                    limit: None,
                },
            )
            .unwrap()
            .served_seq;
        test.store
            .ack_with_events(
                "queued-room",
                &identity("member"),
                &AckRoomInput {
                    ack_seq: first.seq,
                    watermark_seq: Some(served),
                    now: Some(base + 2_000),
                },
            )
            .unwrap();
        // Every post read means no free post: the pending item claims
        // nothing until a new post arrives.
        let ids: Vec<String> = inbox_items(&test, &member.agent_id)
            .iter()
            .map(|item| item.item_id.clone())
            .collect();
        assert_eq!(ids.len(), 1);
        assert!(matches!(
            test.store
                .inbox_claim(&InboxClaim {
                    target: InboxTarget::Head(member.agent_id.clone()),
                    candidate_ids: ids,
                    trigger: ClaimTrigger::Wake,
                    expected_residence_epoch: 0,
                    observation: ActivityObservation {
                        boot_id: "boot".into(),
                        sequence: 1,
                        idle: true,
                        capabilities: json!({}),
                    },
                    ride_only_ids: vec![],
                    now_ms: base + 3_000,
                })
                .unwrap(),
            ClaimReply::NothingClaimable
        ));
        // A new post after the ack delivers only itself.
        let fresh = post(
            &test,
            "queued-room",
            "chair",
            "@MEMBER after the handoff",
            None,
            false,
            base + 4_000,
        );
        let claim = claim_inbox(&test, &member.agent_id, base + 4_000).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![fresh.seq]);
        land_claim(&test, &claim, base + 4_000);
        assert!(inbox_items(&test, &member.agent_id).is_empty());
    }

    #[test]
    fn unaddressed_channel_fold_never_wakes_an_idle_member_by_itself() {
        let test = test_store("channel-unaddressed-never-wakes");
        let base = at(10, 0);
        let chair = add_agent(&test, "CHAIR", "chair", base - 10);
        let member = add_agent(&test, "MEMBER", "member", base - 9);
        create_channel(
            &test,
            "fleet-notices",
            (&chair, "chair"),
            &[(&member, "member")],
            base - 8,
        );
        // An unaddressed channel post names nobody: its fold item rides with
        // Ride attention instead of starting a wake claim.
        let folded = post(
            &test,
            "fleet-notices",
            "chair",
            "MEMBER, fyi: ordinary update",
            None,
            false,
            base,
        );
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Ride);

        // Past the default debounce, past the default cap, and a day later the
        // item is still a rider: it never starts a turn by itself.
        for now in [base + 31 * 60_000, base + 61 * 60_000, base + 86_400_000] {
            assert!(claim_inbox(&test, &member.agent_id, now).is_none());
            let items = inbox_items(&test, &member.agent_id);
            assert_eq!(items.len(), 1);
            assert_eq!(
                items[0].notice.attention,
                Attention::Ride,
                "unaddressed post stays a rider at {now}"
            );
        }

        // A later addressed post wakes the member and carries the held post.
        let later = base + 86_400_000 + 1_000;
        let addressed = post(
            &test,
            "fleet-notices",
            "chair",
            "@MEMBER please look",
            None,
            false,
            later,
        );
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        let claim = claim_inbox(&test, &member.agent_id, later).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![folded.seq, addressed.seq]);
    }

    #[test]
    fn unaddressed_channel_fold_rides_any_other_wake_after_its_deadline() {
        let test = test_store("channel-unaddressed-rides");
        let base = at(10, 0);
        let chair = add_agent(&test, "CHAIR", "chair", base - 10);
        let member = add_agent(&test, "MEMBER", "member", base - 9);
        create_channel(
            &test,
            "fleet-notices",
            (&chair, "chair"),
            &[(&member, "member")],
            base - 8,
        );
        // The unaddressed post is a rider: it never starts a turn by itself.
        let folded = post(
            &test,
            "fleet-notices",
            "chair",
            "ordinary",
            None,
            false,
            base,
        );
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Ride);
        let later = base + 2 * 60 * 60_000;
        test.store
            .enqueue_wake_fire(&CreateWakeFireInput {
                episode_key: None,
                origin_flow_id: None,
                origin_flow_version: None,
                claimed_kind: None,
                requested_action: None,
                action_cap: None,
                agent_id: member.agent_id.clone(),
                source_kind: WakeSourceKind::Schedule,
                source_key: "daily".to_owned(),
                input_key: "daily:later".to_owned(),
                user_prose: "Scheduled reminder".to_owned(),
                machine_value: json!({}),
                delivery_directory: None,
                delivery_action: UrgencyAction::Wake,
                due_at: later,
                created_at: later,
            })
            .unwrap();

        // An addressed post starts the wake that carries the held rider: the
        // Wake edition replaces the Ride one, and one claim delivers both.
        let addressed = post(
            &test,
            "fleet-notices",
            "chair",
            "@MEMBER hello",
            None,
            false,
            later,
        );
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        let claim = claim_inbox(&test, &member.agent_id, later).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![folded.seq, addressed.seq]);
        land_claim(&test, &claim, later);
        assert!(
            inbox_items(&test, &member.agent_id).is_empty(),
            "no remainder is left behind"
        );
    }

    #[test]
    fn channel_named_mentions_still_wake_immediately() {
        let test = test_store("channel-mention-wakes");
        let base = at(10, 0);
        let chair = add_agent(&test, "CHAIR", "chair", base - 10);
        let member = add_agent(&test, "MEMBER", "member", base - 9);
        create_channel(
            &test,
            "fleet-notices",
            (&chair, "chair"),
            &[(&member, "member")],
            base - 8,
        );
        for (offset, text) in [(0, "@MEMBER ping"), (60_000, "@MEMBER @all heads up")] {
            let now = base + offset;
            let event = post(&test, "fleet-notices", "chair", text, None, false, now);
            // Each named mention wakes immediately: one Wake item per post,
            // each delivered exactly once in order.
            let items = inbox_items(&test, &member.agent_id);
            assert_eq!(items.len(), 1, "{text}");
            assert_eq!(items[0].notice.attention, Attention::Wake, "{text}");
            let claim = claim_inbox(&test, &member.agent_id, now).unwrap();
            assert_eq!(snapshot_seqs(&claim), vec![event.seq], "{text}");
            land_claim(&test, &claim, now);
        }
        assert!(inbox_items(&test, &member.agent_id).is_empty());
    }

    #[test]
    fn channel_reply_wakes_only_parent_author_and_folds_other_participants() {
        let test = test_store("channel-direct-reply");
        let base = at(10, 0);
        let chair = add_agent(&test, "CHAIR", "chair", base - 10);
        let a = add_agent(&test, "A", "a", base - 9);
        let b = add_agent(&test, "B", "b", base - 8);
        create_channel(
            &test,
            "fleet-notices",
            (&chair, "chair"),
            &[(&a, "a"), (&b, "b")],
            base - 7,
        );
        let root = post(&test, "fleet-notices", "chair", "root", None, false, base);
        let first = post(
            &test,
            "fleet-notices",
            "a",
            "first",
            Some(root.seq),
            false,
            base + 3_000,
        );
        // A reply wakes only its parent author: B's reply answers A's post,
        // so A wakes while B (its author) and the chair (unaddressed) ride.
        let reply = post(
            &test,
            "fleet-notices",
            "b",
            "second",
            Some(first.seq),
            false,
            base + 6_000,
        );
        for (agent, attention) in [
            (&a, Attention::Wake),
            (&b, Attention::Ride),
            (&chair, Attention::Wake),
        ] {
            let items = inbox_items(&test, &agent.agent_id);
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].notice.attention, attention, "{}", agent.name);
        }
        // A's wake carries the reply exactly once; B's rider alone anchors
        // no wake claim.
        let claim = claim_inbox(&test, &a.agent_id, base + 6_000).unwrap();
        assert!(snapshot_seqs(&claim).contains(&reply.seq));
        land_claim(&test, &claim, base + 6_000);
        let lone = inbox_items(&test, &b.agent_id);
        assert_eq!(lone.len(), 1);
        assert!(matches!(
            test.store
                .inbox_claim(&InboxClaim {
                    target: InboxTarget::Head(b.agent_id.clone()),
                    candidate_ids: lone.iter().map(|item| item.item_id.clone()).collect(),
                    trigger: ClaimTrigger::Wake,
                    expected_residence_epoch: 0,
                    observation: ActivityObservation {
                        boot_id: "boot".into(),
                        sequence: 1,
                        idle: true,
                        capabilities: json!({}),
                    },
                    ride_only_ids: vec![],
                    now_ms: base + 6_000,
                })
                .unwrap(),
            ClaimReply::NothingClaimable
        ));
    }

    #[test]
    fn channel_at_all_without_urgent_folds_for_every_recipient_even_the_chair() {
        for sender in ["chair", "a"] {
            let test = test_store("channel-broadcast");
            let base = at(10, 0);
            let chair = add_agent(&test, "CHAIR", "chair", base - 10);
            let a = add_agent(&test, "A", "a", base - 9);
            let b = add_agent(&test, "B", "b", base - 8);
            create_channel(
                &test,
                "fleet-notices",
                (&chair, "chair"),
                &[(&a, "a"), (&b, "b")],
                base - 7,
            );
            let _event = post(
                &test,
                "fleet-notices",
                sender,
                "@all announcement",
                None,
                false,
                base,
            );
            // A non-urgent @all addresses everyone as a broadcast, but the
            // broadcast alone wakes nobody: every recipient rides.
            for (member, session) in [(&chair, "chair"), (&a, "a"), (&b, "b")] {
                if sender == session {
                    continue;
                }
                let items = inbox_items(&test, &member.agent_id);
                assert_eq!(items.len(), 1, "{session} gets one fold item");
                assert_eq!(
                    items[0].notice.attention,
                    Attention::Ride,
                    "{session} rides the broadcast"
                );
            }
        }
    }

    #[test]
    fn channel_member_urgent_at_all_wakes_other_members_during_quiet_hours() {
        let test = test_store("channel-urgent");
        let base = at(10, 0);
        let chair = add_agent(&test, "CHAIR", "chair", base - 10);
        let a = add_agent(&test, "A", "a", base - 9);
        let b = add_agent(&test, "B", "b", base - 8);
        create_channel(
            &test,
            "fleet-notices",
            (&chair, "chair"),
            &[(&a, "a"), (&b, "b")],
            base - 6,
        );
        room_policy(&test, &b, true, false, base - 1);
        let event = post(
            &test,
            "fleet-notices",
            "a",
            "@all deny the prompt now",
            None,
            true,
            base,
        );
        assert_eq!(event.body["urgent"], true);
        for member in [&chair, &b] {
            let items = inbox_items(&test, &member.agent_id);
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].notice.attention, Attention::Wake);
        }
        // The urgent post bypasses the quiet window: the
        // policy stays Wake for it at night, while an ordinary post would
        // ride until morning.
        let policy = crate::wake_external_events::effective_policy_for_agent(
            &test.store,
            &b,
            WakeSourceKind::RoomPost,
            "fleet-notices",
        )
        .unwrap();
        let open = crate::wake_external_events::evaluate_delivery_policy(
            &policy, base, None, None, false, true,
        );
        assert_eq!(open.action, UrgencyAction::Wake);
        let night = crate::wake_external_events::evaluate_delivery_policy(
            &policy,
            at(22, 30),
            None,
            None,
            false,
            true,
        );
        assert_eq!(night.action, UrgencyAction::Wake);
        // The window end is still reported, but the urgent post is not held.
    }

    #[test]
    fn unaddressed_meeting_fold_still_flushes_on_its_debounce() {
        let test = test_store("meeting-unaddressed-flushes");
        let base = at(10, 0);
        let chair = add_agent(&test, "CHAIR", "chair", base - 10);
        let member = add_agent(&test, "MEMBER", "member", base - 9);
        create_active_meeting(
            &test,
            "standup",
            (&chair, "chair"),
            (&member, "member"),
            base - 8,
        );
        // A chair root addresses the meeting; the chair's own reply does not
        // address a member who has not joined that thread.
        let root = post(&test, "standup", "chair", "agenda", None, false, base);
        // The meeting start also posts a lifecycle notice; only the fold
        // item carries the posts.
        let items: Vec<InboxItem> = inbox_items(&test, &member.agent_id)
            .into_iter()
            .filter(|item| item.family == "room_post")
            .collect();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        // Deliver the root so the reply below is judged on its own.
        let claim = claim_inbox(&test, &member.agent_id, base).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![root.seq]);
        land_claim(&test, &claim, base);
        // The chair's reply to its own root is unaddressed for the member:
        // a rider, never a wake by itself, still delivered exactly once.
        let reply = post(
            &test,
            "standup",
            "chair",
            "note to self",
            Some(root.seq),
            false,
            base + 1_000,
        );
        let items: Vec<InboxItem> = inbox_items(&test, &member.agent_id)
            .into_iter()
            .filter(|item| item.family == "room_post")
            .collect();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Ride);
        // Claim only the fold item: the meeting-start lifecycle notice above
        // is covered by the lifecycle tests, not this one.
        // The rider cannot start a turn by itself: a Wake trigger with only
        // the Ride item claims nothing. The member's next wake carries it.
        let ids: Vec<String> = items.iter().map(|item| item.item_id.clone()).collect();
        assert!(
            matches!(
                test.store
                    .inbox_claim(&InboxClaim {
                        target: InboxTarget::Head(member.agent_id.clone()),
                        candidate_ids: ids,
                        trigger: ClaimTrigger::Wake,
                        expected_residence_epoch: 0,
                        observation: ActivityObservation {
                            boot_id: "boot".into(),
                            sequence: 1,
                            idle: true,
                            capabilities: json!({}),
                        },
                        ride_only_ids: vec![],
                        now_ms: base + 1_000,
                    })
                    .unwrap(),
                ClaimReply::NothingClaimable
            ),
            "a lone rider anchors no wake claim"
        );
        // An addressed reply starts the wake that carries the held rider:
        // the Wake edition replaces the Ride one and one claim delivers both.
        let addressed = post(
            &test,
            "standup",
            "chair",
            "@MEMBER please look",
            None,
            false,
            base + 2_000,
        );
        let items: Vec<InboxItem> = inbox_items(&test, &member.agent_id)
            .into_iter()
            .filter(|item| item.family == "room_post")
            .collect();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        let claim = claim_inbox(&test, &member.agent_id, base + 2_000).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![reply.seq, addressed.seq]);
        land_claim(&test, &claim, base + 2_000);
        assert!(
            inbox_items(&test, &member.agent_id)
                .iter()
                .all(|item| item.family != "room_post"),
            "no remainder is left behind"
        );
    }

    #[test]
    fn addressed_channel_post_wakes_its_named_member() {
        let test = test_store("channel-addressed-wakes");
        let base = at(10, 0);
        let chair = add_agent(&test, "CHAIR", "chair", base - 10);
        let member = add_agent(&test, "MEMBER", "member", base - 9);
        let other = add_agent(&test, "OTHER", "other", base - 8);
        create_channel(
            &test,
            "fleet-notices",
            (&chair, "chair"),
            &[(&member, "member"), (&other, "other")],
            base - 7,
        );
        // @MEMBER names the member but not the bystander: only the named
        // member's item wakes.
        let addressed = post(
            &test,
            "fleet-notices",
            "chair",
            "@MEMBER please look",
            None,
            false,
            base,
        );
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        let other_items = inbox_items(&test, &other.agent_id);
        assert_eq!(other_items.len(), 1);
        assert_eq!(other_items[0].notice.attention, Attention::Ride);
        let claim = claim_inbox(&test, &member.agent_id, base).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![addressed.seq]);
    }

    #[test]
    fn urgent_all_post_wakes_every_member() {
        let test = test_store("channel-urgent-all-wakes");
        let base = at(10, 0);
        let chair = add_agent(&test, "CHAIR", "chair", base - 10);
        let member = add_agent(&test, "MEMBER", "member", base - 9);
        create_channel(
            &test,
            "fleet-notices",
            (&chair, "chair"),
            &[(&member, "member")],
            base - 8,
        );
        // An urgent @all from the chair breaks through: every member wakes.
        let urgent = post(
            &test,
            "fleet-notices",
            "chair",
            "@all urgent update",
            None,
            true,
            base,
        );
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        let claim = claim_inbox(&test, &member.agent_id, base).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![urgent.seq]);
    }
    #[test]
    fn member_without_a_live_agent_gets_no_room_post_representation() {
        let test = test_store("c11-ineligible");
        let base = at(10, 0);
        let chair = add_agent(&test, "CHAIR", "chair", base - 10);
        let external = identity("external");
        let mut invite = RoomInviteeInput::member("opencode", "external");
        invite.display_name = Some("EXTERNAL".to_owned());
        let mut input = CreateRoomInput::meeting("ineligible-room", vec![invite]);
        input.room_id = Some("ineligible-room".to_owned());
        input.mode = RoomKind::Channel;
        input.chair_agent_id = Some(chair.agent_id.clone());
        input.now = Some(base - 9);
        prefrontal_core_store::bus_outbox::with_room_caller(&identity("chair"), || {
            test.store.create_room(&identity("chair"), &input)
        })
        .unwrap();
        test.store
            .enter(
                "ineligible-room",
                &external,
                &EnterRoomInput {
                    last_route: None,
                    send_id: None,
                    now: Some(base - 8),
                },
            )
            .unwrap();
        post(
            &test,
            "ineligible-room",
            "chair",
            "ordinary update",
            None,
            false,
            base,
        );
        let snapshot = test.store.get_room("ineligible-room").unwrap().unwrap();
        assert!(snapshot
            .members
            .iter()
            .find(|member| member.identity == external)
            .unwrap()
            .agent_id
            .is_none());
        let connection = rusqlite::Connection::open(test.root.join("core.sqlite")).unwrap();
        let representations: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM wake_fire WHERE source_key = 'ineligible-room'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(representations, 0);
    }

    #[test]
    fn meeting_hand_remints_an_addressed_room_post_wake_for_the_chair() {
        let test = test_store("c13-hand");
        let base = at(10, 0);
        let chair = add_agent(&test, "CHAIR", "chair", base - 10);
        let raiser = add_agent(&test, "RAISER", "raiser", base - 9);
        create_active_meeting(
            &test,
            "meeting-hand",
            (&chair, "chair"),
            (&raiser, "raiser"),
            base,
        );
        let outcome = test
            .store
            .signal_with_events(
                "meeting-hand",
                &identity("raiser"),
                &RoomSignalInput {
                    seq: None,
                    kind: SignalKind::RequestStage,
                    note: Some("please".to_owned()),
                    send_id: Some("hand-one".to_owned()),
                    now: Some(base + 10_000),
                },
            )
            .unwrap();
        let hand = outcome
            .events
            .iter()
            .find(|event| is_meeting_hand(event))
            .unwrap();
        // A raised hand wakes its chair through the inbox: one Wake fold
        // item keyed by the hand's seq, ready to anchor the chair's next wake.
        let report = produce_room_posts(&test.store, &outcome.snapshot).unwrap();
        assert_eq!(report.wakes, 1);
        // The meeting start also posts a lifecycle notice; only the hand's
        // fold item carries the wake.
        let items: Vec<InboxItem> = inbox_items(&test, &chair.agent_id)
            .into_iter()
            .filter(|item| item.family == "room_post")
            .collect();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        assert_eq!(items[0].source["room_fold"]["generation"], json!(hand.seq));
    }

    fn audit_fixture(label: &str) -> (TestStore, AgentRow, AgentRow) {
        let test = test_store(label);
        let base = at(10, 0);
        let chair = add_agent(&test, "CHAIR", "chair", base - 10);
        let member = add_agent(&test, "MEMBER", "member", base - 9);
        create_channel(
            &test,
            "audit-room",
            (&chair, "chair"),
            &[(&member, "member")],
            base - 8,
        );
        (test, chair, member)
    }

    #[test]
    fn audit_open_generation_deadline_must_survive_policy_edit() {
        let (test, _, member) = audit_fixture("deadline-edit");
        let event = post(
            &test,
            "audit-room",
            "chair",
            "@MEMBER first",
            None,
            false,
            at(10, 0),
        );
        // A policy edit never strands the pending item: it stays claimed
        // and delivers the post exactly once.
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        test.store
            .upsert_wake_policy(&UpsertWakePolicyInput {
                scope_kind: WakeScopeKind::Agent,
                scope_key: member.agent_id.clone(),
                source_kind: WakeSourceKind::RoomPost,
                source_key: String::new(),
                urgency_action: None,
                min_interval_ms: None,
                coalesce_window_ms: None,
                debounce_ms: Some(60 * 60_000),
                debounce_cap_ms: Some(60 * 60_000),
                quiet_start_local: None,
                quiet_end_local: None,
                quiet_zone: None,
                break_through: None,
                created_by: "audit".into(),
                now: at(10, 10),
            })
            .unwrap();
        let claim = claim_inbox(&test, &member.agent_id, at(10, 30)).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![event.seq]);
        land_claim(&test, &claim, at(10, 30));
        assert!(inbox_items(&test, &member.agent_id).is_empty());
    }

    #[test]
    fn audit_ordinary_queued_mention_must_not_cross_quiet_window() {
        use crate::wake_external_events::evaluate_delivery_policy;
        let (test, _, member) = audit_fixture("queued-quiet");
        // Quiet hours hold the mention; no breakthrough is configured.
        room_policy(&test, &member, true, false, at(10, 0));
        let event = post(
            &test,
            "audit-room",
            "chair",
            "@MEMBER normal",
            None,
            false,
            at(21, 59),
        );
        // The mention is a Wake item, but quiet hours hold it: the policy
        // decision is Piggyback until the window closes at midnight.
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        let policy = crate::wake_external_events::effective_policy_for_agent(
            &test.store,
            &member,
            WakeSourceKind::RoomPost,
            "audit-room",
        )
        .unwrap();
        let decision = evaluate_delivery_policy(&policy, at(22, 1), None, None, false, false);
        assert_eq!(decision.action, UrgencyAction::Piggyback);
        assert_eq!(decision.held_until_ms, Some(at(0, 0) + 86_400_000));
        let midnight = at(0, 0) + 86_400_000;
        let open = evaluate_delivery_policy(&policy, midnight, None, None, false, false);
        assert_eq!(open.action, UrgencyAction::Wake);
        let claim = claim_inbox(&test, &member.agent_id, midnight).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![event.seq]);
        land_claim(&test, &claim, midnight);
        assert!(inbox_items(&test, &member.agent_id).is_empty());
    }

    #[test]
    fn addressed_post_wakes_despite_a_persisted_room_mute() {
        use crate::inbox::scheduler::{FamilyReadiness, Readiness};
        let (test, _, member) = audit_fixture("retired-mute");
        // Simulate a member row written before room muting was removed.
        let connection = rusqlite::Connection::open(test.root.join("core.sqlite")).unwrap();
        assert_eq!(connection.execute(
            "UPDATE room_members SET muted_until=?1 WHERE room_id='audit-room' AND agent_id=?2",
            rusqlite::params![at(18, 0), member.agent_id],
        ).unwrap(), 1);
        let event = post(
            &test,
            "audit-room",
            "chair",
            "@MEMBER normal",
            None,
            false,
            at(10, 0),
        );
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        let readiness = crate::inbox::family_f::OperationalReadiness::new(
            Arc::clone(&test.store),
            Arc::default(),
        );
        assert_eq!(readiness.readiness(&items[0], at(10, 1)), Readiness::Ready);
        let claim =
            claim_inbox(&test, &member.agent_id, at(10, 1)).expect("the addressed post wakes now");
        assert_eq!(snapshot_seqs(&claim), vec![event.seq]);
    }

    #[test]
    fn redraining_a_room_post_does_not_duplicate_its_inbox_item() {
        let (test, _, member) = audit_fixture("replay-mute");
        let event = post(
            &test,
            "audit-room",
            "chair",
            "@MEMBER normal",
            None,
            false,
            at(10, 0),
        );
        // Redraining cannot mint another item for a post already represented.
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        let snapshot = test.store.get_room("audit-room").unwrap().unwrap();
        produce_room_posts(&test.store, &snapshot).unwrap();
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1, "redrain minted a second item");
        assert_eq!(items[0].notice.attention, Attention::Wake);
        let claim = claim_inbox(&test, &member.agent_id, at(10, 1)).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![event.seq]);
        land_claim(&test, &claim, at(10, 1));
        assert!(inbox_items(&test, &member.agent_id).is_empty());
    }

    #[test]
    fn audit_committed_post_retry_must_recover_missing_wake_production() {
        let (test, _, member) = audit_fixture("commit-gap");
        let input = RoomPostInput {
            text: "@MEMBER committed before crash".into(),
            reply_to_seq: None,
            lease_generation: None,
            send_id: Some("stable-retry-token".into()),
            now: Some(at(10, 0)),
        };
        // The post and its inbox notice commit together: the addressed post
        // is a Wake item the moment the post is durable.
        let committed = test
            .store
            .post_with_events("audit-room", &identity("chair"), &input)
            .unwrap();
        let posted: Vec<_> = committed
            .events
            .iter()
            .filter(|e| e.kind == RoomEventKind::Post)
            .collect();
        assert_eq!(posted.len(), 1);
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        // A retry under the same send id replays the original post without
        // minting a second item: exactly one notice per post.
        let retry = test
            .store
            .post_with_events("audit-room", &identity("chair"), &input)
            .unwrap();
        assert!(retry.events.is_empty(), "retry recorded a duplicate post");
        produce_room_posts(&test.store, &retry.snapshot).unwrap();
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1, "retry minted a duplicate item");
        let claim = claim_inbox(&test, &member.agent_id, at(10, 0)).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![posted[0].seq]);
        land_claim(&test, &claim, at(10, 0));
        assert!(inbox_items(&test, &member.agent_id).is_empty());
    }

    #[test]
    fn room_post_producer_drains_durable_obligations_without_an_event_batch() {
        let (test, _, member) = audit_fixture("obligation-only-producer");
        let input = RoomPostInput {
            text: "@MEMBER recover the committed post".into(),
            reply_to_seq: None,
            lease_generation: None,
            send_id: Some("obligation-only-send".into()),
            now: Some(at(10, 0)),
        };
        // The post transaction records the inbox item at once: the member's
        // Wake item exists before any drain runs.
        let committed = test
            .store
            .post_with_events("audit-room", &identity("chair"), &input)
            .unwrap();
        assert_eq!(
            committed
                .events
                .iter()
                .filter(|e| e.kind == RoomEventKind::Post)
                .count(),
            1
        );
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        // A replay under the same send id records nothing new, and the drain
        // is an idempotent no-op over it.
        let replay = test
            .store
            .post_with_events("audit-room", &identity("chair"), &input)
            .unwrap();
        assert!(replay.events.is_empty());
        let produced = produce_room_posts(&test.store, &replay.snapshot).unwrap();
        assert_eq!(produced.wakes, 0);
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1, "redrain minted a duplicate item");
        let claim = claim_inbox(&test, &member.agent_id, at(10, 0)).unwrap();
        assert_eq!(snapshot_seqs(&claim).len(), 1);
        land_claim(&test, &claim, at(10, 0));
        assert!(inbox_items(&test, &member.agent_id).is_empty());
    }

    #[test]
    fn audit_replay_must_not_backfill_later_member() {
        let (test, _, _) = audit_fixture("late-member");
        post(
            &test,
            "audit-room",
            "chair",
            "earlier post",
            None,
            false,
            at(10, 0),
        );
        let late = add_agent(&test, "LATE", "late", at(10, 1));
        prefrontal_core_store::bus_outbox::with_room_caller(&identity("chair"), || {
            test.store.invite(
                "audit-room",
                &identity("chair"),
                &prefrontal_core::rooms::InviteRoomInput {
                    invitee: invitee(&late, "late"),
                    request_id: None,
                    now: Some(at(10, 2)),
                },
            )
        })
        .unwrap();
        let snapshot = test.store.get_room("audit-room").unwrap().unwrap();
        produce_room_posts(&test.store, &snapshot).unwrap();
        // A member who joins after the post gets no backfill: the notice
        // went to the membership of its own transaction.
        assert!(
            inbox_items(&test, &late.agent_id).is_empty(),
            "late membership was backfilled on replay"
        );
    }

    #[test]
    fn audit_membership_delete_must_remove_pending_room_fires() {
        let (test, _, member) = audit_fixture("membership-delete");
        post(&test, "audit-room", "chair", "fold", None, false, at(10, 0));
        post(
            &test,
            "audit-room",
            "chair",
            "@MEMBER immediate",
            None,
            false,
            at(10, 1),
        );
        assert_eq!(inbox_items(&test, &member.agent_id).len(), 1);
        let connection = rusqlite::Connection::open(test.root.join("core.sqlite")).unwrap();
        connection.execute("PRAGMA foreign_keys=ON", []).unwrap();
        connection.execute("DELETE FROM room_members WHERE room_id = ?1 AND harness = 'opencode' AND session_id = ?2", rusqlite::params!["audit-room", "member"]).unwrap();
        // The deleted member is no longer current: the next claim retires
        // the pending item as obsolete instead of delivering it.
        let claimed = test
            .store
            .inbox_claim(&InboxClaim {
                target: InboxTarget::Head(member.agent_id.clone()),
                candidate_ids: inbox_items(&test, &member.agent_id)
                    .iter()
                    .map(|item| item.item_id.clone())
                    .collect(),
                trigger: ClaimTrigger::Wake,
                expected_residence_epoch: 0,
                observation: ActivityObservation {
                    boot_id: "boot".into(),
                    sequence: 1,
                    idle: true,
                    capabilities: json!({}),
                },
                ride_only_ids: vec![],
                now_ms: at(10, 2),
            })
            .unwrap();
        assert!(
            matches!(claimed, ClaimReply::NothingClaimable),
            "deleted member kept a claimable item: {claimed:?}"
        );
        assert!(inbox_items(&test, &member.agent_id).is_empty());
    }

    #[test]
    fn rooms_post_between_render_and_claim_preserves_interval_and_addressed_fold() {
        use crate::wake_external_events::evaluate_delivery_policy;
        let (test, _, member) = audit_fixture("render-claim-interval");
        test.store
            .upsert_wake_policy(&UpsertWakePolicyInput {
                scope_kind: WakeScopeKind::Agent,
                scope_key: member.agent_id.clone(),
                source_kind: WakeSourceKind::RoomPost,
                source_key: String::new(),
                urgency_action: None,
                min_interval_ms: Some(600_000),
                coalesce_window_ms: None,
                debounce_ms: None,
                debounce_cap_ms: None,
                quiet_start_local: None,
                quiet_end_local: None,
                quiet_zone: None,
                break_through: None,
                created_by: "test".into(),
                now: at(9, 0),
            })
            .unwrap();
        // Group (d): the legacy render/claim interval is gone. A first
        // addressed post starts the room-cadence interval clock when it lands;
        // a second post inside the interval is held by policy (never by
        // readiness) and delivers once the interval passes.
        let first = post(
            &test,
            "audit-room",
            "chair",
            "@MEMBER first",
            None,
            false,
            at(10, 0),
        );
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        let claim = claim_inbox(&test, &member.agent_id, at(10, 0)).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![first.seq]);
        land_claim(&test, &claim, at(10, 0));
        let second = post(
            &test,
            "audit-room",
            "chair",
            "@MEMBER second",
            None,
            false,
            at(10, 1),
        );
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        let policy = crate::wake_external_events::effective_policy_for_agent(
            &test.store,
            &member,
            WakeSourceKind::RoomPost,
            "audit-room",
        )
        .unwrap();
        let last = test
            .store
            .inbox_last_landed_ms(
                &InboxTarget::Head(member.agent_id.clone()),
                "core",
                "room_post",
            )
            .unwrap();
        assert_eq!(last, Some(at(10, 0)));
        let decision = evaluate_delivery_policy(&policy, at(10, 1), last, None, false, false);
        assert_eq!(
            decision.action,
            UrgencyAction::Piggyback,
            "the second wake waits out the interval"
        );
        let claim = claim_inbox(&test, &member.agent_id, at(10, 11)).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![second.seq]);
        land_claim(&test, &claim, at(10, 11));
        assert!(
            inbox_items(&test, &member.agent_id).is_empty(),
            "no remainder is left behind"
        );
    }

    #[test]
    fn rooms_overdue_folds_follow_adjacent_policies_and_all_day_hold() {
        use crate::wake_external_events::evaluate_delivery_policy;
        let (test, chair, member) = audit_fixture("adjacent-quiet");
        create_channel(
            &test,
            "later-quiet",
            (&chair, "chair"),
            &[(&member, "member")],
            at(9, 1),
        );
        for (room, start, end) in [
            ("audit-room", "22:00", "00:00"),
            ("later-quiet", "00:00", "01:00"),
        ] {
            test.store
                .upsert_wake_policy(&UpsertWakePolicyInput {
                    scope_kind: WakeScopeKind::Agent,
                    scope_key: member.agent_id.clone(),
                    source_kind: WakeSourceKind::RoomPost,
                    source_key: room.into(),
                    urgency_action: None,
                    min_interval_ms: None,
                    coalesce_window_ms: None,
                    debounce_ms: None,
                    debounce_cap_ms: None,
                    quiet_start_local: Some(start.into()),
                    quiet_end_local: Some(end.into()),
                    quiet_zone: Some("UTC".into()),
                    break_through: None,
                    created_by: "test".into(),
                    now: at(9, 0),
                })
                .unwrap();
            post(
                &test,
                room,
                "chair",
                "@MEMBER ordinary",
                None,
                false,
                at(21, 0),
            );
        }
        // Both rooms' posts arrive as Wake items; the adjacent quiet windows
        // hold them independently, and the all-day window holds indefinitely.
        for room in ["audit-room", "later-quiet"] {
            let items: Vec<InboxItem> = inbox_items(&test, &member.agent_id)
                .into_iter()
                .filter(|item| {
                    item.family == "room_post" && item.source["room_id"].as_str() == Some(room)
                })
                .collect();
            assert_eq!(items.len(), 1, "{room}");
            assert_eq!(items[0].notice.attention, Attention::Wake, "{room}");
        }
        let audit = crate::wake_external_events::effective_policy_for_agent(
            &test.store,
            &member,
            WakeSourceKind::RoomPost,
            "audit-room",
        )
        .unwrap();
        let held = evaluate_delivery_policy(&audit, at(22, 5), None, None, false, false);
        assert_eq!(held.action, UrgencyAction::Piggyback);
        assert_eq!(held.held_until_ms, Some(at(0, 0) + 86_400_000));
        let later = crate::wake_external_events::effective_policy_for_agent(
            &test.store,
            &member,
            WakeSourceKind::RoomPost,
            "later-quiet",
        )
        .unwrap();
        let open = evaluate_delivery_policy(&later, at(22, 5), None, None, false, false);
        assert_eq!(open.action, UrgencyAction::Wake);
        test.store
            .upsert_wake_policy(&UpsertWakePolicyInput {
                scope_kind: WakeScopeKind::Agent,
                scope_key: member.agent_id.clone(),
                source_kind: WakeSourceKind::RoomPost,
                source_key: "later-quiet".into(),
                urgency_action: None,
                min_interval_ms: None,
                coalesce_window_ms: None,
                debounce_ms: None,
                debounce_cap_ms: None,
                quiet_start_local: Some("00:00".into()),
                quiet_end_local: Some("00:00".into()),
                quiet_zone: Some("UTC".into()),
                break_through: None,
                created_by: "test".into(),
                now: at(22, 6),
            })
            .unwrap();
        // An all-day window (00:00-00:00) holds indefinitely instead of
        // naming a release instant.
        let all_day = crate::wake_external_events::effective_policy_for_agent(
            &test.store,
            &member,
            WakeSourceKind::RoomPost,
            "later-quiet",
        )
        .unwrap();
        let held = evaluate_delivery_policy(&all_day, at(22, 6), None, None, false, false);
        assert_eq!(held.action, UrgencyAction::Piggyback);
        assert_eq!(held.held_until_ms, None);
    }

    #[test]
    fn review2_absent_registry_member_remains_addressable() {
        let (test, _, member) = audit_fixture("review2-absent-mention");
        test.store
            .leave_with_events(
                "audit-room",
                &identity("member"),
                &prefrontal_core::rooms::LeaveRoomInput {
                    now: Some(at(9, 59)),
                },
            )
            .unwrap();
        let event = post(
            &test,
            "audit-room",
            "chair",
            "@MEMBER please respond",
            None,
            false,
            at(10, 0),
        );
        // Leaving the room does not drop the notice: the member is still a
        // live registry agent, so the addressed post wakes them like before.
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        let claim = claim_inbox(&test, &member.agent_id, at(10, 0)).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![event.seq]);
        land_claim(&test, &claim, at(10, 0));
    }

    #[test]
    fn review2_meeting_reply_mentions_nonparticipant() {
        let test = test_store("review2-meeting-mention");
        let chair = add_agent(&test, "CHAIR", "chair", at(9, 0));
        let member = add_agent(&test, "MEMBER", "member", at(9, 0));
        create_active_meeting(
            &test,
            "mention-meeting",
            (&chair, "chair"),
            (&member, "member"),
            at(9, 59),
        );
        let root = post(
            &test,
            "mention-meeting",
            "chair",
            "root",
            None,
            false,
            at(10, 0),
        );
        let event = post(
            &test,
            "mention-meeting",
            "chair",
            "@MEMBER please respond",
            Some(root.seq),
            false,
            at(10, 1),
        );
        // A name beats thread participation: the named nonparticipant wakes.
        // (The meeting start also posts a lifecycle notice; only the fold
        // item carries the posts.)
        let items: Vec<InboxItem> = inbox_items(&test, &member.agent_id)
            .into_iter()
            .filter(|item| item.family == "room_post")
            .collect();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        let claim = claim_inbox(&test, &member.agent_id, at(10, 1)).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![root.seq, event.seq]);
        land_claim(&test, &claim, at(10, 1));
    }

    #[test]
    fn review2_long_registry_name_does_not_expand_to_all() {
        let test = test_store("review2-all-prefix");
        let chair = add_agent(&test, "CHAIR", "chair", at(9, 0));
        let member = add_agent(&test, "MEMBER", "member", at(9, 0));
        let all_ops = add_agent(&test, "ALL-OPS", "all-ops", at(9, 0));
        create_channel(
            &test,
            "all-prefix",
            (&chair, "chair"),
            &[(&member, "member"), (&all_ops, "all-ops")],
            at(9, 1),
        );
        let event = post(
            &test,
            "all-prefix",
            "chair",
            "@ALL-OPS please respond",
            None,
            false,
            at(10, 0),
        );
        // The longest registry name wins: ALL-OPS wakes, MEMBER rides, and
        // the name is never also read as @all.
        let all_ops_items = inbox_items(&test, &all_ops.agent_id);
        assert_eq!(all_ops_items.len(), 1);
        assert_eq!(all_ops_items[0].notice.attention, Attention::Wake);
        let member_items = inbox_items(&test, &member.agent_id);
        assert_eq!(member_items.len(), 1);
        assert_eq!(member_items[0].notice.attention, Attention::Ride);
        let broadcast = post(
            &test,
            "all-prefix",
            "chair",
            "@all, please respond",
            None,
            true,
            at(10, 1),
        );
        // An urgent @all wakes everyone, including bystanders.
        for agent in [&member, &all_ops] {
            let items = inbox_items(&test, &agent.agent_id);
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].notice.attention, Attention::Wake);
        }
        let claim = claim_inbox(&test, &all_ops.agent_id, at(10, 1)).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![event.seq, broadcast.seq]);
        land_claim(&test, &claim, at(10, 1));
    }

    #[test]
    fn audit_punctuated_registry_name_must_not_wake_prefix_member() {
        let test = test_store("punctuated-name");
        let chair = add_agent(&test, "CHAIR", "chair", at(9, 0));
        let short = add_agent(&test, "ALF", "short", at(9, 0));
        let long = add_agent(&test, "ALF-OPS", "long", at(9, 0));
        create_channel(
            &test,
            "names",
            (&chair, "chair"),
            &[(&short, "short"), (&long, "long")],
            at(9, 1),
        );
        let event = post(
            &test,
            "names",
            "chair",
            "@ALF-OPS please review",
            None,
            false,
            at(10, 0),
        );
        let rows = test.store.list_wake_fires(&short.agent_id, None).unwrap();
        assert!(
            !rows
                .iter()
                .any(|f| f.input_key == format!("names:{}", event.seq)),
            "@ALF-OPS minted immediate fire for ALF"
        );
    }

    #[test]
    fn audit_thread_notice_must_not_claim_prefix_mention() {
        let test = test_store("render-prefix");
        let chair = add_agent(&test, "CHAIR", "chair", at(9, 0));
        let member = add_agent(&test, "ALF", "member", at(9, 0));
        let other = add_agent(&test, "ALFONSO", "other", at(9, 0));
        create_channel(
            &test,
            "names",
            (&chair, "chair"),
            &[(&member, "member"), (&other, "other")],
            at(9, 1),
        );
        let root = post(&test, "names", "chair", "root", None, false, at(10, 0));
        let _reply = post(
            &test,
            "names",
            "chair",
            "@ALFONSO review",
            Some(root.seq),
            false,
            at(10, 1),
        );
        // A bare-name prefix is not a mention: ALF is neither named nor the
        // replied-to author, so ALF rides while the named ALFONSO wakes.
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Ride);
        let items = inbox_items(&test, &other.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        let claim = claim_inbox(&test, &other.agent_id, at(10, 1)).unwrap();
        assert!(snapshot_seqs(&claim).contains(&root.seq));
        land_claim(&test, &claim, at(10, 1));
    }

    /// A notice for a reply deep in a chain names the chain's root, read one
    /// parent at a time; the renderer used to load the room's whole history
    /// to find it, once per recipient per fire. The rendered bytes
    /// are pinned so the wake effect identity stays put.
    #[test]
    fn addressed_notice_thread_root_walks_parents_without_room_history() {
        let test = test_store("thread-root-walk");
        let chair = add_agent(&test, "CHAIR", "chair", at(9, 0));
        let member = add_agent(&test, "ALF", "member", at(9, 0));
        create_channel(
            &test,
            "names",
            (&chair, "chair"),
            &[(&member, "member")],
            at(9, 1),
        );
        let root = post(&test, "names", "member", "root", None, false, at(10, 0));
        let mid = post(
            &test,
            "names",
            "chair",
            "mid",
            Some(root.seq),
            false,
            at(10, 1),
        );
        // Unrelated posts between the chain and the leaf, spaced past the
        // channel post rate limit.
        for i in 0..5 {
            post(
                &test,
                "names",
                "member",
                &format!("noise {i}"),
                None,
                false,
                at(10, 2 + i),
            );
        }
        let leaf = post(
            &test,
            "names",
            "chair",
            "@ALF review",
            Some(mid.seq),
            false,
            at(10, 8),
        );
        // The leaf names ALF, so the member's item wakes. Only the chair's
        // replies belong in the snapshot: ALF's root and unrelated posts
        // must not be delivered back to their author.
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        let claim = claim_inbox(&test, &member.agent_id, at(10, 8)).unwrap();
        assert_eq!(
            snapshot_seqs(&claim),
            vec![mid.seq, leaf.seq],
            "the snapshot excludes the recipient's own posts"
        );

        // Missing parents and cycles are decided by the walk itself, below,
        // since the store refuses a reply to a seq it does not hold.
    }

    /// The parent walk stops at the first seq the lookup cannot produce and
    /// names it, and a cycle ends at the first repeated seq; both were the
    /// behaviour of the history-map walk this replaces.
    #[test]
    fn thread_root_walk_names_a_missing_parent_and_breaks_cycles() {
        fn event(seq: i64, reply_to: Option<i64>) -> RoomEventRecord {
            let mut body = serde_json::json!({ "text": "t" });
            if let Some(parent) = reply_to {
                body["replyToSeq"] = serde_json::json!(parent);
            }
            RoomEventRecord {
                deliver: None,
                room_id: "r".into(),
                seq,
                kind: RoomEventKind::Post,
                author: prefrontal_core::rooms::types::RoomEventAuthor::system(),
                lane: None,
                body,
                created_at: seq,
            }
        }
        let chain = |parent: i64| -> Result<Option<RoomEventRecord>, ()> {
            Ok(match parent {
                4 => Some(event(4, Some(3))),
                3 => Some(event(3, None)),
                _ => None,
            })
        };
        assert_eq!(post_thread_root(&event(5, Some(4)), chain), Ok(Some(3)));
        assert_eq!(post_thread_root(&event(5, None), chain), Ok(None));
        // Parent 9 is gone: it is named as the root.
        assert_eq!(post_thread_root(&event(5, Some(9)), chain), Ok(Some(9)));
        let cycle = |parent: i64| -> Result<Option<RoomEventRecord>, ()> {
            Ok(match parent {
                4 => Some(event(4, Some(3))),
                3 => Some(event(3, Some(4))),
                _ => None,
            })
        };
        assert_eq!(post_thread_root(&event(5, Some(4)), cycle), Ok(Some(4)));
        let failing = |_: i64| -> Result<Option<RoomEventRecord>, ()> { Err(()) };
        assert_eq!(post_thread_root(&event(5, Some(4)), failing), Err(()));
    }

    #[test]
    fn audit_min_interval_must_apply_across_rooms() {
        let (test, chair, member) = audit_fixture("cross-room-floor");
        create_channel(
            &test,
            "other-room",
            (&chair, "chair"),
            &[(&member, "member")],
            at(9, 59),
        );
        test.store
            .upsert_wake_policy(&UpsertWakePolicyInput {
                scope_kind: WakeScopeKind::Agent,
                scope_key: member.agent_id.clone(),
                source_kind: WakeSourceKind::RoomPost,
                source_key: String::new(),
                urgency_action: None,
                min_interval_ms: Some(10 * 60_000),
                coalesce_window_ms: None,
                debounce_ms: None,
                debounce_cap_ms: None,
                quiet_start_local: None,
                quiet_end_local: None,
                quiet_zone: None,
                break_through: None,
                created_by: "audit".into(),
                now: at(9, 59),
            })
            .unwrap();
        post(
            &test,
            "audit-room",
            "chair",
            "@MEMBER first",
            None,
            false,
            at(10, 0),
        );
        let ids = test
            .store
            .list_wake_fires(&member.agent_id, None)
            .unwrap()
            .into_iter()
            .map(|f| f.fire_id)
            .collect::<Vec<_>>();
        test.store
            .mark_wake_fires_delivered(&ids, "audit-delivery", &"a".repeat(64), at(10, 0))
            .unwrap();
        let second = post(
            &test,
            "other-room",
            "chair",
            "@MEMBER second",
            None,
            false,
            at(10, 1),
        );
        let rows = test.store.list_wake_fires(&member.agent_id, None).unwrap();
        assert!(
            !rows
                .iter()
                .any(|f| f.input_key == format!("other-room:{}", second.seq)),
            "same agent received a second room_post wake inside min_interval_ms"
        );
    }

    #[test]
    fn rooms_registry_names_wake_despite_stale_room_labels_but_code_does_not() {
        let test = test_store("stale-mention-labels");
        let chair = add_agent(&test, "CHAIR", "chair", at(9, 0));
        let lake = add_agent(&test, "LAKE", "lake", at(9, 0));
        let mc = add_agent(&test, "MC", "mc", at(9, 0));
        let meadow = add_agent(&test, "MEADOW", "meadow", at(9, 0));
        create_channel(
            &test,
            "stale-labels",
            (&chair, "chair"),
            &[(&lake, "lake"), (&mc, "mc"), (&meadow, "meadow")],
            at(9, 1),
        );
        let connection = rusqlite::Connection::open(test.root.join("core.sqlite")).unwrap();
        for (agent, old_label) in [(&lake, "SUBCONSCIOUS"), (&mc, "Magic CTX")] {
            assert_eq!(connection.execute(
                "UPDATE room_members SET display_name=?1 WHERE room_id='stale-labels' AND agent_id=?2",
                rusqlite::params![old_label, agent.agent_id],
            ).unwrap(), 1);
        }
        let event = post(
            &test,
            "stale-labels",
            "chair",
            "@LAKE @MC `@MEADOW`",
            None,
            false,
            at(10, 0),
        );
        assert_eq!(
            event.body["mentions"],
            json!([identity("lake"), identity("mc")])
        );
        for agent in [&lake, &mc] {
            assert_eq!(
                inbox_items(&test, &agent.agent_id)[0].notice.attention,
                Attention::Wake
            );
        }
        assert_eq!(
            inbox_items(&test, &meadow.agent_id)[0].notice.attention,
            Attention::Ride
        );
        assert!(claim_inbox(&test, &meadow.agent_id, at(10, 0)).is_none());
    }

    #[test]
    fn rooms_unicode_mentions_normalize_only_within_shared_spans() {
        for (name, mention, wakes) in [
            ("Straße", "STRASSE", true),
            ("ÉLISE", "ÉLISE", true),
            ("ÉLISE", "E\u{301}LISE", false),
        ] {
            let test = test_store(&format!("unicode-{name}"));
            let chair = add_agent(&test, "CHAIR", "chair", at(9, 0));
            let member = add_agent(&test, name, "member", at(9, 0));
            create_channel(
                &test,
                "unicode-room",
                (&chair, "chair"),
                &[(&member, "member")],
                at(9, 1),
            );
            let event = post(
                &test,
                "unicode-room",
                "chair",
                &format!("@{mention} respond"),
                None,
                false,
                at(10, 0),
            );
            assert_eq!(
                event.body["mentions"]
                    .as_array()
                    .unwrap()
                    .contains(&serde_json::to_value(identity("member")).unwrap()),
                wakes
            );
            let items = inbox_items(&test, &member.agent_id);
            assert_eq!(items.len(), 1);
            assert_eq!(
                items[0].notice.attention,
                if wakes {
                    Attention::Wake
                } else {
                    Attention::Ride
                }
            );
            if wakes {
                let claim = claim_inbox(&test, &member.agent_id, at(10, 0)).unwrap();
                assert_eq!(snapshot_seqs(&claim), vec![event.seq]);
                land_claim(&test, &claim, at(10, 0));
            } else {
                assert!(claim_inbox(&test, &member.agent_id, at(10, 0)).is_none());
            }
        }
    }

    #[test]
    fn review3_spring_gap_deadline_rearms_at_first_real_close() {
        use crate::wake_external_events::evaluate_delivery_policy;
        let (test, _, member) = audit_fixture("review3-spring");
        review3_policy(
            &test,
            &member,
            Some(("01:00", "02:30", "America/New_York")),
            0,
        );
        let utc = |h, m| {
            Utc.with_ymd_and_hms(2026, 3, 8, h, m, 0)
                .unwrap()
                .timestamp_millis()
        };
        let event = post(
            &test,
            "audit-room",
            "chair",
            "@MEMBER spring overdue",
            None,
            false,
            utc(5, 0),
        );
        // The spring-forward gap has no 02:xx local times: the first real
        // close is 03:00 EDT (07:00 UTC), and the held item delivers then.
        let policy = crate::wake_external_events::effective_policy_for_agent(
            &test.store,
            &member,
            WakeSourceKind::RoomPost,
            "audit-room",
        )
        .unwrap();
        let held = evaluate_delivery_policy(&policy, utc(6, 15), None, None, false, false);
        assert_eq!(held.action, UrgencyAction::Piggyback);
        assert_eq!(held.held_until_ms, Some(utc(7, 0)));
        let claim = claim_inbox(&test, &member.agent_id, utc(7, 0)).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![event.seq]);
        land_claim(&test, &claim, utc(7, 0));
        assert!(inbox_items(&test, &member.agent_id).is_empty());
    }

    fn review3_policy(
        test: &TestStore,
        member: &AgentRow,
        quiet: Option<(&str, &str, &str)>,
        interval: i64,
    ) {
        test.store
            .upsert_wake_policy(&UpsertWakePolicyInput {
                scope_kind: WakeScopeKind::Agent,
                scope_key: member.agent_id.clone(),
                source_kind: WakeSourceKind::RoomPost,
                source_key: String::new(),
                urgency_action: None,
                min_interval_ms: Some(interval),
                coalesce_window_ms: None,
                debounce_ms: None,
                debounce_cap_ms: None,
                quiet_start_local: quiet.map(|q| q.0.into()),
                quiet_end_local: quiet.map(|q| q.1.into()),
                quiet_zone: quiet.map(|q| q.2.into()),
                break_through: None,
                created_by: "review3".into(),
                now: at(9, 0),
            })
            .unwrap();
    }

    #[test]
    fn review3_overdue_dst_fold_rearms_at_first_permitted_instant() {
        use crate::wake_external_events::evaluate_delivery_policy;
        let (test, _, member) = audit_fixture("review3-dst");
        review3_policy(
            &test,
            &member,
            Some(("00:00", "01:30", "America/New_York")),
            0,
        );
        let utc = |h, m| {
            Utc.with_ymd_and_hms(2026, 11, 1, h, m, 0)
                .unwrap()
                .timestamp_millis()
        };
        let event = post(
            &test,
            "audit-room",
            "chair",
            "@MEMBER overdue across fall back",
            None,
            false,
            utc(3, 0),
        );
        // The fall-back day repeats 01:00-02:00 local: the re-arm names the
        // first permitted close, not the repeated one, and the held item
        // delivers then.
        let policy = crate::wake_external_events::effective_policy_for_agent(
            &test.store,
            &member,
            WakeSourceKind::RoomPost,
            "audit-room",
        )
        .unwrap();
        let held = evaluate_delivery_policy(&policy, utc(5, 10), None, None, false, false);
        assert_eq!(held.action, UrgencyAction::Piggyback);
        assert_eq!(
            held.held_until_ms,
            Some(utc(5, 30)),
            "re-arm skipped the first permitted close and waited for the repeated 01:30"
        );
        assert!(
            !crate::wake_external_events::room_posts::quiet_window_contains(
                policy.quiet.value.as_ref().unwrap(),
                utc(5, 30)
            )
        );
        let claim = claim_inbox(&test, &member.agent_id, utc(5, 30)).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![event.seq]);
        land_claim(&test, &claim, utc(5, 30));
        assert!(inbox_items(&test, &member.agent_id).is_empty());
    }

    #[test]
    fn review3_unicode_registry_mention_agrees_with_event_mentions() {
        let test = test_store("review3-unicode");
        let chair = add_agent(&test, "CHAIR", "chair", at(9, 0));
        let member = add_agent(&test, "ÉLISE", "member", at(9, 0));
        create_channel(
            &test,
            "unicode-room",
            (&chair, "chair"),
            &[(&member, "member")],
            at(9, 1),
        );
        let event = post(
            &test,
            "unicode-room",
            "chair",
            "@élise please respond",
            None,
            false,
            at(10, 0),
        );
        assert!(event.body["mentions"]
            .as_array()
            .unwrap()
            .contains(&serde_json::to_value(identity("member")).unwrap()));
        // The cadence plane agrees: the same registry mention wakes.
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        let claim = claim_inbox(&test, &member.agent_id, at(10, 0)).unwrap();
        assert_eq!(snapshot_seqs(&claim), vec![event.seq]);
        land_claim(&test, &claim, at(10, 0));
    }

    #[test]
    fn review4_committed_hand_retry_recovers_chair_wake() {
        let test = test_store("review4-hand-recovery");
        let base = at(10, 0);
        let chair = add_agent(&test, "CHAIR", "chair", base - 10);
        let raiser = add_agent(&test, "RAISER", "raiser", base - 9);
        create_active_meeting(
            &test,
            "meeting-hand",
            (&chair, "chair"),
            (&raiser, "raiser"),
            base,
        );
        let input = RoomSignalInput {
            seq: None,
            kind: SignalKind::RequestStage,
            note: Some("please".into()),
            send_id: Some("review4-retry-hand".into()),
            now: Some(base + 10_000),
        };
        let committed = test
            .store
            .signal_with_events("meeting-hand", &identity("raiser"), &input)
            .unwrap();
        let seq = committed
            .events
            .iter()
            .find(|event| is_meeting_hand(event))
            .unwrap()
            .seq;
        let retry = test
            .store
            .signal_with_events("meeting-hand", &identity("raiser"), &input)
            .unwrap();
        assert!(retry.events.is_empty());
        produce_room_posts(&test.store, &retry.snapshot).unwrap();
        drain_room_delivery(&test.store, None).unwrap();
        assert_eq!(test.store.drain_room_hand_obligations(None).unwrap(), 0);
        // One hand, one Wake item keyed by the hand's seq: the retry and the
        // global drain mint nothing more.
        // The meeting start also posts a lifecycle notice; only the hand's
        // fold item carries the wake.
        let items: Vec<InboxItem> = inbox_items(&test, &chair.agent_id)
            .into_iter()
            .filter(|item| item.family == "room_post")
            .collect();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        assert_eq!(items[0].source["room_fold"]["generation"], json!(seq));
    }

    #[test]
    fn review4_non_post_fire_cannot_be_converted_to_a_post_fold() {
        let test = test_store("non-post-conversion");
        let base = at(10, 0);
        let chair = add_agent(&test, "CHAIR", "chair", base - 10);
        let raiser = add_agent(&test, "RAISER", "raiser", base - 9);
        create_active_meeting(
            &test,
            "meeting-hand",
            (&chair, "chair"),
            (&raiser, "raiser"),
            base,
        );
        let outcome = test
            .store
            .signal_with_events(
                "meeting-hand",
                &identity("raiser"),
                &RoomSignalInput {
                    seq: None,
                    kind: SignalKind::RequestStage,
                    note: None,
                    send_id: Some("conversion-hand".into()),
                    now: Some(base + 10_000),
                },
            )
            .unwrap();
        let seq = outcome
            .events
            .iter()
            .find(|event| is_meeting_hand(event))
            .unwrap()
            .seq;
        // Untyped historical fires must also be protected by the event-kind guard.
        let fire = test
            .store
            .mint_room_post_wake(&chair.agent_id, "meeting-hand", seq, base + 10_000)
            .unwrap();
        assert!(!test
            .store
            .fold_held_room_post(&fire, base + 10_001)
            .unwrap());
        assert!(test
            .store
            .live_fold_generations(&chair.agent_id)
            .unwrap()
            .is_empty());
        assert!(test
            .store
            .list_wake_fires(&chair.agent_id, None)
            .unwrap()
            .iter()
            .any(|row| row.fire_id == fire.fire_id));
    }

    #[test]
    fn meeting_chair_gets_a_directed_wake_for_a_raised_hand() {
        let test = test_store("meeting-chair-hand");
        let base = at(10, 0);
        let chair = add_agent(&test, "CHAIR", "chair", base - 10);
        let raiser = add_agent(&test, "RAISER", "raiser", base - 9);
        create_active_meeting(
            &test,
            "meeting-hand",
            (&chair, "chair"),
            (&raiser, "raiser"),
            base,
        );
        let outcome = test
            .store
            .signal_with_events(
                "meeting-hand",
                &identity("raiser"),
                &RoomSignalInput {
                    seq: None,
                    kind: SignalKind::RequestStage,
                    note: Some("please give me the stage".into()),
                    send_id: Some("review4-hand".into()),
                    now: Some(base + 10_000),
                },
            )
            .unwrap();
        let hand = outcome
            .events
            .iter()
            .find(|event| is_meeting_hand(event))
            .unwrap();
        assert_eq!(
            produce_room_posts(&test.store, &outcome.snapshot)
                .unwrap()
                .wakes,
            1
        );
        // The meeting start also posts a lifecycle notice; only the hand's
        // fold item carries the wake.
        let items: Vec<InboxItem> = inbox_items(&test, &chair.agent_id)
            .into_iter()
            .filter(|item| item.family == "room_post")
            .collect();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        assert_eq!(items[0].source["room_fold"]["generation"], json!(hand.seq));
    }

    #[test]
    fn combining_mark_ends_the_shared_mention_span() {
        let test = test_store("review4-nfd-boundary");
        let chair = add_agent(&test, "CHAIR", "chair", at(9, 0));
        let member = add_agent(&test, "ALF", "member", at(9, 0));
        create_channel(
            &test,
            "nfd-room",
            (&chair, "chair"),
            &[(&member, "member")],
            at(9, 1),
        );
        let _nfc = post(
            &test,
            "nfd-room",
            "chair",
            "@ALḞ please respond",
            None,
            false,
            at(10, 0),
        );
        assert_eq!(
            inbox_items(&test, &member.agent_id)[0].notice.attention,
            Attention::Ride
        );
        let nfd = post(
            &test,
            "nfd-room",
            "chair",
            "@ALF\u{307} please respond",
            None,
            false,
            at(10, 1),
        );
        // The composed letter differs from ALF, but the combining mark ends
        // the second span at ALF, exactly as the apps draw its chip.
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        assert_eq!(nfd.body["mentions"], json!([identity("member")]));
        let claim = claim_inbox(&test, &member.agent_id, at(10, 2)).unwrap();
        assert!(snapshot_seqs(&claim).contains(&nfd.seq));
        land_claim(&test, &claim, at(10, 2));
    }

    #[test]
    fn nfd_registered_name_matches_composed_mention_not_truncated_span() {
        let test = test_store("review4-nfd-name");
        let chair = add_agent(&test, "CHAIR", "chair", at(9, 0));
        let member = add_agent(&test, "E\u{301}LISE", "member", at(9, 0));
        create_channel(
            &test,
            "nfd-room",
            (&chair, "chair"),
            &[(&member, "member")],
            at(9, 1),
        );
        let event = post(
            &test,
            "nfd-room",
            "chair",
            "@e\u{301}lise please respond",
            None,
            false,
            at(10, 0),
        );
        assert_eq!(event.body["mentions"], json!([]));
        let items = inbox_items(&test, &member.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Ride);
        assert!(claim_inbox(&test, &member.agent_id, at(10, 0)).is_none());
        // Registry normalization composes the stored name. A composed span
        // still resolves to it even when registration used decomposed text.
        let composed = post(
            &test,
            "nfd-room",
            "chair",
            "@élise please respond",
            None,
            false,
            at(10, 1),
        );
        assert_eq!(composed.body["mentions"], json!([identity("member")]));
        assert_eq!(
            inbox_items(&test, &member.agent_id)[0].notice.attention,
            Attention::Wake
        );
        let claim = claim_inbox(&test, &member.agent_id, at(10, 1)).unwrap();
        assert!(snapshot_seqs(&claim).contains(&composed.seq));
        land_claim(&test, &claim, at(10, 1));
    }

    /// One author may post to a channel once per two seconds.
    const CHANNEL_POST_SPACING_MS: i64 = 2_000;

    /// A room with `history` chair posts, `members` other members whose folds
    /// over that history are already delivered, so the next posts start new
    /// folds the way a busy channel's members see them.
    fn busy_channel(
        test: &TestStore,
        room_id: &str,
        members: usize,
        history: usize,
        base: i64,
    ) -> Vec<AgentRow> {
        let chair = add_agent(test, "CHAIR", "chair", base - 1_000);
        let agents = (0..members)
            .map(|index| {
                add_agent(
                    test,
                    &format!("M{index}"),
                    &format!("m{index}"),
                    base - 900 + index as i64,
                )
            })
            .collect::<Vec<_>>();
        let sessions = (0..members)
            .map(|index| format!("m{index}"))
            .collect::<Vec<_>>();
        let seats = agents
            .iter()
            .zip(&sessions)
            .map(|(agent, session)| (agent, session.as_str()))
            .collect::<Vec<_>>();
        create_channel(test, room_id, (&chair, "chair"), &seats, base - 500);
        for index in 0..history {
            test.store
                .post_with_events_with_urgent(
                    room_id,
                    &identity("chair"),
                    &RoomPostInput {
                        text: format!("history {index}"),
                        reply_to_seq: None,
                        lease_generation: None,
                        send_id: Some(format!("send-{room_id}-history-{index}")),
                        now: Some(base + index as i64 * CHANNEL_POST_SPACING_MS),
                    },
                    false,
                )
                .unwrap();
        }
        drain_room_delivery(&test.store, Some(room_id)).unwrap();
        for agent in &agents {
            for fold in test.store.live_fold_generations(&agent.agent_id).unwrap() {
                test.store
                    .close_live_fold_for_test(
                        &fold,
                        base + history as i64 * CHANNEL_POST_SPACING_MS,
                    )
                    .unwrap();
            }
        }
        agents
    }

    #[test]
    fn fold_rendering_reads_only_the_folded_posts_not_the_room_history() {
        let test = test_store("fold-read-bound");
        let base = at(10, 0);
        let history = 150;
        let members = busy_channel(&test, "busy-room", 4, history, base);
        // Group (d): the legacy per-row fold loader is gone. After the members
        // read the history, each member's inbox snapshot carries only the
        // burst posts; the claim reserves the free range by (room, agent, seq).
        rusqlite::Connection::open(test.root.join("core.sqlite"))
            .unwrap()
            .execute("UPDATE room_members SET ack_cursor=(SELECT max(seq) FROM room_events WHERE room_id='busy-room') WHERE room_id='busy-room'", [])
            .unwrap();
        let history_head = test.store.get_room("busy-room").unwrap().unwrap().head_seq;
        let mut now = base + history as i64 * CHANNEL_POST_SPACING_MS;
        for index in 0..3 {
            now += CHANNEL_POST_SPACING_MS;
            post(
                &test,
                "busy-room",
                "chair",
                &format!("burst {index}"),
                None,
                false,
                now,
            );
        }
        // The bursts ride: a chair urgent @all starts the wake that carries
        // them, so each snapshot holds only the new posts, never the history.
        now += CHANNEL_POST_SPACING_MS;
        let anchor = post(&test, "busy-room", "chair", "@all urgent", None, true, now);
        let head = test.store.get_room("busy-room").unwrap().unwrap().head_seq;
        assert!(head > history_head, "the room carries its bursts");
        for member in &members {
            let items = inbox_items(&test, &member.agent_id);
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].notice.attention, Attention::Wake);
            let claim = claim_inbox(&test, &member.agent_id, now).unwrap();
            assert_eq!(
                snapshot_seqs(&claim),
                vec![
                    history_head + 1,
                    history_head + 2,
                    history_head + 3,
                    anchor.seq
                ],
                "the snapshot holds only the new posts"
            );
            land_claim(&test, &claim, now);
        }
    }

    fn long_wake_room(label: &str, recipients: usize) -> (TestStore, Vec<AgentRow>, i64) {
        let test = test_store(label);
        let base = at(9, 0);
        let chair = add_agent(&test, "CHAIR", "chair", base);
        let members = (0..recipients)
            .map(|index| {
                add_agent(
                    &test,
                    &format!("MEMBER{index}"),
                    &format!("member{index}"),
                    base,
                )
            })
            .collect::<Vec<_>>();
        let sessions = (0..recipients)
            .map(|index| format!("member{index}"))
            .collect::<Vec<_>>();
        let invitees = members
            .iter()
            .zip(&sessions)
            .map(|(agent, session)| (agent, session.as_str()))
            .collect::<Vec<_>>();
        create_channel(&test, "long-room", (&chair, "chair"), &invitees, base);
        let mut connection = rusqlite::Connection::open(test.root.join("core.sqlite")).unwrap();
        let tx = connection.transaction().unwrap();
        let head: i64 = tx
            .query_row(
                "SELECT max(seq) FROM room_events WHERE room_id='long-room'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        // Bulk history keeps this read-cost test independent of post production
        // and its thread/presence folds. New posts still use the real producer.
        for offset in 1..=3_000 {
            tx.execute("INSERT INTO room_events (room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at)
                VALUES ('long-room',?1,'post','member','opencode','chair',?2,?3)",
                rusqlite::params![head + offset, json!({"text":format!("old post {offset}")}).to_string(), base + offset]).unwrap();
        }
        tx.execute(
            "UPDATE room_members SET ack_cursor=?1 WHERE room_id='long-room'",
            [head + 3_000],
        )
        .unwrap();
        tx.commit().unwrap();
        (test, members, base + 4_000 * CHANNEL_POST_SPACING_MS)
    }

    fn render_member_pass(test: &TestStore, member: &AgentRow, now: i64, legacy: bool) -> String {
        let items = test
            .store
            .list_pending_wake_fires(&member.agent_id)
            .unwrap();
        let folds = test.store.live_fold_generations(&member.agent_id).unwrap();
        render_delivery_in_pass(
            &test.store,
            member,
            &items,
            &folds,
            now,
            RenderMode::Idle,
            &mut RoomWakeReadPass {
                legacy,
                ..Default::default()
            },
        )
        .unwrap()
    }

    #[test]
    fn room_wake_pass_matches_legacy_reads_with_many_events_and_members() {
        let (test, members, mut now) = long_wake_room("wake-read-parity", 29);
        for member in &members {
            assert!(test
                .store
                .live_fold_generations(&member.agent_id)
                .unwrap()
                .is_empty());
        }
        for text in [
            "broadcast @all",
            "named @MEMBER0 @MEMBER1",
            "count only",
            "another @MEMBER0 @MEMBER1",
        ] {
            now += CHANNEL_POST_SPACING_MS;
            post(&test, "long-room", "chair", text, None, false, now);
        }
        let connection = rusqlite::Connection::open(test.root.join("core.sqlite")).unwrap();
        for phase in 0..3 {
            for member in &members {
                let old = render_member_pass(&test, member, now, true);
                let new = render_member_pass(&test, member, now, false);
                assert_eq!(new, old, "phase {phase}, member {}", member.name);
            }
            // Acknowledgements and names may change without a new event; neither
            // belongs in the immutable-input cache.
            connection.execute("UPDATE room_members SET ack_cursor=ack_cursor+1,display_name=display_name || ' renamed' WHERE room_id='long-room'", []).unwrap();
        }
    }

    /// Land one claimed inbox delivery through the store's receipt path.
    fn land_claim(test: &TestStore, claim: &ClaimedInbox, now: i64) {
        use prefrontal_core_store::inbox::{
            BytesCommit, BytesReply, ReceiptOutcome, RenderedMember,
        };
        let reply = test
            .store
            .inbox_commit_bytes(&BytesCommit {
                attempt_id: claim.attempt.attempt_id.clone(),
                members: claim
                    .items
                    .iter()
                    .map(|item| RenderedMember {
                        item_id: item.item_id.clone(),
                        kept: true,
                        render_failed: false,
                        counted_only: false,
                    })
                    .collect(),
                bytes: b"room bytes".to_vec(),
                bytes_hash: "hash".into(),
                wire_request: json!({}),
                named_unconfirmed: vec![],
                ride_only_ids: vec![],
                now_ms: now,
            })
            .unwrap();
        assert_eq!(reply, BytesReply::Ready);
        assert!(test
            .store
            .inbox_mark_sending(&claim.attempt.attempt_id, now)
            .unwrap());
        test.store
            .inbox_receipt(&claim.attempt.attempt_id, &ReceiptOutcome::Landed, now)
            .unwrap();
    }

    #[test]
    fn room_wake_pass_reads_only_new_rows_after_three_thousand_old_events() {
        let (test, members, mut now) = long_wake_room("wake-read-new-bound", 29);
        // Group (d): the legacy fold loader and its row counters are gone.
        // Each burst post reaches every member exactly once through the inbox
        // snapshot: the unaddressed burst rides, and a chair urgent @all
        // starts the wake that carries it.
        let mut delivered: Vec<i64> = vec![];
        for burst in 0..2 {
            now += CHANNEL_POST_SPACING_MS;
            // The burst post is the only unread post: long_wake_room acked the
            // bulk history at setup.
            let posted = post(
                &test,
                "long-room",
                "chair",
                &format!("new burst {burst}"),
                None,
                false,
                now,
            );
            now += CHANNEL_POST_SPACING_MS;
            let anchor = post(&test, "long-room", "chair", "@all urgent", None, true, now);
            for member in &members {
                let items = inbox_items(&test, &member.agent_id);
                assert_eq!(items.len(), 1);
                assert_eq!(items[0].notice.attention, Attention::Wake);
                let claim = claim_inbox(&test, &member.agent_id, now).unwrap();
                let mut seqs = snapshot_seqs(&claim);
                seqs.sort_unstable();
                assert_eq!(
                    seqs,
                    vec![posted.seq, anchor.seq],
                    "each member's snapshot carries only the new posts"
                );
                land_claim(&test, &claim, now);
                delivered.extend(seqs);
            }
            // Nothing pending: no post is delivered twice and no remainder is
            // left behind.
            for member in &members {
                assert!(
                    inbox_items(&test, &member.agent_id).is_empty(),
                    "{} keeps no remainder",
                    member.agent_id
                );
            }
        }
        delivered.sort_unstable();
        assert_eq!(delivered.len(), 2 * 2 * members.len());
    }
}
