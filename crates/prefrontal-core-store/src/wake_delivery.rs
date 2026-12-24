//! Durable wake inputs and delivery history.
//!
//! A fire is both a pending composer input and the phone-visible delivery
//! record. `user_prose` and `machine_value_json` remain separate through
//! storage. The module composer is the only place that can interpolate the
//! machine value into reminder text.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use cortexkit_role_agent_inbox::post::Attention;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;

use crate::wake_policy::{UrgencyAction, WakeSourceKind};
use crate::{AlfonsoCoreStore, CoreStoreError};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeFireRow {
    pub fire_id: String,
    pub agent_id: String,
    pub source_kind: WakeSourceKind,
    pub origin_flow_id: Option<String>,
    pub origin_flow_version: Option<i64>,
    pub claimed_kind: Option<WakeSourceKind>,
    pub requested_action: Option<UrgencyAction>,
    pub action_cap: Option<UrgencyAction>,
    pub source_key: String,
    pub input_key: String,
    pub episode_key: Option<String>,
    pub user_prose: String,
    pub machine_value_json: String,
    pub delivery_directory: Option<String>,
    pub delivery_action: UrgencyAction,
    pub due_at: i64,
    pub created_at: i64,
    pub delivered_at: Option<i64>,
    pub acked_at: Option<i64>,
    pub effect_id: Option<String>,
    pub payload_hash: Option<String>,
    pub superseded_at: Option<i64>,
    pub last_delivery_skip_reason: Option<String>,
    /// When a permanent suppression was first recorded, or the latest observation
    /// time for a transient delivery skip.
    pub last_delivery_skip_at: Option<i64>,
}

/// The cooldown lookup wake policy runs per pending fire. `delivered_at IS NOT
/// NULL` changes nothing MAX would return and is what makes the partial covering
/// index `idx_wake_fire_source_delivery` eligible; without it the planner walked
/// the agent's whole delivery history for a source with no prior delivery
/// .
pub const LAST_WAKE_DELIVERY_FOR_SOURCE_SQL: &str = "SELECT MAX(delivered_at) FROM wake_fire
     WHERE agent_id=?1 AND source_kind=?2 AND source_key=?3 AND delivered_at IS NOT NULL";

/// The room-post cadence lookup. `delivered_at IS NOT NULL` changes nothing
/// MAX would return and is what makes the partial covering index
/// `idx_wake_fire_source_delivery` eligible; without it the planner walked
/// the agent's whole delivery history for an agent with no prior delivery.
/// Unlike the per-source lookup above, room-post cadence spans every room, so
/// the aggregate is scoped by `(agent_id, source_kind)` only.
pub const LAST_WAKE_DELIVERY_FOR_SOURCE_KIND_SQL: &str = "SELECT MAX(delivered_at) FROM wake_fire
     WHERE agent_id=?1 AND source_kind=?2 AND delivered_at IS NOT NULL";

impl WakeFireRow {
    pub fn machine_value(&self) -> Result<Value, CoreStoreError> {
        serde_json::from_str(&self.machine_value_json)
            .map_err(|error| CoreStoreError::new(format!("decode wake machine value: {error}")))
    }
}

/// Where one sink commit spent its time. `lock_wait` is the wait for the
/// store's single writer section; `txn` runs from entering that section to the
/// end of the transaction body, including `commit`, the COMMIT statement
/// itself (WAL append, fsync and any passive checkpoint SQLite runs on commit);
/// `post_commit` is the remaining time inside the writer section.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FlowSinkCommitTiming {
    pub lock_wait: std::time::Duration,
    pub txn: std::time::Duration,
    pub commit: std::time::Duration,
    pub post_commit: std::time::Duration,
}

#[derive(Debug, Clone)]
pub struct CreateWakeFireInput {
    pub agent_id: String,
    pub source_kind: WakeSourceKind,
    pub origin_flow_id: Option<String>,
    pub origin_flow_version: Option<i64>,
    pub claimed_kind: Option<WakeSourceKind>,
    pub requested_action: Option<UrgencyAction>,
    pub action_cap: Option<UrgencyAction>,
    pub source_key: String,
    pub input_key: String,
    pub episode_key: Option<String>,
    pub user_prose: String,
    pub machine_value: Value,
    pub delivery_directory: Option<String>,
    pub delivery_action: UrgencyAction,
    pub due_at: i64,
    pub created_at: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeFireAckOutcome {
    Applied,
    AlreadyAcked,
    NotFound,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WakeScheduleFireOutcome {
    Fired(String),
    NotDue,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoomPostFoldGeneration {
    pub room_id: String,
    pub agent_id: String,
    pub fold_opened_at: i64,
    pub fold_flush_at: i64,
    pub digest_low_seq: i64,
    pub digest_high_seq: i64,
    pub digest_folded_seqs: Vec<i64>,
    pub digest_addressed_count: i64,
    pub folded_through_seq: i64,
    pub fire: WakeFireRow,
}

const ROOM_WAKE_CACHE_ROWS: usize = 65_536;

/// Only immutable post inputs are reused. Names, acknowledgement cursors,
/// policies and fold membership are always read afresh by the caller. A SQL
/// revision invalidates cached posts on pruning or edits, including changes
/// made through another connection.
#[derive(Default)]
pub(crate) struct RoomWakeReadCache {
    revision: Option<i64>,
    events: HashMap<(String, i64), Arc<prefrontal_core::rooms::RoomEventRecord>>,
}
prefrontal_core::held_bytes!(entries(events) RoomWakeReadCache { events });

impl RoomWakeReadCache {
    fn refresh(
        &mut self,
        connection: &rusqlite::Connection,
        incoming: usize,
    ) -> rusqlite::Result<()> {
        // The singleton is a counter the triggers bump; it holds no state of its
        // own. If it is missing (a restore that left the table empty), the
        // triggers have nothing to bump, so no cached input can be proven
        // current: drop the cache on every refresh until the open path re-seeds
        // the row.
        let revision: Option<i64> = connection
            .query_row(
                "SELECT revision FROM room_wake_read_revision WHERE singleton=1",
                [],
                |r| r.get(0),
            )
            .optional()?;
        if revision.is_none()
            || self.revision != revision
            || self.events.len() + incoming > ROOM_WAKE_CACHE_ROWS
        {
            self.events.clear();
            self.revision = revision;
        }
        Ok(())
    }
}

/// Re-seed the room-wake revision singleton if a restore left its table empty.
/// Runs at every open; the value restarts at zero, which is safe because the
/// read cache lives in memory and starts empty in a new process.
pub(crate) fn ensure_room_wake_read_revision(
    conn: &rusqlite::Connection,
) -> rusqlite::Result<bool> {
    Ok(conn.execute(
        "INSERT OR IGNORE INTO room_wake_read_revision(singleton, revision) VALUES (1, 0)",
        [],
    )? > 0)
}

/// Thread roots over one loaded room history. A reply's root is the last seq
/// its reply chain can follow (a missing parent or a cycle stops the walk
/// there); a top-level post has none. Parents come from a seq index and every
/// resolved hop is remembered, so resolving each post in a chain costs one
/// pass over the chain, not one walk per post from the front of the history.
pub(crate) struct ThreadRoots<'a> {
    parent_of: &'a HashMap<i64, Option<i64>>,
    roots: HashMap<i64, i64>,
    /// Parent hops followed, for the test that pins the cost.
    pub(crate) hops: usize,
}

impl<'a> ThreadRoots<'a> {
    pub(crate) fn new(parent_of: &'a HashMap<i64, Option<i64>>) -> Self {
        Self {
            parent_of,
            roots: HashMap::new(),
            hops: 0,
        }
    }

    pub(crate) fn root_of(&mut self, seq: i64, reply_to: Option<i64>) -> Option<i64> {
        let mut cursor = reply_to?;
        let mut path = Vec::new();
        let mut visited = HashSet::new();
        let resolved = loop {
            if let Some(&known) = self.roots.get(&cursor) {
                break known;
            }
            if !visited.insert(cursor) {
                break cursor;
            }
            path.push(cursor);
            match self.parent_of.get(&cursor).copied().flatten() {
                Some(next) => {
                    self.hops += 1;
                    cursor = next;
                }
                None => break cursor,
            }
        };
        for hop in path {
            self.roots.insert(hop, resolved);
        }
        self.roots.insert(seq, resolved);
        Some(resolved)
    }
}

pub(crate) const ADDRESSED_WHILE_AWAY: &str = "inboxAddressedWhileAway";

/// This inbox-only fact is not part of the room transcript or its public replies.
pub(crate) fn take_addressed_while_away(body: &mut Value) -> Option<Value> {
    body.as_object_mut()?.remove(ADDRESSED_WHILE_AWAY)
}

/// Freeze recipient and addressing facts while the post transaction still owns
/// the membership and presence snapshot.
pub(crate) fn record_room_post_delivery_conn(
    connection: &rusqlite::Connection,
    snapshot: &prefrontal_core::rooms::RoomSnapshot,
    events: &[prefrontal_core::rooms::RoomEventRecord],
    event: &prefrontal_core::rooms::RoomEventRecord,
) -> rusqlite::Result<()> {
    // Flow posts still update the inbox inline. Finish older deferred posts
    // first, so recovery cannot replace the flow's newer inbox update.
    while crate::rooms::post_fanout::drain_one_conn(connection, Some(&event.room_id), None)? {}
    let departed =
        crate::rooms::departed_room_agents(connection, &event.room_id, events, &snapshot.members)?;
    room_post_delivery_conn(connection, snapshot, &departed, events, event, false, None)
}

pub(crate) fn enqueue_room_post_delivery_conn(
    connection: &rusqlite::Connection,
    snapshot: &prefrontal_core::rooms::RoomSnapshot,
    departed: &BTreeSet<String>,
    events: &[prefrontal_core::rooms::RoomEventRecord],
    event: &prefrontal_core::rooms::RoomEventRecord,
) -> rusqlite::Result<()> {
    room_post_delivery_conn(connection, snapshot, departed, events, event, true, None)
}

pub(crate) fn enqueue_hub_room_post_conn(
    connection: &rusqlite::Connection,
    snapshot: &prefrontal_core::rooms::RoomSnapshot,
    departed: &BTreeSet<String>,
    events: &[prefrontal_core::rooms::RoomEventRecord],
    event: &prefrontal_core::rooms::RoomEventRecord,
    hub_seq: u64,
    received_at: i64,
) -> rusqlite::Result<()> {
    room_post_delivery_conn(
        connection,
        snapshot,
        departed,
        events,
        event,
        true,
        Some(HubDelivery {
            hub_seq,
            received_at,
            only: None,
        }),
    )
}

/// Queue a post of a shared room for one head that moved here after this
/// computer had received the post.
pub(crate) fn enqueue_hub_room_post_for_conn(
    connection: &rusqlite::Connection,
    snapshot: &prefrontal_core::rooms::RoomSnapshot,
    departed: &BTreeSet<String>,
    events: &[prefrontal_core::rooms::RoomEventRecord],
    event: &prefrontal_core::rooms::RoomEventRecord,
    agent: &str,
    hub_seq: u64,
    now: i64,
) -> rusqlite::Result<()> {
    room_post_delivery_conn(
        connection,
        snapshot,
        departed,
        events,
        event,
        true,
        Some(HubDelivery {
            hub_seq,
            received_at: now,
            only: Some(agent),
        }),
    )
}

/// A post that came through the hub. Its recipients wait until this computer
/// knows which of them it holds.
#[derive(Clone, Copy)]
struct HubDelivery<'a> {
    hub_seq: u64,
    received_at: i64,
    /// The one member to queue it for. The others, and everything else that
    /// follows from a post, were dealt with when it arrived.
    only: Option<&'a str>,
}

fn room_post_delivery_conn(
    connection: &rusqlite::Connection,
    snapshot: &prefrontal_core::rooms::RoomSnapshot,
    departed: &BTreeSet<String>,
    events: &[prefrontal_core::rooms::RoomEventRecord],
    event: &prefrontal_core::rooms::RoomEventRecord,
    defer_folds: bool,
    hub_delivery: Option<HubDelivery<'_>>,
) -> rusqlite::Result<()> {
    use crate::slow_room_write::{step, Step};
    use prefrontal_core::rooms::*;
    step(Step::Recipients);
    let Some(author) = event.author.as_member_key() else {
        return Ok(());
    };
    let only = hub_delivery.and_then(|hub| hub.only);
    if only.is_none() {
        crate::room_board_proposals::queue(connection, snapshot, departed, event)?;
    }
    let reply_to = event.body.get("replyToSeq").and_then(Value::as_i64);
    let (thread_root, participants) = if let Some(reply_to) = reply_to {
        // Index parent links and remember resolved roots so the meeting-wide
        // participant scan only walks each reply chain once.
        let parent_of: HashMap<i64, Option<i64>> = events
            .iter()
            .map(|e| (e.seq, e.body.get("replyToSeq").and_then(Value::as_i64)))
            .collect();
        let mut roots = ThreadRoots::new(&parent_of);
        let thread_root = roots.root_of(event.seq, Some(reply_to));
        let participants = match thread_root.filter(|_| snapshot.room.mode == RoomKind::Meeting) {
            None => Vec::new(),
            Some(root) => events
                .iter()
                .filter(|e| e.kind == RoomEventKind::Post && e.seq <= event.seq)
                .filter(|e| {
                    e.seq == root
                        || roots.root_of(e.seq, parent_of.get(&e.seq).copied().flatten())
                            == Some(root)
                })
                .filter_map(|e| e.author.as_member_key())
                .collect(),
        };
        (thread_root, participants)
    } else {
        (None, Vec::new())
    };
    let reply_to_author = reply_to
        .and_then(|seq| {
            events
                .iter()
                .find(|e| e.seq == seq && e.kind == RoomEventKind::Post)
        })
        .and_then(|e| e.author.as_member_key());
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
        thread_root,
        urgent: event
            .body
            .get("urgent")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    };
    let mut eligible = Vec::new();
    for member in &snapshot.members {
        let Some(agent_id) = member.agent_id.as_deref() else {
            continue;
        };
        if hub_delivery.is_none()
            && !connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL)",
                [agent_id],
                |r| r.get::<_, bool>(0),
            )?
        {
            continue;
        }
        eligible.push(member);
    }
    // Flow posts carry approved stable-id mentions resolved in their commit
    // transaction. Do not infer extra wake recipients from names in their text.
    let (mentions, broadcast) = if event.body.get("via_flow").is_some() {
        let mentions = event.body["mentions"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|target| {
                Some(RoomIdentity::new(
                    target["harness"].as_str()?,
                    target["sessionId"].as_str()?,
                ))
            })
            .collect::<Vec<_>>();
        (mentions, false)
    } else {
        post.canonical_mentions_with(&eligible, crate::rooms::canonical_room_mention_name)
    };
    step(Step::FanoutQueue);
    let author_agent =
        crate::room_residence_identity::event_author_agent(connection, &event.room_id, event.seq)?;
    let mut addressed_while_away = Vec::new();
    for member in eligible {
        if member.agent_id == author_agent || (only.is_some() && member.agent_id.as_deref() != only)
        {
            continue;
        }
        let agent_id = member
            .agent_id
            .as_deref()
            .expect("eligible registry member");
        // The post transaction either inserts the inbox update directly (flow
        // posts) or records durable fanout for a following short transaction.
        // A refusal never fails the post. The
        // attention carries the per-recipient wake decision: a post wakes only
        // the members it names, the author of the post it replies to, and
        // everyone on an urgent @all; every other post rides the member's
        // next wake and never starts an idle head's turn by itself. The scheduler
        // checks quiet hours and cadence at claim time, without changing attention.
        // Do not create a legacy RoomPost wake fire: no delivery path claims it.
        // Use the room's canonical name matching at post time. For a hub echo,
        // local wake addressing can use newer names than the shared transcript.
        let mentioned = mentions.contains(&member.identity);
        if departed.contains(agent_id) {
            // A direct address can still reach someone who left. A broadcast
            // or ordinary post must not show up on their next unrelated wake.
            if !mentioned && reply_to_author.as_ref() != Some(&member.identity) {
                continue;
            }
            if hub_delivery.is_none() {
                addressed_while_away.push(agent_id);
            }
        }
        let member_addressing = post.addressing_with_mention(
            &CadenceMember {
                record: member,
                resolves_to_live_agent: true,
            },
            &participants,
            snapshot.room.mode,
            mentioned,
            broadcast,
        );
        // Channel urgency bypasses quiet hours and room cadence. Urgent user
        // addresses also receive their own inbox exemption.
        let channel_urgent =
            post.urgent && snapshot.room.mode == prefrontal_core::rooms::RoomKind::Channel;
        let wake = member_addressing.wakes(post.urgent);
        let urgent_user_mention = author == crate::rooms::operator_identity()
            && event.body.get("via_flow").is_none()
            && post.urgent
            && (mentioned || broadcast);
        if let Some(HubDelivery {
            hub_seq,
            received_at,
            ..
        }) = hub_delivery
        {
            use crate::room_hub::wakes::{defer, PostRecipient};
            defer(
                connection,
                PostRecipient {
                    room: &event.room_id,
                    seq: event.seq,
                    agent: agent_id,
                    posted_at: event.created_at.max(0),
                    wake,
                    urgent: channel_urgent,
                    user_mention: urgent_user_mention,
                },
                hub_seq,
                received_at,
            )?;
            continue;
        }
        if defer_folds {
            connection
                .prepare_cached(
                    "INSERT INTO room_post_fanout(room_id,seq,agent_id,posted_at,wake,
                 break_through,urgent,urgent_user_mention) VALUES (?1,?2,?3,?4,?5,0,?6,?7)",
                )?
                .execute(params![
                    event.room_id,
                    event.seq,
                    agent_id,
                    event.created_at.max(0),
                    wake,
                    channel_urgent,
                    urgent_user_mention
                ])?;
            continue;
        }
        crate::inbox::adopt_d::insert_room_fold_conn(
            connection,
            &event.room_id,
            agent_id,
            event.seq,
            event.created_at.max(0),
            if wake {
                Attention::Wake
            } else {
                Attention::Ride
            },
            channel_urgent,
            urgent_user_mention,
        )?;
    }
    if !addressed_while_away.is_empty() {
        connection.execute(
            "UPDATE room_events SET body_json=json_set(body_json,?3,json(?4)) WHERE room_id=?1 AND seq=?2",
            params![event.room_id, event.seq, format!("$.{ADDRESSED_WHILE_AWAY}"),
                serde_json::json!(addressed_while_away).to_string()],
        )?;
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FoldRoomPostOutcome {
    Folded(RoomPostFoldGeneration),
    ReplayNoOp,
}

#[derive(Debug, Clone)]
pub struct ClaimWakeDeliveryInput {
    pub fire_ids: Vec<String>,
    pub effect_id: String,
    pub payload_hash: String,
    pub target_session: String,
    pub owner_provider: String,
    pub intent_epoch: i64,
    pub transport: String,
    pub payload_json: String,
    pub claimed_at: i64,
}

/// Why an atomic wake delivery claim changed nothing. A refusal that names a
/// fire lets the caller retire or skip that one fire and compose the rest again,
/// instead of retrying the same refused digest forever.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WakeClaimRefusal {
    /// The fire was delivered, acknowledged or superseded by someone else, or
    /// another fire of its episode already delivered.
    FireNotPending { fire_id: String },
    /// A room post is still inside the room's minimum wake interval.
    RoomPostHeld { fire_id: String },
    /// One of the fires was superseded between planning and the claim.
    Superseded,
    /// The room fold editions rendered into the digest changed before the claim.
    FoldSnapshotChanged,
    /// A live effect intent already owns this effect id.
    IntentConflict,
}

impl WakeClaimRefusal {
    /// The single fire this refusal is about, when it is about one.
    pub fn fire_id(&self) -> Option<&str> {
        match self {
            Self::FireNotPending { fire_id } | Self::RoomPostHeld { fire_id } => Some(fire_id),
            Self::Superseded | Self::FoldSnapshotChanged | Self::IntentConflict => None,
        }
    }
}

impl std::fmt::Display for WakeClaimRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::FireNotPending { fire_id } => write!(f, "{fire_id} is no longer pending"),
            Self::RoomPostHeld { fire_id } => {
                write!(f, "{fire_id} is inside the room's minimum wake interval")
            }
            Self::Superseded => f.write_str("a fire was superseded before the claim"),
            Self::FoldSnapshotChanged => f.write_str("room fold editions changed before the claim"),
            Self::IntentConflict => f.write_str("a live effect intent already owns this effect id"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordWakeDeliverySkipInput {
    pub fire_id: String,
    pub reason: String,
}

fn storage_error(error: impl std::fmt::Display) -> CoreStoreError {
    CoreStoreError::new(error.to_string())
}

fn mint_fire_id(connection: &rusqlite::Connection) -> rusqlite::Result<String> {
    let hex: String =
        connection.query_row("SELECT lower(hex(randomblob(8)))", [], |row| row.get(0))?;
    Ok(format!("wf_{hex}"))
}

fn read_optional_enum<T>(
    row: &rusqlite::Row<'_>,
    index: usize,
    parse: impl FnOnce(&str) -> Option<T>,
) -> rusqlite::Result<Option<T>> {
    let raw: Option<String> = row.get(index)?;
    raw.map(|raw| {
        parse(&raw).ok_or_else(|| {
            rusqlite::Error::InvalidColumnType(
                index,
                "wake provenance".into(),
                rusqlite::types::Type::Text,
            )
        })
    })
    .transpose()
}

pub(crate) fn read_fire(row: &rusqlite::Row<'_>) -> rusqlite::Result<WakeFireRow> {
    let source_kind: String = row.get(2)?;
    let delivery_action: String = row.get(7)?;
    Ok(WakeFireRow {
        fire_id: row.get(0)?,
        agent_id: row.get(1)?,
        source_kind: WakeSourceKind::parse(&source_kind).ok_or_else(|| {
            rusqlite::Error::InvalidColumnType(2, "source_kind".into(), rusqlite::types::Type::Text)
        })?,
        source_key: row.get(3)?,
        input_key: row.get(4)?,
        user_prose: row.get(5)?,
        machine_value_json: row.get(6)?,
        delivery_action: UrgencyAction::parse(&delivery_action).ok_or_else(|| {
            rusqlite::Error::InvalidColumnType(
                7,
                "delivery_action".into(),
                rusqlite::types::Type::Text,
            )
        })?,
        due_at: row.get(8)?,
        created_at: row.get(9)?,
        delivery_directory: row.get(10)?,
        delivered_at: row.get(11)?,
        acked_at: row.get(12)?,
        effect_id: row.get(13)?,
        payload_hash: row.get(14)?,
        superseded_at: row.get(15)?,
        last_delivery_skip_reason: row.get(16)?,
        last_delivery_skip_at: row.get(17)?,
        origin_flow_id: row.get(18)?,
        origin_flow_version: row.get(19)?,
        claimed_kind: read_optional_enum(row, 20, WakeSourceKind::parse)?,
        requested_action: read_optional_enum(row, 21, UrgencyAction::parse)?,
        action_cap: read_optional_enum(row, 22, UrgencyAction::parse)?,
        episode_key: row.get(23)?,
    })
}

pub(crate) const FIRE_COLUMNS: &str = "fire_id,agent_id,source_kind,source_key,input_key,user_prose,machine_value_json,delivery_action,due_at,created_at,delivery_directory,delivered_at,acked_at,effect_id,payload_hash,superseded_at,last_delivery_skip_reason,last_delivery_skip_at,origin_flow_id,origin_flow_version,claimed_kind,requested_action,action_cap,episode_key";

fn stronger_delivery_action(left: UrgencyAction, right: UrgencyAction) -> UrgencyAction {
    match (left, right) {
        (UrgencyAction::Wake, _) | (_, UrgencyAction::Wake) => UrgencyAction::Wake,
        (UrgencyAction::Piggyback, _) | (_, UrgencyAction::Piggyback) => UrgencyAction::Piggyback,
        _ => UrgencyAction::Silent,
    }
}

fn validate_wake_fire_input(input: &CreateWakeFireInput) -> Result<(), CoreStoreError> {
    if input.agent_id.is_empty()
        || input.input_key.is_empty()
        || input.episode_key.as_deref() == Some("")
        || input.due_at < 0
        || input.created_at < 0
        || input.delivery_directory.as_deref() == Some("")
    {
        Err(CoreStoreError::new("invalid wake fire input".to_owned()))
    } else {
        Ok(())
    }
}

fn room_post_input_is_valid(agent_id: &str, room_id: &str, seq: i64, now: i64) -> bool {
    !agent_id.is_empty() && !room_id.is_empty() && seq > 0 && now >= 0
}

fn room_post_machine_value(
    room_id: &str,
    seq: i64,
    digest: bool,
) -> Result<String, CoreStoreError> {
    let value = if digest {
        serde_json::json!({"digestLowSeq": seq, "roomId": room_id})
    } else {
        serde_json::json!({"roomId": room_id, "seq": seq})
    };
    prefrontal_core::rfc8785::canonical_json(&value)
        .map_err(|error| CoreStoreError::new(format!("canonicalize room post wake value: {error}")))
}

fn insert_room_post_fire_conn(
    connection: &rusqlite::Connection,
    agent_id: &str,
    room_id: &str,
    input_key: &str,
    machine_value_json: &str,
    action: UrgencyAction,
    now: i64,
) -> rusqlite::Result<WakeFireRow> {
    let existing = connection
        .query_row(
            &format!(
                "SELECT {FIRE_COLUMNS} FROM wake_fire
                 WHERE agent_id = ?1 AND source_kind = 'room_post' AND input_key = ?2"
            ),
            params![agent_id, input_key],
            read_fire,
        )
        .optional()?;
    if let Some(existing) = existing {
        if existing.source_key != room_id
            || existing.machine_value_json != machine_value_json
            || existing.delivery_action != action
        {
            return Err(rusqlite::Error::InvalidParameterName(
                "room post input key conflicts with recorded content".to_owned(),
            ));
        }
        return Ok(existing);
    }

    let fire_id = mint_fire_id(connection)?;
    connection.execute(
        "INSERT INTO wake_fire (
             fire_id, agent_id, source_kind, source_key, input_key, user_prose,
             machine_value_json, delivery_action, due_at, created_at
         ) VALUES (?1, ?2, 'room_post', ?3, ?4, '', ?5, ?6, ?7, ?7)",
        params![
            fire_id,
            agent_id,
            room_id,
            input_key,
            machine_value_json,
            action.as_str(),
            now,
        ],
    )?;
    connection.query_row(
        &format!("SELECT {FIRE_COLUMNS} FROM wake_fire WHERE fire_id = ?1"),
        params![fire_id],
        read_fire,
    )
}

fn decode_folded_seqs(raw: String) -> rusqlite::Result<Vec<i64>> {
    let seqs = serde_json::from_str::<Vec<i64>>(&raw).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
    })?;
    if seqs.is_empty() || seqs.iter().any(|seq| *seq <= 0) {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(seqs)
}

fn load_live_fold_generation_conn(
    connection: &rusqlite::Connection,
    agent_id: &str,
    room_id: &str,
) -> rusqlite::Result<Option<RoomPostFoldGeneration>> {
    type FoldColumns = (
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<String>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
    );
    let state = connection
        .query_row(
            "SELECT fold_opened_at, digest_low_seq, digest_high_seq,
                    digest_folded_seqs, digest_addressed_count,
                    folded_through_seq, fold_flush_at
             FROM room_members
             WHERE room_id = ?1 AND agent_id = ?2",
            params![room_id, agent_id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                ))
            },
        )
        .optional()?;
    let Some((
        fold_opened_at,
        low,
        high,
        folded_seqs,
        addressed_count,
        folded_through,
        fold_flush_at,
    )): Option<FoldColumns> = state
    else {
        return Ok(None);
    };
    let Some(fold_opened_at) = fold_opened_at else {
        if low.is_some() || high.is_some() || folded_seqs.is_some() || addressed_count.is_some() {
            return Err(rusqlite::Error::InvalidQuery);
        }
        return Ok(None);
    };
    let (Some(low), Some(high), Some(folded_seqs), Some(addressed_count), Some(folded_through)) =
        (low, high, folded_seqs, addressed_count, folded_through)
    else {
        return Err(rusqlite::Error::InvalidQuery);
    };
    let input_key = format!("{room_id}:digest:{low}");
    let fire = connection
        .query_row(
            &format!(
                "SELECT {FIRE_COLUMNS} FROM wake_fire
                 WHERE agent_id = ?1 AND source_kind = 'room_post'
                   AND source_key = ?2 AND input_key = ?3
                   AND delivery_action = 'piggyback' AND delivered_at IS NULL
                   AND acked_at IS NULL AND payload_hash IS NULL
                   AND superseded_at IS NULL"
            ),
            params![agent_id, room_id, input_key],
            read_fire,
        )
        .optional()?
        .ok_or(rusqlite::Error::InvalidQuery)?;
    let digest_folded_seqs = decode_folded_seqs(folded_seqs)?;
    if low > high
        || digest_folded_seqs.first() != Some(&low)
        || digest_folded_seqs.last() != Some(&high)
        || addressed_count < 0
        || addressed_count > digest_folded_seqs.len() as i64
        || folded_through < high
    {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(Some(RoomPostFoldGeneration {
        room_id: room_id.to_owned(),
        agent_id: agent_id.to_owned(),
        fold_opened_at,
        fold_flush_at: fold_flush_at.ok_or(rusqlite::Error::InvalidQuery)?,
        digest_low_seq: low,
        digest_high_seq: high,
        digest_folded_seqs,
        digest_addressed_count: addressed_count,
        folded_through_seq: folded_through,
        fire,
    }))
}

pub(crate) fn enqueue_wake_fire_conn(
    connection: &rusqlite::Connection,
    input: &CreateWakeFireInput,
    machine_value_json: &str,
) -> rusqlite::Result<WakeFireRow> {
    let existing = connection
        .query_row(
            &format!(
                "SELECT {FIRE_COLUMNS} FROM wake_fire
                 WHERE agent_id=?1 AND source_kind=?2 AND input_key=?3"
            ),
            params![input.agent_id, input.source_kind.as_str(), input.input_key],
            read_fire,
        )
        .optional()?;
    if let Some(existing) = existing {
        // Peer announcements replay the immutable registry delivery. Fires made
        // before raw peer fields were introduced must keep their original text
        // and delivery identity, rather than conflict with the new encoding.
        let legacy_peer_replay = input.source_kind == WakeSourceKind::PeerMessage
            && existing.machine_value().ok().is_some_and(|value| {
                value.get("summary").and_then(Value::as_str).is_some()
                    && value.get("body").is_none()
            })
            && input.machine_value.get("pmid").and_then(Value::as_str)
                == Some(input.input_key.as_str())
            && input
                .machine_value
                .get("body")
                .and_then(Value::as_str)
                .is_some();
        if existing.episode_key != input.episode_key
            || existing.source_key != input.source_key
            || existing.user_prose != input.user_prose
            || (!legacy_peer_replay && existing.machine_value_json != machine_value_json)
            || existing.due_at != input.due_at
            || input.source_kind == WakeSourceKind::Flow
                && (existing.requested_action != input.requested_action
                    || existing.action_cap != input.action_cap
                    || existing.origin_flow_id != input.origin_flow_id
                    || existing.origin_flow_version != input.origin_flow_version
                    || existing.claimed_kind != input.claimed_kind
                    || existing.created_at != input.created_at)
            || existing.delivery_directory.is_some()
                && existing.delivery_directory != input.delivery_directory
        {
            return Err(crate::StoreRefusal::WakeFireInputConflict.error());
        }
        if existing.delivery_directory.is_none() && input.delivery_directory.is_some() {
            connection.execute(
                "UPDATE wake_fire SET delivery_directory=?2 WHERE fire_id=?1",
                params![existing.fire_id, input.delivery_directory],
            )?;
            return connection.query_row(
                &format!("SELECT {FIRE_COLUMNS} FROM wake_fire WHERE fire_id=?1"),
                params![existing.fire_id],
                read_fire,
            );
        }
        return Ok(existing);
    }
    let fire_id = mint_fire_id(connection)?;
    connection.execute(
        "INSERT INTO wake_fire(
            fire_id,agent_id,source_kind,source_key,input_key,user_prose,
            machine_value_json,delivery_action,due_at,created_at,delivery_directory,
            origin_flow_id,origin_flow_version,claimed_kind,requested_action,action_cap,episode_key
         ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17)",
        params![
            fire_id,
            input.agent_id,
            input.source_kind.as_str(),
            input.source_key,
            input.input_key,
            input.user_prose,
            machine_value_json,
            input.delivery_action.as_str(),
            input.due_at,
            input.created_at,
            input.delivery_directory,
            input.origin_flow_id,
            input.origin_flow_version,
            input.claimed_kind.map(WakeSourceKind::as_str),
            input.requested_action.map(UrgencyAction::as_str),
            input.action_cap.map(UrgencyAction::as_str),
            input.episode_key,
        ],
    )?;
    connection.query_row(
        &format!("SELECT {FIRE_COLUMNS} FROM wake_fire WHERE fire_id=?1"),
        params![fire_id],
        read_fire,
    )
}

fn room_post_represented_conn(
    connection: &rusqlite::Connection,
    agent_id: &str,
    room_id: &str,
    seq: i64,
) -> rusqlite::Result<bool> {
    connection.query_row("SELECT EXISTS(SELECT 1 FROM wake_fire WHERE agent_id=?1 AND source_kind='room_post' AND input_key=?3)
        OR EXISTS(SELECT 1 FROM room_members WHERE agent_id=?1 AND room_id=?2 AND folded_through_seq>=?4)",
        params![agent_id,room_id,format!("{room_id}:{seq}"),seq], |r| r.get(0))
}

fn fold_room_post_conn(
    connection: &rusqlite::Connection,
    agent_id: &str,
    room_id: &str,
    seq: i64,
    addressed: bool,
    now: i64,
    moving_held: bool,
) -> rusqlite::Result<FoldRoomPostOutcome> {
    if !moving_held && room_post_represented_conn(connection, agent_id, room_id, seq)? {
        return Ok(FoldRoomPostOutcome::ReplayNoOp);
    }
    if let Some(mut generation) = load_live_fold_generation_conn(connection, agent_id, room_id)? {
        if generation.digest_folded_seqs.contains(&seq) {
            return Ok(FoldRoomPostOutcome::ReplayNoOp);
        }
        generation.digest_folded_seqs.push(seq);
        generation.digest_folded_seqs.sort_unstable();
        let low = generation.digest_low_seq.min(seq);
        let high = generation.digest_high_seq.max(seq);
        let seqs = serde_json::to_string(&generation.digest_folded_seqs)
            .map_err(|_| rusqlite::Error::InvalidQuery)?;
        connection.execute("UPDATE room_members SET digest_low_seq=?3,digest_high_seq=?4,digest_folded_seqs=?5,
            digest_addressed_count=digest_addressed_count+?6,folded_through_seq=max(folded_through_seq,?4)
            WHERE room_id=?1 AND agent_id=?2", params![room_id,agent_id,low,high,seqs,i64::from(addressed)])?;
        connection.execute("UPDATE wake_fire SET input_key=?2,machine_value_json=?3 WHERE fire_id=?1 AND delivered_at IS NULL",
            params![generation.fire.fire_id,format!("{room_id}:digest:{low}"),room_post_machine_value(room_id,low,true).map_err(|_| rusqlite::Error::InvalidQuery)?])?;
    } else {
        insert_room_post_fire_conn(
            connection,
            agent_id,
            room_id,
            &format!("{room_id}:digest:{seq}"),
            &room_post_machine_value(room_id, seq, true)
                .map_err(|_| rusqlite::Error::InvalidQuery)?,
            UrgencyAction::Piggyback,
            now,
        )?;
        let delay: i64 = connection.query_row(
            "SELECT delay_ms FROM room_post_fold_delay WHERE room_id=?1 AND agent_id=?2",
            params![room_id, agent_id],
            |r| r.get(0),
        )?;
        let deadline = now.saturating_add(delay);
        let changed = connection.execute("UPDATE room_members SET fold_opened_at=?3,fold_flush_at=?7,digest_low_seq=?4,
            digest_high_seq=?4,digest_folded_seqs=?5,digest_addressed_count=?6,folded_through_seq=max(coalesce(folded_through_seq,0),?4)
            WHERE room_id=?1 AND agent_id=?2 AND fold_opened_at IS NULL",
            params![room_id,agent_id,now,seq,format!("[{seq}]"),i64::from(addressed),deadline])?;
        if changed != 1 {
            return Err(rusqlite::Error::InvalidQuery);
        }
    }
    Ok(FoldRoomPostOutcome::Folded(
        load_live_fold_generation_conn(connection, agent_id, room_id)?
            .ok_or(rusqlite::Error::InvalidQuery)?,
    ))
}

pub fn room_fold_payload_hash(generation: &RoomPostFoldGeneration) -> String {
    use sha2::{Digest, Sha256};
    format!(
        "{:x}",
        Sha256::digest(
            serde_json::to_vec(&generation.digest_folded_seqs)
                .expect("integer sequences serialize")
        )
    )
}

#[cfg(any(test, feature = "test-support"))]
fn room_fold_edition_matches(
    current: &RoomPostFoldGeneration,
    rendered: &RoomPostFoldGeneration,
) -> bool {
    current.fire.fire_id == rendered.fire.fire_id
        && current.digest_high_seq == rendered.digest_high_seq
        && current.digest_low_seq == rendered.digest_low_seq
        && current.digest_folded_seqs == rendered.digest_folded_seqs
        && current.digest_addressed_count == rendered.digest_addressed_count
        && current.fold_opened_at == rendered.fold_opened_at
        && current.fold_flush_at == rendered.fold_flush_at
}

#[cfg(any(test, feature = "test-support"))]
fn close_room_fold_conn(
    connection: &rusqlite::Connection,
    rendered: &RoomPostFoldGeneration,
    effect_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let delivered = connection.execute(
        "UPDATE wake_fire SET delivered_at=?2,effect_id=?3,payload_hash=?4,
        machine_value_json=json_set(machine_value_json,'$.foldSnapshot',json(?5))
        WHERE fire_id=?1 AND delivered_at IS NULL AND acked_at IS NULL AND superseded_at IS NULL",
        params![
            rendered.fire.fire_id,
            now,
            effect_id,
            room_fold_payload_hash(rendered),
            serde_json::json!({
                "fold_opened_at": rendered.fold_opened_at,
                "fold_flush_at": rendered.fold_flush_at,
                "digest_low_seq": rendered.digest_low_seq,
                "digest_high_seq": rendered.digest_high_seq,
                "digest_folded_seqs": rendered.digest_folded_seqs,
                "digest_addressed_count": rendered.digest_addressed_count,
                "folded_through_seq": rendered.folded_through_seq,
            })
            .to_string()
        ],
    )?;
    let cleared = connection.execute("UPDATE room_members SET fold_opened_at=NULL,fold_flush_at=NULL,digest_low_seq=NULL,
        digest_high_seq=NULL,digest_folded_seqs=NULL,digest_addressed_count=NULL
        WHERE room_id=?1 AND agent_id=?2 AND digest_low_seq=?3 AND digest_high_seq=?4 AND digest_folded_seqs=?5",
        params![rendered.room_id,rendered.agent_id,rendered.digest_low_seq,rendered.digest_high_seq,serde_json::to_string(&rendered.digest_folded_seqs).map_err(|_|rusqlite::Error::InvalidQuery)?])?;
    if delivered != 1 || cleared != 1 {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(())
}

/// Rooms holding an open fold for one agent, oldest fold first. Read for every
/// eligible agent on every wake delivery pass, so it must seek the agent-led
/// partial index rather than scan every membership in the store.
pub const LIVE_FOLD_ROOMS_FOR_AGENT_SQL: &str = "SELECT room_id FROM room_members
     WHERE agent_id = ?1 AND fold_opened_at IS NOT NULL
     ORDER BY fold_opened_at, room_id";

impl AlfonsoCoreStore {
    /// Read only newly encountered folded posts. Exact sequence lookup avoids
    /// decoding gaps between sparse folds; absent rows are never cached.
    pub fn room_wake_events(
        &self,
        room_id: &str,
        seqs: &[i64],
    ) -> Result<Vec<Arc<prefrontal_core::rooms::RoomEventRecord>>, CoreStoreError> {
        self.with_read(|connection| {
            let mut cache = self.room_wake_read_cache.lock().unwrap();
            cache.refresh(connection, seqs.len())?;
            let room_id = room_id.to_owned();
            let missing = seqs
                .iter()
                .copied()
                .filter(|seq| !cache.events.contains_key(&(room_id.clone(), *seq)))
                .collect::<Vec<_>>();
            if !missing.is_empty() {
                let mut statement = connection.prepare(
                    "SELECT e.* FROM json_each(?2) s JOIN room_events e
                     ON e.room_id=?1 AND e.seq=s.value ORDER BY e.seq",
                )?;
                let events = statement
                    .query_map(
                        params![
                            room_id,
                            serde_json::to_string(&missing)
                                .map_err(|_| rusqlite::Error::InvalidQuery)?
                        ],
                        crate::rooms::row_to_event,
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                self.count_room_event_rows_read(events.len());
                let events = events.into_iter().map(Arc::new).collect::<Vec<_>>();
                let mut result = events.clone();
                result.extend(
                    seqs.iter()
                        .filter_map(|seq| cache.events.get(&(room_id.clone(), *seq)).cloned()),
                );
                for event in events {
                    if cache.events.len() < ROOM_WAKE_CACHE_ROWS {
                        cache.events.insert((room_id.clone(), event.seq), event);
                    }
                }
                result.sort_by_key(|event| event.seq);
                result.dedup_by_key(|event| event.seq);
                return Ok(result);
            }
            Ok(seqs
                .iter()
                .filter_map(|seq| cache.events.get(&(room_id.clone(), *seq)).cloned())
                .collect())
        })
    }

    /// Read the closed generations attached to an effect, never current member state.
    /// Historical prompts without snapshots remain immutable and use their fire rows
    /// for permission checks, but are not eligible for a new composition edition.
    pub fn attached_room_prompt_folds(
        &self,
        effect_id: &str,
    ) -> Result<Vec<RoomPostFoldGeneration>, CoreStoreError> {
        self.with_conn(|conn| {
            let mut statement = conn.prepare(&format!("SELECT {FIRE_COLUMNS} FROM wake_fire WHERE effect_id=?1 AND source_kind='room_post' AND json_extract(machine_value_json,'$.digestLowSeq') IS NOT NULL ORDER BY source_key,input_key"))?;
            let fires = statement.query_map([effect_id], read_fire)?.collect::<rusqlite::Result<Vec<_>>>()?;
            fires.into_iter().filter_map(|fire| {
                let value: Value = match serde_json::from_str(&fire.machine_value_json) { Ok(value) => value, Err(_) => return Some(Err(rusqlite::Error::InvalidQuery)) };
                let snapshot = value.get("foldSnapshot")?;
                let decode = |key: &str| snapshot.get(key).and_then(Value::as_i64).ok_or(rusqlite::Error::InvalidQuery);
                Some((|| Ok(RoomPostFoldGeneration {
                    room_id: fire.source_key.clone(), agent_id: fire.agent_id.clone(),
                    fold_opened_at: decode("fold_opened_at")?, fold_flush_at: decode("fold_flush_at")?,
                    digest_low_seq: decode("digest_low_seq")?, digest_high_seq: decode("digest_high_seq")?,
                    digest_folded_seqs: serde_json::from_value(snapshot["digest_folded_seqs"].clone()).map_err(|_| rusqlite::Error::InvalidQuery)?,
                    digest_addressed_count: decode("digest_addressed_count")?, folded_through_seq: decode("folded_through_seq")?, fire,
                }))())
            }).collect()
        }).map_err(storage_error)
    }

    /// Convert a still-pending ordinary notice into a fold without exposing an
    /// interval where both representations (or neither representation) are durable.

    pub fn fold_held_room_post(
        &self,
        fire: &WakeFireRow,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|connection| {
            let transaction = connection.unchecked_transaction()?;
            let seq = transaction.query_row("SELECT json_extract(f.machine_value_json,'$.seq')
                FROM wake_fire f
                WHERE f.fire_id=?1 AND f.delivered_at IS NULL
                AND EXISTS(SELECT 1 FROM room_events e WHERE e.room_id=f.source_key AND e.seq=json_extract(f.machine_value_json,'$.seq') AND e.kind='post')
                 AND coalesce(json_extract(f.machine_value_json,'$.wake_kind'),'') != 'meeting_hand'
                 AND EXISTS(SELECT 1 FROM room_members m WHERE m.room_id=f.source_key AND m.agent_id=f.agent_id)", [&fire.fire_id], |r| r.get::<_,i64>(0)).optional()?;
            let Some(seq) = seq else { return Ok(false); };
            transaction.execute("INSERT INTO wake_fire_tombstone(fire_id,reason,deleted_at) VALUES (?1,'held_room_post_fold',?2)", params![fire.fire_id,now])?;
            let removed = transaction.execute("DELETE FROM wake_fire WHERE fire_id=?1 AND delivered_at IS NULL", [&fire.fire_id])?;
            if removed != 1 { return Ok(false); }
            fold_room_post_conn(&transaction,&fire.agent_id,&fire.source_key,seq,true,now,true)?;
            transaction.commit()?;
            Ok(true)
        }).map_err(storage_error)
    }

    /// Mint one addressed room post fire. Replays return the original row even
    /// when the producer observes the same post at a later wall-clock instant.
    pub fn mint_room_post_wake(
        &self,
        agent_id: &str,
        room_id: &str,
        seq: i64,
        now: i64,
    ) -> Result<WakeFireRow, CoreStoreError> {
        if !room_post_input_is_valid(agent_id, room_id, seq, now) {
            return Err(CoreStoreError::new(
                "invalid room post wake input".to_owned(),
            ));
        }
        let input_key = format!("{room_id}:{seq}");
        let machine_value_json = room_post_machine_value(room_id, seq, false)?;
        self.with_conn(|connection| {
            let transaction = connection.unchecked_transaction()?;
            let folded: bool = transaction.query_row("SELECT EXISTS(SELECT 1 FROM room_members WHERE room_id=?1 AND agent_id=?2 AND folded_through_seq>=?3) AND NOT EXISTS(SELECT 1 FROM wake_fire WHERE agent_id=?2 AND source_kind='room_post' AND input_key=?1 || ':' || ?3)", params![room_id,agent_id,seq], |r| r.get(0))?;
            if folded { return Err(rusqlite::Error::InvalidQuery); }
            let fire = insert_room_post_fire_conn(
                &transaction,
                agent_id,
                room_id,
                &input_key,
                &machine_value_json,
                UrgencyAction::Wake,
                now,
            )?;
            transaction.commit()?;
            Ok(fire)
        })
        .map_err(storage_error)
    }

    /// Fold one post while preserving the first generation's stored deadline.
    #[cfg(test)]
    pub fn fold_room_post(
        &self,
        agent_id: &str,
        room_id: &str,
        seq: i64,
        addressed: bool,
        now: i64,
    ) -> Result<FoldRoomPostOutcome, CoreStoreError> {
        if !room_post_input_is_valid(agent_id, room_id, seq, now) {
            return Err(CoreStoreError::new(
                "invalid room post fold input".to_owned(),
            ));
        }
        self.with_conn(|connection| {
            let transaction = connection.unchecked_transaction()?;
            let outcome =
                fold_room_post_conn(&transaction, agent_id, room_id, seq, addressed, now, false)?;
            transaction.commit()?;
            Ok(outcome)
        })
        .map_err(storage_error)
    }

    /// Return every open room fold for one agent in deterministic open order.
    pub fn live_fold_generations(
        &self,
        agent_id: &str,
    ) -> Result<Vec<RoomPostFoldGeneration>, CoreStoreError> {
        if agent_id.is_empty() {
            return Err(CoreStoreError::new("agent_id must not be empty".to_owned()));
        }
        self.with_conn(|connection| {
            let transaction = connection.unchecked_transaction()?;
            let room_ids = {
                let mut statement = transaction.prepare(LIVE_FOLD_ROOMS_FOR_AGENT_SQL)?;
                let rows = statement
                    .query_map(params![agent_id], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                rows
            };
            let mut generations = Vec::with_capacity(room_ids.len());
            for room_id in room_ids {
                let generation = load_live_fold_generation_conn(&transaction, agent_id, &room_id)?
                    .ok_or(rusqlite::Error::InvalidQuery)?;
                generations.push(generation);
            }
            transaction.commit()?;
            Ok(generations)
        })
        .map_err(storage_error)
    }

    /// Test-only: close one rendered fold edition as a finished delivery would,
    /// without minting an effect intent, so tests can stage "another delivery
    /// already closed this fold". Returns false, changing nothing, unless the
    /// live edition still equals `rendered`. New deliveries use inbox fold
    /// snapshots; this stages historical legacy-fold state for receipt tests.
    #[cfg(any(test, feature = "test-support"))]
    pub fn close_live_fold_for_test(
        &self,
        rendered: &RoomPostFoldGeneration,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|connection| {
            let transaction = connection.unchecked_transaction()?;
            let Some(current) = load_live_fold_generation_conn(
                &transaction,
                &rendered.agent_id,
                &rendered.room_id,
            )?
            else {
                return Ok(false);
            };
            if !room_fold_edition_matches(&current, rendered) {
                return Ok(false);
            }
            close_room_fold_conn(&transaction, &current, &current.fire.fire_id, now)?;
            transaction.commit()?;
            Ok(true)
        })
        .map_err(storage_error)
    }

    /// Retire a pending wake fire when another fire for the same episode has delivered.
    pub fn supersede_wake_fire(&self, fire_id: &str, now: i64) -> Result<(), CoreStoreError> {
        self.supersede_wake_fire_with_reason(fire_id, "episode-superseded", now)
    }

    /// Retire a pending wake fire and record why on the row, so the removal stays
    /// visible after the fire leaves the pending set.
    pub fn supersede_wake_fire_with_reason(
        &self,
        fire_id: &str,
        reason: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        if reason.is_empty()
            || !reason
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        {
            return Err(CoreStoreError::new(
                "invalid wake supersede reason".to_owned(),
            ));
        }
        self.with_conn(|conn| conn.execute(
            "UPDATE wake_fire SET superseded_at=?2,last_delivery_skip_reason=?3,last_delivery_skip_at=?2 WHERE fire_id=?1 AND delivered_at IS NULL AND acked_at IS NULL AND superseded_at IS NULL",
            params![fire_id, now, reason],
        ).map(|_| ())).map_err(storage_error)
    }

    /// Insert one logical source input. Replays return the original row only when
    /// both content fields and all source identity fields are byte-identical.
    pub fn enqueue_wake_fire(
        &self,
        input: &CreateWakeFireInput,
    ) -> Result<WakeFireRow, CoreStoreError> {
        validate_wake_fire_input(input)?;
        let machine_value_json = prefrontal_core::rfc8785::canonical_json(&input.machine_value)
            .map_err(|error| {
                CoreStoreError::new(format!("canonicalize wake machine value: {error}"))
            })?;
        self.with_conn(|connection| {
            let transaction = connection.unchecked_transaction()?;
            let fire = enqueue_wake_fire_conn(&transaction, input, &machine_value_json)?;
            transaction.commit()?;
            Ok(fire)
        })
        .map_err(storage_error)
    }

    /// Read the original sink reply before deriving a new one. Policy, delegated
    /// source ownership, and the recipient's session may have changed since the
    /// first write; retries must return the original disposition unchanged.
    pub fn flow_sink_receipt(
        &self,
        key: &str,
        digest: &str,
    ) -> Result<Option<Value>, CoreStoreError> {
        self.with_read(|c| Self::flow_sink_receipt_conn(c, key, digest))
    }

    fn flow_sink_receipt_conn(
        conn: &Connection,
        key: &str,
        digest: &str,
    ) -> rusqlite::Result<Option<Value>> {
        let receipt: Option<(String, String)> = conn
            .query_row(
                "SELECT payload_digest,reply_json FROM flow_sink_receipt WHERE request_key=?1",
                [key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        match receipt {
            Some((hash, reply)) if hash == digest => serde_json::from_str(&reply)
                .map(Some)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e))),
            Some(_) => Err(crate::StoreRefusal::SinkInputConflict.error()),
            None => Ok(None),
        }
    }

    /// Journal a status publication, keep evidence for future waits, and finish
    /// the recipient's current waits in the same transaction. A replay or a
    /// stale revision is not a new delivery.
    pub fn commit_flow_status_with_authority(
        &self,
        flow: &str,
        agent: &str,
        key: &str,
        digest: &str,
        revision: u64,
        now: i64,
        derive_reply: impl FnOnce() -> Result<Value, CoreStoreError>,
        _authority: crate::flow_install::FlowSinkAuthority<'_>,
    ) -> Result<(Value, bool), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            if let Some(reply) = Self::flow_sink_receipt_conn(&tx, key, digest)? {
                return Ok((reply, true));
            }
            let reply = derive_reply()
                .map_err(|e| rusqlite::Error::InvalidParameterName(e.to_string()))?;
            if reply["disposition"] == "published"
                && reply["accepted_revision"].as_u64() == Some(revision)
            {
                crate::rooms::flow_wait::record_delivery_in_connection(&tx, agent, flow, now)?;
            }
            tx.execute("INSERT INTO flow_sink_receipt(request_key,payload_digest,reply_json,created_at) VALUES(?1,?2,?3,?4)", params![key, digest, reply.to_string(), crate::now_ms()])?;
            tx.commit_input()?;
            Ok((reply, false))
        })
    }

    /// `timing` is filled in even when the commit fails, so a slow refusal
    /// (for example one that waited out the writer lock) can still be logged.
    pub fn commit_flow_digest_with_authority(
        &self,
        flow_id: &str,
        version: i64,
        flow_title: Option<&str>,
        key: &str,
        digest: &str,
        input: &CreateWakeFireInput,
        status_tag: Option<&str>,
        replace_key: Option<&str>,
        now: i64,
        derive_reply: impl FnOnce() -> Result<Value, CoreStoreError>,
        timing: &mut FlowSinkCommitTiming,
        authority: crate::flow_install::FlowSinkAuthority<'_>,
    ) -> Result<(Value, bool), CoreStoreError> {
        if replace_key.is_some_and(|key| key.len() > 200 || key.chars().any(char::is_control)) {
            return Err(CoreStoreError::new(
                "sink replace_key must be at most 200 UTF-8 bytes without control characters"
                    .into(),
            ));
        }
        self.commit_flow_sink_inner(
            flow_id,
            version,
            "digest",
            &input.agent_id,
            key,
            digest,
            Some((input, flow_title)),
            status_tag,
            replace_key,
            Some(now),
            derive_reply,
            timing,
            authority,
        )
    }

    /// Journal a flow digest withdrawal and retire its pending item if present.
    /// A delivered item remains in history; an unknown key is a successful no-op.
    pub fn withdraw_flow_digest_with_authority(
        &self,
        flow_id: &str,
        version: i64,
        agent: &str,
        key: &str,
        digest: &str,
        replace_key: &str,
        now: i64,
        derive_reply: impl FnOnce() -> Result<Value, CoreStoreError>,
        timing: &mut FlowSinkCommitTiming,
        authority: crate::flow_install::FlowSinkAuthority<'_>,
    ) -> Result<(Value, bool), CoreStoreError> {
        if replace_key.is_empty()
            || replace_key.len() > 200
            || replace_key.chars().any(char::is_control)
        {
            return Err(CoreStoreError::new(
                "sink replace_key must be non-empty, at most 200 UTF-8 bytes, and contain no control characters"
                    .into(),
            ));
        }
        self.commit_flow_sink_inner(
            flow_id,
            version,
            "digest",
            agent,
            key,
            digest,
            None,
            None,
            Some(replace_key),
            Some(now),
            derive_reply,
            timing,
            authority,
        )
    }

    fn commit_flow_sink_inner(
        &self,
        flow_id: &str,
        version: i64,
        kind: &str,
        agent: &str,
        key: &str,
        digest: &str,
        input: Option<(&CreateWakeFireInput, Option<&str>)>,
        status_tag: Option<&str>,
        replace_key: Option<&str>,
        now: Option<i64>,
        derive_reply: impl FnOnce() -> Result<Value, CoreStoreError>,
        timing: &mut FlowSinkCommitTiming,
        authority: crate::flow_install::FlowSinkAuthority<'_>,
    ) -> Result<(Value, bool), CoreStoreError> {
        let started = std::time::Instant::now();
        let mut left_transaction = None;
        let result = self.with_conn(|c| {
            let entered = std::time::Instant::now();
            timing.lock_wait = entered.duration_since(started);
            let mut commit = std::time::Duration::ZERO;
            let result = (|| {
            let tx = c.unchecked_transaction()?;
            if status_tag.is_some_and(|tag| !crate::flow_install::valid_status_label(tag)) {
                return Err(crate::StoreRefusal::SinkStatusTagInvalid.error());
            }
            let status_group = status_tag.map(|_| flow_id.to_owned());
            if let Some(reply) = Self::flow_sink_receipt_conn(&tx, key, digest)? {
                return Ok((reply, true));
            }
            let withdrawal = if kind == "digest" && input.is_none() && replace_key.is_some() {
                let replace_key = replace_key.ok_or_else(|| {
                    rusqlite::Error::InvalidParameterName(
                        "sink digest withdrawal requires replace_key".into(),
                    )
                })?;
                // Group (e) moved flow digests to the inbox: withdraw the
                // pending item namespaced by this flow. One flow cannot
                // withdraw another flow's item, and a caller-supplied id is
                // scoped to its own flow. A landed item is already delivered;
                // anything else reports not found, as the fire queue did.
                let at = now.expect("digest withdrawals have a wall-clock timestamp");
                let withdrawn = tx.execute(
                    "UPDATE inbox_item SET state='retired', retired_reason='withdrawn', terminal_at_ms=?4
                     WHERE principal='reserved:basal' AND delegated_source=?1
                       AND target_kind='head' AND target_id=?2 AND replace_key=?3
                       AND state='pending'",
                    params![flow_id, agent, replace_key, at],
                )?;
                // Group (e) moved flow digests to the inbox: a withdraw retires
                // the pending item, reports an already delivered landing, and
                // otherwise reports not found, as the fire queue did.
                if withdrawn > 0 {
                    Some("withdrawn")
                } else {
                    let landed: bool = tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM inbox_item
                          WHERE principal='reserved:basal' AND delegated_source=?1
                            AND target_kind='head' AND target_id=?2 AND replace_key=?3
                            AND state='landed')",
                        params![flow_id, agent, replace_key],
                        |row| row.get(0),
                    )?;
                    Some(if landed {
                        "already_delivered"
                    } else {
                        "not_found"
                    })
                }
            } else {
                None
            };
            let mut value = derive_reply().map_err(|e| rusqlite::Error::InvalidParameterName(e.to_string()))?;
            if let Some(disposition) = withdrawal {
                value["disposition"] = Value::String(disposition.to_owned());
            }
            if let Some((input, flow_title)) = input {
                // Group (e) moved flow digests to the inbox: the digest commit
                // files its inbox item in this transaction and mints no wake
                // fire. A refusal fails the commit, so the flow retries instead
                // of losing the digest. Other sink kinds keep their fire path.
                if kind == "digest" {
                    let requested = input.requested_action.map(|action| action.as_str());
                    let cap = input.action_cap.map(|action| action.as_str());
                    let at = now.expect("digest commits have a wall-clock timestamp");
                     let crate::flow_install::FlowSinkAuthority::Basal { code_hash, basal_owned_scope, .. } = authority;
                     let approved_hash = code_hash.filter(|_| basal_owned_scope).ok_or(rusqlite::Error::InvalidQuery)?;
                    let item_id = crate::inbox::adopt_e::insert_flow_digest_conn(
                        &tx, agent, flow_id, version, flow_title, &input.input_key, replace_key,
                        requested, cap, &input.machine_value, input.due_at, at,
                         status_group.as_deref(), status_tag, approved_hash,
                    )?;
                    value["fire_id"] = item_id.map(Value::String).unwrap_or(Value::Null);
                } else {
                let machine = prefrontal_core::rfc8785::canonical_json(&input.machine_value).map_err(|e| rusqlite::Error::InvalidParameterName(e.to_string()))?;
                let mut replacement_input = input.clone();
                if let Some(replace_key) = replace_key {
                    let previous: Option<(String, i64)> = tx.query_row(
                        "SELECT delivery_action,due_at FROM wake_fire
                         WHERE source_kind='flow' AND origin_flow_id=?1 AND agent_id=?2
                           AND replace_key=?3 AND delivered_at IS NULL AND acked_at IS NULL
                           AND superseded_at IS NULL",
                        params![flow_id, agent, replace_key],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    ).optional()?;
                    if let Some((action, due_at)) = previous {
                        let action = UrgencyAction::parse(&action).ok_or_else(|| {
                            rusqlite::Error::InvalidParameterName(
                                "invalid stored wake delivery action".into(),
                            )
                        })?;
                        replacement_input.delivery_action =
                            stronger_delivery_action(action, replacement_input.delivery_action);
                        replacement_input.due_at = replacement_input.due_at.min(due_at);
                    }
                    // Keep pending urgency and timing when only the digest content changes.
                    // Mint a fresh identity so an older delivery plan cannot stamp new content.
                    // Record the old identity's retirement before deleting it, in this transaction.
                    tx.execute("INSERT INTO wake_fire_tombstone(fire_id,reason,deleted_at) SELECT fire_id,'flow_digest_replaced',?4 FROM wake_fire WHERE source_kind='flow' AND origin_flow_id=?1 AND agent_id=?2 AND replace_key=?3 AND delivered_at IS NULL AND acked_at IS NULL AND superseded_at IS NULL", params![flow_id, agent, replace_key, now.expect("digest commits have a wall-clock timestamp")])?;
                    tx.execute("DELETE FROM wake_fire WHERE source_kind='flow' AND origin_flow_id=?1 AND agent_id=?2 AND replace_key=?3 AND delivered_at IS NULL AND acked_at IS NULL AND superseded_at IS NULL", params![flow_id, agent, replace_key])?;
                }
                let fire = enqueue_wake_fire_conn(&tx, &replacement_input, &machine)?;
                tx.execute("UPDATE wake_fire SET status_group=?2,status_tag=?3,replace_key=?4 WHERE fire_id=?1", params![fire.fire_id, status_group, status_tag, replace_key])?;
                value["fire_id"] = Value::String(fire.fire_id);
                }
            }
            tx.execute("INSERT INTO flow_sink_receipt(request_key,payload_digest,reply_json,created_at) VALUES(?1,?2,?3,?4)", params![key, digest, value.to_string(), crate::now_ms()])?;
            let committing = std::time::Instant::now();
            let committed = tx.commit();
            commit = committing.elapsed();
            committed?;
            Ok((value, false))
            })();
            let left = std::time::Instant::now();
            timing.txn = left.duration_since(entered);
            timing.commit = commit;
            left_transaction = Some(left);
            result
        });
        // Work after the transaction body but still inside the writer section:
        // write-ledger sampling and releasing the writer mutex.
        timing.post_commit =
            left_transaction.map_or(std::time::Duration::ZERO, |left| left.elapsed());
        result
    }

    /// Only pending digest items contribute; delivery and supersession remove
    /// counts through the same durable lifecycle fields used by the wake queue.
    /// Since group (e) moved digests to the inbox, pending inbox digest items
    /// count alongside any legacy wake fires that still own their delivery.
    pub fn pending_flow_status_counts(
        &self,
        agent: &str,
    ) -> Result<Vec<(String, String, i64)>, CoreStoreError> {
        self.with_read(|c| {
            let mut query = c.prepare(
                "SELECT status_group,status_tag,SUM(n) FROM (
                 SELECT status_group,status_tag,count(*) AS n FROM wake_fire
                 WHERE agent_id=?1 AND source_kind='flow' AND status_tag IS NOT NULL
                   AND delivered_at IS NULL AND acked_at IS NULL AND superseded_at IS NULL
                 GROUP BY status_group,status_tag
                 UNION ALL
                 SELECT json_extract(source_json,'$.status_group'),json_extract(source_json,'$.status_tag'),count(*) FROM inbox_item
                 WHERE target_kind='head' AND target_id=?1 AND family='flow_digest' AND state='pending'
                   AND json_extract(source_json,'$.status_tag') IS NOT NULL
                 GROUP BY 1,2) GROUP BY status_group,status_tag ORDER BY status_group,status_tag",
            )?;
            let counts = query
                .query_map([agent], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                .collect();
            counts
        })
    }

    /// Load the durable receipt for one source input, including fires that have
    /// already been delivered or acknowledged.
    pub fn get_wake_fire_by_input(
        &self,
        agent_id: &str,
        source_kind: WakeSourceKind,
        input_key: &str,
    ) -> Result<Option<WakeFireRow>, CoreStoreError> {
        if agent_id.is_empty() || input_key.is_empty() {
            return Err(CoreStoreError::new("invalid wake fire identity".to_owned()));
        }
        self.with_conn(|connection| {
            connection
                .query_row(
                    &format!(
                        "SELECT {FIRE_COLUMNS} FROM wake_fire
                         WHERE agent_id=?1 AND source_kind=?2 AND input_key=?3"
                    ),
                    params![agent_id, source_kind.as_str(), input_key],
                    read_fire,
                )
                .optional()
        })
        .map_err(storage_error)
    }

    /// Atomically mint one due schedule occurrence and advance or retire its
    /// schedule row. The expected-due predicate is the single-catch-up guard:
    /// concurrent or repeated passes cannot mint a second fire for an occurrence
    /// after the first transaction has moved `next_fire_at`.
    pub fn enqueue_due_wake_schedule_fire(
        &self,
        schedule_id: &str,
        expected_due_at_ms: i64,
        fired_at_ms: i64,
        next_fire_at_ms: Option<i64>,
        input: &CreateWakeFireInput,
    ) -> Result<WakeScheduleFireOutcome, CoreStoreError> {
        validate_wake_fire_input(input)?;
        if schedule_id.is_empty()
            || expected_due_at_ms < 0
            || fired_at_ms < expected_due_at_ms
            || next_fire_at_ms.is_some_and(|value| value < 0)
            || input.source_kind != WakeSourceKind::Schedule
            || input.source_key != schedule_id
            || input.due_at != expected_due_at_ms
            || input.created_at != fired_at_ms
        {
            return Err(CoreStoreError::new(
                "invalid due wake schedule fire input".to_owned(),
            ));
        }
        self.with_conn(|connection| {
            let transaction = connection.unchecked_transaction()?;
            let due = transaction.query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM wake_schedule
                    WHERE schedule_id = ?1
                      AND next_fire_at = ?2
                      AND next_fire_at <= ?3
                 )",
                params![schedule_id, expected_due_at_ms, fired_at_ms],
                |row| row.get::<_, bool>(0),
            )?;
            if !due {
                transaction.commit()?;
                return Ok(WakeScheduleFireOutcome::NotDue);
            }
            // Group (e) moved schedules to the inbox: the occurrence files
            // its item in this transaction and the schedule advances. A
            // refusal fails the commit, so the occurrence stays due and the
            // next pass retries instead of losing the firing. The inbox
            // replace key retires an older edition of the same occurrence,
            // and the idempotency receipt replays a retried identical fire.
            let created_by = crate::inbox::adopt_e::schedule_owner(&transaction, schedule_id)?;
            let item_id = crate::inbox::adopt_e::insert_schedule_fire_conn(
                &transaction,
                &input.agent_id,
                schedule_id,
                expected_due_at_ms,
                &input.input_key,
                &created_by,
                &input.user_prose,
                &input.machine_value,
                fired_at_ms,
            )?;
            crate::wake_policy::stamp_wake_schedule_fired_conn(
                &transaction,
                schedule_id,
                fired_at_ms,
                next_fire_at_ms,
            )?;
            transaction.commit()?;
            Ok(WakeScheduleFireOutcome::Fired(item_id.unwrap_or_default()))
        })
        .map_err(storage_error)
    }

    pub fn record_wake_delivery_skips(
        &self,
        skips: &[RecordWakeDeliverySkipInput],
        skipped_at: i64,
    ) -> Result<usize, CoreStoreError> {
        self.record_wake_delivery_skips_with_stamped_fire_ids(skips, skipped_at)
            .map(|fire_ids| fire_ids.len())
    }

    pub fn record_wake_delivery_skips_with_stamped_fire_ids(
        &self,
        skips: &[RecordWakeDeliverySkipInput],
        skipped_at: i64,
    ) -> Result<HashSet<String>, CoreStoreError> {
        if skipped_at < 0
            || skips.iter().any(|skip| {
                skip.fire_id.is_empty()
                    || skip.reason.is_empty()
                    || skip.reason.len() > 128
                    || !skip.reason.bytes().all(|byte| {
                        byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-'
                    })
            })
        {
            return Err(CoreStoreError::new(
                "invalid wake delivery skip record".to_owned(),
            ));
        }
        self.with_conn(|connection| {
            let transaction = connection.unchecked_transaction()?;
            let mut stamped_fire_ids = HashSet::new();
            for skip in skips {
                let changed = transaction.execute(
                    "UPDATE wake_fire
                     SET last_delivery_skip_reason=?2,last_delivery_skip_at=?3
                     WHERE fire_id=?1 AND delivered_at IS NULL AND acked_at IS NULL
                       AND superseded_at IS NULL",
                    params![skip.fire_id, skip.reason, skipped_at],
                )?;
                if changed == 1 {
                    stamped_fire_ids.insert(skip.fire_id.clone());
                }
            }
            transaction.commit()?;
            Ok(stamped_fire_ids)
        })
        .map_err(storage_error)
    }

    pub fn list_pending_wake_fires(
        &self,
        agent_id: &str,
    ) -> Result<Vec<WakeFireRow>, CoreStoreError> {
        self.with_read(|connection| {
            let mut statement = connection.prepare(&format!(
                "SELECT {FIRE_COLUMNS} FROM wake_fire
                 WHERE agent_id=?1 AND delivered_at IS NULL AND acked_at IS NULL
                   AND superseded_at IS NULL AND source_kind!='idleness'
                 ORDER BY due_at,fire_id"
            ))?;
            let rows = statement
                .query_map(params![agent_id], read_fire)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(storage_error)
    }

    pub fn list_wake_fires(
        &self,
        agent_id: &str,
        since_ms: Option<i64>,
    ) -> Result<Vec<WakeFireRow>, CoreStoreError> {
        if since_ms.is_some_and(|since| since < 0) {
            return Err(CoreStoreError::new(
                "since_ms must be non-negative".to_owned(),
            ));
        }
        self.with_read(|connection| {
            let mut statement = connection.prepare(&format!(
                "SELECT {FIRE_COLUMNS} FROM wake_fire
                 WHERE agent_id=?1
                   AND (?2 IS NULL OR delivered_at IS NULL OR delivered_at>=?2)
                 ORDER BY COALESCE(delivered_at,created_at),fire_id"
            ))?;
            let rows = statement
                .query_map(params![agent_id, since_ms], read_fire)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(storage_error)
    }

    pub fn last_wake_delivery_for_source(
        &self,
        agent_id: &str,
        source_kind: WakeSourceKind,
        source_key: &str,
    ) -> Result<Option<i64>, CoreStoreError> {
        self.with_read(|connection| {
            connection.query_row(
                LAST_WAKE_DELIVERY_FOR_SOURCE_SQL,
                params![agent_id, source_kind.as_str(), source_key],
                |row| row.get(0),
            )
        })
        .map_err(storage_error)
    }

    /// Latest delivery across every source key of one kind: the room-post
    /// cadence spans all rooms, so it aggregates without a `source_key` filter.
    pub fn last_wake_delivery_for_source_kind(
        &self,
        agent_id: &str,
        source_kind: WakeSourceKind,
    ) -> Result<Option<i64>, CoreStoreError> {
        self.with_read(|connection| {
            connection.query_row(
                LAST_WAKE_DELIVERY_FOR_SOURCE_KIND_SQL,
                params![agent_id, source_kind.as_str()],
                |row| row.get(0),
            )
        })
        .map_err(storage_error)
    }

    /// Stamp one composed effect across every included input. Only rows that are
    /// still pending are updated; already-stamped rows remain unchanged. This
    /// compatibility operation is for explicit administrative stamping, while
    /// new deliveries use inbox attempts rather than legacy wake claims.
    ///
    /// Delivery is idle-gated and the injection starts the recipient's turn
    /// (`no_reply: false`), so the model ran with the digest in context:
    /// `acked_at` is written in this same statement. Selective ack is a later
    /// upgrade; `wake.fire_ack` stays a no-op second stamp for the phone.
    pub fn mark_wake_fires_delivered(
        &self,
        fire_ids: &[String],
        effect_id: &str,
        payload_hash: &str,
        delivered_at: i64,
    ) -> Result<usize, CoreStoreError> {
        if effect_id.is_empty()
            || delivered_at < 0
            || payload_hash.len() != 64
            || !payload_hash
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return Err(CoreStoreError::new(
                "invalid wake delivery stamp".to_owned(),
            ));
        }
        self.with_conn(|connection| {
            let transaction = connection.unchecked_transaction()?;
            let mut changed = 0;
            for fire_id in fire_ids {
                changed += transaction.execute(
                    "UPDATE wake_fire
                     SET delivered_at=?2,acked_at=?2,effect_id=?3,payload_hash=?4,
                         last_delivery_skip_reason=NULL,last_delivery_skip_at=NULL
                     WHERE fire_id=?1 AND delivered_at IS NULL AND acked_at IS NULL
                       AND superseded_at IS NULL",
                    params![fire_id, delivered_at, effect_id, payload_hash],
                )?;
            }
            transaction.commit()?;
            Ok(changed)
        })
        .map_err(storage_error)
    }

    /// Ack is a single-winner CAS. Repeating the operation is successful but
    /// reports `AlreadyAcked`, preserving the first observer's timestamp.
    pub fn ack_wake_fire(
        &self,
        fire_id: &str,
        acked_at: i64,
    ) -> Result<WakeFireAckOutcome, CoreStoreError> {
        if fire_id.is_empty() || acked_at < 0 {
            return Err(CoreStoreError::new("invalid wake fire ack".to_owned()));
        }
        self.with_conn(|connection| {
            let changed = connection.execute(
                "UPDATE wake_fire SET acked_at=?2 WHERE fire_id=?1 AND acked_at IS NULL",
                params![fire_id, acked_at],
            )?;
            if changed == 1 {
                return Ok(WakeFireAckOutcome::Applied);
            }
            let exists = connection
                .query_row(
                    "SELECT 1 FROM wake_fire WHERE fire_id=?1",
                    params![fire_id],
                    |_| Ok(()),
                )
                .optional()?
                .is_some();
            Ok(if exists {
                WakeFireAckOutcome::AlreadyAcked
            } else {
                WakeFireAckOutcome::NotFound
            })
        })
        .map_err(storage_error)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;
    use prefrontal_core::rooms::{CreateRoomInput, JoinPolicy, RoomIdentity, RoomKind, RoomStore};

    use crate::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    use crate::{dev_descriptor, open_migrated_for_tests};

    static NEXT_DATABASE: AtomicU64 = AtomicU64::new(1);

    fn fresh_store() -> AlfonsoCoreStore {
        let id = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
        let scratch = crate::ScratchDir::new("prefrontal-wake-delivery");
        let root = scratch.path();
        open_migrated_for_tests(&dev_descriptor(
            &format!("wake-delivery-{id}"),
            root.join("core.sqlite").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch)
    }

    fn create_agent(store: &AlfonsoCoreStore) -> String {
        let local_machine = store.ensure_local_machine_binding().unwrap();
        store
            .create_agent_row(&CreateAgentRow {
                name: "Wake Head".to_owned(),
                tag: "head".to_owned(),
                role: AgentRole::Head,
                project_id: Some("project-a".to_owned()),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: local_machine.machine_id,
                    harness: ResidenceHarness::OpenCode,
                    address_json: r#"{"server":"server","session":"session","version":1}"#
                        .to_owned(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap()
            .agent_id
    }

    fn create_member_room(store: &AlfonsoCoreStore, room_id: &str, agent_id: &str, now: i64) {
        let chair = RoomIdentity::new("opencode", "session");
        let mut input = CreateRoomInput::meeting(room_id, Vec::new());
        input.room_id = Some(room_id.to_owned());
        input.mode = RoomKind::Channel;
        input.join_policy = JoinPolicy::InviteOnly;
        input.chair_agent_id = Some(agent_id.to_owned());
        input.now = Some(now);
        store.create_room(&chair, &input).unwrap();
    }

    fn fire(agent_id: &str) -> CreateWakeFireInput {
        CreateWakeFireInput {
            episode_key: None,
            origin_flow_id: None,
            origin_flow_version: None,
            claimed_kind: None,
            requested_action: None,
            action_cap: None,
            agent_id: agent_id.to_owned(),
            source_kind: WakeSourceKind::ExternalEvent,
            source_key: "subscription-a".to_owned(),
            input_key: "event-a".to_owned(),
            user_prose: "A project event is ready.".to_owned(),
            machine_value: serde_json::json!({"title":"Release ready"}),
            delivery_directory: Some("/project/root".to_owned()),
            delivery_action: UrgencyAction::Piggyback,
            due_at: 10,
            created_at: 10,
        }
    }

    #[test]
    fn room_wake_reads_survive_an_empty_revision_table() {
        let scratch = crate::ScratchDir::new("prefrontal-wake-revision-restore");
        let descriptor = dev_descriptor(
            "wake-revision-restore",
            scratch.path().join("core.sqlite").to_string_lossy(),
        );
        let store = open_migrated_for_tests(&descriptor).unwrap();
        let agent = create_agent(&store);
        create_member_room(&store, "room-revision", &agent, 10);
        let seqs = store
            .with_conn(|c| {
                c.prepare("SELECT seq FROM room_events WHERE room_id='room-revision' ORDER BY seq")?
                    .query_map([], |r| r.get::<_, i64>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap();
        assert!(!seqs.is_empty(), "fixture: room creation records events");
        let intact = store.room_wake_events("room-revision", &seqs).unwrap();
        drop(store);

        // A restore that left the counter table empty: open re-seeds it and
        // the reads match the store that kept it.
        rusqlite::Connection::open(scratch.path().join("core.sqlite"))
            .unwrap()
            .execute("DELETE FROM room_wake_read_revision", [])
            .unwrap();
        let store = open_migrated_for_tests(&descriptor).unwrap();
        let seeded: i64 = store
            .with_conn(|c| {
                c.query_row(
                    "SELECT count(*) FROM room_wake_read_revision WHERE singleton=1",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert_eq!(seeded, 1, "open re-seeds the revision singleton");
        assert_eq!(
            store.room_wake_events("room-revision", &seqs).unwrap(),
            intact
        );

        // While the row is missing the triggers have nothing to bump, so the
        // read must neither fail nor serve a cached post that has since changed.
        store
            .with_conn(|c| c.execute("DELETE FROM room_wake_read_revision", []))
            .unwrap();
        assert_eq!(
            store.room_wake_events("room-revision", &seqs).unwrap(),
            intact
        );
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE room_events SET body_json=json_set(body_json,'$.edited',1) WHERE room_id='room-revision' AND seq=?1",
                    [seqs[0]],
                )
            })
            .unwrap();
        let edited = store.room_wake_events("room-revision", &seqs).unwrap();
        assert_eq!(
            edited[0].body["edited"],
            json!(1),
            "an edited post is read afresh"
        );
    }

    #[test]
    fn bus_every_wake_producer_insert_is_announced_once() {
        let store = fresh_store();
        let agent = create_agent(&store);
        for kind in [
            WakeSourceKind::Schedule,
            WakeSourceKind::Idleness,
            WakeSourceKind::RoomPost,
            WakeSourceKind::Condition,
            WakeSourceKind::ExternalEvent,
            WakeSourceKind::Flow,
        ] {
            let mut input = fire(&agent);
            input.source_kind = kind;
            input.input_key = format!("bus-{}", kind.as_str());
            if kind == WakeSourceKind::Flow {
                input.origin_flow_id = Some("bus-flow".into());
                input.origin_flow_version = Some(1);
                input.requested_action = Some(UrgencyAction::Wake);
                input.action_cap = Some(UrgencyAction::Wake);
            }
            let row = store.enqueue_wake_fire(&input).unwrap();
            store.enqueue_wake_fire(&input).unwrap();
            store
                .with_conn(|c| {
                    let count: i64 = c.query_row(
                        "SELECT COUNT(*) FROM bus_outbox WHERE family='wake' AND object_key=?1",
                        [&row.fire_id],
                        |r| r.get(0),
                    )?;
                    assert_eq!(count, 1, "{}", kind.as_str());
                    Ok(())
                })
                .unwrap();
            let outbox = store
                .bus_lookup(&format!("wake:{}", row.fire_id))
                .unwrap()
                .unwrap();
            assert_eq!(outbox.object_key2.as_deref(), Some(agent.as_str()));
            assert!(outbox.subject.is_none());
        }
        // A new compiled producer using SQL directly cannot bypass the trigger,
        // and a transaction rolled back cannot leak an announcement.
        store.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            tx.execute("INSERT INTO wake_fire(fire_id,agent_id,source_kind,source_key,input_key,user_prose,machine_value_json,delivery_action,due_at,created_at) VALUES ('wf_fffffffffffffff1',?1,'condition','direct','rollback','ready','{}','wake',1,1)", [&agent])?;
            let count: i64 = tx.query_row("SELECT COUNT(*) FROM bus_outbox WHERE msg_id='wake:wf_fffffffffffffff1'", [], |r| r.get(0))?;
            assert_eq!(count, 1);
            tx.rollback()
        }).unwrap();
        assert!(store
            .bus_lookup("wake:wf_fffffffffffffff1")
            .unwrap()
            .is_none());
    }

    #[test]
    fn released_fire_is_announced() {
        let store = fresh_store();
        let agent = create_agent(&store);
        let row = store.enqueue_wake_fire(&fire(&agent)).unwrap();
        store.supersede_wake_fire(&row.fire_id, 20).unwrap();
        store.with_conn(|c| {
            c.execute("UPDATE wake_fire SET superseded_at=NULL WHERE fire_id=?1", [&row.fire_id])?;
            let mut q = c.prepare("SELECT msg_id,outbox_seq FROM bus_outbox WHERE family='wake' AND object_key=?1 ORDER BY outbox_seq")?;
            let rows = q.query_map([&row.fire_id], |r| Ok((r.get::<_,String>(0)?,r.get::<_,i64>(1)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(rows.len(), 2, "release must create a fresh announcement");
            assert_eq!(rows[1].0, format!("wake:{}:p{}", row.fire_id, rows[1].1));
            c.execute("UPDATE wake_fire SET superseded_at=NULL WHERE fire_id=?1", [&row.fire_id])?;
            let count: i64 = c.query_row("SELECT COUNT(*) FROM bus_outbox WHERE family='wake' AND object_key=?1", [&row.fire_id], |r| r.get(0))?;
            assert_eq!(count, 2, "ordinary pending updates must not announce again");
            Ok(())
        }).unwrap();
    }

    #[test]
    fn bus_wake_restart_backfills_expired_pending_fires_only_once() {
        let store = fresh_store();
        let agent = create_agent(&store);
        let fire = store.enqueue_wake_fire(&fire(&agent)).unwrap();
        let row = store
            .bus_lookup(&format!("wake:{}", fire.fire_id))
            .unwrap()
            .unwrap();
        assert_eq!(store.bus_backfill_wake_announcements(100).unwrap(), 0);
        store
            .bus_address(row.outbox_seq, &format!("ck.box_test.wake.{agent}.fire"))
            .unwrap();
        store.bus_stamp(row.outbox_seq, 1, 100).unwrap();
        let day = crate::bus_outbox::WAKE_STREAM_MAX_AGE_MS;
        assert_eq!(store.bus_backfill_wake_announcements(100 + day).unwrap(), 0);
        assert_eq!(store.bus_backfill_wake_announcements(101 + day).unwrap(), 1);
        assert_eq!(store.bus_backfill_wake_announcements(102 + day).unwrap(), 0);
        store.supersede_wake_fire(&fire.fire_id, 103 + day).unwrap();
        assert_eq!(
            store
                .bus_backfill_wake_announcements(103 + 2 * day)
                .unwrap(),
            0
        );
    }

    #[test]
    fn wake_announcement_backfill_preserves_eligible_fires_and_fire_id_order() {
        let store = fresh_store();
        let agent = create_agent(&store);
        let now = crate::bus_outbox::WAKE_STREAM_MAX_AGE_MS + 100;
        store
            .with_conn(|conn| {
                for (id, due, delivered, acked, superseded) in [
                    (1, 30, None, None, None), // Expired announcement.
                    (2, 10, None, None, None), // Missing announcement.
                    (3, 1, None, None, None),  // Published at the cutoff.
                    (4, 2, None, None, None),  // Still unpublished.
                    (5, 3, Some(1), None, None),
                    (6, 4, None, Some(1), None),
                    (7, 5, None, None, Some(1)),
                ] {
                    let fire_id = format!("wf_{id:016x}");
                    conn.execute(
                        "INSERT INTO wake_fire(fire_id,agent_id,source_kind,input_key,user_prose,
                            machine_value_json,delivery_action,due_at,created_at,delivered_at,
                            acked_at,superseded_at,effect_id,payload_hash)
                         VALUES (?1,?2,'condition',?1,'ready','{}','wake',?3,1,?4,?5,?6,
                            CASE WHEN ?4 IS NOT NULL THEN 'delivered-effect' END,
                            CASE WHEN ?4 IS NOT NULL THEN printf('%064x',1) END)",
                        params![fire_id, agent, due, delivered, acked, superseded],
                    )?;
                }
                conn.execute_batch(
                    "UPDATE bus_outbox SET subject='ck.wake',published_at=99,stream_seq=1
                     WHERE msg_id='wake:wf_0000000000000001';
                     DELETE FROM bus_outbox WHERE msg_id='wake:wf_0000000000000002';
                     UPDATE bus_outbox SET subject='ck.wake',published_at=100,stream_seq=2
                     WHERE msg_id='wake:wf_0000000000000003';",
                )
            })
            .unwrap();

        assert_eq!(store.bus_backfill_wake_announcements(now).unwrap(), 2);
        store
            .with_read(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT object_key FROM bus_outbox WHERE family='wake' AND created_at=?1
                     ORDER BY outbox_seq",
                )?;
                let ids = stmt
                    .query_map([now], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert_eq!(ids, ["wf_0000000000000001", "wf_0000000000000002"]);
                Ok(())
            })
            .unwrap();
        assert_eq!(store.bus_backfill_wake_announcements(now).unwrap(), 0);
    }

    #[test]
    fn bus_wake_digest_ignores_delivery_bookkeeping() {
        let store = fresh_store();
        let agent = create_agent(&store);
        let fire = store.enqueue_wake_fire(&fire(&agent)).unwrap();
        let row = store
            .bus_lookup(&format!("wake:{}", fire.fire_id))
            .unwrap()
            .unwrap();
        let digest = store.bus_digest(&row).unwrap();
        store.with_conn(|c| {
            c.execute("UPDATE wake_fire SET delivery_directory='/new',delivery_action='silent',superseded_at=20,last_delivery_skip_reason='policy-silent',last_delivery_skip_at=20 WHERE fire_id=?1", [&fire.fire_id])?;
            Ok(())
        }).unwrap();
        assert_eq!(store.bus_digest(&row).unwrap(), digest);
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE wake_fire SET source_key='forged' WHERE fire_id=?1",
                    [&fire.fire_id],
                )?;
                Ok(())
            })
            .unwrap();
        assert_ne!(store.bus_digest(&row).unwrap(), digest);
    }

    #[test]
    fn wake_history_retention_index_preserves_candidates_and_tombstones() {
        use crate::retention_prune::WAKE_HISTORY_CANDIDATES_SQL;
        let store = fresh_store();
        store.prepare_deferred_migration_indexes().unwrap();
        let agent = create_agent(&store);
        let day = 86_400_000;
        let now = 100 * day;
        let cutoff = now - 30 * day;
        let mut expected = Vec::new();
        let mut retained = Vec::new();
        for (index, delivered, acked) in [
            (0, Some(1), None),
            (1, Some(2), Some(cutoff)),
            (2, None, Some(1)),
            (3, Some(cutoff), None),
            (4, Some(3), Some(2)),
            (5, Some(2), None),
        ] {
            let mut input = fire(&agent);
            input.input_key = format!("retention-{index}");
            let row = store.enqueue_wake_fire(&input).unwrap();
            if let Some(delivered) = delivered {
                store
                    .mark_wake_fires_delivered(
                        &[row.fire_id.clone()],
                        "effect",
                        &"a".repeat(64),
                        delivered,
                    )
                    .unwrap();
            }
            if let Some(acked) = acked {
                store
                    .with_conn(|c| {
                        c.execute(
                            "UPDATE wake_fire SET acked_at=?2 WHERE fire_id=?1",
                            params![row.fire_id, acked],
                        )
                    })
                    .unwrap();
            }
            if delivered.is_some() && acked.or(delivered).unwrap() < cutoff {
                expected.push((acked.or(delivered).unwrap(), row.fire_id));
            } else {
                retained.push(row.fire_id);
            }
        }
        expected.sort();
        store.with_read(|c| {
            let candidates = |indexed: bool| {
                let sql = format!("SELECT fire_id FROM wake_fire {} WHERE delivered_at IS NOT NULL
                    AND COALESCE(acked_at,delivered_at)<?1 ORDER BY COALESCE(acked_at,delivered_at),fire_id LIMIT ?2",
                    if indexed { "" } else { "NOT INDEXED" });
                c.prepare(&sql).unwrap().query_map(params![cutoff,2], |r| r.get::<_,String>(0))
                    .unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap()
            };
            assert_eq!(candidates(true), candidates(false));
            assert_eq!(candidates(true), expected.iter().take(2).map(|(_,id)| id.clone()).collect::<Vec<_>>());
            for (sql, parameters) in [(WAKE_HISTORY_CANDIDATES_SQL, vec![cutoff,2])] {
                let plan = c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map(rusqlite::params_from_iter(parameters), |r| r.get::<_,String>(3))?.collect::<rusqlite::Result<Vec<_>>>()?;
                assert!(plan.iter().any(|p| p.contains("SEARCH wake_fire USING INDEX wake_fire_retention_idx (<expr><?)")), "{plan:?}");
                assert!(plan.iter().any(|p| p.contains("SEARCH wake_fire USING") && p.contains("INDEX wake_fire_superseded_retention_idx (superseded_at")), "retention must seek by supersession time: {plan:?}");
                assert!(!plan.iter().any(|p| p.contains("TEMP B-TREE")), "retention must not sort wake history: {plan:?}");
            }
            Ok(())
        }).unwrap();
        assert_eq!(store.prune_wake_fire_history(now, 30, 2).unwrap(), 2);
        for (_, id) in expected.iter().take(2) {
            assert_eq!(
                store.bus_wake_deletion_reason(id).unwrap().as_deref(),
                Some("history_pruned")
            );
        }
        retained.push(expected[2].1.clone());
        for id in retained {
            assert!(store
                .with_read(|c| c.query_row(
                    "SELECT 1 FROM wake_fire WHERE fire_id=?1",
                    [&id],
                    |r| r.get::<_, i64>(0)
                ))
                .is_ok());
        }
    }

    #[test]
    fn wake_history_prunes_superseded_before_delivery_within_the_shared_limit() {
        let store = fresh_store();
        let agent = create_agent(&store);
        let day = 86_400_000;
        let now = 100 * day;
        let cutoff = now - 30 * day;
        let schedule = |due_at| {
            let mut input = fire(&agent);
            input.source_kind = WakeSourceKind::Schedule;
            input.source_key = "ws_ffffffffffffffff".into();
            input.input_key = format!("{}:{due_at}:chash", input.source_key);
            input.due_at = due_at;
            input
        };
        let expired = schedule(10);
        let expired_fire = store.enqueue_wake_fire(&expired).unwrap();
        assert_eq!(store.inbox_adopt_group_e(cutoff - 1).unwrap().adopted, 1);
        let at_cutoff = schedule(20);
        store.enqueue_wake_fire(&at_cutoff).unwrap();
        assert_eq!(store.inbox_adopt_group_e(cutoff).unwrap().adopted, 1);

        let pending = fire(&agent);
        store.enqueue_wake_fire(&pending).unwrap();
        let mut delivered = fire(&agent);
        delivered.input_key = "delivered".into();
        let delivered_fire = store.enqueue_wake_fire(&delivered).unwrap();
        store
            .mark_wake_fires_delivered(
                &[delivered_fire.fire_id],
                "effect",
                &"a".repeat(64),
                cutoff - 2,
            )
            .unwrap();

        let lookup = |input: &CreateWakeFireInput| {
            store
                .get_wake_fire_by_input(&agent, input.source_kind, &input.input_key)
                .unwrap()
        };
        let superseded = lookup(&expired).unwrap();
        assert_eq!(superseded.superseded_at, Some(cutoff - 1));
        assert_eq!(superseded.delivered_at, None);

        assert_eq!(store.prune_wake_fire_history(now, 30, 1).unwrap(), 1);
        assert!(lookup(&delivered).is_none());
        assert!(
            lookup(&expired).is_some(),
            "the limit is shared by both classes"
        );
        assert_eq!(store.prune_wake_fire_history(now, 30, 1).unwrap(), 1);
        assert!(lookup(&expired).is_none());
        assert_eq!(
            store
                .bus_wake_deletion_reason(&expired_fire.fire_id)
                .unwrap()
                .as_deref(),
            Some("history_pruned")
        );
        assert_eq!(store.prune_wake_fire_history(now, 30, 1).unwrap(), 0);
        assert_eq!(lookup(&at_cutoff).unwrap().superseded_at, Some(cutoff));
        assert_eq!(lookup(&pending).unwrap().superseded_at, None);
    }

    #[test]
    fn bus_wake_tombstone_retention_follows_history_and_keeps_unpublished_references() {
        let store = fresh_store();
        let agent = create_agent(&store);
        let row = store.enqueue_wake_fire(&fire(&agent)).unwrap();
        store
            .mark_wake_fires_delivered(&[row.fire_id.clone()], "effect", &"a".repeat(64), 2)
            .unwrap();
        let day = 86_400_000;
        assert_eq!(store.prune_wake_fire_history(32 * day, 30, 10).unwrap(), 1);
        assert_eq!(
            store
                .bus_wake_deletion_reason(&row.fire_id)
                .unwrap()
                .as_deref(),
            Some("history_pruned")
        );
        // Even an old tombstone cannot go while the serial outbox can publish it.
        store.prune_wake_fire_history(64 * day, 30, 10).unwrap();
        assert!(store
            .bus_wake_deletion_reason(&row.fire_id)
            .unwrap()
            .is_some());
        let outbox = store
            .bus_lookup(&format!("wake:{}", row.fire_id))
            .unwrap()
            .unwrap();
        store
            .bus_address(outbox.outbox_seq, &format!("ck.box_test.wake.{agent}.fire"))
            .unwrap();
        store.bus_stamp(outbox.outbox_seq, 1, 64 * day).unwrap();
        store.prune_wake_fire_history(64 * day, 30, 10).unwrap();
        assert!(
            store
                .bus_wake_deletion_reason(&row.fire_id)
                .unwrap()
                .is_some(),
            "recent publication resets the redelivery window"
        );
        let redelivery_deadline = 64 * day + crate::bus_outbox::WAKE_STREAM_MAX_AGE_MS;
        store
            .prune_wake_fire_history(redelivery_deadline, 30, 10)
            .unwrap();
        assert!(store
            .bus_wake_deletion_reason(&row.fire_id)
            .unwrap()
            .is_some());
        store
            .prune_wake_fire_history(redelivery_deadline + 1, 30, 10)
            .unwrap();
        assert!(store
            .bus_wake_deletion_reason(&row.fire_id)
            .unwrap()
            .is_none());
    }

    #[test]
    fn bus_wake_fold_failure_rolls_back_body_and_tombstone() {
        let store = fresh_store();
        let agent = create_agent(&store);
        create_member_room(&store, "rollback-room", &agent, 1);
        store.with_conn(|c| c.execute("INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at) VALUES ('rollback-room',100,'post','system','{}',1)", [])).unwrap();
        let row = store
            .mint_room_post_wake(&agent, "rollback-room", 100, 1)
            .unwrap();
        store.with_conn(|c| c.execute_batch("CREATE TRIGGER fail_fold BEFORE INSERT ON wake_fire BEGIN SELECT RAISE(ABORT,'fold failed'); END;")).unwrap();
        assert!(store.fold_held_room_post(&row, 2).is_err());
        assert!(store.bus_wake_fire(&row.fire_id).unwrap().is_some());
        assert_eq!(store.bus_wake_deletion_reason(&row.fire_id).unwrap(), None);
    }

    #[test]
    fn bus_wake_digest_ignores_fold_input_key_updates_and_closure() {
        let store = fresh_store();
        let agent = create_agent(&store);
        create_member_room(&store, "room-digest", &agent, 10);
        let FoldRoomPostOutcome::Folded(first) = store
            .fold_room_post(&agent, "room-digest", 1618, false, 100)
            .unwrap()
        else {
            panic!("first post opens a fold");
        };
        let row = store
            .bus_lookup(&format!("wake:{}", first.fire.fire_id))
            .unwrap()
            .unwrap();
        let digest = store.bus_digest(&row).unwrap();
        store
            .bus_address(row.outbox_seq, &format!("ck.box_test.wake.{agent}.fire"))
            .unwrap();
        store.bus_stamp(row.outbox_seq, 1, 101).unwrap();
        // A held predecessor joins with moving_held=true, as fold_held_room_post
        // does, legitimately changing input_key rather than provenance.
        let FoldRoomPostOutcome::Folded(later) = store
            .with_conn(|c| fold_room_post_conn(c, &agent, "room-digest", 1616, false, 200, true))
            .unwrap()
        else {
            panic!("earlier post joins the live fold");
        };
        assert_ne!(later.fire.input_key, first.fire.input_key);
        assert_eq!(store.bus_digest(&row).unwrap(), digest);
        let FoldRoomPostOutcome::Folded(final_fold) = store
            .fold_room_post(&agent, "room-digest", 1622, false, 300)
            .unwrap()
        else {
            panic!("latest post grows the fold");
        };
        assert!(store.close_live_fold_for_test(&final_fold, 400).unwrap());
        assert_eq!(store.bus_digest(&row).unwrap(), digest);
    }

    #[test]
    fn flow_wake_replay_compares_journaled_provenance_and_timestamp() {
        let store = fresh_store();
        let agent = create_agent(&store);
        let mut input = fire(&agent);
        input.source_kind = WakeSourceKind::Flow;
        input.origin_flow_id = Some("test".into());
        input.origin_flow_version = Some(1);
        input.requested_action = Some(UrgencyAction::Piggyback);
        input.action_cap = Some(UrgencyAction::Wake);
        input.claimed_kind = Some(WakeSourceKind::Idleness);
        let row = store.enqueue_wake_fire(&input).unwrap();
        assert_eq!(store.enqueue_wake_fire(&input).unwrap(), row);
        for field in 0..6 {
            let mut changed = input.clone();
            match field {
                0 => changed.requested_action = Some(UrgencyAction::Wake),
                1 => changed.created_at += 1,
                2 => changed.action_cap = Some(UrgencyAction::Silent),
                3 => changed.origin_flow_id = Some("other".into()),
                4 => changed.origin_flow_version = Some(2),
                _ => changed.claimed_kind = Some(WakeSourceKind::Schedule),
            }
            assert!(store.enqueue_wake_fire(&changed).is_err(), "field {field}");
        }
        assert_eq!(store.enqueue_wake_fire(&input).unwrap(), row);
    }

    #[test]
    fn legacy_peer_replay_retains_fire_but_still_checks_other_content() {
        let store = fresh_store();
        let agent = create_agent(&store);
        let mut input = fire(&agent);
        input.source_kind = WakeSourceKind::PeerMessage;
        input.user_prose = "Peer delivery".into();
        input.machine_value = json!({"summary":"Peer message from MAPLE. Read inbox message event-a for the body.", "peer_urgency":"normal"});
        let row = store.enqueue_wake_fire(&input).unwrap();
        input.machine_value = json!({"sender":"MAPLE", "pmid":"event-a", "body":"full body", "urgency":"normal", "one_way":false, "sent_at_ms":10});
        assert_eq!(store.enqueue_wake_fire(&input).unwrap(), row);
        for field in 0..4 {
            let mut changed = input.clone();
            match field {
                0 => changed.source_key = "other sender".into(),
                1 => changed.user_prose = "other prose".into(),
                2 => changed.due_at += 1,
                _ => changed.delivery_directory = Some("/other".into()),
            }
            assert!(store.enqueue_wake_fire(&changed).is_err(), "field {field}");
        }
        let mut malformed = input.clone();
        malformed.machine_value["pmid"] = json!("other");
        assert!(store.enqueue_wake_fire(&malformed).is_err());
        let mut modern = input.clone();
        modern.input_key = "pm_modern".into();
        modern.machine_value["pmid"] = json!("pm_modern");
        store.enqueue_wake_fire(&modern).unwrap();
        modern.machine_value["body"] = json!("conflicting body");
        assert!(store.enqueue_wake_fire(&modern).is_err());
    }

    /// A reserved source kind must survive the table's CHECK on insert and come
    /// back through `read_fire`, which refuses any kind it cannot parse.
    fn assert_reserved_kind_round_trips(kind: WakeSourceKind, stored: &str) {
        let store = fresh_store();
        let agent = create_agent(&store);
        let mut input = fire(&agent);
        input.source_kind = kind;
        input.source_key = format!("{stored}-source");
        input.input_key = format!("{stored}-input");
        let inserted = store.enqueue_wake_fire(&input).unwrap();
        assert_eq!(inserted.source_kind, kind);
        let raw: String = store
            .with_conn(|connection| {
                connection.query_row(
                    "SELECT source_kind FROM wake_fire WHERE fire_id=?1",
                    [&inserted.fire_id],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(raw, stored);
        let read = store
            .get_wake_fire_by_input(&agent, kind, &input.input_key)
            .unwrap()
            .expect("the inserted fire reads back by its input identity");
        assert_eq!(read, inserted);
        assert_eq!(read.source_kind, kind);
        assert_eq!(read.source_key, input.source_key);
        // A replay of the same input is the idempotent no-op, not a second row.
        assert_eq!(store.enqueue_wake_fire(&input).unwrap(), inserted);
    }

    #[test]
    fn peer_message_fire_round_trips() {
        assert_reserved_kind_round_trips(WakeSourceKind::PeerMessage, "peer_message");
    }

    #[test]
    fn ask_answer_fire_round_trips() {
        assert_reserved_kind_round_trips(WakeSourceKind::AskAnswer, "ask_answer");
    }

    #[test]
    fn completion_fire_round_trips() {
        assert_reserved_kind_round_trips(WakeSourceKind::Completion, "completion");
    }

    #[test]
    fn audit_membership_delete_must_remove_pending_room_fires() {
        let store = fresh_store();
        let agent = create_agent(&store);
        create_member_room(&store, "audit-room", &agent, 10);
        let history = store
            .mint_room_post_wake(&agent, "audit-room", 1, 100)
            .unwrap();
        store
            .mark_wake_fires_delivered(
                &[history.fire_id.clone()],
                "old-effect",
                &"a".repeat(64),
                110,
            )
            .unwrap();
        store
            .fold_room_post(&agent, "audit-room", 2, true, 200)
            .unwrap();
        store
            .mint_room_post_wake(&agent, "audit-room", 3, 300)
            .unwrap();
        store.with_conn(|c| c.execute("DELETE FROM room_members WHERE room_id=?1 AND harness='opencode' AND session_id=?2",params!["audit-room","session"])).unwrap();
        assert!(
            store.list_pending_wake_fires(&agent).unwrap().is_empty(),
            "membership deletion left pending room fires"
        );
        assert!(store.live_fold_generations(&agent).unwrap().is_empty());
        let rows = store.list_wake_fires(&agent, None).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].fire_id, history.fire_id);
        assert_eq!(rows[0].delivered_at, Some(110));
    }

    #[test]
    fn room_post_wake_replay_is_idempotent_and_room_qualified() {
        let store = fresh_store();
        let agent_id = create_agent(&store);
        create_member_room(&store, "room-a", &agent_id, 10);
        create_member_room(&store, "room-b", &agent_id, 20);

        let first_a = store
            .mint_room_post_wake(&agent_id, "room-a", 1, 100)
            .unwrap();
        let replay_a = store
            .mint_room_post_wake(&agent_id, "room-a", 1, 200)
            .unwrap();
        let first_b = store
            .mint_room_post_wake(&agent_id, "room-b", 1, 100)
            .unwrap();
        let replay_b = store
            .mint_room_post_wake(&agent_id, "room-b", 1, 200)
            .unwrap();

        assert_eq!(first_a.fire_id, replay_a.fire_id);
        assert_eq!(first_b.fire_id, replay_b.fire_id);
        assert_ne!(first_a.fire_id, first_b.fire_id);
        let rows = store
            .list_wake_fires(&agent_id, None)
            .unwrap()
            .into_iter()
            .filter(|row| row.source_kind == WakeSourceKind::RoomPost)
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), 2);
        let mut input_keys = rows
            .iter()
            .map(|row| row.input_key.as_str())
            .collect::<Vec<_>>();
        input_keys.sort_unstable();
        assert_eq!(input_keys, vec!["room-a:1", "room-b:1"]);
        assert!(rows
            .iter()
            .all(|row| row.delivery_action == UrgencyAction::Wake));
    }

    #[test]
    fn fold_replay_is_a_no_op_and_two_folds_keep_one_live_row() {
        let store = fresh_store();
        let agent_id = create_agent(&store);
        create_member_room(&store, "room-fold", &agent_id, 10);

        assert!(matches!(
            store
                .fold_room_post(&agent_id, "room-fold", 1, false, 100)
                .unwrap(),
            FoldRoomPostOutcome::Folded(_)
        ));
        assert_eq!(
            store
                .fold_room_post(&agent_id, "room-fold", 1, true, 200)
                .unwrap(),
            FoldRoomPostOutcome::ReplayNoOp
        );
        let FoldRoomPostOutcome::Folded(generation) = store
            .fold_room_post(&agent_id, "room-fold", 2, true, 300)
            .unwrap()
        else {
            panic!("the later post must append to the open generation");
        };
        assert_eq!(generation.digest_folded_seqs, vec![1, 2]);
        assert_eq!(generation.digest_low_seq, 1);
        assert_eq!(generation.digest_high_seq, 2);
        assert_eq!(generation.digest_addressed_count, 1);
        assert_eq!(generation.folded_through_seq, 2);

        let live_rows = store
            .list_pending_wake_fires(&agent_id)
            .unwrap()
            .into_iter()
            .filter(|row| {
                row.source_kind == WakeSourceKind::RoomPost
                    && row.delivery_action == UrgencyAction::Piggyback
            })
            .collect::<Vec<_>>();
        assert_eq!(live_rows.len(), 1);
        assert_eq!(live_rows[0].input_key, "room-fold:digest:1");
    }

    #[test]
    fn live_fold_generations_return_persisted_state_for_every_room() {
        let store = fresh_store();
        let agent_id = create_agent(&store);
        create_member_room(&store, "room-early", &agent_id, 10);
        create_member_room(&store, "room-late", &agent_id, 20);
        store
            .fold_room_post(&agent_id, "room-late", 7, false, 500)
            .unwrap();
        store
            .fold_room_post(&agent_id, "room-early", 3, true, 400)
            .unwrap();

        let generations = store.live_fold_generations(&agent_id).unwrap();
        assert_eq!(generations.len(), 2);
        assert_eq!(generations[0].room_id, "room-early");
        assert_eq!(generations[0].digest_folded_seqs, vec![3]);
        assert_eq!(generations[0].digest_addressed_count, 1);
        assert_eq!(generations[1].room_id, "room-late");
        assert_eq!(generations[1].digest_folded_seqs, vec![7]);
        assert_eq!(generations[1].digest_addressed_count, 0);
    }

    #[test]
    fn fold_delivery_clears_live_state_but_keeps_replay_watermark() {
        let store = fresh_store();
        let agent_id = create_agent(&store);
        create_member_room(&store, "room-deliver", &agent_id, 10);
        store
            .fold_room_post(&agent_id, "room-deliver", 4, true, 100)
            .unwrap();
        let payload_hash =
            "46b1884167c4edd308bcf0c04163dd02d05c9742b35e86b57b5f7ed1b82f3850".to_owned();

        let fold = store.live_fold_generations(&agent_id).unwrap().remove(0);
        assert_eq!(room_fold_payload_hash(&fold), payload_hash);
        assert!(store.close_live_fold_for_test(&fold, 200).unwrap());
        assert!(store.live_fold_generations(&agent_id).unwrap().is_empty());
        let delivered = store
            .list_wake_fires(&agent_id, None)
            .unwrap()
            .into_iter()
            .find(|row| row.input_key == "room-deliver:digest:4")
            .unwrap();
        assert_eq!(delivered.delivered_at, Some(200));
        assert_eq!(
            delivered.payload_hash.as_deref(),
            Some(payload_hash.as_str())
        );
        assert_eq!(
            store
                .fold_room_post(&agent_id, "room-deliver", 4, false, 300)
                .unwrap(),
            FoldRoomPostOutcome::ReplayNoOp
        );

        let FoldRoomPostOutcome::Folded(next) = store
            .fold_room_post(&agent_id, "room-deliver", 5, false, 400)
            .unwrap()
        else {
            panic!("a later sequence must open a new generation");
        };
        assert_eq!(next.digest_folded_seqs, vec![5]);
        assert_eq!(next.fire.input_key, "room-deliver:digest:5");
    }

    #[test]
    fn wake_fire_two_fields_round_trip_and_ack_is_single_winner() {
        let store = fresh_store();
        let agent_id = create_agent(&store);
        let row = store.enqueue_wake_fire(&fire(&agent_id)).unwrap();
        assert_eq!(row.user_prose, "A project event is ready.");
        assert_eq!(row.machine_value().unwrap()["title"], "Release ready");
        assert_eq!(
            store.ack_wake_fire(&row.fire_id, 20).unwrap(),
            WakeFireAckOutcome::Applied
        );
        assert_eq!(
            store.ack_wake_fire(&row.fire_id, 30).unwrap(),
            WakeFireAckOutcome::AlreadyAcked
        );
        assert_eq!(
            store.list_wake_fires(&agent_id, None).unwrap()[0].acked_at,
            Some(20)
        );
    }

    #[test]
    fn delivery_stamp_is_pending_only_and_records_payload_edition() {
        let store = fresh_store();
        let agent_id = create_agent(&store);
        let row = store.enqueue_wake_fire(&fire(&agent_id)).unwrap();
        let ids = vec![row.fire_id.clone()];
        let hash = "a".repeat(64);
        assert_eq!(
            store
                .mark_wake_fires_delivered(&ids, "wake-effect-a", &hash, 20)
                .unwrap(),
            1
        );
        assert_eq!(
            store
                .mark_wake_fires_delivered(&ids, "wake-effect-b", &hash, 30)
                .unwrap(),
            0
        );
        let row = &store.list_wake_fires(&agent_id, None).unwrap()[0];
        assert_eq!(row.effect_id.as_deref(), Some("wake-effect-a"));
        assert_eq!(row.delivered_at, Some(20));
        assert_eq!(row.acked_at, Some(20));
    }

    #[test]
    fn wake_episode_unique_index_rejects_direct_second_delivery() {
        let store = fresh_store();
        let agent = create_agent(&store);
        let key = "idleness:session:10:0";
        let insert = |id: &str, input: &str, effect: &str| {
            store.with_conn(|c|c.execute("INSERT INTO wake_fire(fire_id,agent_id,source_kind,source_key,input_key,episode_key,user_prose,machine_value_json,delivery_action,due_at,created_at,delivered_at,acked_at,effect_id,payload_hash) VALUES(?1,?2,'idleness','session',?3,?4,'check in','{}','wake',10,10,20,20,?5,?6)",params![id,agent,input,key,effect,"a".repeat(64)]))
        };
        insert("wf_0000000000000001", "first", "first-effect").unwrap();
        let error = insert("wf_0000000000000002", "second", "second-effect").unwrap_err();
        assert!(
            error
                .to_string()
                .contains("wake_fire.agent_id, wake_fire.episode_key"),
            "{error}"
        );
    }
    #[test]
    fn repeated_transient_delivery_skip_refreshes_latest_timestamp() {
        let store = fresh_store();
        let agent_id = create_agent(&store);
        let row = store.enqueue_wake_fire(&fire(&agent_id)).unwrap();
        let skip = RecordWakeDeliverySkipInput {
            fire_id: row.fire_id,
            reason: "no-provider".to_owned(),
        };

        assert_eq!(
            store
                .record_wake_delivery_skips(&[skip.clone()], 15)
                .unwrap(),
            1
        );
        assert_eq!(store.record_wake_delivery_skips(&[skip], 30).unwrap(), 1);
        let pending = store.list_pending_wake_fires(&agent_id).unwrap();
        assert_eq!(pending[0].last_delivery_skip_at, Some(30));
    }

    #[test]
    fn delivery_stamps_delivered_at_and_acked_at_in_one_transaction() {
        // If the delivery UPDATE stopped writing acked_at, this test would
        // fail: it asserts both timestamps are set together. Phone
        // wake.fire_ack remains a second, idempotent stamp on the same row.
        let store = fresh_store();
        let agent_id = create_agent(&store);
        let row = store.enqueue_wake_fire(&fire(&agent_id)).unwrap();
        let hash = "b".repeat(64);
        assert_eq!(
            store
                .mark_wake_fires_delivered(
                    std::slice::from_ref(&row.fire_id),
                    "wake-effect-ack",
                    &hash,
                    40
                )
                .unwrap(),
            1
        );
        let row = &store.list_wake_fires(&agent_id, None).unwrap()[0];
        assert_eq!(row.delivered_at, Some(40));
        assert_eq!(row.acked_at, Some(40));
        assert_eq!(
            store.ack_wake_fire(&row.fire_id, 50).unwrap(),
            WakeFireAckOutcome::AlreadyAcked
        );
        assert_eq!(
            store.list_wake_fires(&agent_id, None).unwrap()[0].acked_at,
            Some(40)
        );
    }

    #[test]
    fn room_hand_drain_rolls_back_when_inbox_insert_fails() {
        let store = fresh_store();
        let agent_id = create_agent(&store);
        store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO room_hand_obligation(room_id,seq,agent_id,harness,session_id,created_at)
                     VALUES ('room-a',1,?1,'opencode','session',10)",
                    [&agent_id],
                )?;
                conn.execute_batch(
                    "CREATE TEMP TRIGGER fail_hand_inbox_insert BEFORE INSERT ON inbox_item
                     BEGIN SELECT RAISE(ABORT,'hand inbox insert failed'); END",
                )
            })
            .unwrap();

        let error = store
            .drain_room_hand_obligations(Some("room-a"))
            .unwrap_err();
        assert!(
            error.to_string().contains("hand inbox insert failed"),
            "{error}"
        );
        store
            .with_read(|conn| {
                let produced_at: Option<i64> = conn.query_row(
                    "SELECT produced_at FROM room_hand_obligation WHERE room_id='room-a'",
                    [],
                    |row| row.get(0),
                )?;
                let mandatory_posts: i64 = conn.query_row(
                    "SELECT count(*) FROM inbox_room_mandatory_post WHERE room_id='room-a'",
                    [],
                    |row| row.get(0),
                )?;
                assert_eq!(produced_at, None);
                assert_eq!(mandatory_posts, 0, "the earlier fold write must roll back");
                Ok(())
            })
            .unwrap();

        store
            .with_conn(|conn| conn.execute_batch("DROP TRIGGER fail_hand_inbox_insert"))
            .unwrap();
        assert_eq!(
            store.drain_room_hand_obligations(Some("room-a")).unwrap(),
            1
        );
        assert_eq!(
            store.drain_room_hand_obligations(Some("room-a")).unwrap(),
            0
        );
    }

    #[test]
    fn room_post_cadence_max_delivery_is_kind_scoped() {
        // The cadence check reads the latest room-post delivery across every
        // room: an older delivery in one room, a newer one in another, an
        // undelivered fire and another kind's later delivery must resolve to
        // the newer room-post time only.
        let store = fresh_store();
        let agent_id = create_agent(&store);
        assert_eq!(
            store
                .last_wake_delivery_for_source_kind(&agent_id, WakeSourceKind::RoomPost)
                .unwrap(),
            None
        );
        let hash = "b".repeat(64);
        for (room, seq, delivered_at) in [("room-a", 1, 100), ("room-b", 2, 300)] {
            let fire = store.mint_room_post_wake(&agent_id, room, seq, 10).unwrap();
            assert_eq!(
                store
                    .mark_wake_fires_delivered(
                        std::slice::from_ref(&fire.fire_id),
                        &format!("room-post-effect-{seq}"),
                        &hash,
                        delivered_at
                    )
                    .unwrap(),
                1
            );
        }
        // An undelivered room-post fire and another kind's later delivery do
        // not move the room-post watermark.
        let _pending = store
            .mint_room_post_wake(&agent_id, "room-c", 3, 10)
            .unwrap();
        let other = store.enqueue_wake_fire(&fire(&agent_id)).unwrap();
        assert_eq!(
            store
                .mark_wake_fires_delivered(
                    std::slice::from_ref(&other.fire_id),
                    "other-kind-effect",
                    &hash,
                    999
                )
                .unwrap(),
            1
        );
        assert_eq!(
            store
                .last_wake_delivery_for_source_kind(&agent_id, WakeSourceKind::RoomPost)
                .unwrap(),
            Some(300)
        );
        assert_eq!(
            store
                .last_wake_delivery_for_source_kind(&agent_id, WakeSourceKind::ExternalEvent)
                .unwrap(),
            Some(999)
        );
        // Another agent's deliveries never leak across the agent boundary.
        assert_eq!(
            store
                .last_wake_delivery_for_source_kind("agent_nonexistent", WakeSourceKind::RoomPost)
                .unwrap(),
            None
        );
    }
}

impl AlfonsoCoreStore {
    /// Claim and mint directed hands together; the event-time recipient never follows chair changes.
    pub fn drain_room_hand_obligations(
        &self,
        room_id: Option<&str>,
    ) -> Result<usize, CoreStoreError> {
        let filter = if room_id.is_some() {
            " AND room_id=?1"
        } else {
            ""
        };
        let source = format!("FROM room_hand_obligation INDEXED BY room_hand_obligation_pending WHERE produced_at IS NULL{filter}");
        let pending = self.with_read(|conn| {
            conn.query_row(
                &format!("SELECT EXISTS(SELECT 1 {source})"),
                rusqlite::params_from_iter(room_id),
                |row| row.get::<_, bool>(0),
            )
        })?;
        if !pending {
            return Ok(0);
        }
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let rows = {
                let mut stmt = tx.prepare(&format!("SELECT room_id,seq,agent_id,created_at {source} ORDER BY room_id,seq"))?;
                let rows = stmt.query_map(rusqlite::params_from_iter(room_id), |r| Ok((r.get::<_,String>(0)?,r.get::<_,i64>(1)?,r.get::<_,String>(2)?,r.get::<_,i64>(3)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
                rows
            };
            for (room,seq,agent,at) in &rows {
                // Group (d): meeting hands ride the inbox fold item. No wake
                // fire is minted; the legacy planner no longer composes them.
                crate::inbox::adopt_d::insert_room_fold_conn(
                    &tx, room, agent, *seq, (*at).max(0), Attention::Wake, false, false,
                )?;
                tx.execute("UPDATE room_hand_obligation SET produced_at=?4 WHERE room_id=?1 AND seq=?2 AND agent_id=?3",params![room,seq,agent,at])?;
            }
            tx.commit()?;
            Ok(rows.len())
        }).map_err(storage_error)
    }
}

#[cfg(test)]
mod thread_root_tests {
    use super::*;

    // The reply-chain resolver: same roots as the scan-per-hop walk it replaced
    // (chain, sibling thread, missing parent, cycle), at linear cost.
    #[test]
    fn thread_roots_resolve_like_the_walk_and_cost_one_pass_per_chain() {
        let mut parent_of: HashMap<i64, Option<i64>> = HashMap::new();
        parent_of.insert(1, None);
        for seq in 2..=1000 {
            parent_of.insert(seq, Some(seq - 1));
        }
        parent_of.insert(2000, None);
        parent_of.insert(2001, Some(2000));
        parent_of.insert(3000, Some(999_999)); // parent never loaded
        parent_of.insert(4000, Some(4001)); // cycle
        parent_of.insert(4001, Some(4000));

        let mut roots = ThreadRoots::new(&parent_of);
        assert_eq!(roots.root_of(1, None), None);
        assert_eq!(roots.root_of(2001, Some(2000)), Some(2000));
        assert_eq!(roots.root_of(3000, Some(999_999)), Some(999_999));
        // A cycle stops at the first seq seen twice, as the walk did.
        assert_eq!(roots.root_of(4000, Some(4001)), Some(4001));
        for seq in (2..=1000).rev() {
            assert_eq!(roots.root_of(seq, Some(seq - 1)), Some(1), "seq {seq}");
        }
        // Resolving the whole 999-reply chain followed each parent edge once.
        assert!(roots.hops <= 1000, "hops {}", roots.hops);
    }
}

#[cfg(test)]
mod flow_receipt_tests {
    use super::*;

    use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};
    use serde_json::json;

    /// The slow-digest log line separates waiting for the store's writer
    /// section from the transaction itself; a wait must not be reported as
    /// transaction time, and a replay must not report a COMMIT it never ran.
    #[test]
    fn flow_digest_commit_timing_separates_the_writer_wait_from_the_transaction() {
        use std::sync::{mpsc, Arc};
        use std::time::Duration;
        let dir = ScratchDir::new("flow-digest-timing");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "flow-digest-timing",
                dir.join("store.db").to_string_lossy(),
            ))
            .unwrap(),
        );
        store.with_board_write_for_test(|conn| conn.execute_batch("INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES('ag_test','TEST','test','assistant',1,1);")).unwrap();
        let input = CreateWakeFireInput {
            agent_id: "ag_test".into(),
            source_kind: WakeSourceKind::Flow,
            origin_flow_id: Some("flow-x".into()),
            origin_flow_version: Some(1),
            claimed_kind: None,
            requested_action: Some(UrgencyAction::Piggyback),
            action_cap: Some(UrgencyAction::Piggyback),
            source_key: "flow:flow-x".into(),
            input_key: "flow-x:run-x:1".into(),
            episode_key: None,
            user_prose: String::new(),
            machine_value: json!({"title":"Title"}),
            delivery_directory: None,
            delivery_action: UrgencyAction::Piggyback,
            due_at: 1,
            created_at: 1,
        };
        let hash = "a".repeat(64);
        let (held_tx, held_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let writer_store = Arc::clone(&store);
        let writer = std::thread::spawn(move || {
            writer_store
                .with_conn(|_| {
                    held_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    Ok(())
                })
                .unwrap()
        });
        held_rx.recv().unwrap();
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            release_tx.send(()).unwrap();
        });
        let mut timing = FlowSinkCommitTiming::default();
        let called = std::time::Instant::now();
        let (reply, replayed) = store
            .commit_flow_digest_with_authority(
                "flow-x",
                1,
                None,
                "key",
                &hash,
                &input,
                None,
                Some("lane/item"),
                1,
                || Ok(json!({"disposition":"stored","fire_id":null,"replayed":false})),
                &mut timing,
                crate::flow_install::test_basal_authority(
                    Some("ag_test"),
                    Some("0000000000000000000000000000000000000000000000000000000000000000"),
                ),
            )
            .unwrap();
        let elapsed = called.elapsed();
        writer.join().unwrap();
        releaser.join().unwrap();
        assert!(!replayed);
        assert!(reply["fire_id"].is_string());
        assert!(timing.lock_wait >= Duration::from_millis(250), "{timing:?}");
        // The stages are disjoint: counting the wait inside `txn` as well would
        // make them add up to more than the whole call took.
        assert!(
            timing.lock_wait + timing.txn + timing.post_commit <= elapsed,
            "{timing:?} within {elapsed:?}"
        );
        assert!(
            timing.commit > Duration::ZERO && timing.commit <= timing.txn,
            "{timing:?}"
        );

        let mut replay = FlowSinkCommitTiming::default();
        let (again, replayed) = store
            .commit_flow_digest_with_authority(
                "flow-x",
                1,
                None,
                "key",
                &hash,
                &input,
                None,
                Some("lane/item"),
                1,
                || panic!("receipt replay must not derive a disposition"),
                &mut replay,
                crate::flow_install::test_basal_authority(
                    Some("ag_test"),
                    Some("0000000000000000000000000000000000000000000000000000000000000000"),
                ),
            )
            .unwrap();
        assert!(replayed);
        assert_eq!(again, reply);
        assert_eq!(replay.commit, Duration::ZERO, "{replay:?}");
        assert!(replay.lock_wait < Duration::from_millis(250), "{replay:?}");
    }
}
