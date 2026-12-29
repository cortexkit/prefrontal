//! Inbox producers for room posts, schedules and flow digests, and legacy
//! wake history for the agent facts view.

use std::collections::{BTreeSet, HashMap, HashSet};

use cortexkit_role_agent_inbox::post::Attention;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;

use crate::wake_policy::{UrgencyAction, WakeSourceKind};
use crate::{AlfonsoCoreStore, CoreStoreError};

#[cfg(any(test, feature = "test-support"))]
mod test_support;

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WakeScheduleFireOutcome {
    Fired(String),
    NotDue,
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

fn storage_error(error: impl std::fmt::Display) -> CoreStoreError {
    CoreStoreError::new(error.to_string())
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

impl AlfonsoCoreStore {
    #[cfg(test)]
    pub(crate) fn wake_tombstone_reason_for_test(
        &self,
        fire: &str,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT reason FROM wake_fire_tombstone WHERE fire_id=?1",
                [fire],
                |row| row.get(0),
            )
            .optional()
        })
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
            None => {
                use crate::restored::accepted_before::{self, Accepted};
                match accepted_before::lookup(conn, "sink", key)? {
                    Some(Accepted::Exact(reply)) => serde_json::from_str(&reply)
                        .map(Some)
                        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e))),
                    Some(Accepted::Unknown) => Err(rusqlite::Error::InvalidQuery),
                    None => Ok(None),
                }
            }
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
            &input.agent_id,
            key,
            digest,
            Some((input, flow_title)),
            status_tag,
            replace_key,
            now,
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
            agent,
            key,
            digest,
            None,
            None,
            Some(replace_key),
            now,
            derive_reply,
            timing,
            authority,
        )
    }

    fn commit_flow_sink_inner(
        &self,
        flow_id: &str,
        version: i64,
        agent: &str,
        key: &str,
        digest: &str,
        input: Option<(&CreateWakeFireInput, Option<&str>)>,
        status_tag: Option<&str>,
        replace_key: Option<&str>,
        now: i64,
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
            let withdrawal = if let Some(replace_key) = replace_key.filter(|_| input.is_none()) {
                // Only pending items from this flow can be withdrawn. A landed
                // item stays in history and reports that it already reached its recipient.
                let withdrawn = tx.execute(
                    "UPDATE inbox_item SET state='retired', retired_reason='withdrawn', terminal_at_ms=?4
                     WHERE principal='reserved:basal' AND delegated_source=?1
                       AND target_kind='head' AND target_id=?2 AND replace_key=?3
                       AND state='pending'",
                    params![flow_id, agent, replace_key, now],
                )?;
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
                // A failed inbox admission must fail the digest commit so its sender can retry.
                let requested = input.requested_action.map(|action| action.as_str());
                let cap = input.action_cap.map(|action| action.as_str());
                let crate::flow_install::FlowSinkAuthority::Basal { code_hash, basal_owned_scope, .. } = authority;
                let approved_hash = code_hash.filter(|_| basal_owned_scope).ok_or(rusqlite::Error::InvalidQuery)?;
                let item_id = crate::inbox::adopt_e::insert_flow_digest_conn(
                    &tx, agent, flow_id, version, flow_title, &input.input_key, replace_key,
                    requested, cap, &input.machine_value, input.due_at, now,
                    status_group.as_deref(), status_tag, approved_hash,
                )?;
                value["fire_id"] = item_id.map(Value::String).unwrap_or(Value::Null);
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
    /// Pending inbox digest items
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
    #[cfg(any(test, feature = "test-support"))]
    pub fn legacy_wake_by_input_for_test(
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

    #[cfg(any(test, feature = "test-support"))]
    pub fn list_wake_fires_for_test(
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
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;
    use prefrontal_core::rooms::{CreateRoomInput, JoinPolicy, RoomIdentity, RoomKind};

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
            let row = store.seed_legacy_wake_for_test(&input).unwrap();
            if let Some(delivered) = delivered {
                store
                    .stamp_legacy_wakes_for_test(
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
                store.wake_tombstone_reason_for_test(id).unwrap().as_deref(),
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
        let expired_fire = store.seed_legacy_wake_for_test(&expired).unwrap();
        let at_cutoff = schedule(20);
        let boundary_fire = store.seed_legacy_wake_for_test(&at_cutoff).unwrap();
        store
            .with_conn(|c| {
                for (id, when) in [
                    (&expired_fire.fire_id, cutoff - 1),
                    (&boundary_fire.fire_id, cutoff),
                ] {
                    c.execute(
                        "UPDATE wake_fire SET superseded_at=?2 WHERE fire_id=?1",
                        params![id, when],
                    )?;
                }
                Ok(())
            })
            .unwrap();

        let pending = fire(&agent);
        store.seed_legacy_wake_for_test(&pending).unwrap();
        let mut delivered = fire(&agent);
        delivered.input_key = "delivered".into();
        let delivered_fire = store.seed_legacy_wake_for_test(&delivered).unwrap();
        store
            .stamp_legacy_wakes_for_test(
                &[delivered_fire.fire_id],
                "effect",
                &"a".repeat(64),
                cutoff - 2,
            )
            .unwrap();

        let lookup = |input: &CreateWakeFireInput| {
            store
                .legacy_wake_by_input_for_test(&agent, input.source_kind, &input.input_key)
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
                .wake_tombstone_reason_for_test(&expired_fire.fire_id)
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
        let row = store.seed_legacy_wake_for_test(&fire(&agent)).unwrap();
        store
            .stamp_legacy_wakes_for_test(&[row.fire_id.clone()], "effect", &"a".repeat(64), 2)
            .unwrap();
        let day = 86_400_000;
        assert_eq!(store.prune_wake_fire_history(32 * day, 30, 10).unwrap(), 1);
        assert_eq!(
            store
                .wake_tombstone_reason_for_test(&row.fire_id)
                .unwrap()
                .as_deref(),
            Some("history_pruned")
        );
        // Even an old tombstone cannot go while the serial outbox can publish it.
        store.prune_wake_fire_history(64 * day, 30, 10).unwrap();
        assert!(store
            .wake_tombstone_reason_for_test(&row.fire_id)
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
                .wake_tombstone_reason_for_test(&row.fire_id)
                .unwrap()
                .is_some(),
            "recent publication resets the redelivery window"
        );
        let redelivery_deadline = 64 * day + crate::bus_outbox::WAKE_STREAM_MAX_AGE_MS;
        store
            .prune_wake_fire_history(redelivery_deadline, 30, 10)
            .unwrap();
        assert!(store
            .wake_tombstone_reason_for_test(&row.fire_id)
            .unwrap()
            .is_some());
        store
            .prune_wake_fire_history(redelivery_deadline + 1, 30, 10)
            .unwrap();
        assert!(store
            .wake_tombstone_reason_for_test(&row.fire_id)
            .unwrap()
            .is_none());
    }

    #[test]
    fn audit_membership_delete_must_remove_pending_room_fires() {
        let store = fresh_store();
        let agent = create_agent(&store);
        create_member_room(&store, "audit-room", &agent, 10);
        let seed = |seq: i64, at| {
            let mut input = fire(&agent);
            input.source_kind = WakeSourceKind::RoomPost;
            input.source_key = "audit-room".into();
            input.input_key = format!("audit-room:{seq}");
            input.due_at = at;
            input.created_at = at;
            store.seed_legacy_wake_for_test(&input).unwrap()
        };
        let history = seed(1, 100);
        store
            .stamp_legacy_wakes_for_test(
                &[history.fire_id.clone()],
                "old-effect",
                &"a".repeat(64),
                110,
            )
            .unwrap();
        seed(2, 200);
        seed(3, 300);
        store.with_conn(|c| c.execute("DELETE FROM room_members WHERE room_id=?1 AND harness='opencode' AND session_id=?2",params!["audit-room","session"])).unwrap();
        assert!(
            store.list_pending_wake_fires(&agent).unwrap().is_empty(),
            "membership deletion left pending room fires"
        );
        let rows = store.list_wake_fires_for_test(&agent, None).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].fire_id, history.fire_id);
        assert_eq!(rows[0].delivered_at, Some(110));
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
