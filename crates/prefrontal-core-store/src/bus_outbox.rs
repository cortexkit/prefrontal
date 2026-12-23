//! Durable announcements committed with their owning records. Room events write
//! theirs in the append transaction; wake fires announce through store triggers.
use crate::{AlfonsoCoreStore, CoreStoreError};
use prefrontal_core::rooms::types::{RoomEventRecord, RoomIdentity};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::cell::RefCell;

pub const OUTBOX_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1000;
// Some announcements carry a 512 KiB body. Keep overflow page reclamation
// and index writes small before giving the store writer back.
const PRUNE_BATCH: i64 = 32;
const PRUNE_PAUSE_MAX: std::time::Duration = std::time::Duration::from_millis(500);
const PRUNE_OUTBOX_PROBE_SQL: &str =
    "SELECT EXISTS(SELECT 1 FROM bus_outbox WHERE published_at < ?1)";
const PRUNE_OUTBOX_SQL: &str = "DELETE FROM bus_outbox WHERE outbox_seq IN (
    SELECT outbox_seq FROM bus_outbox WHERE published_at < ?1 ORDER BY published_at, outbox_seq LIMIT ?2)";
/// Reads the pages that deleting the oldest rows touches. They are a week old,
/// so without this the delete reads them from the disk while it holds the writer.
const WARM_OUTBOX_SQL: &str = "WITH old AS MATERIALIZED (
         SELECT outbox_seq FROM bus_outbox WHERE published_at < ?1 ORDER BY published_at, outbox_seq LIMIT ?2)
     SELECT count(*) FROM old CROSS JOIN bus_outbox b ON b.outbox_seq=old.outbox_seq
     WHERE b.payload_json IS NOT ''
       AND EXISTS (SELECT 1 FROM bus_outbox m WHERE m.msg_id=b.msg_id)
       AND EXISTS (SELECT 1 FROM bus_outbox o INDEXED BY bus_outbox_object
           WHERE o.family=b.family AND o.object_kind=b.object_kind AND o.object_key=b.object_key
             AND o.outbox_seq=b.outbox_seq)";
const PRUNE_QUARANTINED_OUTBOX_PROBE_SQL: &str =
    "SELECT EXISTS(SELECT 1 FROM bus_outbox WHERE quarantined_at < ?1)";
const PRUNE_QUARANTINED_OUTBOX_SQL: &str = "DELETE FROM bus_outbox WHERE outbox_seq IN (
    SELECT outbox_seq FROM bus_outbox WHERE quarantined_at < ?1 ORDER BY quarantined_at, outbox_seq LIMIT ?2)";
/// Quarantine evidence is kept as long as the announcements it judged. A
/// quarantine is recorded at or after its outbox row's publish or quarantine
/// time, and the outbox rows are pruned first, so no retained outbox row loses
/// the quarantine that blocks it.
const PRUNE_QUARANTINE_PROBE_SQL: &str =
    "SELECT EXISTS(SELECT 1 FROM bus_quarantine WHERE created_at < ?1)";
const PRUNE_QUARANTINE_SQL: &str = "DELETE FROM bus_quarantine WHERE quarantine_seq IN (
    SELECT quarantine_seq FROM bus_quarantine WHERE created_at < ?1 ORDER BY created_at, quarantine_seq LIMIT ?2)";
/// Quarantine health: `?1` is the start of the health window. The windowed
/// count seeks `bus_quarantine_created_at` rather than scanning every row.
const BUS_QUARANTINE_HEALTH_SQL: &str = "SELECT COUNT(*), MIN(q.created_at),
    (SELECT COUNT(*) FROM bus_quarantine),
    (SELECT MAX(created_at) FROM bus_quarantine)
    FROM bus_quarantine q WHERE q.created_at > ?1 AND NOT (
        q.family='wake' AND q.reason='outbox_body_absent' AND EXISTS (
            SELECT 1 FROM bus_outbox b JOIN wake_fire_tombstone t ON t.fire_id=b.object_key
            WHERE b.msg_id=q.msg_id AND b.family='wake' AND b.object_kind='wake_fire'
        ))";
const STAMP_DIGEST_EVENT_SQL: &str = "UPDATE digest_delivered_event SET published_at=(SELECT published_at FROM bus_outbox WHERE outbox_seq=?1)
    WHERE event_key=(SELECT object_key FROM bus_outbox WHERE outbox_seq=?1 AND family='event') AND published_at IS NULL";
/// The ROOM stream's max age as ck-bus provisions it. A room announcement
/// published longer ago than this is gone from the stream, so a still-pending
/// obligation behind it needs a fresh announcement. The module checks this
/// value against the naming crate's stream limits.
pub const ROOM_STREAM_MAX_AGE_MS: i64 = 7 * 24 * 60 * 60 * 1000;
pub const WAKE_STREAM_MAX_AGE_MS: i64 = 7 * 24 * 60 * 60 * 1000;
/// Historical quarantine evidence stays in SQLite, but only the last hour
/// indicates a current bus integrity problem.
pub const BUS_QUARANTINE_HEALTH_WINDOW_MS: i64 = 60 * 60 * 1000;

/// Every wake announcement row carries object_kind 'wake_fire'; naming it lets
/// the existence check seek all three columns of bus_outbox_object(family,
/// object_kind, object_key) rather than only its family prefix. `?1` is now and
/// `?2` is the oldest publish time still inside the WAKE stream.
/// Use the pending index and sort the qualifying fires instead of visiting
/// every historical fire in fire-id order.
pub(crate) const BACKFILL_WAKE_SQL: &str =
    "INSERT INTO bus_outbox(outbox_seq,msg_id,family,object_kind,object_key,object_key2,created_at)
     SELECT base.seq + ROW_NUMBER() OVER (ORDER BY f.fire_id),
            'wake:' || f.fire_id || ':p' || (base.seq + ROW_NUMBER() OVER (ORDER BY f.fire_id)),
            'wake','wake_fire',f.fire_id,f.agent_id,?1
     FROM wake_fire f INDEXED BY idx_wake_fire_pending
     CROSS JOIN (SELECT COALESCE(MAX(outbox_seq),0) seq FROM bus_outbox) base
     WHERE f.delivered_at IS NULL AND f.acked_at IS NULL AND f.superseded_at IS NULL
       AND NOT EXISTS (SELECT 1 FROM bus_outbox b WHERE b.family='wake' AND b.object_kind='wake_fire'
         AND b.object_key=f.fire_id AND (b.published_at IS NULL OR b.published_at >= ?2))";

/// Re-announce pending fires whose last announcement expired while core was down.
/// A fresh sequence-derived id also makes repeated boots in one millisecond safe.
pub(crate) fn backfill_wake_announcements(conn: &Connection, now: i64) -> rusqlite::Result<usize> {
    conn.execute(
        BACKFILL_WAKE_SQL,
        params![now, now.saturating_sub(WAKE_STREAM_MAX_AGE_MS)],
    )
}

/// Who caused a room event and from which directory, recorded with the event's
/// announcement because invite notices need both and the event row has neither.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomAnnounceContext {
    pub caller: RoomIdentity,
    pub caller_directory: String,
}

/// The error an Invite event appended outside a caller scope fails with. An
/// invite notice names the inviter and falls back to the inviter's directory,
/// so an invite announced without its caller would lose its notice.
pub const INVITE_WITHOUT_CALLER: &str = "room_invite_without_caller";
/// The system-marker reason for a non-invite event appended outside any scope.
pub const UNSCOPED_SYSTEM_REASON: &str = "unscoped";

#[derive(Clone)]
enum AnnounceScope {
    /// Encoded `RoomAnnounceContext` of the room operation's caller.
    Caller(String),
    /// A path that appends events on nobody's behalf, named for the record.
    System(&'static str),
}

thread_local! {
    static ROOM_ANNOUNCE_SCOPE: RefCell<Option<AnnounceScope>> = const { RefCell::new(None) };
}

/// While alive, sets what room events appended on this thread are announced
/// with; dropping it restores the enclosing scope. Room mutations run
/// synchronously on the calling thread, so the store's many mutation entry
/// points need no extra parameter to carry the caller through.
pub struct RoomAnnounceScope(Option<AnnounceScope>);

impl RoomAnnounceScope {
    fn enter(scope: AnnounceScope) -> Self {
        Self(ROOM_ANNOUNCE_SCOPE.with(|slot| slot.replace(Some(scope))))
    }

    pub fn caller(context: &RoomAnnounceContext) -> Self {
        let encoded = serde_json::to_string(context).expect("room announce context serializes");
        Self::enter(AnnounceScope::Caller(encoded))
    }

    /// For paths that append events on nobody's behalf (the deadline sweep,
    /// board writes and boot cleanup). They never append invites.
    pub fn system(reason: &'static str) -> Self {
        Self::enter(AnnounceScope::System(reason))
    }
}

impl Drop for RoomAnnounceScope {
    fn drop(&mut self) {
        let previous = self.0.take();
        ROOM_ANNOUNCE_SCOPE.with(|slot| *slot.borrow_mut() = previous);
    }
}

/// Run `f` with `context` attached to every room event it appends on this thread.
pub fn with_room_announce_context<T>(context: &RoomAnnounceContext, f: impl FnOnce() -> T) -> T {
    let _scope = RoomAnnounceScope::caller(context);
    f()
}

/// For test suites that exercise room semantics rather than announcement
/// scoping: attribute every room event this thread appends from now on to
/// `caller`, with no restore. A test runs on its own thread, so the setting
/// ends with the test. Production code must use a scope instead.
#[doc(hidden)]
pub fn set_test_thread_room_caller(caller: &RoomIdentity) {
    std::mem::forget(RoomAnnounceScope::caller(&RoomAnnounceContext {
        caller: caller.clone(),
        caller_directory: String::new(),
    }));
}

/// `with_room_announce_context` for a caller with no working directory.
pub fn with_room_caller<T>(caller: &RoomIdentity, f: impl FnOnce() -> T) -> T {
    let context = RoomAnnounceContext {
        caller: caller.clone(),
        caller_directory: String::new(),
    };
    with_room_announce_context(&context, f)
}

/// The `context_json` an event appended now is announced with: the caller's
/// context, or else an explicit `{"system": reason}` marker. Only an invite
/// needs a caller, so only an invite outside a caller scope is refused.
pub(crate) fn announce_context_json(is_invite: bool) -> Result<String, String> {
    let scope = ROOM_ANNOUNCE_SCOPE.with(|slot| slot.borrow().clone());
    match scope {
        Some(AnnounceScope::Caller(context)) => Ok(context),
        _ if is_invite => Err(format!(
            "{INVITE_WITHOUT_CALLER}: an invite event must be appended inside \
             with_room_announce_context so its notice can name the inviter"
        )),
        Some(AnnounceScope::System(reason)) => Ok(json!({ "system": reason }).to_string()),
        None => Ok(json!({ "system": UNSCOPED_SYSTEM_REASON }).to_string()),
    }
}

/// Write the announcement for one appended room event. The caller must be inside
/// the transaction that appended the event, so the two commit or roll back together.
pub(crate) fn announce_room_event(
    conn: &Connection,
    room_id: &str,
    seq: i64,
    context_json: String,
    now: i64,
) -> rusqlite::Result<()> {
    write_room_announcement(conn, room_id, seq, "", Some(context_json), now)
}

fn write_room_announcement(
    conn: &Connection,
    room_id: &str,
    seq: i64,
    msg_suffix: &str,
    context_json: Option<String>,
    now: i64,
) -> rusqlite::Result<()> {
    let token = subject_token(conn, "room", room_id, now)?;
    write_outbox(
        conn,
        &OutboxRow {
            outbox_seq: 0,
            msg_id: format!("room:{token}:{seq}{msg_suffix}"),
            family: "room".into(),
            subject: None,
            object_kind: "room_events".into(),
            object_key: room_id.to_owned(),
            object_key2: Some(seq.to_string()),
            context_json,
            payload_json: None,
            created_at: now,
            published_at: None,
            stream_seq: None,
            attempts: 0,
            last_error: None,
        },
    )?;
    Ok(())
}

// Sort the qualifying posts by insertion order rather than walking retained
// inbox history in that order. The pending index already exists on every store.
pub(crate) const BACKFILL_ROOM_SQL: &str =
    "SELECT i.source_json, i.created_at_ms FROM inbox_item i INDEXED BY inbox_item_pending_targets
     WHERE i.family = 'room_post' AND i.state = 'pending'
       AND NOT EXISTS (
         SELECT 1 FROM bus_outbox b
         WHERE b.family = 'room' AND b.object_kind = 'room_events'
           AND b.object_key = json_extract(i.source_json, '$.room_id')
           AND (b.published_at IS NULL OR b.published_at >= ?1)
       )
     ORDER BY i.insert_seq";

/// Announce again every room that has an unproduced post obligation but no
/// announcement still in the ROOM stream: none unpublished and none published
/// within the stream's max age. At the cutover no room announcement exists, so
/// this covers everything pending at upgrade; on later boots it covers rooms
/// whose announcement expired while core was down. One row per room suffices:
/// consuming any event of a room produces every pending obligation of that room.
/// The row points at the room's newest pending post, under a fresh message id
/// so the stream does not drop it as a duplicate of the original announcement.
pub fn backfill_room_announcements(conn: &Connection, now: i64) -> rusqlite::Result<usize> {
    let rooms = {
        // The durable unit a boot must re-announce is a room post whose
        // inbox item is still pending: the item is the notice the member has
        // not received yet, and it now commits with the post itself. A room
        // whose announcement is still in the stream needs nothing.
        let mut stmt = conn.prepare(BACKFILL_ROOM_SQL)?;
        let rows = stmt.query_map([now.saturating_sub(ROOM_STREAM_MAX_AGE_MS)], |r| {
            let source: String = r.get(0)?;
            let seq = serde_json::from_str::<serde_json::Value>(&source)
                .ok()
                .and_then(|value| {
                    value["room_fold"]["generation"]
                        .as_i64()
                        .or_else(|| value["room_id"].as_str().map(|_| 0))
                })
                .unwrap_or(0);
            let room_id = serde_json::from_str::<serde_json::Value>(&source)
                .ok()
                .and_then(|value| value["room_id"].as_str().map(str::to_owned))
                .unwrap_or_default();
            Ok((room_id, seq))
        })?;
        // One announcement per room, at its newest unread post.
        let mut newest = std::collections::BTreeMap::<String, i64>::new();
        for row in rows {
            let (room_id, seq) = row?;
            if room_id.is_empty() {
                continue;
            }
            newest
                .entry(room_id)
                .and_modify(|current| *current = (*current).max(seq))
                .or_insert(seq);
        }
        newest.into_iter().collect::<Vec<_>>()
    };
    for (room_id, seq) in &rooms {
        // The only announcement written with no context at all: it re-announces
        // a post nobody is causing now, and posts need no caller.
        let no_context = None;
        write_room_announcement(conn, room_id, *seq, &format!(":b{now}"), no_context, now)?;
    }
    Ok(rooms.len())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboxRow {
    pub outbox_seq: i64,
    pub msg_id: String,
    pub family: String,
    /// `None` until the publisher builds it from the live bus account.
    pub subject: Option<String>,
    pub object_kind: String,
    pub object_key: String,
    pub object_key2: Option<String>,
    pub context_json: Option<String>,
    /// Exact JSON Canonicalization Scheme (JCS) body bytes for board, agent,
    /// flow_install, route_fact, late_result and attribution notices, at most
    /// 4 KiB. Producers write this
    /// in the fact's transaction; replay identity includes the body. Existing
    /// room, wake, peer and event notices leave it absent and publish no body.
    pub payload_json: Option<String>,
    pub created_at: i64,
    pub published_at: Option<i64>,
    pub stream_seq: Option<i64>,
    pub attempts: i64,
    pub last_error: Option<String>,
}

pub const OUTBOX_ID_COLLISION: &str = "outbox_id_collision";

pub const OUTBOX_FAMILIES: [&str; 11] = [
    "room",
    "wake",
    "peer",
    "event",
    "board",
    "agent",
    "flow_install",
    "route_fact",
    "late_result",
    "attribution",
    "fed_handoff",
];

pub fn payload_family(family: &str) -> bool {
    matches!(
        family,
        "board"
            | "agent"
            | "flow_install"
            | "route_fact"
            | "late_result"
            | "attribution"
            | "fed_handoff"
    )
}

fn payload_limit(family: &str) -> usize {
    if family == crate::fed_handoff::OUTBOX_FAMILY {
        crate::fed_handoff::MAX_BODY_BYTES
    } else {
        4096
    }
}

pub(crate) fn pending_family_sql() -> String {
    pending_family_where_sql("1")
}

pub(crate) fn pending_family_where_sql(predicate: &str) -> String {
    format!(
        "SELECT {COLUMNS} FROM bus_outbox INDEXED BY bus_outbox_family_pending
         WHERE family=?1 AND published_at IS NULL AND quarantined_at IS NULL AND ({predicate})
        ORDER BY outbox_seq LIMIT 1"
    )
}

/// The caller must pass the connection of its open transaction, not a separately
/// opened connection. A replay may reuse an id only if all announcement inputs agree.
pub fn write_outbox(tx: &Connection, row: &OutboxRow) -> rusqlite::Result<i64> {
    if row.msg_id.is_empty() || row.msg_id.contains(['\r', '\n']) {
        return Err(rusqlite::Error::InvalidQuery);
    }
    let inserted = tx.execute("INSERT INTO bus_outbox (msg_id,family,subject,object_kind,object_key,object_key2,context_json,created_at,payload_json) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9) ON CONFLICT(msg_id) DO NOTHING",
        params![row.msg_id,row.family,row.subject,row.object_kind,row.object_key,row.object_key2,row.context_json,row.created_at,row.payload_json])?;
    if inserted > 0 {
        prefrontal_core::write_ledger::credit(
            prefrontal_core::write_ledger::Domain::BusOutbox,
            "",
            row.context_json.as_deref().unwrap_or("").len() as u64
                + row.payload_json.as_deref().unwrap_or("").len() as u64
                + row.msg_id.len() as u64,
            0,
        );
    }
    let existing = lookup(tx, &row.msg_id)?.ok_or(rusqlite::Error::InvalidQuery)?;
    if existing.family != row.family
        // A row written without a subject may since have been addressed by the publisher.
        || (row.subject.is_some() && existing.subject != row.subject)
        || existing.object_kind != row.object_kind
        || existing.object_key != row.object_key
        || existing.object_key2 != row.object_key2
        || existing.context_json != row.context_json
        || existing.payload_json != row.payload_json
    {
        // Refuse the second producer transaction, rather than overwriting the
        // first row or allowing JetStream to silently discard another notice.
        return Err(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE),
            Some(format!(
                "{OUTBOX_ID_COLLISION}: message id {} belongs to outbox row {}",
                row.msg_id, existing.outbox_seq
            )),
        ));
    }
    Ok(existing.outbox_seq)
}
const COLUMNS: &str = "outbox_seq,msg_id,family,subject,object_kind,object_key,object_key2,context_json,created_at,published_at,stream_seq,attempts,last_error,payload_json";
pub(crate) fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<OutboxRow> {
    Ok(OutboxRow {
        outbox_seq: row.get(0)?,
        msg_id: row.get(1)?,
        family: row.get(2)?,
        subject: row.get(3)?,
        object_kind: row.get(4)?,
        object_key: row.get(5)?,
        object_key2: row.get(6)?,
        context_json: row.get(7)?,
        created_at: row.get(8)?,
        published_at: row.get(9)?,
        stream_seq: row.get(10)?,
        attempts: row.get(11)?,
        last_error: row.get(12)?,
        payload_json: row.get(13)?,
    })
}
fn lookup(conn: &Connection, id: &str) -> rusqlite::Result<Option<OutboxRow>> {
    conn.query_row(
        &format!("SELECT {COLUMNS} FROM bus_outbox WHERE msg_id=?1"),
        [id],
        read,
    )
    .optional()
}

pub fn valid_token(id: &str) -> bool {
    let bytes = id.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 63
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_' || *b == b'-')
}
/// Raw ids beginning with `x-` are hashed too, so they cannot impersonate a hashed token.
/// In a peer subject, the session slot `agent` targets the agent itself rather than a
/// particular harness session. Hash a literal session id `agent` to keep those targets distinct.
pub fn subject_token(
    tx: &Connection,
    kind: &str,
    raw_id: &str,
    now: i64,
) -> rusqlite::Result<String> {
    let token = subject_token_value(kind, raw_id)?;
    tx.execute("INSERT INTO bus_subject_token(kind,raw_id,token,created_at) VALUES (?1,?2,?3,?4) ON CONFLICT(kind,raw_id) DO NOTHING",params![kind,raw_id,token,now])?;
    let stored: String = tx.query_row(
        "SELECT token FROM bus_subject_token WHERE kind=?1 AND raw_id=?2",
        params![kind, raw_id],
        |r| r.get(0),
    )?;
    if stored != token {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(stored)
}

pub(crate) fn subject_token_value(kind: &str, raw_id: &str) -> rusqlite::Result<String> {
    if !matches!(kind, "room" | "session") {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(
        if valid_token(raw_id)
            && !raw_id.starts_with("x-")
            && !(kind == "session" && raw_id == "agent")
        {
            raw_id.to_owned()
        } else {
            let mut hash = Sha256::new();
            hash.update(kind);
            hash.update([0]);
            hash.update(raw_id);
            format!("x-{}", &format!("{:x}", hash.finalize())[..24])
        },
    )
}
fn parse_json(text: String) -> rusqlite::Result<Value> {
    serde_json::from_str(&text).map_err(|_| rusqlite::Error::InvalidQuery)
}
/// Hash only announcement identity/provenance for wakes. No wake update path
/// changes fire_id, agent_id, source_kind, source_key or created_at.
/// Exclude input_key: fold_room_post_conn in wake_delivery.rs:830 rewrites it
/// when an earlier post lowers the fold's low seq. Exclude machine_value_json:
/// folding rewrites the digest and closure adds foldSnapshot/original payload.
/// delivery_directory may be filled on replay; delivery_action changes with
/// policy. delivered_at, acked_at, effect_id, payload_hash, superseded_at and
/// last_delivery_skip_reason/at are mutable delivery bookkeeping. user_prose
/// and due_at describe content/scheduling, not the retry clock's identity, and
/// are excluded too. The remaining flow/episode metadata is not needed to
/// identify the source; the planner reads all content from SQLite, not the bus.
fn record_digest(conn: &Connection, row: &OutboxRow) -> rusqlite::Result<String> {
    if payload_family(&row.family) {
        let payload = row
            .payload_json
            .as_deref()
            .ok_or(rusqlite::Error::InvalidQuery)?;
        let value: Value =
            serde_json::from_str(payload).map_err(|_| rusqlite::Error::InvalidQuery)?;
        let canonical = serde_jcs::to_vec(&value).map_err(|_| rusqlite::Error::InvalidQuery)?;
        if payload.len() > payload_limit(&row.family) || canonical != payload.as_bytes() {
            return Err(rusqlite::Error::InvalidQuery);
        }
        return Ok(format!("{:x}", Sha256::digest(payload.as_bytes())));
    }
    let value = match (row.family.as_str(), row.object_kind.as_str()) {
        ("room", "room_events") => conn.query_row(
            "SELECT kind,author_kind,author_harness,author_session_id,body_json,created_at FROM room_events WHERE room_id=?1 AND seq=?2",
            params![row.object_key,row.object_key2], |r| {
                let author = match r.get::<_,String>(1)?.as_str() {
                    "system" => prefrontal_core::rooms::types::RoomEventAuthor::System,
                    "member" => prefrontal_core::rooms::types::RoomEventAuthor::Member {harness:r.get(2)?,session_id:r.get(3)?},
                    _ => return Err(rusqlite::Error::InvalidQuery),
                };
                let mut payload = parse_json(r.get(4)?)?;
                crate::wake_delivery::take_addressed_while_away(&mut payload);
                Ok(json!({
                    "room_id":row.object_key,
                    "seq":row.object_key2.as_ref().and_then(|s|s.parse::<i64>().ok()).ok_or(rusqlite::Error::InvalidQuery)?,
                    "kind":r.get::<_,String>(0)?,"author":author,
                    "payload":payload,"created_at":r.get::<_,i64>(5)?
                }))
            })?,
        ("wake", "wake_fire") => conn.query_row(
            "SELECT fire_id,agent_id,source_kind,source_key,created_at FROM wake_fire WHERE fire_id=?1",
            [&row.object_key], |r| Ok(json!({
                "fire_id":r.get::<_,String>(0)?,"agent_id":r.get::<_,String>(1)?,
                "source_kind":r.get::<_,String>(2)?,"source_key":r.get::<_,String>(3)?,
                "created_at":r.get::<_,i64>(4)?
            })))?,
        ("peer", "agent_delivery") => return conn.query_row(
            "SELECT canonical_request_hash FROM agent_delivery WHERE agent_id=?1 AND delivery_id=?2",
            params![row.object_key,row.object_key2], |r| r.get(0)),
        ("event", "digest_delivered") => return conn.query_row(
            "SELECT digest FROM digest_delivered_event WHERE event_key=?1",
            [&row.object_key], |r| r.get(0)),
        _ => return Err(rusqlite::Error::InvalidQuery),
    };
    digest_value(&value)
}

fn digest_value(value: &Value) -> rusqlite::Result<String> {
    let canonical = serde_jcs::to_vec(value).map_err(|_| rusqlite::Error::InvalidQuery)?;
    Ok(format!("{:x}", Sha256::digest(canonical)))
}

/// A module-event notice hashes the event body alone. Reuse the canonical
/// JSON and bare SHA-256 hex used for stored room/wake announcements; exclude
/// response metadata such as event_key and published_at from the hash.
pub fn canonical_body_digest(value: &Value) -> Result<String, CoreStoreError> {
    digest_value(value).map_err(|error| CoreStoreError::new(error.to_string()))
}

pub fn canonical_body_bytes(value: &Value) -> Result<Vec<u8>, CoreStoreError> {
    serde_jcs::to_vec(value).map_err(|error| CoreStoreError::new(error.to_string()))
}
#[derive(Clone, Debug, Default, Serialize)]
pub struct BusStoreHealth {
    pub oldest_unpublished_at: Option<i64>,
    pub unpublished: i64,
    /// Quarantines within BUS_QUARANTINE_HEALTH_WINDOW_MS, excluding publisher
    /// notices for wakes with recorded retirements, not the lifetime audit total.
    pub quarantined: i64,
    /// Quarantines still retained: rows older than `OUTBOX_RETENTION_MS` are
    /// pruned with the announcements they judged.
    pub quarantined_total: i64,
    pub last_quarantined_at: Option<i64>,
    /// When the windowed count can next change without a commit.
    #[serde(skip)]
    pub next_quarantine_expiry_ms: Option<i64>,
    pub invalid_live_agents: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub room_hub_reseed: Option<String>,
}
/// Only malformed or absent durable content is permanent. SQLite availability
/// failures must be retried, not mistaken for evidence that a row is poison.
pub enum OutboxDigest {
    Ready(String),
    Invalid {
        reason: &'static str,
        detail: String,
    },
}
impl AlfonsoCoreStore {
    pub fn bus_backfill_wake_announcements(&self, now: i64) -> Result<usize, CoreStoreError> {
        self.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            let count = backfill_wake_announcements(&tx, now)?;
            tx.commit()?;
            Ok(count)
        })
    }

    pub fn bus_wake_fire(
        &self,
        fire_id: &str,
    ) -> Result<Option<crate::wake_delivery::WakeFireRow>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                &format!(
                    "SELECT {} FROM wake_fire WHERE fire_id=?1",
                    crate::wake_delivery::FIRE_COLUMNS
                ),
                [fire_id],
                crate::wake_delivery::read_fire,
            )
            .optional()
        })
    }

    /// Absence alone is not evidence of a legitimate deletion. Only the store's
    /// obligation-retirement transactions may record a reason here.
    pub fn bus_wake_deletion_reason(
        &self,
        fire_id: &str,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT reason FROM wake_fire_tombstone WHERE fire_id=?1",
                [fire_id],
                |r| r.get(0),
            )
            .optional()
        })
    }

    /// Quarantine also supersedes the fire: another agent announcement must not
    /// pick up a body that failed authentication as a rider.
    pub fn bus_quarantine_wake(
        &self,
        msg_id: &str,
        fire_id: Option<&str>,
        reason: &str,
        expected: Option<&str>,
        observed: Option<&str>,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            tx.execute("INSERT INTO bus_quarantine(msg_id,family,reason,expected_digest,observed_digest,created_at) VALUES (?1,'wake',?2,?3,?4,?5)", params![msg_id,reason,expected,observed,now])?;
            if let Some(id) = fire_id {
                tx.execute("UPDATE wake_fire SET superseded_at=?2 WHERE fire_id=?1 AND delivered_at IS NULL AND acked_at IS NULL", params![id,now])?;
            }
            tx.commit()
        })
    }
    pub fn bus_pending(&self) -> Result<Option<OutboxRow>, CoreStoreError> {
        self.bus_pending_excluding(&[])
    }
    /// Seek only the head of each eligible family, never scan a deferred backlog.
    pub fn bus_pending_excluding(
        &self,
        deferred: &[&str],
    ) -> Result<Option<OutboxRow>, CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare(&pending_family_sql())?;
            let mut oldest: Option<OutboxRow> = None;
            for family in OUTBOX_FAMILIES {
                if deferred.contains(&family) {
                    continue;
                }
                if let Some(row) = query.query_row([family], read).optional()? {
                    if oldest
                        .as_ref()
                        .is_none_or(|head| row.outbox_seq < head.outbox_seq)
                    {
                        oldest = Some(row);
                    }
                }
            }
            Ok(oldest)
        })
    }
    pub fn bus_lookup(&self, id: &str) -> Result<Option<OutboxRow>, CoreStoreError> {
        self.with_read(|c| lookup(c, id))
    }
    pub fn bus_digest(&self, row: &OutboxRow) -> Result<String, CoreStoreError> {
        self.with_read(|c| record_digest(c, row))
    }
    /// Classify content errors before the store wrapper erases SQLite's error
    /// type. Keep `bus_digest` unchanged so room, wake and peer consumers verify
    /// the same announced content digest as before.
    pub fn bus_publish_digest(&self, row: &OutboxRow) -> Result<OutboxDigest, CoreStoreError> {
        self.with_read(|c| match record_digest(c, row) {
            Ok(digest) => Ok(OutboxDigest::Ready(digest)),
            Err(error) => {
                let reason = match &error {
                    rusqlite::Error::QueryReturnedNoRows => "outbox_body_absent",
                    rusqlite::Error::InvalidQuery
                    | rusqlite::Error::InvalidColumnType(..)
                    | rusqlite::Error::FromSqlConversionFailure(..)
                    | rusqlite::Error::IntegralValueOutOfRange(..) => "outbox_invalid_body",
                    _ => return Err(error),
                };
                Ok(OutboxDigest::Invalid {
                    reason,
                    detail: error.to_string(),
                })
            }
        })
    }
    /// Atomically retire a poison local publisher head, count the outcome, and retain incident evidence.
    /// Publication markers stay null: quarantine is not a broker acknowledgement.
    pub fn bus_local_quarantine(
        &self,
        seq: i64,
        reason: &str,
        detail: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let error = format!("quarantined:{reason}: {detail}");
        self.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            tx.execute(
                "INSERT INTO bus_quarantine(msg_id,family,reason,created_at)
                 SELECT msg_id,family,?2,?3 FROM bus_outbox
                 WHERE outbox_seq=?1 AND published_at IS NULL AND quarantined_at IS NULL",
                params![seq, reason, now],
            )?;
            tx.execute(
                "UPDATE bus_outbox SET quarantined_at=?2,last_error=?3,attempts=attempts+1
                 WHERE outbox_seq=?1 AND published_at IS NULL AND quarantined_at IS NULL",
                params![seq, now, error],
            )?;
            tx.commit()
        })
    }
    pub fn bus_attempt(&self, seq: i64, error: Option<&str>) -> Result<(), CoreStoreError> {
        self.with_conn(|c|{c.execute("UPDATE bus_outbox SET attempts=attempts+1,last_error=?2 WHERE outbox_seq=?1 AND published_at IS NULL AND quarantined_at IS NULL",params![seq,error])?;Ok(())})
    }
    pub fn bus_local_record_error(&self, seq: i64, error: &str) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute(
                "UPDATE bus_outbox SET last_error=?2,attempts=attempts+1 WHERE outbox_seq=?1 AND published_at IS NULL AND quarantined_at IS NULL",
                params![seq, error],
            )?;
            Ok(())
        })
    }
    pub fn bus_stamp(&self, seq: i64, stream_seq: u64, now: i64) -> Result<(), CoreStoreError> {
        self.bus_stamp_result(seq, None, stream_seq, now, 0)
    }
    /// Local attempts count recorded outcomes; a crash before this commit is not counted.
    /// `family` is the immutable family of the published outbox row.
    pub fn bus_local_stamp(
        &self,
        seq: i64,
        family: &str,
        stream_seq: u64,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.bus_stamp_result(seq, Some(family), stream_seq, now, 1)
    }
    fn bus_stamp_result(
        &self,
        seq: i64,
        family: Option<&str>,
        stream_seq: u64,
        now: i64,
        increment: i64,
    ) -> Result<(), CoreStoreError> {
        let stream_seq =
            i64::try_from(stream_seq).map_err(|e| CoreStoreError::new(e.to_string()))?;
        self.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            tx.prepare_cached("UPDATE bus_outbox SET published_at=?2,stream_seq=?3,last_error=NULL,attempts=attempts+?4 WHERE outbox_seq=?1 AND published_at IS NULL AND quarantined_at IS NULL")?
                .execute(params![seq,now,stream_seq,increment])?;
            if matches!(family, None | Some("route_fact")) && self.routing_reads_route_facts_from_stream() {
                tx.prepare_cached("UPDATE routing_report_delivery SET state='delivered',state_changed_at_ms=?2
                    WHERE bus_outbox_seq=?1 AND state='pending' AND EXISTS (
                        SELECT 1 FROM bus_outbox b WHERE b.outbox_seq=?1 AND b.family='route_fact' AND b.published_at IS NOT NULL)")?
                    .execute(params![seq,now])?;
            }
            if matches!(family, None | Some("event")) {
                tx.prepare_cached(STAMP_DIGEST_EVENT_SQL)?.execute([seq])?;
            }
            tx.commit()
        })
    }
    /// Every announcement of a room's events, oldest first.
    pub fn bus_room_announcements(&self, room_id: &str) -> Result<Vec<OutboxRow>, CoreStoreError> {
        self.with_read(|c| {
            let mut stmt = c.prepare(&format!(
                "SELECT {COLUMNS} FROM bus_outbox
                 WHERE family='room' AND object_kind='room_events' AND object_key=?1
                 ORDER BY outbox_seq"
            ))?;
            let rows = stmt.query_map([room_id], read)?;
            rows.collect()
        })
    }
    /// The subject token a raw room or session id was mapped to when it was first announced.
    pub fn bus_subject_token(
        &self,
        kind: &str,
        raw_id: &str,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT token FROM bus_subject_token WHERE kind=?1 AND raw_id=?2",
                params![kind, raw_id],
                |r| r.get(0),
            )
            .optional()
        })
    }
    /// Record the subject an unaddressed row will be published on. A row that
    /// already has a subject keeps it, so a republish after a crash reuses it.
    pub fn bus_address(&self, seq: i64, subject: &str) -> Result<String, CoreStoreError> {
        let addressed = self.with_conn(|c| {
            c.query_row(
                "UPDATE bus_outbox SET subject=?2 WHERE outbox_seq=?1 AND subject IS NULL RETURNING subject",
                params![seq, subject],
                |r| r.get(0),
            ).optional()
        })?;
        if let Some(subject) = addressed {
            return Ok(subject);
        }
        self.with_read(|c| {
            c.query_row(
                "SELECT subject FROM bus_outbox WHERE outbox_seq=?1",
                [seq],
                |r| r.get(0),
            )
        })
    }
    /// Quarantine a room announcement and, in the same transaction, settle the
    /// post and hand obligations of the event it names (when it names one), so
    /// production triggered by any other event of the room cannot deliver it.
    /// Returns how many pending hand wakes were settled.
    #[allow(clippy::too_many_arguments)]
    pub fn bus_quarantine_room_event(
        &self,
        msg_id: &str,
        event: Option<(&str, i64)>,
        reason: &str,
        expected_digest: Option<&str>,
        observed_digest: Option<&str>,
        now: i64,
    ) -> Result<usize, CoreStoreError> {
        self.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            tx.execute(
                "INSERT INTO bus_quarantine(msg_id,family,reason,expected_digest,observed_digest,created_at)
                 VALUES (?1,'room',?2,?3,?4,?5)",
                params![msg_id, reason, expected_digest, observed_digest, now],
            )?;
            let mut settled = 0;
            if let Some((room_id, seq)) = event {
                let settled_reason = format!("quarantined:{reason}");
                settled = tx.execute(
                    "UPDATE room_hand_obligation SET produced_at=?3, settled_reason=?4
                     WHERE room_id=?1 AND seq=?2 AND produced_at IS NULL",
                    params![room_id, seq, now, settled_reason],
                )?;
            }
            tx.commit()?;
            Ok(settled)
        })
    }
    /// The room event an announcement names, or `None` when it no longer exists.
    pub fn bus_room_event(
        &self,
        room_id: &str,
        seq: i64,
    ) -> Result<Option<RoomEventRecord>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT * FROM room_events WHERE room_id=?1 AND seq=?2",
                params![room_id, seq],
                crate::rooms::row_to_event,
            )
            .optional()
        })
    }
    pub fn bus_backfill_room_announcements(&self, now: i64) -> Result<usize, CoreStoreError> {
        self.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            let count = backfill_room_announcements(&tx, now)?;
            tx.commit()?;
            Ok(count)
        })
    }
    /// Delete announcements past retention in batches of `PRUNE_BATCH`, one
    /// writer hold per batch, so a large backlog never holds the writer for
    /// the whole delete, and as long a pause after each as the batch took. A
    /// reader probes first: a pass with nothing old enough takes no writer.
    pub fn bus_prune(&self, now: i64) -> Result<usize, CoreStoreError> {
        let cutoff = now.saturating_sub(OUTBOX_RETENTION_MS);
        let mut pruned = 0;
        for (probe, warm, delete) in [
            (
                PRUNE_OUTBOX_PROBE_SQL,
                Some(WARM_OUTBOX_SQL),
                PRUNE_OUTBOX_SQL,
            ),
            (
                PRUNE_QUARANTINED_OUTBOX_PROBE_SQL,
                None,
                PRUNE_QUARANTINED_OUTBOX_SQL,
            ),
            (PRUNE_QUARANTINE_PROBE_SQL, None, PRUNE_QUARANTINE_SQL),
        ] {
            pruned += self.prune_in_batches(probe, warm, delete, cutoff)?;
        }
        Ok(pruned)
    }

    fn prune_in_batches(
        &self,
        probe: &str,
        warm: Option<&str>,
        delete: &str,
        cutoff: i64,
    ) -> Result<usize, CoreStoreError> {
        if !self.with_read(|c| c.query_row(probe, [cutoff], |r| r.get::<_, bool>(0)))? {
            return Ok(0);
        }
        let mut pruned = 0;
        loop {
            if let Some(warm) = warm {
                self.with_read(|c| {
                    c.prepare_cached(warm)?
                        .query_row(params![cutoff, PRUNE_BATCH], |r| r.get::<_, i64>(0))
                })?;
            }
            let started = std::time::Instant::now();
            let deleted = self.prune_batch(delete, cutoff, PRUNE_BATCH)?;
            pruned += deleted;
            if (deleted as i64) < PRUNE_BATCH {
                return Ok(pruned);
            }
            // The next batch would otherwise take the writer again before any
            // waiting caller, and an hour's backlog is about a hundred batches.
            std::thread::sleep(started.elapsed().min(PRUNE_PAUSE_MAX));
        }
    }

    fn prune_batch(&self, delete: &str, cutoff: i64, limit: i64) -> Result<usize, CoreStoreError> {
        self.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            let deleted = tx.prepare_cached(delete)?.execute(params![cutoff, limit])?;
            tx.commit()?;
            Ok(deleted)
        })
    }
    pub fn bus_health(&self) -> Result<BusStoreHealth, CoreStoreError> {
        self.bus_health_at(crate::now_ms())
    }
    pub fn bus_health_at(&self, now: i64) -> Result<BusStoreHealth, CoreStoreError> {
        self.with_read(|c| {
            let (oldest_unpublished_at, unpublished) = c.query_row(
                "SELECT MIN(created_at),COUNT(*) FROM bus_outbox WHERE published_at IS NULL AND quarantined_at IS NULL",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            // A replacement can retire a wake before its outbox announcement is
            // published. Keep that publisher quarantine in the audit total, but
            // do not degrade health for a missing body with a recorded retirement.
            // Other poison reasons and unexplained missing bodies still count.
            let (quarantined, oldest_active, quarantined_total, last_quarantined_at) = c.query_row(
                BUS_QUARANTINE_HEALTH_SQL,
                [now.saturating_sub(BUS_QUARANTINE_HEALTH_WINDOW_MS)],
                |r| Ok((r.get(0)?, r.get::<_, Option<i64>>(1)?, r.get(2)?, r.get(3)?)),
            )?;
            let mut q = c.prepare("SELECT agent_id FROM agent WHERE terminal_at_ms IS NULL")?;
            let invalid_live_agents = q
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?
                .iter()
                .filter(|id| !valid_token(id))
                .count() as i64;
            let room_hub_reseed = crate::room_hub::reseed::health(c)?;
            Ok(BusStoreHealth {
                oldest_unpublished_at,
                unpublished,
                quarantined,
                quarantined_total,
                last_quarantined_at,
                next_quarantine_expiry_ms: oldest_active.map(|at| at.saturating_add(BUS_QUARANTINE_HEALTH_WINDOW_MS)),
                invalid_live_agents,
                room_hub_reseed,
            })
        })
    }
}
#[cfg(test)]
#[path = "bus_outbox/prune_tests.rs"]
mod prune_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn room_announcement_backfill_preserves_eligible_posts_and_order() {
        let dir = crate::ScratchDir::new("room-announcement-backfill");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "room-announcement-backfill",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let now = ROOM_STREAM_MAX_AGE_MS + 100;
        store
            .with_conn(|conn| {
                conn.execute_batch(
                    "WITH items(n,room_id,generation,family,state) AS (VALUES
                       (1,'z-room',6,'room_post','pending'),
                       (2,'a-room',9,'room_post','pending'),
                       (3,'a-room',4,'room_post','pending'),
                       (4,'landed',6,'room_post','landed'),
                       (5,'retired',6,'room_post','retired'),
                       (6,'at-cutoff',7,'room_post','pending'),
                       (7,'unpublished',8,'room_post','pending'),
                       (8,'in-flight',6,'room_post','in_flight'),
                       (9,'other-family',6,'peer_message','pending'))
                     INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,
                        family,source_json,idempotency_key,notice_json,attention,deliver_after_ms,created_at_ms,state)
                     SELECT 'item-'||n,'core','test','head','agent-'||(10-n),family,
                        json_object('room_id',room_id,'room_fold',json_object('generation',generation)),
                        'key-'||n,'{}','wake',0,n,state FROM items ORDER BY n;
                     INSERT INTO bus_outbox(msg_id,family,subject,object_kind,object_key,created_at,published_at,stream_seq) VALUES
                       ('old','room','ck.room','room_events','z-room',1,99,1),
                       ('at-cutoff','room','ck.room','room_events','at-cutoff',1,100,2),
                       ('unpublished','room',NULL,'room_events','unpublished',1,NULL,NULL);",
                )?;
                let mut stmt = conn.prepare(BACKFILL_ROOM_SQL)?;
                let posts = stmt
                    .query_map([100], |row| row.get::<_, i64>(1))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert_eq!(posts, [1, 2, 3], "posts are visited in insertion order");
                Ok(())
            })
            .unwrap();

        assert_eq!(store.bus_backfill_room_announcements(now).unwrap(), 2);
        assert_eq!(store.bus_backfill_room_announcements(now + 1).unwrap(), 1);
        store
            .with_read(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT object_key || ':' || object_key2 FROM bus_outbox
                     WHERE family='room' AND created_at IN (?1,?2) ORDER BY outbox_seq",
                )?;
                let announcements = stmt
                    .query_map([now, now + 1], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert_eq!(announcements, ["a-room:9", "z-room:6", "at-cutoff:7"]);
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn payload_families_hash_exact_jcs_bytes_and_bind_replay_identity() {
        let dir = crate::ScratchDir::new("outbox-payload");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "outbox-payload-test",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        for family in OUTBOX_FAMILIES
            .into_iter()
            .filter(|family| payload_family(family))
        {
            let mut row = row();
            row.family = family.into();
            row.msg_id = format!("{family}:test");
            row.payload_json = Some(r#"{"agent_id":"a","seq":2}"#.into());
            store
                .with_conn(|conn| {
                    let seq = write_outbox(conn, &row)?;
                    assert_eq!(write_outbox(conn, &row)?, seq);
                    let mut collision = row.clone();
                    collision.payload_json = Some(r#"{"agent_id":"b","seq":2}"#.into());
                    assert!(write_outbox(conn, &collision).is_err());
                    Ok(())
                })
                .unwrap();
            let stored = store.bus_lookup(&row.msg_id).unwrap().unwrap();
            assert_eq!(stored.payload_json, row.payload_json);
            assert_eq!(
                store.bus_digest(&stored).unwrap(),
                format!("{:x}", Sha256::digest(br#"{"agent_id":"a","seq":2}"#))
            );
            for invalid in [
                None,
                Some("{}\n".into()),
                Some("not json".into()),
                Some(format!("\"{}\"", "x".repeat(payload_limit(family) - 1))),
            ] {
                let mut bad = stored.clone();
                bad.payload_json = invalid;
                assert!(matches!(
                    store.bus_publish_digest(&bad).unwrap(),
                    OutboxDigest::Invalid { .. }
                ));
            }
        }
    }

    #[test]
    fn pending_family_query_seeks_heads_without_scanning_deferred_backlog() {
        let dir = crate::ScratchDir::new("outbox-family-seek");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "outbox-family-seek-test",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store.with_conn(|conn| {
            conn.execute_batch(
                "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<4096)
                 INSERT INTO bus_outbox(msg_id,family,object_kind,object_key,created_at)
                 SELECT 'attr:'||x,'attribution','attribution_fact','a',1 FROM n;
                 INSERT INTO bus_outbox(msg_id,family,object_kind,object_key,created_at)
                 VALUES ('later-room','room','room_events','r',1),('later-wake','wake','wake_fire','f',1);"
            )?;
            let sql = pending_family_sql();
            let mut explain = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
            let plan = explain.query_map(["room"], |r| r.get::<_,String>(3))?.collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(plan.iter().any(|step| step.contains("SEARCH bus_outbox USING INDEX bus_outbox_family_pending (family=?)")), "{plan:?}");
            assert!(!plan.iter().any(|step| step.contains("SCAN ") || step.contains("TEMP B-TREE")), "{plan:?}");
            let mut query = conn.prepare(&sql)?;
            assert_eq!(query.query_row(["room"], read)?.msg_id, "later-room");
            assert_eq!(query.get_status(rusqlite::StatementStatus::FullscanStep), 0);
            Ok(())
        }).unwrap();
        assert_eq!(store.bus_pending().unwrap().unwrap().msg_id, "attr:1");
        assert_eq!(
            store
                .bus_pending_excluding(&["attribution"])
                .unwrap()
                .unwrap()
                .msg_id,
            "later-room"
        );
        assert_eq!(
            store
                .bus_pending_excluding(&["attribution", "room"])
                .unwrap()
                .unwrap()
                .msg_id,
            "later-wake"
        );
    }

    #[test]
    fn local_publish_stamps_only_its_family_and_reuses_prepared_updates() {
        use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        let dir = crate::ScratchDir::new("local-publish-stamp");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "local-publish-stamp",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let key = "a".repeat(64);
        let prepares = Arc::new([const { AtomicUsize::new(0) }; 3]);
        store.with_conn_mut(|conn| {
            conn.execute(
                "INSERT INTO bus_outbox(outbox_seq,msg_id,family,subject,object_kind,object_key,created_at,attempts,last_error)
                 VALUES (1,'board','board','ck.fixture.board','board','b',1,2,'retry'),
                        (2,'route','route_fact','ck.fixture.route','route_fact','r',1,2,'retry'),
                        (3,'event','event','ck.fixture.event','digest_delivered_event',?1,1,2,'retry')",
                [&key],
            )?;
            conn.execute_batch(
                "INSERT INTO routing_report_delivery(decision_id,run_id,report_kind,body_json,state,
                        next_attempt_ms,state_changed_at_ms,bus_outbox_seq)
                 VALUES ('d','r','outcome','{}','pending',0,1,2);
                 INSERT INTO digest_delivered_event(event_key,flow_id,body_json,digest,created_at)
                 SELECT object_key,'f','{}',object_key,1 FROM bus_outbox WHERE outbox_seq=3;",
            )?;
            conn.flush_prepared_statement_cache();
            let prepares = prepares.clone();
            conn.authorizer(Some(move |ctx: AuthContext<'_>| {
                if let AuthAction::Update { table_name, column_name } = ctx.action {
                    let index = match (table_name, column_name) {
                        ("bus_outbox", "published_at") => Some(0),
                        ("routing_report_delivery", "state") => Some(1),
                        ("digest_delivered_event", "published_at") => Some(2),
                        _ => None,
                    };
                    if let Some(index) = index {
                        prepares[index].fetch_add(1, Ordering::Relaxed);
                    }
                }
                Authorization::Allow
            }))?;
            Ok(())
        }).unwrap();
        let counts = || std::array::from_fn::<_, 3, _>(|i| prepares[i].load(Ordering::Relaxed));
        let route = || {
            store
                .with_read(|conn| {
                    conn.query_row(
                        "SELECT state,state_changed_at_ms FROM routing_report_delivery",
                        [],
                        |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
                    )
                })
                .unwrap()
        };

        store.set_routing_reads_route_facts_from_stream(true);
        store.bus_local_stamp(1, "board", 11, 100).unwrap();
        assert_eq!(counts(), [1, 0, 0], "board prepares no side UPDATEs");
        let board = store.bus_lookup("board").unwrap().unwrap();
        store.bus_local_stamp(1, "board", 12, 101).unwrap();
        assert_eq!(store.bus_lookup("board").unwrap(), Some(board));
        assert_eq!(counts(), [1, 0, 0], "retry reuses the primary UPDATE");

        store.set_routing_reads_route_facts_from_stream(false);
        store.bus_local_stamp(2, "route_fact", 21, 200).unwrap();
        assert_eq!(counts(), [1, 0, 0], "stream routing is disabled");
        assert_eq!(route(), ("pending".to_owned(), 1));

        store.set_routing_reads_route_facts_from_stream(true);
        store.bus_local_stamp(2, "route_fact", 22, 201).unwrap();
        store.bus_local_stamp(2, "route_fact", 23, 202).unwrap();
        assert_eq!(counts(), [1, 1, 0]);
        assert_eq!(route(), ("delivered".to_owned(), 201));

        store.bus_local_stamp(3, "event", 31, 300).unwrap();
        store.bus_local_stamp(3, "event", 32, 301).unwrap();
        assert_eq!(counts(), [1, 1, 1]);
        let delivered_at = store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT published_at FROM digest_delivered_event WHERE event_key=?1",
                    [&key],
                    |row| row.get::<_, Option<i64>>(0),
                )
            })
            .unwrap();
        assert_eq!(delivered_at, Some(300));
        for (msg, at, seq) in [("board", 100, 11), ("route", 200, 21), ("event", 300, 31)] {
            let row = store.bus_lookup(msg).unwrap().unwrap();
            assert_eq!(
                (
                    row.published_at,
                    row.stream_seq,
                    row.attempts,
                    row.last_error
                ),
                (Some(at), Some(seq), 3, None)
            );
        }
    }

    #[test]
    fn bus_stamp_seeks_event_key_and_outbox_primary_keys() {
        let dir = crate::ScratchDir::new("bus-stamp-plan");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "bus-stamp-plan-test",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store
            .with_read(|conn| {
                let mut explain =
                    conn.prepare(&format!("EXPLAIN QUERY PLAN {STAMP_DIGEST_EVENT_SQL}"))?;
                let plan = explain
                    .query_map([1], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert!(
                    plan.iter().any(|step| step
                        .starts_with("SEARCH digest_delivered_event USING INDEX ")
                        && step.contains("(event_key=?)")),
                    "{plan:?}"
                );
                assert_eq!(
                    plan.iter()
                        .filter(|step| step.as_str()
                            == "SEARCH bus_outbox USING INTEGER PRIMARY KEY (rowid=?)")
                        .count(),
                    2,
                    "{plan:?}"
                );
                assert!(
                    !plan.iter().any(|step| step.starts_with("SCAN ")),
                    "{plan:?}"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn outbox_prune_uses_published_range_without_scanning_retained_history() {
        let dir = crate::ScratchDir::new("outbox-published-range");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "outbox-published-range-test",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store.with_conn(|conn| {
            conn.execute_batch(
                "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<4096)
                 INSERT INTO bus_outbox(msg_id,family,subject,object_kind,object_key,created_at,published_at,stream_seq)
                 SELECT 'published-'||x,'room','ck.room','room_events','room',1,1,x FROM n;
                 INSERT INTO bus_outbox(msg_id,family,object_kind,object_key,created_at)
                 VALUES ('pending','room','room_events','room',1);"
            )?;
            // Explain the same DELETE that production executes, not a narrower
            // SELECT that could accidentally hide a retained-history scan.
            let mut explain = conn.prepare(&format!("EXPLAIN QUERY PLAN {PRUNE_OUTBOX_SQL}"))?;
            let plan = explain.query_map(params![0, PRUNE_BATCH], |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(plan.iter().any(|step| step.starts_with("SEARCH bus_outbox USING") && step.contains("INDEX bus_outbox_published_range")), "{plan:?}");
            let mut prune = conn.prepare(PRUNE_OUTBOX_SQL)?;
            assert_eq!(prune.execute(params![0, PRUNE_BATCH])?, 0, "all history is still within retention");
            assert_eq!(prune.get_status(rusqlite::StatementStatus::FullscanStep), 0);
            assert_eq!(conn.query_row::<i64,_,_>("SELECT COUNT(*) FROM bus_outbox", [], |r| r.get(0))?, 4097);
            Ok(())
        }).unwrap();
        assert_eq!(store.bus_prune(OUTBOX_RETENTION_MS).unwrap(), 0);
        assert_eq!(store.bus_pending().unwrap().unwrap().msg_id, "pending");
    }

    #[test]
    fn quarantine_health_seeks_its_window_and_prune_drops_old_evidence() {
        let dir = crate::ScratchDir::new("quarantine-retention");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "quarantine-retention",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let now = OUTBOX_RETENTION_MS + 10;
        store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO bus_quarantine(msg_id,family,reason,created_at) VALUES
                     ('old','room','bad',1),('recent','room','bad',?1)",
                    [now],
                )?;
                let plan = conn
                    .prepare(&format!("EXPLAIN QUERY PLAN {BUS_QUARANTINE_HEALTH_SQL}"))?
                    .query_map([0], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert!(
                    plan.iter().any(|step| step.starts_with("SEARCH q USING")
                        && step.contains("bus_quarantine_created_at")),
                    "{plan:?}"
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(store.bus_health_at(now).unwrap().quarantined, 1);
        assert_eq!(store.bus_prune(now).unwrap(), 1);
        let health = store.bus_health_at(now).unwrap();
        assert_eq!(
            health.quarantined_total, 1,
            "only the recent quarantine is kept"
        );
        assert_eq!(health.last_quarantined_at, Some(now));
    }

    #[test]
    fn full_migration_sequence_keeps_flow_packages_placement_and_wake_tombstones() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = crate::scratch_root().join(format!(
            "merged-migrations-{}-{nonce}.sqlite",
            std::process::id()
        ));
        assert!(!path.exists(), "rehearse against a fresh database");
        let descriptor =
            crate::dev_descriptor("merged-migrations", path.to_string_lossy().into_owned());
        // Use the production opener's full namespace ordering, then repeat it to
        // prove reopening does not reapply or lose either migration lineage.
        for _ in 0..2 {
            let store = crate::open_migrated_for_tests(&descriptor).unwrap();
            store
                .with_conn(|c| {
                    for table in [
                        "flow_package",
                        "flow_instance",
                        "flow_scope",
                        "board_item",
                        "flow_wait_end",
                        "agent_placement",
                        "wake_fire_tombstone",
                    ] {
                        let count: i64 = c.query_row(
                            "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name=?1",
                            [table],
                            |r| r.get(0),
                        )?;
                        assert_eq!(count, 1, "{table} must survive the full sequence");
                    }
                    let integrity: String =
                        c.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
                    assert_eq!(integrity, "ok");
                    let violations: i64 =
                        c.query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| {
                            r.get(0)
                        })?;
                    assert_eq!(violations, 0);
                    Ok(())
                })
                .unwrap();
        }
        std::fs::remove_file(path).unwrap();
    }

    fn conn() -> Connection {
        crate::baseline::test_connection()
    }
    pub fn row() -> OutboxRow {
        OutboxRow {
            outbox_seq: 0,
            msg_id: "room:r:1".into(),
            family: "room".into(),
            subject: Some("ck.box_test.room.r.post".into()),
            object_kind: "room_events".into(),
            object_key: "r".into(),
            object_key2: Some("1".into()),
            context_json: None,
            payload_json: None,
            created_at: 1,
            published_at: None,
            stream_seq: None,
            attempts: 0,
            last_error: None,
        }
    }
    #[test]
    fn bus_outbox_transaction_commits_and_rolls_back() {
        let mut c = conn();
        c.execute_batch("CREATE TABLE records(id TEXT)").unwrap();
        {
            let tx = c.transaction().unwrap();
            tx.execute("INSERT INTO records VALUES ('r')", []).unwrap();
            write_outbox(&tx, &row()).unwrap();
        }
        assert!(lookup(&c, &row().msg_id).unwrap().is_none());
        assert_eq!(
            c.query_row("SELECT COUNT(*) FROM records", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            0
        );
        let tx = c.transaction().unwrap();
        tx.execute("INSERT INTO records VALUES ('r')", []).unwrap();
        let seq = write_outbox(&tx, &row()).unwrap();
        assert_eq!(seq, write_outbox(&tx, &row()).unwrap());
        tx.commit().unwrap();
        assert!(lookup(&c, &row().msg_id).unwrap().is_some());
    }

    #[test]
    fn announcement_ids_are_unique_across_subjects_of_each_stream() {
        let c = conn();
        for (room, seq) in [("r", 1), ("other", 1), ("r", 2)] {
            write_room_announcement(&c, room, seq, "", None, 1).unwrap();
        }
        for suffix in [":b100", ":b101"] {
            write_room_announcement(&c, "r", 1, suffix, None, 1).unwrap();
        }
        for (id, agent) in [
            ("wf_0000000000000001", "agent_one"),
            ("wf_0000000000000002", "agent_two"),
        ] {
            c.execute(
                "INSERT INTO wake_fire(fire_id,agent_id,source_kind,input_key,user_prose,
                    machine_value_json,delivery_action,due_at,created_at)
                 VALUES (?1,?2,'schedule',?1,'','{}','wake',1,1)",
                params![id, agent],
            )
            .unwrap();
        }
        for _ in 0..2 {
            c.execute(
                "UPDATE wake_fire SET superseded_at=2 WHERE fire_id='wf_0000000000000001'",
                [],
            )
            .unwrap();
            c.execute(
                "UPDATE wake_fire SET superseded_at=NULL WHERE fire_id='wf_0000000000000001'",
                [],
            )
            .unwrap();
        }
        for (agent, delivery) in [
            ("agent_one", "delivery"),
            ("agent_two", "delivery"),
            ("agent_one", "other_delivery"),
        ] {
            let mut peer = row();
            peer.family = "peer".into();
            peer.msg_id = crate::bus_peer::message_id(agent, delivery);
            peer.object_kind = "agent_delivery".into();
            peer.object_key = agent.into();
            peer.object_key2 = Some(delivery.into());
            peer.subject = Some(format!("ck.box_test.peer.{agent}.agent.msg"));
            write_outbox(&c, &peer).unwrap();
        }
        for (family, expected) in [("room", 5), ("wake", 4), ("peer", 3)] {
            let mut query = c
                .prepare("SELECT msg_id,object_key,object_key2 FROM bus_outbox WHERE family=?1")
                .unwrap();
            let rows: Vec<(String, String, Option<String>)> = query
                .query_map([family], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            let ids: std::collections::BTreeSet<_> = rows.iter().map(|r| &r.0).collect();
            assert_eq!(rows.len(), expected);
            assert_eq!(
                ids.len(),
                expected,
                "{family} ids must be stream-wide, not subject-local"
            );
            let addresses: std::collections::BTreeSet<_> = rows
                .iter()
                .map(|r| {
                    if family == "wake" {
                        r.2.as_deref().unwrap()
                    } else {
                        r.1.as_str()
                    }
                })
                .collect();
            assert!(
                addresses.len() >= 2,
                "exercise different subjects of the {family} stream"
            );
        }
    }

    #[test]
    fn bus_room_announcement_commits_and_rolls_back_with_the_event() {
        use prefrontal_core::rooms::types::{RoomEventAuthor, RoomEventKind};
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = crate::scratch_root().join(format!(
            "prefrontal-core-room-announce-{}-{nonce}.sqlite",
            std::process::id()
        ));
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "room-announce-test",
            path.to_string_lossy().to_string(),
        ))
        .unwrap();
        let append = |room_id: &str, commit: bool| {
            store
                .with_conn(|c| {
                    let tx = c.unchecked_transaction()?;
                    let event = crate::rooms::append_event(
                        &tx,
                        room_id,
                        RoomEventKind::Post,
                        RoomEventAuthor::system(),
                        json!({"text": "announced"}),
                        5,
                    )?;
                    if commit {
                        tx.commit()?;
                    }
                    Ok(event.seq)
                })
                .unwrap()
        };
        let create = |room_id: &str| {
            use prefrontal_core::rooms::{store::RoomStore, CreateRoomInput, RoomKind};
            let mut input = CreateRoomInput::meeting("announced room", Vec::new());
            input.room_id = Some(room_id.to_string());
            input.mode = RoomKind::Channel;
            store
                .create_room(&RoomIdentity::new("opencode", "ses_creator"), &input)
                .unwrap();
            store.bus_room_announcements(room_id).unwrap().len()
        };
        let context = RoomAnnounceContext {
            caller: RoomIdentity::new("opencode", "ses_caller"),
            caller_directory: "/caller".into(),
        };
        let created = create("rm_tx");
        assert!(created >= 1, "creating a room announces its events");
        with_room_announce_context(&context, || append("rm_tx", false));
        assert_eq!(
            store.bus_room_announcements("rm_tx").unwrap().len(),
            created,
            "a rolled-back event leaves no announcement"
        );
        let seq = with_room_announce_context(&context, || append("rm_tx", true));
        let rows = store.bus_room_announcements("rm_tx").unwrap();
        assert_eq!(rows.len(), created + 1);
        let row = rows.last().unwrap();
        assert_eq!(row.msg_id, format!("room:rm_tx:{seq}"));
        assert_eq!(row.object_key2, Some(seq.to_string()));
        assert_eq!(row.subject, None, "the publisher addresses the row");
        let recorded: RoomAnnounceContext =
            serde_json::from_str(row.context_json.as_deref().unwrap()).unwrap();
        assert_eq!(recorded, context);

        // Outside any scope a non-invite event is announced with an explicit
        // system marker, and an id outside the token lexicon is announced under
        // its hashed token.
        let raw = "rm_toolu_Example00000000000000003";
        create(raw);
        let seq = append(raw, true);
        let rows = store.bus_room_announcements(raw).unwrap();
        let row = rows.last().unwrap();
        let token = store.bus_subject_token("room", raw).unwrap().unwrap();
        assert!(token.starts_with("x-"));
        assert_eq!(row.msg_id, format!("room:{token}:{seq}"));
        assert_eq!(
            row.context_json.as_deref(),
            Some(r#"{"system":"unscoped"}"#)
        );
        // A named system path records its reason.
        let seq = {
            let _scope = RoomAnnounceScope::system("deadline_sweep");
            append(raw, true)
        };
        let row = store.bus_room_announcements(raw).unwrap().pop().unwrap();
        assert_eq!(row.object_key2, Some(seq.to_string()));
        assert_eq!(
            row.context_json.as_deref(),
            Some(r#"{"system":"deadline_sweep"}"#)
        );
    }

    #[test]
    fn bus_room_invite_outside_a_caller_scope_fails_and_appends_nothing() {
        use prefrontal_core::rooms::{
            store::{RoomStore, RoomStoreErrorCode},
            CreateRoomInput, InviteRoomInput, RoomInviteeInput, RoomKind, RoomMemberRole,
        };
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = crate::scratch_root().join(format!(
            "prefrontal-core-room-invite-scope-{}-{nonce}.sqlite",
            std::process::id()
        ));
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "room-invite-scope-test",
            path.to_string_lossy().to_string(),
        ))
        .unwrap();
        let chair = RoomIdentity::new("opencode", "ses_chair");
        let invitee = RoomInviteeInput {
            identity: RoomIdentity::new("opencode", "ses_invitee"),
            agent_id: None,
            display_name: None,
            role: RoomMemberRole::Member,
            last_route: None,
        };
        // Creating a room with invitees appends invites, so it needs the caller too.
        let mut with_invitee = CreateRoomInput::meeting("invites", vec![invitee.clone()]);
        with_invitee.room_id = Some("rm_invite_create".into());
        let refused = store.create_room(&chair, &with_invitee).unwrap_err();
        assert_eq!(refused.code, RoomStoreErrorCode::InvalidState);
        assert!(
            refused.message.starts_with(INVITE_WITHOUT_CALLER),
            "{}",
            refused.message
        );
        assert!(store.get_room("rm_invite_create").unwrap().is_none());
        assert!(store
            .bus_room_announcements("rm_invite_create")
            .unwrap()
            .is_empty());
        with_room_caller(&chair, || store.create_room(&chair, &with_invitee)).unwrap();

        let mut room = CreateRoomInput::meeting("invites", Vec::new());
        room.room_id = Some("rm_invite".into());
        room.mode = RoomKind::Channel;
        store.create_room(&chair, &room).unwrap();
        let head = store.get_room("rm_invite").unwrap().unwrap().head_seq;
        let announced = store.bus_room_announcements("rm_invite").unwrap().len();
        let input = InviteRoomInput {
            invitee,
            request_id: None,
            now: None,
        };
        let refused = store.invite("rm_invite", &chair, &input).unwrap_err();
        assert!(
            refused.message.starts_with(INVITE_WITHOUT_CALLER),
            "{}",
            refused.message
        );
        assert_eq!(store.get_room("rm_invite").unwrap().unwrap().head_seq, head);
        assert_eq!(
            store.bus_room_announcements("rm_invite").unwrap().len(),
            announced
        );
        // A system scope is not a caller either.
        {
            let _scope = RoomAnnounceScope::system("board");
            assert!(store.invite("rm_invite", &chair, &input).is_err());
        }
        with_room_caller(&chair, || store.invite("rm_invite", &chair, &input)).unwrap();
        let invited = store
            .bus_room_announcements("rm_invite")
            .unwrap()
            .pop()
            .unwrap();
        let recorded: RoomAnnounceContext =
            serde_json::from_str(invited.context_json.as_deref().unwrap()).unwrap();
        assert_eq!(recorded.caller, chair);
    }

    #[test]
    fn bus_subject_tokens_are_injective_and_reserve_hash_namespace() {
        let mut c = conn();
        let tx = c.transaction().unwrap();
        let raw = "rm_toolu_Example00000000000000003";
        let a = subject_token(&tx, "room", raw, 1).unwrap();
        let b = subject_token(&tx, "room", &raw.to_lowercase(), 1).unwrap();
        assert_ne!(a, b);
        assert!(a.starts_with("x-"));
        assert_eq!(b, raw.to_lowercase());
        assert_ne!(subject_token(&tx, "room", &a, 1).unwrap(), a);
        assert_ne!(subject_token(&tx, "session", "agent", 1).unwrap(), "agent");
        assert_eq!(subject_token(&tx, "room", raw, 2).unwrap(), a);
    }
    #[test]
    fn bus_migration_constraints_and_collision_refusal() {
        let mut c = conn();
        let tx = c.transaction().unwrap();
        let mut r = row();
        r.family = "effect".into();
        assert!(write_outbox(&tx, &r).is_err());
        tx.execute(
            "INSERT INTO bus_subject_token VALUES ('room','other','r',1)",
            [],
        )
        .unwrap();
        assert!(subject_token(&tx, "room", "r", 1).is_err());
        assert!(!valid_token("Agent"));
        assert!(!valid_token("a.b"));
        assert!(valid_token("agent_0123"));
    }
}
