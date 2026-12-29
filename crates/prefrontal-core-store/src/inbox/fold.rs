use cortexkit_role_agent_inbox::read::ItemState;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{decode, encode, InboxFoldView, InboxItem, InboxTarget};
use crate::mint_id;

#[path = "fold_addressing.rs"]
mod addressing;

#[cfg(test)]
#[path = "fold_tests.rs"]
mod tests;

/// A fold's durable room/member identity and the producer's generation stamp.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FoldIdentity {
    pub room_id: String,
    pub agent_id: String,
    pub generation: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FoldPost {
    pub seq: i64,
    pub body: Value,
    /// Retain the event author for addressed-post labels. Older snapshots and
    /// system-authored events may not have a session identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_name: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub addressed: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FoldSnapshot {
    pub item_id: String,
    pub fold: FoldIdentity,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub room_title: Option<String>,
    pub posts: Vec<FoldPost>,
    /// History outside the body budget is represented by its omitted range,
    /// not an exact count that would require scanning every old event.
    #[serde(default)]
    pub omitted_from_seq: i64,
    #[serde(default)]
    pub omitted_through_seq: i64,
    /// The newest posts to everyone inside the omitted range, each cut to one
    /// line. A post that names the reader is always kept whole, but one to
    /// everyone opens no turn, so without this line nothing would tell the reader
    /// that an omitted post also speaks to them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub omitted_to_everyone: Vec<FoldPost>,
    #[serde(default)]
    pub covered_from_seq: i64,
    /// The last event represented by bodies or the omitted-history summary.
    #[serde(default)]
    pub covered_through_seq: i64,
}

pub(crate) fn free_post_query() -> String {
    post_query(PostSelection::Free)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PostSelection {
    Free,
    AfterClaim,
    InClaim,
}

// A local inbox item can include posts newer than the one that queued it.
// Check whether the member was away when each post was written, so a later
// direct address or rejoin cannot pull in posts skipped while they were away.
// Shared posts are gated separately by the hub's approved recipient rows.
fn post_allowed_by_presence_sql() -> String {
    let matches_member = |presence: &str| {
        let legacy_agent = crate::room_residence_identity::event_author_agent_sql(presence);
        format!("(json_extract({presence}.body_json,'$.memberKey.agent_id')=m.agent_id
            OR (json_type({presence}.body_json,'$.memberKey') IS NULL AND {legacy_agent}=m.agent_id))")
    };
    let left = matches_member("l");
    let returned = matches_member("j");
    let addressed = crate::wake_delivery::ADDRESSED_WHILE_AWAY;
    format!(
        "(e.kind<>'post' OR e.hub_seq IS NOT NULL OR NOT EXISTS (
        SELECT 1 FROM room_events l INDEXED BY room_events_room_kind_idx
          WHERE l.room_id=e.room_id AND l.kind='leave'
          AND l.hub_state IS NULL AND l.seq<e.seq AND {left}
          AND NOT EXISTS (SELECT 1 FROM room_events j INDEXED BY room_events_room_kind_idx
              WHERE j.room_id=e.room_id AND j.kind='enter'
              AND j.hub_state IS NULL AND j.seq>l.seq AND j.seq<e.seq AND {returned})
    ) OR EXISTS (SELECT 1 FROM json_each(e.body_json,'$.{addressed}') a WHERE a.value=m.agent_id))"
    )
}

fn post_query(selection: PostSelection) -> String {
    let own = crate::room_residence_identity::authored_by_member_sql("e", "m");
    let presence = post_allowed_by_presence_sql();
    let reservation = match selection {
        PostSelection::Free => "AND m.inbox_claimed_attempt_id IS NULL
         AND NOT EXISTS(SELECT 1 FROM room_members held WHERE held.room_id=?1 AND held.agent_id=?2
             AND held.inbox_claimed_attempt_id IS NOT NULL)",
        PostSelection::AfterClaim => "AND e.seq>(SELECT max(held.inbox_claimed_through_seq)
             FROM room_members held WHERE held.room_id=?1 AND held.agent_id=?2
             AND held.inbox_claimed_attempt_id IS NOT NULL)",
        PostSelection::InClaim => "AND e.seq<=(SELECT max(held.inbox_claimed_through_seq)
             FROM room_members held JOIN inbox_attempt a ON a.attempt_id=held.inbox_claimed_attempt_id
             WHERE held.room_id=?1 AND held.agent_id=?2 AND a.phase IN ('claimed','ready','sending'))",
    };
    // A fold needs membership and posts, not a room metadata row. Apply the
    // hub restrictions only when a room row explicitly marks it non-local.
    format!("FROM room_events e INDEXED BY sqlite_autoindex_room_events_1
        CROSS JOIN room_members m ON m.room_id=e.room_id
        LEFT JOIN inbox_fold_post p ON p.room_id=e.room_id AND p.agent_id=m.agent_id AND p.post_seq=e.seq
         WHERE e.room_id=?1 AND m.agent_id=?2 AND e.seq>max(m.ack_cursor,m.served_seq) AND e.hub_state IS NULL
        AND NOT EXISTS (
            SELECT 1 FROM rooms r WHERE r.room_id=e.room_id AND r.hub_mode<>'local'
            AND NOT (r.hub_mode='hub' AND EXISTS (
                SELECT 1 FROM room_hub_store h WHERE
                    (e.seq<=r.hub_history_through_seq AND r.hub_origin_box=h.box_id)
                    OR EXISTS (
                        SELECT 1 FROM room_hub_residence t WHERE t.agent_id=m.agent_id
                        AND t.holder_box=h.box_id AND e.seq>r.hub_history_through_seq
                        AND e.hub_seq>t.hold_from_hub_seq
                        AND (e.kind<>'post' OR EXISTS (
                            SELECT 1 FROM room_hub_recipient p
                            WHERE p.room_id=e.room_id AND p.seq=e.seq AND p.agent_id=m.agent_id
                              AND p.status='approved'
                        ))
                    )
            ))
        )
         AND e.seq>(SELECT MIN(max(ack_cursor,served_seq,inbox_delivered_seq)) FROM room_members WHERE room_id=?1 AND agent_id=?2)
         AND e.seq>m.inbox_delivered_seq {reservation}
         AND m.inbox_backfill_seq>=m.inbox_backfill_through_seq
        AND NOT EXISTS(SELECT 1 FROM inbox_fold_post old INDEXED BY inbox_room_unsettled_legacy_posts
            WHERE old.room_id=?1 AND old.agent_id=?2 AND old.state IN ('reserved','unconfirmed')
            AND EXISTS(SELECT 1 FROM inbox_item owner WHERE owner.attempt_id=old.attempt_id
                AND owner.target_kind='head' AND owner.target_id=?2 AND owner.state IN ('in_flight','unconfirmed')
                AND json_extract(owner.source_json,'$.room_fold.room_id')=?1))
         AND (e.kind='post' OR (e.kind='signal' AND json_extract(e.body_json,'$.kind')='REQUEST_STAGE'))
         AND NOT {own} AND {presence} AND (p.state IS NULL OR p.state='free')")
}

impl crate::AlfonsoCoreStore {
    /// Resolve a post's author from room membership or its historical residence
    /// alias, not from body text. Signals and system events carry no agent's words.
    pub fn inbox_room_post_author(
        &self,
        room: &str,
        seq: i64,
    ) -> Result<Option<String>, crate::CoreStoreError> {
        self.with_read(|connection| post_author(connection, room, seq))
    }
}

fn post_author(c: &Connection, room: &str, seq: i64) -> rusqlite::Result<Option<String>> {
    let agent = crate::room_residence_identity::event_author_agent_sql("e");
    c.prepare_cached(&format!(
        "SELECT {agent} FROM room_events e WHERE e.room_id=?1 AND e.seq=?2 AND e.kind='post'"
    ))?
    .query_row(params![room, seq], |row| row.get(0))
    .optional()
    .map(Option::flatten)
}

fn post_author_name(c: &Connection, room: &str, seq: i64) -> rusqlite::Result<Option<String>> {
    let Some(agent_id) = post_author(c, room, seq)? else {
        return Ok(None);
    };
    c.query_row(
        "SELECT NULLIF(name,'') FROM agent WHERE agent_id=?1",
        [agent_id],
        |row| row.get(0),
    )
    .optional()
    .map(Option::flatten)
}

fn identity(item: &InboxItem) -> rusqlite::Result<Option<FoldIdentity>> {
    item.source
        .get("room_fold")
        .map(|v| decode(encode(v)?))
        .transpose()
}

/// Only fold carriers reserve posts. Room lifecycle notices share the
/// `room_fold` source for their membership currentness check, but they render
/// stored text: letting them reserve would shadow the fold's own item in a
/// claim and strand it once the posts are settled. Every other item with a
/// fold identity reserves: the reservation key is the fold's room and agent.
fn carries_fold(item: &InboxItem) -> bool {
    item.family != super::adopt_d::ROOM_LIFECYCLE
}

pub(super) fn reservation_key(item: &InboxItem) -> rusqlite::Result<Option<(String, String)>> {
    if !carries_fold(item) {
        return Ok(None);
    }
    Ok(identity(item)?.map(|fold| (fold.room_id, fold.agent_id)))
}

pub(super) fn is_current(c: &Connection, item: &InboxItem) -> rusqlite::Result<bool> {
    let Some(fold) = identity(item)? else {
        return Ok(true);
    };
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM room_members WHERE room_id=?1 AND agent_id=?2)",
        params![fold.room_id, fold.agent_id],
        |r| r.get(0),
    )
}

/// A room read can overtake frozen bytes while they are being rendered or
/// waiting at the runner. Release that snapshot so the next claim can refold
/// any remaining unseen posts instead of discarding the whole fold.
pub(super) fn snapshot_current(
    c: &Connection,
    item: &InboxItem,
    attempt: &str,
) -> rusqlite::Result<bool> {
    if !carries_fold(item) {
        return Ok(true);
    }
    let snapshot: Option<String> = c.query_row(
        "SELECT fold_snapshot_json FROM inbox_attempt_member WHERE attempt_id=?1 AND item_id=?2 AND kept=1",
        params![attempt, item.item_id],
        |r| r.get(0),
    ).optional()?.flatten();
    let Some(snapshot) = snapshot else {
        return Ok(true);
    };
    let snapshot: FoldSnapshot = decode(snapshot)?;
    let earliest = snapshot
        .posts
        .first()
        .map(|post| post.seq)
        .into_iter()
        .chain((snapshot.omitted_from_seq > 0).then_some(snapshot.omitted_from_seq))
        .min();
    let Some(earliest) = earliest else {
        return Ok(true);
    };
    c.query_row(
        "SELECT coalesce(min(max(ack_cursor,served_seq,inbox_delivered_seq))<?3,0)
          FROM room_members WHERE room_id=?1 AND agent_id=?2",
        params![snapshot.fold.room_id, snapshot.fold.agent_id, earliest],
        |r| r.get(0),
    )
}

/// Count eligible events for pull-read metadata without loading every body.
/// Claims use range summaries instead, keeping reservation work bounded.
fn post_count(
    c: &Connection,
    fold: &FoldIdentity,
    selection: PostSelection,
) -> rusqlite::Result<usize> {
    c.query_row(
        &format!("SELECT count(DISTINCT e.seq) {}", post_query(selection)),
        params![fold.room_id, fold.agent_id],
        |row| crate::sql_int::get(row, 0),
    )
}

fn posts_with_budget(
    c: &Connection,
    fold: &FoldIdentity,
    budget: Option<usize>,
    selection: PostSelection,
) -> rusqlite::Result<Vec<(i64, String, Option<String>)>> {
    let mut query = c.prepare(&format!(
        "SELECT DISTINCT e.seq,e.body_json,e.author_session_id
        {} ORDER BY e.seq DESC",
        post_query(selection)
    ))?;
    let rows = query.query_map(params![fold.room_id, fold.agent_id], |r| {
        Ok((
            r.get::<_, i64>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, Option<String>>(2)?,
        ))
    })?;
    let mut posts = Vec::new();
    let mut bytes = 0;
    for row in rows {
        let row = row?;
        if !posts.is_empty() && budget.is_some_and(|limit| bytes + row.1.len() > limit) {
            break;
        }
        bytes += row.1.len();
        posts.push(row);
    }
    posts.reverse();
    Ok(posts)
}

fn mandatory_posts(
    c: &Connection,
    fold: &FoldIdentity,
    selection: PostSelection,
) -> rusqlite::Result<Vec<(i64, String, Option<String>)>> {
    let mut query = c.prepare(&format!("SELECT DISTINCT e.seq,e.body_json,e.author_session_id {}
        AND e.seq IN (
            SELECT post_seq FROM inbox_room_mandatory_post WHERE room_id=?1 AND agent_id=?2
                AND post_seq>(SELECT MIN(max(ack_cursor,served_seq,inbox_delivered_seq)) FROM room_members WHERE room_id=?1 AND agent_id=?2)
            UNION SELECT seq FROM room_events INDEXED BY inbox_room_mandatory_events
              WHERE room_id=?1 AND hub_state IS NULL AND ((kind='post' AND json_extract(CASE WHEN json_valid(body_json) THEN body_json ELSE '{{}}' END,'$.urgent')=1)
                 OR (kind='signal' AND json_extract(CASE WHEN json_valid(body_json) THEN body_json ELSE '{{}}' END,'$.kind')='REQUEST_STAGE'))
                AND seq>(SELECT MIN(max(ack_cursor,served_seq,inbox_delivered_seq)) FROM room_members WHERE room_id=?1 AND agent_id=?2))",
         post_query(selection)))?;
    let rows = query.query_map(params![fold.room_id, fold.agent_id], |row| {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?))
    })?;
    rows.collect()
}

pub(super) fn has_free(c: &Connection, item: &InboxItem) -> rusqlite::Result<bool> {
    if !carries_fold(item) {
        return Ok(true);
    }
    match identity(item)? {
        Some(fold) => c.query_row(
            &format!("SELECT EXISTS(SELECT 1 {})", free_post_query()),
            params![fold.room_id, fold.agent_id],
            |r| r.get(0),
        ),
        None => Ok(true),
    }
}

/// Only an unread, unreserved urgent user mention can bypass a busy hold.
/// The producer stamps the addressed post's sequence after resolving its mentions.
pub(super) fn interrupts_busy(c: &Connection, item: &InboxItem) -> rusqlite::Result<bool> {
    if item.principal != "core" || item.family != super::adopt_d::ROOM_POST {
        return Ok(false);
    }
    let Some(seq) = item.source["room_fold"]["urgent_user_mention_seq"].as_i64() else {
        return Ok(false);
    };
    let Some(fold) = identity(item)? else {
        return Ok(false);
    };
    let own = crate::room_residence_identity::authored_by_member_sql("e", "m");
    c.query_row(&format!("SELECT EXISTS(SELECT 1 FROM room_events e
        JOIN room_members m ON m.room_id=e.room_id
        LEFT JOIN inbox_fold_post p ON p.room_id=e.room_id AND p.agent_id=m.agent_id AND p.post_seq=e.seq
          WHERE m.room_id=?1 AND m.agent_id=?2 AND e.seq=?3 AND e.seq>max(m.ack_cursor,m.served_seq)
           AND e.seq>m.inbox_delivered_seq AND m.inbox_claimed_attempt_id IS NULL
          AND (e.kind='post' OR (e.kind='signal' AND json_extract(e.body_json,'$.kind')='REQUEST_STAGE'))
          AND NOT {own}
          AND (p.state IS NULL OR p.state='free'))"), params![fold.room_id, fold.agent_id, seq], |r| r.get(0))
}

impl crate::AlfonsoCoreStore {
    pub fn inbox_room_post_interrupts_busy(
        &self,
        item: &InboxItem,
    ) -> Result<bool, crate::CoreStoreError> {
        self.with_read(|c| interrupts_busy(c, item))
    }
}

pub(super) fn room_title(c: &Connection, fold: &FoldIdentity) -> rusqlite::Result<Option<String>> {
    c.query_row(
        "SELECT title FROM rooms WHERE room_id=?1",
        [&fold.room_id],
        |r| r.get(0),
    )
    .optional()
}

/// A pending fold is spent when the room read or inbox delivery cursors cover
/// every relevant event. A fold can pick up posts past its generation, so test
/// the room's events, not the generation. Ignore reservations: posts held by
/// another attempt must stay eligible if it later releases them.
pub(super) fn settled_reason(
    c: &Connection,
    item: &InboxItem,
) -> rusqlite::Result<Option<&'static str>> {
    if item.family != super::adopt_d::ROOM_POST || item.state != ItemState::Pending {
        return Ok(None);
    }
    let Some(fold) = identity(item)? else {
        return Ok(None);
    };
    if read_in_room(c, &fold)? {
        return Ok(Some("read_in_room"));
    }
    static SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        let own = crate::room_residence_identity::authored_by_member_sql("e", "m");
        let presence = post_allowed_by_presence_sql();
        format!("SELECT EXISTS(SELECT 1 FROM room_members WHERE room_id=?1 AND agent_id=?2 AND inbox_delivered_seq>0)
            AND NOT EXISTS(SELECT 1 FROM room_members m WHERE m.room_id=?1 AND m.agent_id=?2
              AND EXISTS(SELECT 1 FROM room_events e WHERE e.room_id=m.room_id AND e.seq>m.inbox_delivered_seq
                AND (e.kind='post' OR (e.kind='signal' AND json_extract(e.body_json,'$.kind')='REQUEST_STAGE'))
                AND NOT {own} AND {presence}))")
    });
    let covered_by_delivery: bool = c
        .prepare_cached(&SQL)?
        .query_row(params![fold.room_id, fold.agent_id], |r| r.get(0))?;
    Ok(covered_by_delivery.then_some("obsolete"))
}

fn read_in_room(c: &Connection, fold: &FoldIdentity) -> rusqlite::Result<bool> {
    static SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        let own = crate::room_residence_identity::authored_by_member_sql("e", "m");
        let presence = post_allowed_by_presence_sql();
        format!("SELECT EXISTS(SELECT 1 FROM room_members m WHERE m.room_id=?1 AND m.agent_id=?2
         AND NOT EXISTS(SELECT 1 FROM room_events e WHERE e.room_id=m.room_id AND e.seq>max(m.ack_cursor,m.served_seq)
           AND (e.kind='post' OR (e.kind='signal' AND json_extract(e.body_json,'$.kind')='REQUEST_STAGE'))
             AND NOT {own} AND {presence}))")
    });
    c.prepare_cached(&SQL)?
        .query_row(params![fold.room_id, fold.agent_id], |r| r.get(0))
}

/// Select the free bodies and summarized range without reserving them.
pub(super) fn snapshot(c: &Connection, item: &InboxItem) -> rusqlite::Result<Option<FoldSnapshot>> {
    if !carries_fold(item) {
        return Ok(None);
    }
    let Some(fold) = identity(item)? else {
        return Ok(None);
    };
    snapshot_for(c, item, fold, PostSelection::Free).map(Some)
}

fn snapshot_for(
    c: &Connection,
    item: &InboxItem,
    fold: FoldIdentity,
    selection: PostSelection,
) -> rusqlite::Result<FoldSnapshot> {
    let mut raw = posts_with_budget(c, &fold, Some(16 * 1024), selection)?;
    raw.extend(mandatory_posts(c, &fold, selection)?);
    raw.sort_by_key(|post| post.0);
    raw.dedup_by_key(|post| post.0);
    let covered_through_seq = raw.last().map_or(0, |post| post.0);
    let covered_from_seq: i64 = c.query_row(
        "SELECT coalesce(min(max(ack_cursor,served_seq,inbox_delivered_seq))+1,0) FROM room_members WHERE room_id=?1 AND agent_id=?2",
        params![fold.room_id,fold.agent_id], |row| row.get(0),
    )?;
    let covered_from_seq = if selection == PostSelection::AfterClaim {
        c.query_row(
            "SELECT max(?3,coalesce(max(inbox_claimed_through_seq)+1,0)) FROM room_members
             WHERE room_id=?1 AND agent_id=?2 AND inbox_claimed_attempt_id IS NOT NULL",
            params![fold.room_id, fold.agent_id, covered_from_seq],
            |row| row.get(0),
        )?
    } else {
        covered_from_seq
    };
    let selected = encode(&raw.iter().map(|post| post.0).collect::<Vec<_>>())?;
    let omitted = |order: &str| -> rusqlite::Result<i64> {
        Ok(c.query_row(
            &format!(
                "SELECT e.seq {} AND e.seq NOT IN (SELECT value FROM json_each(?3))
            ORDER BY e.seq {order} LIMIT 1",
                post_query(selection)
            ),
            params![fold.room_id, fold.agent_id, selected],
            |row| row.get(0),
        )
        .optional()?
        .unwrap_or(0))
    };
    let omitted_from_seq = omitted("ASC")?;
    let omitted_through_seq = omitted("DESC")?;
    let omitted_to_everyone = if omitted_from_seq > 0 {
        omitted_posts_to_everyone(c, &fold, selection, &selected, omitted_through_seq)?
    } else {
        Vec::new()
    };
    let addressing = addressing::FoldAddressing::load(c, &fold)?;
    let mut posts = Vec::new();
    for (seq, body, author_session_id) in raw {
        let mut body = decode(body)?;
        let addressed_while_away = crate::wake_delivery::take_addressed_while_away(&mut body)
            .as_ref()
            .and_then(Value::as_array)
            .is_some_and(|agents| {
                agents
                    .iter()
                    .any(|agent| agent.as_str() == Some(&fold.agent_id))
            });
        // Enrich only the selected bodies, never the room's unread backlog.
        let author_name = post_author_name(c, &fold.room_id, seq)?;
        let addressed = addressed_while_away || addressing.addressed(c, &fold, seq, &body)?;
        posts.push(FoldPost {
            seq,
            body,
            author_session_id,
            author_name,
            addressed,
        });
    }
    Ok(FoldSnapshot {
        item_id: item.item_id.clone(),
        room_title: room_title(c, &fold)?,
        fold,
        posts,
        omitted_from_seq,
        omitted_through_seq,
        omitted_to_everyone,
        covered_from_seq,
        covered_through_seq,
    })
}

const OMITTED_TO_EVERYONE_CAP: i64 = 20;
const OMITTED_LINE_CHARS: usize = 160;
/// A claim holds the writer, so only this much of a long backlog is searched.
const OMITTED_SEARCH_SPAN: i64 = 200;

/// The text search only finds candidates cheaply, before the costlier rules on
/// what this member may read. The post rules then decide, so an "@all" inside a
/// word or written by a flow doesn't count.
fn omitted_posts_to_everyone(
    c: &Connection,
    fold: &FoldIdentity,
    selection: PostSelection,
    selected: &str,
    omitted_through_seq: i64,
) -> rusqlite::Result<Vec<FoldPost>> {
    let matches = c
        .prepare_cached(
            "SELECT seq FROM room_events INDEXED BY sqlite_autoindex_room_events_1
             WHERE room_id=?1 AND seq>?2 AND seq<=?3 AND kind='post' AND body_json LIKE '%@all%'
             ORDER BY seq DESC LIMIT ?4",
        )?
        .query_map(
            params![
                fold.room_id,
                omitted_through_seq - OMITTED_SEARCH_SPAN,
                omitted_through_seq,
                OMITTED_TO_EVERYONE_CAP
            ],
            |row| row.get(0),
        )?
        .collect::<rusqlite::Result<Vec<i64>>>()?;
    if matches.is_empty() {
        return Ok(Vec::new());
    }
    let candidates = c
        .prepare(&format!(
            "SELECT DISTINCT e.seq,e.body_json,e.author_session_id {}
             AND e.seq IN (SELECT value FROM json_each(?4))
             AND e.seq NOT IN (SELECT value FROM json_each(?3))
             ORDER BY e.seq DESC",
            post_query(selection)
        ))?
        .query_map(
            params![fold.room_id, fold.agent_id, selected, encode(&matches)?],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut posts = Vec::new();
    for (seq, body, author_session_id) in candidates.into_iter().rev() {
        let body: Value = decode(body)?;
        let text = body["text"].as_str().unwrap_or_default();
        if body.get("via_flow").is_some() || !prefrontal_core::rooms::mentions_everyone(text) {
            continue;
        }
        let first = text
            .lines()
            .find(|line| !line.trim().is_empty())
            .unwrap_or("");
        let mut line = first.chars().take(OMITTED_LINE_CHARS).collect::<String>();
        if line.len() < text.trim().len() {
            line.push('…');
        }
        posts.push(FoldPost {
            seq,
            body: serde_json::json!({ "text": line }),
            author_session_id,
            author_name: post_author_name(c, &fold.room_id, seq)?,
            addressed: false,
        });
    }
    Ok(posts)
}

pub(super) fn read_unclaimed(
    tx: &Transaction<'_>,
    item: &InboxItem,
    fold: FoldIdentity,
) -> rusqlite::Result<Option<InboxFoldView>> {
    if !carries_fold(item) {
        return Ok(None);
    }
    let own_digest = item.family == super::adopt_d::ROOM_POST
        && matches!(&item.target, InboxTarget::Head(id) if *id == fold.agent_id);
    let active_digest = own_digest
        && tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM room_members m JOIN inbox_attempt a
               ON a.attempt_id=m.inbox_claimed_attempt_id
               WHERE m.room_id=?1 AND m.agent_id=?2 AND m.inbox_claimed_through_seq>0
                 AND a.phase IN ('claimed','ready','sending'))",
            params![fold.room_id, fold.agent_id],
            |row| row.get(0),
        )?;
    // An item without an attempt waits, or a newer digest of the room replaced it. Both show
    // posts that no digest has delivered yet, so both settle what they show.
    let selection = if active_digest {
        PostSelection::AfterClaim
    } else {
        PostSelection::Free
    };
    let snapshot = snapshot_for(tx, item, fold, selection)?;
    let fold = &snapshot.fold;
    let total = post_count(tx, fold, selection)?;
    let bundled_for_delivery = snapshot.posts.is_empty()
        && active_digest
        && tx.query_row(
            &format!(
                "SELECT EXISTS(SELECT 1 {} AND e.seq=?3)",
                post_query(PostSelection::InClaim)
            ),
            params![fold.room_id, fold.agent_id, fold.generation],
            |row| row.get(0),
        )?;
    let further_unread = total.saturating_sub(snapshot.posts.len());
    if snapshot.posts.is_empty() || !own_digest {
        // Nothing was shown, or the reader isn't the one these posts are for.
    } else if selection == PostSelection::Free && further_unread == 0 {
        // The reply holds everything the digest would have carried, so the
        // room's cursor moves as it does when a digest arrives.
        tx.execute(
            "UPDATE room_members SET inbox_delivered_seq=max(inbox_delivered_seq,?3)
             WHERE room_id=?1 AND agent_id=?2 AND inbox_claimed_attempt_id IS NULL",
            params![fold.room_id, fold.agent_id, snapshot.covered_through_seq],
        )?;
    } else {
        // Settle only the bodies returned by the read. Advancing a cursor would
        // also skip omitted posts and older posts if the digest has to retry.
        let mut mark = tx.prepare_cached(
            "INSERT INTO inbox_fold_post(room_id,agent_id,post_seq,state) VALUES(?1,?2,?3,'delivered')
             ON CONFLICT(room_id,agent_id,post_seq) DO UPDATE SET state='delivered',attempt_id=NULL
             WHERE inbox_fold_post.state='free'",
        )?;
        for post in &snapshot.posts {
            mark.execute(params![fold.room_id, fold.agent_id, post.seq])?;
        }
    }
    Ok(Some(InboxFoldView {
        further_unread,
        snapshot,
        bundled_for_delivery,
    }))
}

pub(super) fn reserve(
    tx: &Transaction<'_>,
    item: &InboxItem,
    attempt: &str,
) -> rusqlite::Result<Option<FoldSnapshot>> {
    let Some(snapshot) = snapshot(tx, item)? else {
        return Ok(None);
    };
    // One interval reserves the entire edition, including summarized history.
    // Its attempt id stops a late receipt from clearing a newer reservation,
    // without allocating one row per unread post.
    tx.execute(
        "UPDATE room_members SET inbox_claimed_attempt_id=?3,inbox_claimed_through_seq=?4
        WHERE room_id=?1 AND agent_id=?2 AND inbox_claimed_attempt_id IS NULL",
        params![
            snapshot.fold.room_id,
            snapshot.fold.agent_id,
            attempt,
            snapshot.covered_through_seq
        ],
    )?;
    Ok(Some(snapshot))
}

pub(super) fn finish(
    tx: &Transaction<'_>,
    item: &InboxItem,
    attempt: &str,
    outcome: &str,
    now: i64,
) -> rusqlite::Result<()> {
    finish_inner(tx, item, attempt, outcome, now, true)
}

pub(super) fn free_stale_snapshot(
    tx: &Transaction<'_>,
    item: &InboxItem,
    attempt: &str,
    now: i64,
) -> rusqlite::Result<()> {
    // The earlier landing settles its posts before deciding whether a remainder exists.
    finish_inner(tx, item, attempt, "free", now, false)
}

fn retire_covered_pending_edition(
    tx: &Transaction<'_>,
    item: &InboxItem,
    now: i64,
) -> rusqlite::Result<()> {
    if item.family != super::adopt_d::ROOM_POST {
        return Ok(());
    }
    let Some(key) = &item.notice.replace_key else {
        return Ok(());
    };
    let (target_kind, target_id) = super::target_parts(&item.target);
    let pending_id: Option<String> = tx
        .prepare_cached(
            "SELECT item_id FROM inbox_item WHERE principal=?1 AND delegated_source=?2
             AND target_kind=?3 AND target_id=?4 AND replace_key=?5 AND state='pending' AND family='room_post'",
        )?
        .query_row(params![item.principal, item.delegated_source, target_kind, target_id, key], |r| r.get(0))
        .optional()?;
    let Some(id) = pending_id else {
        return Ok(());
    };
    if let Some(pending) = super::load_item(tx, &id)? {
        if let Some(reason) = settled_reason(tx, &pending)? {
            super::attempt::retire(tx, &pending, reason, now)?;
        }
    }
    Ok(())
}

fn finish_inner(
    tx: &Transaction<'_>,
    item: &InboxItem,
    attempt: &str,
    outcome: &str,
    now: i64,
    post_remainder: bool,
) -> rusqlite::Result<()> {
    let snapshot: Option<String> = tx.query_row("SELECT fold_snapshot_json FROM inbox_attempt_member WHERE attempt_id=?1 AND item_id=?2",
        params![attempt,item.item_id], |r| r.get(0)).optional()?.flatten();
    let Some(snapshot) = snapshot else {
        return Ok(());
    };
    let snapshot: FoldSnapshot = decode(snapshot)?;
    if snapshot.covered_from_seq > 0 {
        if outcome == "unconfirmed" {
            return Ok(());
        }
        tx.execute("UPDATE room_members SET
            inbox_delivered_seq=CASE WHEN ?5='delivered' THEN max(inbox_delivered_seq,?4) ELSE inbox_delivered_seq END,
            inbox_claimed_through_seq=CASE WHEN inbox_claimed_attempt_id=?3 THEN 0 ELSE inbox_claimed_through_seq END,
            inbox_claimed_attempt_id=CASE WHEN inbox_claimed_attempt_id=?3 THEN NULL ELSE inbox_claimed_attempt_id END
            WHERE room_id=?1 AND agent_id=?2",
            params![snapshot.fold.room_id,snapshot.fold.agent_id,attempt,snapshot.covered_through_seq,outcome])?;
        if outcome != "delivered" {
            return Ok(());
        }
    }
    for post in &snapshot.posts {
        if outcome == "delivered" {
            tx.execute("UPDATE inbox_fold_post SET state='delivered',attempt_id=?4 WHERE room_id=?1 AND agent_id=?2 AND post_seq=?3
                AND state IN ('free','reserved','unconfirmed')", params![snapshot.fold.room_id,snapshot.fold.agent_id,post.seq,attempt])?;
        } else {
            tx.execute("UPDATE inbox_fold_post SET state=?5,attempt_id=CASE WHEN ?5='free' THEN NULL ELSE attempt_id END
                WHERE room_id=?1 AND agent_id=?2 AND post_seq=?3 AND attempt_id=?4 AND state='reserved'",
                params![snapshot.fold.room_id,snapshot.fold.agent_id,post.seq,attempt,outcome])?;
        }
    }
    if outcome == "delivered" {
        let high = snapshot
            .covered_through_seq
            .max(snapshot.posts.last().map_or(0, |post| post.seq));
        tx.execute(
            "UPDATE room_members SET inbox_delivered_seq=max(inbox_delivered_seq,?3)
            WHERE room_id=?1 AND agent_id=?2",
            params![snapshot.fold.room_id, snapshot.fold.agent_id, high],
        )?;
        // Fanout can post a separate edition for an event this snapshot already
        // covers. Settle that pending edition too if no newer posts need it.
        retire_covered_pending_edition(tx, item, now)?;
    }
    if !post_remainder || !has_free(tx, item)? {
        return Ok(());
    }
    let pending: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM inbox_item WHERE state='pending' AND principal=?1 AND delegated_source=?2
        AND target_kind=?3 AND target_id=?4 AND json_extract(source_json,'$.room_fold.room_id')=?5
        AND json_extract(source_json,'$.room_fold.agent_id')=?6)", params![item.principal,item.delegated_source,
        super::target_parts(&item.target).0,super::target_parts(&item.target).1,snapshot.fold.room_id,snapshot.fold.agent_id], |r| r.get(0))?;
    if pending {
        return Ok(());
    }
    let id = mint_id(tx, "inbox-item")?;
    let mut notice = item.notice.clone();
    notice.idempotency_key = id.clone();
    let mut source = item.source.clone();
    let last: i64 = tx.query_row(
        &format!("SELECT max(e.seq) {}", free_post_query()),
        params![snapshot.fold.room_id, snapshot.fold.agent_id],
        |row| row.get(0),
    )?;
    source["room_fold"]["generation"] = Value::from(last);
    source["room_fold"]["first_pending_at_ms"] = Value::from(now);
    if item.family == super::adopt_d::ROOM_POST {
        let urgent: bool = tx.query_row(
            &format!(
                "SELECT coalesce(max(coalesce(json_extract(e.body_json,'$.urgent'),0)),0) {}",
                free_post_query()
            ),
            params![snapshot.fold.room_id, snapshot.fold.agent_id],
            |row| row.get(0),
        )?;
        source["room_fold"]["urgent"] = Value::Bool(urgent);
    }
    let mut dnd_exempt = item.dnd_exempt;
    // A remainder with only ordinary posts must not inherit the exemption of
    // an urgent user post already delivered. An urgent post outside the snapshot
    // keeps its exemption.
    if item.family == super::adopt_d::ROOM_POST && !interrupts_busy(tx, item)? {
        dnd_exempt = false;
        if let Some(fold) = source.get_mut("room_fold").and_then(Value::as_object_mut) {
            fold.remove("urgent_user_mention_seq");
        }
    }
    tx.execute("INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,source_json,dnd_exempt,
         idempotency_key,replace_key,notice_json,attention,deliver_after_ms,expires_at_ms,created_at_ms,runner_next_step)
        SELECT ?2,principal,delegated_source,target_kind,target_id,family,?5,?6,?2,replace_key,?3,attention,
         deliver_after_ms,expires_at_ms,?4,?7 FROM inbox_item WHERE item_id=?1", params![item.item_id,id,encode(&notice)?,now,encode(&source)?,dnd_exempt,
         super::runner_delivery::wakes_next_step(&item.family, &source)])?;
    Ok(())
}
