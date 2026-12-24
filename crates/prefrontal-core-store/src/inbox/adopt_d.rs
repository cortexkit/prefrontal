//! Group (d) of the move to the inbox: room posts, mentions and folds,
//! and room lifecycle notices, plus the upgrade step that adopts the legacy
//! rows they left behind. Seat reminders stay on the legacy intent path: seat
//! sessions have no agent row and the inbox has no target kind for a
//! core-owned session yet.
//!
//! New room posts insert one inbox item per (room, recipient) inside the same
//! transaction that records the post or lifecycle event. The item's snapshot is
//! taken at claim from the room's free unread posts, so a replace still renders
//! every post and a later post or read never changes a claimed payload.
//!
//! Adoption runs once at module start, before the scheduler, and reads only
//! the room work the legacy path left unfinished: a room wake fire with
//! delivered_at or acked_at set, or whose effect settled or was pruned, is
//! done, so it is superseded, never adopted. Every step commits in chunks of
//! [`ADOPTION_CHUNK`] rows, so a large backlog never holds the store's write
//! lock for the whole pass, and a restart part-way resumes where the last
//! commit left off.

use cortexkit_role_agent_inbox::{
    post::{Attention, Content, Notice},
    read::ItemState,
};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::{json, Value};

use super::{
    attempt::{self, AdoptionOutcome, ReturnCause},
    item::{insert_tx, insert_tx_with_encoding},
    load_item, InboxContext, InboxTarget, InboxTemplate,
};
use crate::{AlfonsoCoreStore, CoreStoreError};

pub const ROOM_POST: &str = "room_post";
pub const ROOM_LIFECYCLE: &str = "room_lifecycle";

pub const GROUP_D_FAMILIES: &[&str] = &[ROOM_POST, ROOM_LIFECYCLE];

const ROOM_POST_TEMPLATE_FOLD: &str = "room_post.fold.v1";
const ROOM_LIFECYCLE_TEMPLATE: &str = "room_lifecycle.notice.v1";

/// Rows adopted per write transaction, so a backlog never holds the store's
/// write lock for a whole adoption step.
const ADOPTION_CHUNK: usize = 200;

/// Retire up to `?2` room fires the legacy path already finished. The legacy
/// claim stamps delivered_at and acked_at together and records a sent_pending
/// effect; the send is finished once that effect settles or is pruned after
/// settling. Such a fire is never adopted, and retiring it keeps later boots
/// from reading it again. Fires with no effect row are pruned sends and count
/// as finished too.
pub const ROOM_RETIRE_DELIVERED_SQL: &str =
    "UPDATE wake_fire SET superseded_at=?1 WHERE fire_id IN (
       SELECT f.fire_id FROM wake_fire f
       WHERE f.source_kind='room_post' AND f.superseded_at IS NULL
         AND (f.delivered_at IS NOT NULL OR f.acked_at IS NOT NULL)
         AND NOT EXISTS(SELECT 1 FROM effect_intent e WHERE e.effect_id=f.effect_id
             AND e.status IN ('not_sent','sent_pending','outcome_unknown','waiting_on_run'))
       LIMIT ?2)";

/// The open room fires, one row per adoption unit: undelivered fires of one
/// room grouped together, or every fire one legacy effect claimed together.
pub const ROOM_FIRE_GROUPS_SQL: &str =
    "SELECT agent_id,COALESCE(effect_id, source_key),effect_id FROM wake_fire
    WHERE source_kind='room_post' AND superseded_at IS NULL
    GROUP BY agent_id,COALESCE(effect_id, source_key),effect_id ORDER BY min(created_at)";

/// The open fires of one adoption unit.
pub const ROOM_GROUP_FIRES_SQL: &str = "SELECT input_key,source_key FROM wake_fire
    WHERE agent_id=?1 AND source_kind='room_post' AND superseded_at IS NULL
      AND COALESCE(effect_id, source_key)=?2 ORDER BY created_at,fire_id";

/// Open room folds: a fold generation the legacy path never closed. Each one
/// gets a pending inbox item while it still has free unread posts.
pub const ROOM_OPEN_FOLDS_SQL: &str = "SELECT agent_id,room_id FROM room_members
    WHERE fold_opened_at IS NOT NULL AND agent_id IS NOT NULL
    ORDER BY agent_id,room_id";

/// Room lifecycle intents the legacy path had not finished: unsettled intents
/// with no room fire (claimed room prompts are adopted with their fires

/// above) and no adopted item yet.
pub const ROOM_LIFECYCLE_INTENTS_SQL: &str =
    "SELECT e.effect_id,e.target_session,e.payload_json FROM effect_intent e
    WHERE e.status IN ('sent_pending','outcome_unknown','not_sent','waiting_on_run')
      AND e.effect_id LIKE 'room:%'
      AND NOT EXISTS(SELECT 1 FROM wake_fire f WHERE f.effect_id=e.effect_id
          AND f.source_kind='room_post')
      AND NOT EXISTS(SELECT 1 FROM inbox_item i WHERE i.legacy_effect_id=e.effect_id)
    ORDER BY e.created_at,e.effect_id";

/// A pending fold item for this recipient and room, found through the pending
/// edition index rather than by expanding item payloads.
pub const ROOM_PENDING_EXISTS_SQL: &str =
    "SELECT EXISTS(SELECT 1 FROM inbox_item WHERE principal='core'
    AND delegated_source='room_post' AND target_kind='head' AND target_id=?1
    AND replace_key=?2 AND state='pending')";

fn alarm_conn(
    conn: &Connection,
    kind: &str,
    item_id: Option<&str>,
    now: i64,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO inbox_alarm(attempt_id,item_id,kind,created_at_ms) VALUES(NULL,?1,?2,?3)",
        params![item_id, kind, now],
    )?;
    Ok(())
}

/// Source identity for a room fold item: the fold's room and recipient, the
/// producer generation (a post seq), the wake policy the generic scheduler
/// enforces (room cadence, quiet, cooldown) and the currentness predicate the
/// store rechecks at claim and bytes commit.
fn fold_source(room_id: &str, agent_id: &str, generation: i64, urgent: bool) -> Value {
    json!({
        "room_id": room_id,
        "agent_id": agent_id,
        "room_fold": {"room_id": room_id, "agent_id": agent_id, "generation": generation, "urgent": urgent},
        "wake_policy": {"source_kind": "room_post", "source_key": room_id},
        "currentness": {"kind": "room_fold", "room_id": room_id, "agent_id": agent_id},
    })
}

fn is_live_head(conn: &Connection, agent_id: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL AND {})",
            super::HEAD_ROLE_SQL
        ),
        [agent_id],
        |r| r.get(0),
    )
}

/// The member row for this recipient in this room, if any: the highest post
/// sequence the recipient has acknowledged (read).
fn room_member_state(
    conn: &Connection,
    room_id: &str,
    agent_id: &str,
) -> rusqlite::Result<Option<i64>> {
    conn.query_row(
        "SELECT max(ack_cursor) FROM room_members WHERE room_id=?1 AND agent_id=?2",
        params![room_id, agent_id],
        |r| r.get(0),
    )
}

/// Whether this recipient still has unread posts in this room.
fn has_free_posts(conn: &Connection, room_id: &str, agent_id: &str) -> rusqlite::Result<bool> {
    Ok(min_free_seq(conn, room_id, agent_id)?.is_some())
}

/// Insert one room fold item for (room, recipient). The attention carries the
/// drain's per-obligation wake decision: a post that wakes its recipient is
/// `Wake`, every other post `Ride`, so an unaddressed post never starts an
/// idle head's turn by itself. An urgent user mention bypasses
/// do-not-disturb like direct user input, without becoming a plain
/// user message. If inbox admission refuses the notice, log and count the refusal
/// without failing the room-post transaction.
pub(crate) fn insert_room_fold_conn(
    conn: &Connection,
    room_id: &str,
    agent_id: &str,
    seq: i64,
    now: i64,
    attention: Attention,
    urgent: bool,
    urgent_user_mention: bool,
) -> rusqlite::Result<Option<String>> {
    if !is_live_head(conn, agent_id)? {
        return Ok(None);
    }
    if attention == Attention::Wake || urgent {
        conn.execute(
            "INSERT OR IGNORE INTO inbox_room_mandatory_post(room_id,agent_id,post_seq)
            VALUES(?1,?2,?3)",
            params![room_id, agent_id, seq],
        )?;
    }
    let mut source = fold_source(room_id, agent_id, seq, urgent);
    // Replacing a pending generation must not restart its idle coalescing window.
    let previous_fold: Option<(i64,bool)> = conn.query_row(
        "SELECT coalesce(json_extract(source_json,'$.room_fold.first_pending_at_ms'),created_at_ms),
         coalesce(json_extract(source_json,'$.room_fold.urgent'),0)
         FROM inbox_item WHERE principal='core' AND delegated_source='room_post'
         AND target_kind='head' AND target_id=?1 AND replace_key=?2 AND state='pending'",
         params![agent_id, format!("room_fold:{room_id}:{agent_id}")], |row| Ok((row.get(0)?,row.get(1)?)),
    ).optional()?;
    source["room_fold"]["first_pending_at_ms"] = json!(previous_fold.map_or(now, |p| p.0));
    source["room_fold"]["urgent"] = json!(urgent || previous_fold.is_some_and(|p| p.1));
    // Replacing a pending fold must not lose an earlier urgent user mention.
    // Keep its sequence so a subsequent room read can end the busy exception.
    let previous: Option<i64> = conn
        .query_row(
            "SELECT json_extract(source_json,'$.room_fold.urgent_user_mention_seq') FROM inbox_item
         WHERE principal='core' AND delegated_source='room_post' AND target_kind='head'
         AND target_id=?1 AND replace_key=?2 AND state='pending'",
            params![agent_id, format!("room_fold:{room_id}:{agent_id}")],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    let urgent_seq = previous
        .unwrap_or(0)
        .max(if urgent_user_mention { seq } else { 0 });
    if urgent_seq > 0 {
        source["room_fold"]["urgent_user_mention_seq"] = json!(urgent_seq);
    }
    let context =
        InboxContext::core(ROOM_POST, Attention::Wake).with_source(source, urgent_seq > 0);
    let mut slots = serde_json::Map::new();
    slots.insert("room_id".into(), json!(room_id));
    let mut notice = Notice::new(
        format!("room_fold:{room_id}:{agent_id}:{seq}"),
        Content::template(ROOM_POST_TEMPLATE_FOLD, slots),
        attention,
    );
    notice.replace_key = Some(format!("room_fold:{room_id}:{agent_id}"));
    let catalog = [InboxTemplate {
        id: ROOM_POST_TEMPLATE_FOLD,
        principals: &["core"],
    }];
    let target = InboxTarget::Head(agent_id.to_owned());
    crate::slow_room_write::step(crate::slow_room_write::Step::InboxAdmit);
    match insert_tx_with_encoding(conn, &context, &target, &notice, &catalog, now, None)? {
        Ok((reply, crossed_limit)) => {
            if crossed_limit {
                let _ = alarm_conn(
                    conn,
                    "room_post_pending_over_limit",
                    reply.item_id.as_deref(),
                    now,
                );
            }
            Ok(reply.item_id)
        }
        Err(refusal) => {
            let _ = alarm_conn(
                conn,
                &format!("room_post_refused_{}", refusal.code.as_str()),
                None,
                now,
            );
            Ok(None)
        }
    }
}

/// Reading the urgent user post ends its exemption without exempting newer,
/// unread ordinary posts that share the pending fold.
pub(crate) fn clear_read_urgent_user_mentions_conn(
    conn: &Connection,
    room_id: &str,
    agent_id: &str,
    ack_seq: i64,
) -> rusqlite::Result<()> {
    let rows = conn
        .prepare_cached(
            "SELECT item_id,source_json
             FROM inbox_item WHERE principal='core' AND delegated_source='room_post' AND target_kind='head'
             AND target_id=?1 AND family='room_post' AND state='pending'
             AND json_extract(source_json,'$.room_fold.room_id')=?2
             AND json_extract(source_json,'$.room_fold.urgent_user_mention_seq')<=?3",
        )?
        .query_map(params![agent_id, room_id, ack_seq], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (id, source_json) in rows {
        let mut source: serde_json::Value = super::decode(source_json)?;
        if let Some(fold) = source["room_fold"].as_object_mut() {
            fold.remove("urgent_user_mention_seq");
        }
        conn.execute(
            "UPDATE inbox_item SET dnd_exempt=0,source_json=?2,runner_next_step=?3 WHERE item_id=?1",
            params![id, super::encode(&source)?, super::runner_delivery::wakes_next_step(ROOM_POST, &source)],
        )?;
    }
    Ok(())
}

/// Insert one room lifecycle item for a member. The replace key keeps one
/// pending edition per (room, member); a newer event replaces the older one.
pub(crate) fn insert_lifecycle_conn(
    conn: &Connection,
    room_id: &str,
    agent_id: &str,
    event_seq: i64,
    text: String,
    now: i64,
) -> rusqlite::Result<Option<String>> {
    if !is_live_head(conn, agent_id)? {
        return Ok(None);
    }
    let source = json!({
        "room_id": room_id,
        "agent_id": agent_id,
        "event_seq": event_seq,
        "room_fold": {"room_id": room_id, "agent_id": agent_id, "generation": event_seq},
        "wake_policy": {"source_kind": "room_post", "source_key": room_id},
        "currentness": {"kind": "room_fold", "room_id": room_id, "agent_id": agent_id},
    });
    let context = InboxContext::core(ROOM_LIFECYCLE, Attention::Wake).with_source(source, false);
    let mut slots = serde_json::Map::new();
    slots.insert("text".into(), json!(text));
    slots.insert("room_id".into(), json!(room_id));
    let mut notice = Notice::new(
        format!("room_lifecycle:{room_id}:{event_seq}:{agent_id}"),
        Content::template(ROOM_LIFECYCLE_TEMPLATE, slots),
        Attention::Wake,
    );
    // While the head's data is frozen for a move, the waiting notice belongs to
    // the cut and can't be replaced. An error here would stop every shared room.
    notice.replace_key = Some(if crate::agent_move::frozen(conn, agent_id)? {
        format!("room_lifecycle:{room_id}:{agent_id}:{event_seq}")
    } else {
        format!("room_lifecycle:{room_id}:{agent_id}")
    });
    let catalog = [InboxTemplate {
        id: ROOM_LIFECYCLE_TEMPLATE,
        principals: &["core"],
    }];
    let target = InboxTarget::Head(agent_id.to_owned());
    match insert_tx(conn, &context, &target, &notice, &catalog, now)? {
        Ok(reply) => Ok(reply.item_id),
        Err(refusal) => {
            let _ = alarm_conn(
                conn,
                &format!("room_lifecycle_refused_{}", refusal.code.as_str()),
                None,
                now,
            );
            Ok(None)
        }
    }
}

/// Whether an adopted legacy unit for `effect` already has its inbox item.
fn adopted_effect(tx: &Connection, effect: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM inbox_item WHERE legacy_effect_id=?1)",
        [effect],
        |r| r.get(0),
    )
}

/// Whether a shared claimed intent still carries unmoved fires: those fires
/// belong to another family, so the intent is never superseded here.
fn mixed_with_unmoved(tx: &Connection, effect: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM wake_fire WHERE effect_id=?1 AND source_kind!='room_post' AND superseded_at IS NULL)",
        [effect],
        |r| r.get(0),
    )
}

fn intent_status(
    tx: &Connection,
    effect: &str,
) -> rusqlite::Result<Option<(String, Option<String>)>> {
    tx.query_row(
        "SELECT status, error_code FROM effect_intent WHERE effect_id=?1",
        [effect],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .optional()
}

/// Retire an adoption unit's fires once an item owns its messages, and retire
/// a not-yet-sent legacy effect that only those fires shared.
fn retire_unit(
    tx: &Connection,
    agent: &str,
    key: &str,
    effect: Option<&str>,
    mixed: bool,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE wake_fire SET superseded_at=?3 WHERE agent_id=?1 AND source_kind='room_post'
         AND superseded_at IS NULL AND COALESCE(effect_id, source_key)=?2",
        params![agent, key, now],
    )?;
    if !mixed {
        tx.execute("UPDATE effect_intent SET status='superseded',settled_at=?2 WHERE effect_id=?1 AND status='not_sent'",params![effect,now])?;
    }
    Ok(())
}

/// Adopt one unit of open room fires. Unclaimed fires become one pending fold
/// item and are superseded; anything that may already be in host or plugin
/// custody becomes unconfirmed and keeps the intent for the legacy settlement.
/// A shared intent that still carries unmoved fires is never superseded.
fn adopt_fire_unit(
    tx: &Transaction<'_>,
    agent: &str,
    key: &str,
    effect: Option<&str>,
    now: i64,
    report: &mut super::AdoptionReport,
) -> rusqlite::Result<()> {
    let fires: Vec<(String, String)> = tx
        .prepare(ROOM_GROUP_FIRES_SQL)?
        .query_map(params![agent, key], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    if fires.is_empty() {
        return Ok(());
    }
    if let Some(effect_id) = effect {
        if adopted_effect(tx, effect_id)? {
            return Ok(());
        }
        let status: Option<String> = tx
            .query_row(
                "SELECT status FROM effect_intent WHERE effect_id=?1",
                [effect_id],
                |r| r.get(0),
            )
            .optional()?
            .flatten();
        if !matches!(
            status.as_deref(),
            Some("not_sent" | "sent_pending" | "outcome_unknown" | "waiting_on_run")
        ) {
            // The claiming effect settled, or was pruned after settling: the
            // legacy path finished this unit. The retire pass normally took
            // it; supersede here for a unit that raced it.
            tx.execute("UPDATE wake_fire SET superseded_at=?3 WHERE agent_id=?1 AND source_kind='room_post' AND superseded_at IS NULL AND COALESCE(effect_id, source_key)=?2",params![agent,key,now])?;
            return Ok(());
        }
    }
    let mixed = effect
        .map(|e| mixed_with_unmoved(tx, e))
        .transpose()?
        .unwrap_or(false);
    // A claimed unit whose effect is in flight stays with the effect path:
    // its item is `unconfirmed` and settles when the effect does.
    let status = effect
        .map(|e| intent_status(tx, e))
        .transpose()?
        .flatten()
        .map(|(s, _)| s);
    let custody = effect.is_some() && (mixed || !matches!(status.as_deref(), Some("not_sent")));
    let already_owned = if effect.is_none() {
        let room = fires[0].1.clone();
        let replace_key = format!("room_fold:{room}:{agent}");
        tx.query_row(ROOM_PENDING_EXISTS_SQL, params![agent, replace_key], |r| {
            r.get(0)
        })?
    } else {
        false
    };
    if already_owned {
        // The inbox already owns this unit (record-time insertion); the
        // legacy fire is redundant. Supersede it so it never accumulates,
        // but leave the posts and obligations for history.
        tx.execute(
            "UPDATE wake_fire SET superseded_at=?3 WHERE agent_id=?1 AND source_kind='room_post' AND superseded_at IS NULL AND COALESCE(effect_id, source_key)=?2",
            params![agent, key, now],
        )?;
        return Ok(());
    }
    if !is_live_head(tx, agent)? {
        report.unresolved += 1;
        let _ = alarm_conn(tx, "room_post_parent_not_found", None, now);
        return Ok(());
    }
    // The room and generation come from the first fire; a digest fire carries
    // the room in its source key and the seq after the last colon.
    let room = fires[0].1.clone();
    let seq: i64 = fires[0]
        .0
        .rsplit(':')
        .next()
        .and_then(|v| v.parse().ok())
        .unwrap_or(now);
    let context_source = fold_source(&room, agent, seq, false);
    let context = InboxContext::core(ROOM_POST, Attention::Wake).with_source(context_source, false);
    let context = if custody {
        context.for_legacy_adoption()
    } else {
        context
    };
    let mut slots = serde_json::Map::new();
    slots.insert("room_id".into(), json!(room));
    let mut notice = Notice::new(
        format!("room_fold:{room}:{agent}:{seq}"),
        Content::template(ROOM_POST_TEMPLATE_FOLD, slots),
        Attention::Wake,
    );
    notice.replace_key = Some(format!("room_fold:{room}:{agent}"));
    let catalog = [InboxTemplate {
        id: ROOM_POST_TEMPLATE_FOLD,
        principals: &["core"],
    }];
    let target = InboxTarget::Head(agent.to_owned());
    match insert_tx(tx, &context, &target, &notice, &catalog, now)? {
        Ok(reply) => match (reply.item_id, effect) {
            (Some(item_id), Some(effect_id)) => {
                if custody {
                    tx.execute(
                        "UPDATE inbox_item SET legacy_effect_id=?2 WHERE item_id=?1",
                        params![item_id, effect_id],
                    )?;
                }
                report_adopted(tx, &item_id, effect_id, custody, now)?;
                report.adopted += 1;
            }
            (Some(_), None) => {
                report.adopted += 1;
            }
            _ => {}
        },
        Err(_) => {}
    };
    if !custody {
        retire_unit(tx, agent, key, effect, mixed, now)?;
    }
    Ok(())
}

/// Common post-insert bookkeeping for an adopted unit: unconfirmed custody
/// items wait on their legacy effect, while a definitely unsent legacy
/// effect moves to the inbox at once through the guarded return.
fn report_adopted(
    tx: &Transaction<'_>,
    item_id: &str,
    effect_id: &str,
    custody: bool,
    now: i64,
) -> rusqlite::Result<()> {
    if custody {
        return Ok(());
    }
    tx.execute(
        "UPDATE inbox_item SET legacy_effect_id=?2 WHERE item_id=?1",
        params![item_id, effect_id],
    )?;
    if let Some(item) = load_item(tx, item_id)? {
        attempt::unsent(tx, &item, &ReturnCause::Unblocked, now)?;
    }
    Ok(())
}

/// Adopt one open legacy fold: close its generation and post a pending fold
/// item while it still has free unread posts.
fn adopt_open_fold(
    tx: &Connection,
    agent: &str,
    room: &str,
    now: i64,
    report: &mut super::AdoptionReport,
) -> rusqlite::Result<()> {
    let replace_key = format!("room_fold:{room}:{agent}");
    let pending: bool =
        tx.query_row(ROOM_PENDING_EXISTS_SQL, params![agent, replace_key], |r| {
            r.get(0)
        })?;
    if !pending && has_free_posts(tx, room, agent)? {
        let seq = min_free_seq(tx, room, agent)?.unwrap_or(now);
        if insert_room_fold_conn(tx, room, agent, seq, now, Attention::Wake, false, false)?
            .is_some()
        {
            report.adopted += 1;
        }
    }
    // An adopted fold never composes into a legacy digest again: the inbox
    // snapshot carries its posts from here on.
    tx.execute(
        "UPDATE room_members SET fold_opened_at=NULL,fold_flush_at=NULL,digest_low_seq=NULL,
         digest_high_seq=NULL,digest_folded_seqs=NULL,digest_addressed_count=NULL
         WHERE room_id=?1 AND agent_id=?2 AND fold_opened_at IS NOT NULL",
        params![room, agent],
    )?;
    Ok(())
}

/// The lowest unread post seq for this recipient, if any remain.
fn min_free_seq(tx: &Connection, room_id: &str, agent_id: &str) -> rusqlite::Result<Option<i64>> {
    let Some(ack) = room_member_state(tx, room_id, agent_id)? else {
        return Ok(None);
    };
    let own = crate::room_residence_identity::authored_by_member_sql("e", "m");
    tx.query_row(
        &format!(
            "SELECT min(e.seq) FROM room_events e
         JOIN room_members m ON m.room_id=e.room_id
         WHERE m.room_id=?1 AND m.agent_id=?2 AND e.kind='post' AND e.seq>?3
           AND NOT {own}"
        ),
        params![room_id, agent_id, ack],
        |r| r.get::<_, Option<i64>>(0),
    )
}

/// Adopt one unsettled room lifecycle intent. Seats stay on the legacy path.
fn adopt_lifecycle_intent(
    tx: &Transaction<'_>,
    effect: &str,
    session: Option<&str>,
    payload: &str,
    now: i64,
    report: &mut super::AdoptionReport,
) -> rusqlite::Result<()> {
    let Some(session) = session else {
        report.unresolved += 1;
        return Ok(());
    };
    if adopted_effect(tx, effect)? {
        return Ok(());
    }
    let text = serde_json::from_str::<Value>(payload)
        .ok()
        .and_then(|p| {
            p["parts"]
                .as_array()
                .and_then(|parts| parts.iter().find(|part| part["type"] == "text"))
                .and_then(|part| part["text"].as_str().map(str::to_owned))
        })
        .unwrap_or_else(|| "Room notice. Call rooms.read to catch up.".to_owned());
    // Room lifecycle payloads carry the legacy envelope; the inbox wraps each
    // item itself.
    let text = text
        .strip_prefix("<system-reminder>\n")
        .and_then(|inner| inner.strip_suffix("\n</system-reminder>"))
        .unwrap_or(&text)
        .to_owned();
    let status = intent_status(tx, effect)?.map(|(s, _)| s);
    let mixed = mixed_with_unmoved(tx, effect)?;
    let custody = mixed
        || !matches!(
            status.as_deref(),
            Some("not_sent") | Some("superseded") | Some("terminal") | None
        );
    // Lifecycle: one item per member named by the intent's session.
    let agent = match super::adopt_a::resolve_session_target_tx(tx, None, session)? {
        Ok(InboxTarget::Head(agent)) => agent,
        Ok(InboxTarget::Worker(_)) | Err(_) => {
            let _ = alarm_conn(tx, "room_lifecycle_parent_not_found", None, now);
            report.unresolved += 1;
            return Ok(());
        }
    };
    // The event seq is the second framed component of the room id: the room
    // id itself is framed first, so split the length-prefixed components.
    let mut room_id = String::from("room");
    if let Some(rest) = effect.strip_prefix("room:") {
        let mut parts = rest.split(':');
        if let (Some(len), Some(id)) = (parts.next(), parts.next()) {
            if len.parse::<usize>().ok() == Some(id.len()) {
                room_id = id.to_owned();
            }
        }
    }
    let event_seq: i64 = effect
        .split(':')
        .nth(3)
        .and_then(|v| v.parse().ok())
        .unwrap_or(now);
    let source = json!({
        "room_id": room_id,
        "agent_id": agent,
        "event_seq": event_seq,
        "legacy_unit": effect,
        "legacy_effect_ids": [effect],
        "wake_policy": {"source_kind": "room_post", "source_key": room_id},
        "currentness": {"kind": "room_fold", "room_id": room_id, "agent_id": agent},
    });
    let context = InboxContext::core(ROOM_LIFECYCLE, Attention::Wake).with_source(source, false);
    let context = if custody {
        context.for_legacy_adoption()
    } else {
        context
    };
    let mut slots = serde_json::Map::new();
    slots.insert("text".into(), json!(text));
    let mut notice = Notice::new(
        format!("room_lifecycle:legacy:{effect}"),
        Content::template(ROOM_LIFECYCLE_TEMPLATE, slots),
        Attention::Wake,
    );
    notice.replace_key = Some(format!("room_lifecycle:{room_id}:{agent}"));
    let catalog = [InboxTemplate {
        id: ROOM_LIFECYCLE_TEMPLATE,
        principals: &["core"],
    }];
    let target = InboxTarget::Head(agent.clone());
    match insert_tx(tx, &context, &target, &notice, &catalog, now)? {
        Ok(reply) => {
            if let Some(item_id) = reply.item_id {
                if custody {
                    tx.execute(
                        "UPDATE inbox_item SET legacy_effect_id=?2 WHERE item_id=?1",
                        params![item_id, effect],
                    )?;
                } else {
                    report_adopted(tx, &item_id, effect, custody, now)?;
                }
                if !custody && !mixed {
                    tx.execute(
                        "UPDATE effect_intent SET status='superseded', settled_at=?2 WHERE effect_id=?1 AND status='not_sent'",
                        params![effect, now],
                    )?;
                }
                report.adopted += 1;
            }
        }
        Err(_) => {}
    }
    Ok(())
}

fn legacy_settlement(status: Option<&str>, error_code: Option<&str>) -> AdoptionOutcome {
    use AdoptionOutcome::{Delivered, Other, RetiredWithoutPresentation};
    match (status, error_code) {
        (Some("completed"), _) => Delivered,
        (Some("terminal"), Some("undelivered_reconcile_exhausted")) => Other,
        (Some("superseded") | Some("terminal"), _) => RetiredWithoutPresentation,
        _ => Other,
    }
}

/// Settle group (d) items adopted as unconfirmed from the current row of their
/// legacy intent: delivered becomes landed with notice state named so no notice
/// line names content that was delivered; retired without presentation returns
/// through the guarded return (pending for one inbox delivery, replaced when a
/// newer edition exists, target_terminal for a worker that cannot resume).
pub(crate) fn reconcile_adopted_tx(tx: &Transaction<'_>, now: i64) -> rusqlite::Result<usize> {
    reconcile_adopted_selected_tx(tx, now, None)
}

fn reconcile_adopted_selected_tx(
    tx: &Transaction<'_>,
    now: i64,
    selected: Option<&str>,
) -> rusqlite::Result<usize> {
    let selection = if selected.is_some() {
        "AND i.item_id=?1"
    } else {
        "AND ?1 IS NULL"
    };
    let families = GROUP_D_FAMILIES
        .iter()
        .map(|f| format!("'{f}'"))
        .collect::<Vec<_>>()
        .join(",");
    let rows: Vec<(String, Option<String>, Option<String>)> = tx
        .prepare(&format!(
            "SELECT i.item_id, e.status, e.error_code FROM inbox_item i LEFT JOIN effect_intent e ON e.effect_id=i.legacy_effect_id WHERE i.state='unconfirmed' AND i.legacy_effect_id IS NOT NULL AND i.attempt_id IS NULL AND i.family IN ({families}) {selection} ORDER BY i.insert_seq"
        ))?
        .query_map([selected], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<rusqlite::Result<_>>()?;
    let mut changed = 0;
    for (item_id, status, error_code) in rows {
        let Some(item) = load_item(tx, &item_id)? else {
            continue;
        };
        if item.state != ItemState::Unconfirmed {
            continue;
        }
        match legacy_settlement(status.as_deref(), error_code.as_deref()) {
            AdoptionOutcome::Delivered => {
                tx.execute(
                    "UPDATE inbox_item SET state='landed', landing_kind='body', notice_state='named', notice_attempt_id=NULL, terminal_at_ms=?2 WHERE item_id=?1",
                    params![item_id, now],
                )?;
            }
            AdoptionOutcome::RetiredWithoutPresentation => {
                attempt::unsent(tx, &item, &ReturnCause::Unblocked, now)?;
            }
            AdoptionOutcome::Other => continue,
        }
        changed += 1;
    }
    Ok(changed)
}

impl AlfonsoCoreStore {
    /// One committed write transaction of the room adoption.
    fn room_adoption_tx<T>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let out = f(&tx)?;
            tx.commit()?;
            Ok(out)
        })
    }

    /// Read the rows one adoption step works on, outside any write transaction.
    fn room_adoption_rows<T>(
        &self,
        sql: &str,
        row: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<Vec<T>, CoreStoreError> {
        self.with_conn(|conn| {
            conn.prepare(sql)?
                .query_map([], row)?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
    }

    /// Run `adopt` over `rows` in committed chunks of [`ADOPTION_CHUNK`], so
    /// other writers get the store between chunks. A step that took a second
    /// or more says so, so a slow boot can be traced to its step.
    fn adopt_room_rows<T>(
        &self,
        step: &str,
        rows: &[T],
        started: std::time::Instant,
        report: &mut super::AdoptionReport,
        adopt: impl Fn(&Transaction<'_>, &T, &mut super::AdoptionReport) -> rusqlite::Result<()>,
    ) -> Result<(), CoreStoreError> {
        for chunk in rows.chunks(ADOPTION_CHUNK) {
            *report = self.with_conn(|conn| {
                let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
                let mut chunk_report = report.clone();
                for row in chunk {
                    adopt(&tx, row, &mut chunk_report)?;
                }
                tx.commit()?;
                Ok(chunk_report)
            })?;
        }
        let elapsed = started.elapsed();
        if elapsed >= std::time::Duration::from_secs(1) {
            eprintln!(
                "[inbox] room adoption step {step} took {} ms over {} row(s)",
                elapsed.as_millis(),
                rows.len()
            );
        }
        Ok(())
    }

    /// Upgrade all durable group-(d) sources before the scheduler starts. Only
    /// sources the legacy path left unfinished are read, each through an
    /// index, and every step commits in chunks. Every step is idempotent, so
    /// a restart part-way resumes where the last commit left off.
    pub fn inbox_adopt_group_d(&self, now: i64) -> Result<super::AdoptionReport, CoreStoreError> {
        let mut report = super::AdoptionReport::default();
        // Finished sends first, so no later step reads them again.
        loop {
            let retired = self.room_adoption_tx(|tx| {
                tx.execute(
                    ROOM_RETIRE_DELIVERED_SQL,
                    params![now, ADOPTION_CHUNK as i64],
                )
            })?;
            if retired < ADOPTION_CHUNK {
                break;
            }
        }
        let started = std::time::Instant::now();
        let groups = self.room_adoption_rows(ROOM_FIRE_GROUPS_SQL, |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<String>>(2)?,
            ))
        })?;
        self.adopt_room_rows(
            "fire_units",
            &groups,
            started,
            &mut report,
            |tx, (agent, key, effect), report| {
                adopt_fire_unit(tx, agent, key, effect.as_deref(), now, report)
            },
        )?;
        let started = std::time::Instant::now();
        let folds = self.room_adoption_rows(ROOM_OPEN_FOLDS_SQL, |r| Ok((r.get(0)?, r.get(1)?)))?;
        self.adopt_room_rows(
            "open_folds",
            &folds,
            started,
            &mut report,
            |tx, (agent, room): &(String, String), report| {
                adopt_open_fold(tx, agent, room, now, report)
            },
        )?;
        let started = std::time::Instant::now();
        let intents = self.room_adoption_rows(ROOM_LIFECYCLE_INTENTS_SQL, |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?;
        self.adopt_room_rows(
            "lifecycle_intents",
            &intents,
            started,
            &mut report,
            |tx, (effect, session, payload): &(String, Option<String>, String), report| {
                adopt_lifecycle_intent(tx, effect, session.as_deref(), payload, now, report)
            },
        )?;
        self.room_adoption_tx(|tx| reconcile_adopted_tx(tx, now).map(|_| ()))?;
        Ok(report)
    }

    /// Settle adopted group-(d) items whose legacy intent settled since adoption.
    pub fn inbox_reconcile_adopted_group_d(&self, now: i64) -> Result<usize, CoreStoreError> {
        self.reconcile_adopted_items(
            "reconcile_adopted_d",
            GROUP_D_FAMILIES,
            |_, status, error| legacy_settlement(status, error),
            |tx, id, now| reconcile_adopted_selected_tx(tx, now, Some(id)),
            now,
        )
    }
}
