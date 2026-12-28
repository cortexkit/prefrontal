//! Peer inbox admission, landing and recovery of queued and direct deliveries.

use super::{item::insert_tx, AdoptionReport, InboxContext, InboxTarget, InboxTemplate};
use crate::{AlfonsoCoreStore, CoreStoreError};
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::{json, Value};

pub const PEER_MESSAGE: &str = "peer_message";
pub const PEER_TEMPLATES: [&str; 3] = [
    "peer_message.low.v1",
    "peer_message.medium.v1",
    "peer_message.high.v1",
];
pub const PEER_TTL_MS: i64 = 48 * 60 * 60 * 1000;

pub(crate) fn current(conn: &Connection, agent: &str, ids: &[String]) -> rusqlite::Result<bool> {
    let live: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL)",
        [agent],
        |r| r.get(0),
    )?;
    if !live {
        return Ok(false);
    }
    for id in ids {
        let discarded: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM peer_messages WHERE id=?1 AND recipient_agent_id=?2 AND discarded_at IS NOT NULL)",params![id,agent],|r|r.get(0))?;
        if discarded {
            return Ok(false);
        }
    }
    Ok(true)
}

fn recipient(conn: &Connection, agent: &str) -> rusqlite::Result<InboxTarget> {
    let session: Option<String> = conn
        .query_row(
            "SELECT COALESCE(json_extract(residence_address_json,'$.session'),json_extract(residence_address_json,'$.lineage')) FROM agent WHERE agent_id=?1",
            [agent],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    if let Some(session) = session {
        if let Ok(target @ InboxTarget::Worker(_)) =
            super::resolve_session_target_tx(conn, None, &session)?
        {
            return Ok(target);
        }
    }
    Ok(InboxTarget::Head(agent.into()))
}

/// The oldest peer item that carries message `?2` for recipient `?1`. The
/// `inbox_peer_message` table is kept by triggers on `inbox_item`, so this is
/// one primary-key seek however many peer items exist.
pub const PEER_EXISTING_SQL: &str = "SELECT item_id FROM inbox_peer_message
    WHERE recipient_agent_id=?1 AND message_id=?2 ORDER BY insert_seq LIMIT 1";

fn existing(conn: &Connection, agent: &str, id: &str) -> rusqlite::Result<Option<String>> {
    conn.query_row(PEER_EXISTING_SQL, params![agent, id], |r| r.get(0))
        .optional()
}

pub(super) fn settle_pulled_peer_deliveries<'a>(
    tx: &Transaction<'_>,
    agent: &str,
    ids: impl IntoIterator<Item = &'a str>,
    now: i64,
) -> rusqlite::Result<()> {
    let mut settle = tx.prepare_cached(
        "UPDATE agent_delivery SET state='accepted_delivered',accepted_disposition='delivered'
         WHERE agent_id=?1 AND delivery_id=?2 AND state='accepted_queued' AND bounced_at_ms IS NULL
           AND EXISTS(SELECT 1 FROM peer_messages WHERE id=?2 AND recipient_agent_id=?1
                      AND discarded_at IS NULL)",
    )?;
    let mut stamp = tx.prepare_cached(
        "UPDATE peer_messages SET delivered_at=?3
         WHERE id=?2 AND recipient_agent_id=?1 AND discarded_at IS NULL AND delivered_at IS NULL
           AND EXISTS(SELECT 1 FROM agent_delivery WHERE agent_id=?1 AND delivery_id=?2
                      AND state='accepted_delivered' AND bounced_at_ms IS NULL)",
    )?;
    for id in ids {
        settle.execute(params![agent, id])?;
        stamp.execute(params![agent, id, now])?;
    }
    Ok(())
}

pub(crate) fn record_peer_wake_reads(
    tx: &Transaction<'_>,
    agent: &str,
    ids: &[&str],
    now: i64,
) -> rusqlite::Result<()> {
    // The recipient already saw the body, even if there is no wake to retire.
    settle_pulled_peer_deliveries(tx, agent, ids.iter().copied(), now)?;
    // A legacy item can carry several messages in a single stored notice. It
    // cannot lose one body without rewriting the notice and its message links.
    let mut stmt = tx.prepare_cached(
        "SELECT i.* FROM inbox_peer_message l JOIN inbox_item i USING (item_id)
         JOIN peer_messages p ON p.id=l.message_id
         LEFT JOIN inbox_attempt a ON a.attempt_id=i.attempt_id
         WHERE l.recipient_agent_id=?1 AND l.message_id=?2 AND p.discarded_at IS NULL
           AND i.family='peer_message' AND json_array_length(i.source_json, '$.message_ids')=1
           AND ((i.state='pending' AND i.attempt_id IS NULL)
             OR (i.state='in_flight' AND a.adapter=?3 AND a.delivery_mode=?4
               AND a.phase='sending' AND a.body_cleared=0 AND a.peer_read_retract_after_ms IS NOT NULL))",
    )?;
    for id in ids {
        let items = stmt
            .query_map(
                params![
                    agent,
                    id,
                    super::RUNNER_HEAD_ADAPTER,
                    super::RUNNER_HEAD_QUEUE
                ],
                super::item::row_to_item,
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for item in items {
            if let Some(attempt) = &item.attempt_id {
                // The scheduler, not the read path, checks whether the runner
                // still holds this send and can retract it.
                tx.execute(
                    "UPDATE inbox_attempt_member SET peer_read_at_ms=?3
                     WHERE attempt_id=?1 AND item_id=?2 AND kept=1 AND peer_read_at_ms IS NULL",
                    params![attempt, item.item_id, now],
                )?;
            } else {
                super::attempt::retire_quietly(tx, &item, "read_in_peer_inbox", now)?;
            }
        }
    }
    Ok(())
}

pub(crate) fn insert_unit(
    conn: &Connection,
    agent: &str,
    key: &str,
    principal: &str,
    messages: Vec<Value>,
    created: i64,
    delivery_expiry: Option<i64>,
    now: i64,
) -> rusqlite::Result<Option<String>> {
    let ids: Vec<String> = messages
        .iter()
        .filter_map(|m| m["pmid"].as_str().map(str::to_owned))
        .collect();
    if let Some(id) = ids
        .first()
        .map(|id| existing(conn, agent, id))
        .transpose()?
        .flatten()
    {
        return Ok(Some(id));
    }
    let urgency = if messages.iter().any(|m| m["urgency"] == "high") {
        "high"
    } else if messages.iter().all(|m| m["urgency"] == "low") {
        "low"
    } else {
        "medium"
    };
    let template = match urgency {
        "low" => PEER_TEMPLATES[0],
        "high" => PEER_TEMPLATES[2],
        _ => PEER_TEMPLATES[1],
    };
    let full_text = messages
        .iter()
        .map(|m| {
            format!(
                "{} ({}):\n{}",
                m["sender"].as_str().unwrap_or("external sender"),
                m["pmid"].as_str().unwrap_or(""),
                m["body"].as_str().unwrap_or("")
            )
        })
        .collect::<Vec<_>>()
        .join("\n\n");
    let source = json!({"recipient_agent_id":agent,"message_ids":ids,"urgency":urgency,"full_text":full_text,
        "sent_at_ms":created,"wake_policy":{"source_kind":"peer_message","source_key":principal},
        "currentness":{"kind":"peer","recipient_agent_id":agent,"message_ids":ids}});
    let context = InboxContext::peer(principal, source);
    let mut slots = serde_json::Map::new();
    slots.insert("messages".into(), json!(messages));
    let mut notice = Notice::new(
        format!("peer_message:{key}"),
        Content::template(template, slots),
        Attention::Wake,
    );
    let target = recipient(conn, agent)?;
    let mut expiry = delivery_expiry.unwrap_or_else(|| created.saturating_add(PEER_TTL_MS));
    if delivery_expiry.is_some() && created < now {
        if let Some(start) = super::dnd::expiry_paused_since(conn, &target, true)? {
            let paused_from = start.max(created);
            if expiry > paused_from && now > paused_from {
                // The inbox clock starts at admission. Credit the already-paused
                // time here; ending the hold gives the inbox the rest back.
                expiry = expiry.saturating_add(now.saturating_sub(paused_from));
            }
        }
    }
    notice.expires_at_ms = Some(expiry.max(0) as u64);
    // The inbox read action exposes full bodies; carry excerpts in the notice.
    while cortexkit_role_agent_inbox::post::check_notice_len(&notice).is_err() {
        let Content::Template(content) = &mut notice.content else {
            unreachable!()
        };
        let messages = content
            .template
            .slots
            .get_mut("messages")
            .and_then(Value::as_array_mut)
            .expect("peer messages are an array");
        let largest = messages
            .iter()
            .enumerate()
            .filter_map(|(i, m)| {
                m["body"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(|s| (i, s.len()))
            })
            .max_by_key(|(_, len)| *len);
        if let Some((index, len)) = largest {
            let message = &mut messages[index];
            let body = message["body"].as_str().unwrap();
            let mut end = len / 2;
            while !body.is_char_boundary(end) {
                end -= 1;
            }
            let prefix = body[..end].to_owned();
            let original = message["body_bytes"].as_u64().unwrap_or(len as u64);
            message["body"] = json!(prefix);
            message["body_bytes"] = json!(original);
            message["truncated"] = json!(true);
        } else {
            *messages = vec![
                json!({"sender":"Peer inbox","pmid":"","body":"Read this item with inbox action read for the full peer messages.","urgency":urgency,"one_way":true}),
            ];
            break;
        }
    }
    // Urgency is readiness policy, never a delivery timestamp. In particular a
    // low message can leave early when quiet, or at the one-hour bound while busy.
    let catalog = [InboxTemplate {
        id: template,
        principals: &[principal],
    }];
    match insert_tx(conn, &context, &target, &notice, &catalog, now)? {
        Ok(reply) => Ok(reply.item_id),
        Err(error) => {
            tracing::error!(
                agent,
                key,
                code = error.code.as_str(),
                "peer inbox admission refused"
            );
            Err(rusqlite::Error::ToSqlConversionFailure(Box::new(
                std::io::Error::other(error.message),
            )))
        }
    }
}

/// The accepted peer row and the inbox item commit in the same transaction.
/// A replay of the bus announcement finds the same item, not another wake.
pub(crate) fn record_delivery_conn(
    conn: &Connection,
    agent: &str,
    delivery: &str,
    now: i64,
) -> rusqlite::Result<Option<String>> {
    if let Some(id) = existing(conn, agent, delivery)? {
        return Ok(Some(id));
    }
    let row=conn.query_row(concat!("SELECT canonical_body_bytes,urgency,sender_agent_id,queued_at_ms,expires_at_ms FROM agent_delivery
        WHERE agent_id=?1 AND delivery_id=?2 AND state='accepted_queued' AND bounced_at_ms IS NULL
        AND NOT ", crate::peer_messages::ended_by_restore!("agent_delivery", receipt), "
        AND NOT EXISTS(SELECT 1 FROM bus_quarantine q JOIN bus_outbox b USING(msg_id) WHERE b.family='peer' AND b.object_key=?1 AND b.object_key2=?2)"),params![agent,delivery],|r|Ok((r.get::<_,Vec<u8>>(0)?,r.get::<_,String>(1)?,r.get::<_,Option<String>>(2)?,r.get::<_,Option<i64>>(3)?,r.get::<_,Option<i64>>(4)?))).optional()?;
    let Some((bytes, urgency, sender, created, expiry)) = row else {
        return Ok(None);
    };
    let body: Value = serde_json::from_slice(&bytes).map_err(|_| rusqlite::Error::InvalidQuery)?;
    let text = if body["kind"] == "peer_message" {
        body["content"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| body.to_string())
    } else {
        body.to_string()
    };
    let message = json!({"pmid":delivery,"sender":body["from_agent"].as_str().unwrap_or("external sender"),"body":text,
        "urgency":if urgency=="normal" {"medium"} else {&urgency},"one_way":body["one_way"].as_bool().unwrap_or(false)});
    // Use the sender identity recorded by the registry as the inbox principal,
    // or external-peer when none was recorded. Never use the display name.
    insert_unit(
        conn,
        agent,
        delivery,
        sender.as_deref().unwrap_or("external-peer"),
        vec![message],
        created.unwrap_or(now),
        expiry,
        now,
    )
}

pub(crate) fn settle_landed_conn(conn: &Connection, item: &str, now: i64) -> rusqlite::Result<()> {
    let source: Option<String>=conn.query_row("SELECT source_json FROM inbox_item WHERE item_id=?1 AND family='peer_message' AND state='landed'",[item],|r|r.get(0)).optional()?;
    let Some(source) = source else { return Ok(()) };
    let source: Value = serde_json::from_str(&source).map_err(|_| rusqlite::Error::InvalidQuery)?;
    let agent = source["recipient_agent_id"].as_str().unwrap_or("");
    let rendition: Option<(String,String)> = conn.query_row(
        "SELECT i.notice_json,a.delivery_mode FROM inbox_item i JOIN inbox_attempt a ON a.attempt_id=i.attempt_id
         WHERE i.item_id=?1 AND i.landing_kind='body'",[item],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let full_ids = if let Some((notice, mode)) = rendition {
        let notice: Value =
            serde_json::from_str(&notice).map_err(|_| rusqlite::Error::InvalidQuery)?;
        notice["content"]["template"]["slots"]["messages"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|message| {
                let body =
                    cortexkit_role_agent_inbox::neutralize::neutralize(message["body"].as_str()?);
                let busy = matches!(mode.as_str(), "steer" | "steer_idle_start")
                    && message["urgency"] != "high";
                let full = message["truncated"] != true
                    && if busy {
                        body.split_whitespace()
                            .collect::<Vec<_>>()
                            .join(" ")
                            .chars()
                            .count()
                            <= 160
                    } else {
                        body.len() <= 4096
                    };
                full.then(|| message["pmid"].as_str().map(str::to_owned))
                    .flatten()
            })
            .collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    for id in source["message_ids"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
    {
        conn.execute("UPDATE agent_delivery SET state='accepted_delivered',accepted_disposition='delivered' WHERE agent_id=?1 AND delivery_id=?2 AND state='accepted_queued'",params![agent,id])?;
        conn.execute("UPDATE peer_messages SET delivered_at=COALESCE(delivered_at,?3) WHERE id=?2 AND recipient_agent_id=?1",params![agent,id,now])?;
        // Only a positive receipt for the full body is a read. A summary or
        // busy preview remains unread even though delivery itself is settled.
        if full_ids.iter().any(|full| full == id) {
            conn.execute("UPDATE peer_messages SET read_at=COALESCE(read_at,?3) WHERE id=?2 AND recipient_agent_id=?1",params![agent,id,now])?;
        }
    }
    Ok(())
}

/// Rows (fires, fire groups or messages) adopted per write transaction, so a
/// large backlog never holds the store's write lock for the whole pass.
const ADOPTION_CHUNK: usize = 200;

/// Unread, undelivered peer messages without a previous wake-fire delivery.
pub const PEER_DIRECT_SQL: &str = concat!(
    "SELECT p.id,p.recipient_agent_id,p.sender_agent_id,p.from_name,p.body,p.urgency,p.one_way,p.created_at
     FROM peer_messages p
     WHERE p.delivered_at IS NULL AND p.discarded_at IS NULL AND p.read_at IS NULL
       AND NOT ",
    crate::peer_messages::ended_by_restore!("p"),
    "
       AND p.recipient_agent_id IS NOT NULL
       AND NOT EXISTS(SELECT 1 FROM wake_fire f WHERE f.agent_id=p.recipient_agent_id
           AND f.source_kind='peer_message' AND f.input_key=p.id
           AND (f.delivered_at IS NOT NULL OR f.acked_at IS NOT NULL))
     ORDER BY p.created_at,p.id"
);

/// Accepted peer deliveries still queued. The repeated `state IN` term names
/// the partial index `idx_agent_delivery_recovery` exactly: SQLite only uses
/// a partial index whose WHERE terms appear in the query.
pub const PEER_QUEUED_SQL: &str = concat!(
    "SELECT agent_id,delivery_id FROM agent_delivery
    WHERE state='accepted_queued' AND bounced_at_ms IS NULL
      AND state IN ('prepared','accepted_queued') AND NOT ",
    crate::peer_messages::ended_by_restore!("agent_delivery", receipt),
    "
    ORDER BY queued_at_ms,committed_order"
);

fn peer_adoption_rows<T>(
    conn: &Connection,
    sql: &str,
    source: &str,
    decode: impl Fn(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> rusqlite::Result<Vec<T>> {
    let mut statement = conn.prepare(sql)?;
    let mut rows = statement.query([])?;
    let mut units = Vec::new();
    while let Some(row) = rows.next()? {
        match decode(row) {
            Ok(unit) => units.push(unit),
            Err(error) => {
                let key = row.get::<_, String>(0).unwrap_or_default();
                tracing::warn!(source, key, %error, "skipping invalid peer adoption row");
            }
        }
    }
    Ok(units)
}

pub(crate) fn try_admit_peer_unit<T: Default>(
    tx: &Connection,
    agent: &str,
    key: &str,
    adopt: impl FnOnce() -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    // Admission may write before it fails. Roll back those writes without
    // undoing other deliveries or the settlement that created a return.
    tx.execute_batch("SAVEPOINT peer_adoption_unit")?;
    match adopt() {
        Ok(adopted) => {
            tx.execute_batch("RELEASE peer_adoption_unit")?;
            Ok(adopted)
        }
        Err(error) => {
            // A storage fault is not a refusal of one delivery. Fail the
            // outer transaction rather than committing over a broken store.
            if let rusqlite::Error::SqliteFailure(code, detail) = &error {
                let row_error = matches!(
                    code.code,
                    rusqlite::ErrorCode::ConstraintViolation
                        | rusqlite::ErrorCode::TypeMismatch
                        | rusqlite::ErrorCode::TooBig
                ) || detail.as_deref() == Some("malformed JSON");
                if !row_error {
                    return Err(error);
                }
            }
            tx.execute_batch("ROLLBACK TO peer_adoption_unit; RELEASE peer_adoption_unit")?;
            tracing::warn!(agent, key, %error, "deferred peer inbox admission");
            Ok(T::default())
        }
    }
}

impl AlfonsoCoreStore {
    /// One committed write transaction of the peer adoption.
    fn peer_adoption_tx<T>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            let out = f(&tx)?;
            tx.commit_input()?;
            Ok(out)
        })
    }

    /// Recover unread or queued peer messages before delivery starts.
    pub fn inbox_adopt_group_c(&self, now: i64) -> Result<AdoptionReport, CoreStoreError> {
        let mut report = AdoptionReport::default();
        let direct = self.with_conn(|conn| {
            peer_adoption_rows(conn, PEER_DIRECT_SQL, "peer_messages", |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?,
                    r.get::<_, bool>(6)?,
                    r.get::<_, i64>(7)?,
                ))
            })
        })?;
        for chunk in direct.chunks(ADOPTION_CHUNK) {
            report.adopted += self.peer_adoption_tx(|tx| {
                let mut adopted = 0;
                for (id, agent, sender, name, body, urgency, one_way, created) in chunk {
                    if existing(tx, agent, id)?.is_some() {
                        continue;
                    }
                    // Retention can discard the source between selection and
                    // this write batch, removing the link we just checked.
                    let still_undiscarded: bool = tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM peer_messages
                         WHERE id=?1 AND recipient_agent_id=?2 AND discarded_at IS NULL)",
                        params![id, agent],
                        |r| r.get(0),
                    )?;
                    if !still_undiscarded {
                        continue;
                    }
                    adopted += try_admit_peer_unit(tx, agent, id, || {
                        insert_unit(
                            tx,
                            agent,
                            id,
                            sender.as_deref().unwrap_or("external-peer"),
                            vec![json!({"pmid":id,"sender":name,"body":body,"urgency":urgency,"one_way":one_way})],
                            *created,
                            None,
                            now,
                        )
                        .map(|id| usize::from(id.is_some()))
                    })?;
                }
                Ok(adopted)
            })?;
        }
        let queued = self.with_conn(|conn| {
            peer_adoption_rows(conn, PEER_QUEUED_SQL, "agent_delivery", |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
        })?;
        for chunk in queued.chunks(ADOPTION_CHUNK) {
            report.adopted += self.peer_adoption_tx(|tx| {
                let mut adopted = 0;
                for (agent, id) in chunk {
                    if existing(tx, agent, id)?.is_none() {
                        adopted += try_admit_peer_unit(tx, agent, id, || {
                            record_delivery_conn(tx, agent, id, now)
                                .map(|id| usize::from(id.is_some()))
                        })?;
                    }
                }
                Ok(adopted)
            })?;
        }
        self.peer_adoption_tx(|tx| super::reconcile_adopted_legacy_tx(tx, now))?;
        Ok(report)
    }
}
