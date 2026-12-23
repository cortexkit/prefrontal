//! Phone-owned message identities and their durable outbox acceptance receipts.
use rusqlite::params;
use serde_json::Value;
use std::collections::HashSet;
use std::time::{Duration, Instant};

use crate::retention_writer_budget::{apply_prefix, WRITE_BUDGET};
use crate::{AlfonsoCoreStore, CoreStoreError};

pub const PHONE_MESSAGE_RETENTION_MS: i64 = 48 * 60 * 60 * 1000;
const PHONE_MESSAGE_TURN_CLOCK_ALLOWANCE_MS: i64 = 2_000;
// Text matching is only a fallback for missing host receipts. After a day,
// stop guessing from later pages with repeated text, but keep the acceptance
// receipt and allow explicit plugin/landing confirmations to link it.
const PHONE_MESSAGE_LINK_TTL_MS: i64 = 24 * 60 * 60 * 1000;

// Separate probes let each ownership identity use its partial index. The casts
// preserve the phone columns' TEXT comparison affinity, including numeric JSON.
const PHONE_MESSAGE_DUE: &str = "created_at < ?1
    AND NOT EXISTS(SELECT 1 FROM inbox_item i JOIN inbox_receipt r ON r.item_id=i.item_id
        WHERE i.principal='user' AND i.delegated_source='user_message'
        AND CAST(json_extract(i.source_json,'$.key') AS TEXT)=phone_message.effect_id)
    AND NOT EXISTS(SELECT 1 FROM inbox_item i JOIN inbox_receipt r ON r.item_id=i.item_id
        WHERE i.principal='user' AND i.delegated_source='user_message'
        AND CAST(json_extract(i.source_json,'$.session') AS TEXT)=phone_message.session
        AND CAST(json_extract(i.source_json,'$.client_message_id') AS TEXT)=phone_message.client_message_id)";

fn phone_retention_candidates_sql() -> String {
    format!(
        "SELECT rowid FROM phone_message WHERE {PHONE_MESSAGE_DUE}
         ORDER BY created_at LIMIT 128"
    )
}

#[cfg(test)]
std::thread_local! {
    static PHONE_MESSAGE_LINK_WRITE_TRANSACTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn phone_message_link_write_transaction_count() -> usize {
    PHONE_MESSAGE_LINK_WRITE_TRANSACTIONS.with(std::cell::Cell::get)
}

#[cfg(test)]
fn note_phone_message_link_write_transaction() {
    PHONE_MESSAGE_LINK_WRITE_TRANSACTIONS.with(|count| count.set(count.get() + 1));
}

/// A transcript user turn that may be the host landing of an accepted phone message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PhoneMessageTranscriptTurn {
    pub message_id: String,
    pub created_at_ms: i64,
    pub ordinal: Option<i64>,
    pub text: String,
}

/// The text a transcript turn must repeat to be linked to this phone message.
/// A message with no text (a photo sent alone) is never linked by text: any other
/// empty-text turn, such as a photo sent from the desktop, would match it.
fn text_from_effect_payload(payload_json: &str) -> Option<String> {
    let payload = serde_json::from_str::<Value>(payload_json).ok()?;
    let parts = payload.get("parts")?.as_array()?;
    let text = parts
        .iter()
        .filter(|part| part.get("type").and_then(Value::as_str) == Some("text"))
        .filter_map(|part| part.get("text").and_then(Value::as_str))
        .collect::<String>();
    (!text.trim().is_empty()).then_some(text)
}

struct PendingPhoneMessageLink {
    client_message_id: String,
    created_at: i64,
    text: Option<String>,
}

// User-message intake and recovery of phone messages missing an inbox item
// both serialize keys as strings.
// Unary + removes effect_id's TEXT affinity so SQLite can seek the JSON-key
// expression index instead of scanning inbox_item for each pending message.
const PHONE_MESSAGE_LINK_SELECT: &str = "SELECT p.client_message_id,p.created_at,CASE WHEN e.body_cleared=1 OR a.body_cleared=1 THEN NULL ELSE COALESCE(e.payload_json,
    CASE WHEN a.sending_at_ms IS NOT NULL THEN json_object('parts',json_array(json_object('type','text','text',CAST(a.bytes AS TEXT)))) END)
    END
    FROM phone_message p LEFT JOIN effect_intent e ON e.effect_id=p.effect_id
    LEFT JOIN inbox_item i ON i.family='user_message' AND json_extract(i.source_json,'$.key')=+p.effect_id
    LEFT JOIN inbox_attempt a ON a.attempt_id=i.attempt_id";

fn pending_phone_message_link(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<PendingPhoneMessageLink> {
    let payload_json = row.get::<_, Option<String>>(2)?;
    // A cleared body supplies no transcript text proof;
    // retained message/receipt ids still answer already-linked turns.
    Ok(PendingPhoneMessageLink {
        client_message_id: row.get(0)?,
        created_at: row.get(1)?,
        text: payload_json.as_deref().and_then(text_from_effect_payload),
    })
}

fn phone_message_link_state_sql() -> String {
    format!(
        "{PHONE_MESSAGE_LINK_SELECT}
        WHERE p.session=?1 AND p.host_message_id IS NULL AND p.transcript_link_expired_at_ms IS NULL
        ORDER BY p.created_at,p.rowid"
    )
}

fn phone_message_link_state(
    conn: &rusqlite::Connection,
    session: &str,
) -> rusqlite::Result<(Vec<PendingPhoneMessageLink>, HashSet<String>)> {
    let pending = conn
        .prepare(&phone_message_link_state_sql())?
        .query_map([session], pending_phone_message_link)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if pending.is_empty() {
        return Ok((pending, HashSet::new()));
    }
    let linked_ids = conn
        .prepare("SELECT host_message_id FROM phone_message WHERE session=?1 AND host_message_id IS NOT NULL")?
        .query_map([session], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<HashSet<_>>>()?;
    Ok((pending, linked_ids))
}

fn apply_phone_message_links(
    tx: &rusqlite::Transaction<'_>,
    session: &str,
    matches: &[(String, String)],
    expired: &[&str],
    turns: &[PhoneMessageTranscriptTurn],
    now: i64,
) -> rusqlite::Result<usize> {
    let mut candidate = tx.prepare(&format!(
        "{PHONE_MESSAGE_LINK_SELECT}
        WHERE p.session=?1 AND p.client_message_id=?2 AND p.host_message_id IS NULL
          AND p.transcript_link_expired_at_ms IS NULL"
    ))?;
    let mut linked =
        tx.prepare("SELECT 1 FROM phone_message WHERE session=?1 AND host_message_id=?2")?;
    let mut matched = 0;
    for (client_message_id, message_id) in matches {
        if linked.exists(params![session, message_id])? {
            continue;
        }
        let pending = candidate
            .query_map(
                params![session, client_message_id],
                pending_phone_message_link,
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        // A body may have been cleared, or a receipt may have linked the row,
        // since the read. Revalidate only the selected pair, not session history.
        if !turns.iter().any(|turn| {
            turn.message_id == *message_id
                && !matching_phone_message_turns(
                    &pending,
                    &HashSet::new(),
                    std::slice::from_ref(turn),
                )
                .is_empty()
        }) {
            continue;
        }
        matched += tx.execute(
            "UPDATE phone_message SET host_message_id=?3 WHERE session=?1 AND client_message_id=?2 AND host_message_id IS NULL AND transcript_link_expired_at_ms IS NULL",
            params![session, client_message_id, message_id],
        )?;
    }
    for client_message_id in expired {
        tx.execute(
            "UPDATE phone_message SET transcript_link_expired_at_ms=?3
             WHERE session=?1 AND client_message_id=?2 AND host_message_id IS NULL
               AND transcript_link_expired_at_ms IS NULL AND created_at < ?4",
            params![
                session,
                client_message_id,
                now,
                now.saturating_sub(PHONE_MESSAGE_LINK_TTL_MS)
            ],
        )?;
    }
    Ok(matched)
}

fn matching_phone_message_turns(
    pending: &[PendingPhoneMessageLink],
    linked_ids: &HashSet<String>,
    turns: &[PhoneMessageTranscriptTurn],
) -> Vec<(String, String)> {
    let mut available_ids = linked_ids.clone();
    let mut ordered_turns = turns.iter().enumerate().collect::<Vec<_>>();
    ordered_turns.sort_by_key(|(index, turn)| {
        (turn.created_at_ms, turn.ordinal.unwrap_or(i64::MAX), *index)
    });
    let mut matches = Vec::new();
    for phone_message in pending {
        let Some(text) = phone_message.text.as_ref() else {
            continue;
        };
        let oldest_allowed_turn_at = phone_message
            .created_at
            .saturating_sub(PHONE_MESSAGE_TURN_CLOCK_ALLOWANCE_MS);
        let Some((_, turn)) = ordered_turns.iter().find(|(_, turn)| {
            !available_ids.contains(&turn.message_id)
                && turn.created_at_ms >= oldest_allowed_turn_at
                && turn.text == *text
        }) else {
            continue;
        };
        available_ids.insert(turn.message_id.clone());
        matches.push((
            phone_message.client_message_id.clone(),
            turn.message_id.clone(),
        ));
    }
    matches
}

impl AlfonsoCoreStore {
    pub fn phone_message_turn_ids(
        &self,
        session: &str,
    ) -> Result<std::collections::HashMap<String, String>, CoreStoreError> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare("SELECT host_message_id,client_message_id FROM phone_message WHERE session=?1 AND host_message_id IS NOT NULL")?;
            let rows = stmt.query_map([session], |r| Ok((r.get(0)?, r.get(1)?)))?.collect();
            rows
        })
    }

    /// Match pending phone messages against visible host user turns and persist each match once.
    /// The effect payload retains the exact text submitted for delivery, before attachment parts.
    pub fn link_pending_phone_messages_to_transcript(
        &self,
        session: &str,
        turns: &[PhoneMessageTranscriptTurn],
    ) -> Result<usize, CoreStoreError> {
        let (pending, linked_ids) =
            self.with_read(|conn| phone_message_link_state(conn, session))?;
        let matches = matching_phone_message_turns(&pending, &linked_ids, turns);
        let now = crate::now_ms();
        // Give an old row one last chance on the visible page before retiring
        // its heuristic link. This does not expire or retry inbox delivery.
        let expired = pending
            .iter()
            .filter(|pending| {
                pending.created_at < now.saturating_sub(PHONE_MESSAGE_LINK_TTL_MS)
                    && !matches
                        .iter()
                        .any(|(id, _)| *id == pending.client_message_id)
            })
            .map(|pending| pending.client_message_id.as_str())
            .collect::<Vec<_>>();
        if matches.is_empty() && expired.is_empty() {
            return Ok(0);
        }

        self.with_conn(|conn| {
            #[cfg(test)]
            note_phone_message_link_write_transaction();
            let tx = rusqlite::Transaction::new_unchecked(
                conn,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            let matched = apply_phone_message_links(&tx, session, &matches, &expired, turns, now)?;
            tx.commit()?;
            Ok(matched)
        })
    }

    /// Keep replay metadata while the inbox acceptance receipt still owns the
    /// logical message, even when it waits longer than the legacy 48-hour window.
    pub fn prune_phone_messages(&self, now: i64) -> Result<usize, CoreStoreError> {
        self.prune_phone_messages_with_budget(now, WRITE_BUDGET)
    }

    fn prune_phone_messages_with_budget(
        &self,
        now: i64,
        budget: Duration,
    ) -> Result<usize, CoreStoreError> {
        let cutoff = now.saturating_sub(PHONE_MESSAGE_RETENTION_MS);
        let candidates: Vec<i64> = self.with_read(|conn| {
            conn.prepare_cached(&phone_retention_candidates_sql())?
                .query_map([cutoff], |row| row.get(0))?
                .collect()
        })?;
        if candidates.is_empty() {
            return Ok(0);
        }
        self.with_conn(|conn| {
            let deadline = Instant::now() + budget;
            let tx = conn.unchecked_transaction()?;
            let (changed, _) = {
                let mut delete = tx.prepare_cached(&format!(
                    "DELETE FROM phone_message WHERE rowid=?2 AND {PHONE_MESSAGE_DUE}"
                ))?;
                apply_prefix(&candidates, deadline, |id| {
                    delete.execute(params![cutoff, id])
                })?
            };
            tx.commit()?;
            Ok(changed)
        })
    }
}

pub(crate) fn record_result_landing(
    conn: &rusqlite::Connection,
    effect_id: &str,
    result_json: &str,
) -> rusqlite::Result<()> {
    if let Ok(result) = serde_json::from_str::<Value>(result_json) {
        if let Some(id) = result
            .get("messageId")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
        {
            record_landing(conn, effect_id, id)?;
        }
    }
    Ok(())
}

pub(crate) fn record_landing(
    conn: &rusqlite::Connection,
    effect_id: &str,
    message_id: &str,
) -> rusqlite::Result<()> {
    conn.execute("UPDATE phone_message SET host_message_id=?2 WHERE host_message_id IS NULL AND (effect_id=?1
        OR effect_id IN (SELECT json_extract(i.source_json,'$.key') FROM inbox_item i
            JOIN inbox_attempt_member m ON m.item_id=i.item_id
            WHERE m.attempt_id=?1 AND m.kept=1 AND i.family='user_message'))", params![effect_id, message_id])?;
    Ok(())
}

#[cfg(test)]
mod tests;
