//! Storage for Auth-mode phone pushes: per-phone receipts with their retry
//! schedule, the sender keys each phone acknowledged, and the per-record
//! `eventAtMs` stamps that keep every push for one ask or elicitation strictly
//! increasing.

use super::*;
use std::collections::BTreeMap;

/// The first retry of a phone waits this long after its failed receipt.
pub const PUSH_RETRY_BASE_MS: i64 = 30_000;
/// Each consecutive failure doubles the wait, up to this cap.
pub const PUSH_RETRY_CAP_MS: i64 = 15 * 60_000;

/// Lookup failures have a finite budget; other retry policies remain unchanged.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PushRetryPolicy {
    #[default]
    Status,
    LookupFailed,
}

/// A receipt the durable redispatch retries: the vault could not seal for the
/// phone, or the hosted route said the submit may be retried. A phone that
/// acknowledged no sender key, or only keys that are no longer served, must
/// register again, not poll the retry queue.
pub fn is_retryable_push_status(status: &str) -> bool {
    !NEEDS_REGISTRATION.contains(&status)
        && (status.starts_with("seal_unavailable") || status.starts_with("retryable:"))
}

/// Seal failures that only the phone registering again can end.
const NEEDS_REGISTRATION: [&str; 2] = [
    "seal_unavailable:sender_key_unacknowledged",
    "seal_unavailable:no_acknowledged_sender_key",
];

/// The wait before retrying a phone after `attempts` consecutive retryable
/// receipts for the same delivery: 30 s, doubling, capped at 15 minutes.
pub fn push_retry_backoff_ms(attempts: i64) -> i64 {
    let doublings = attempts.saturating_sub(1).clamp(0, 30) as u32;
    PUSH_RETRY_BASE_MS
        .saturating_mul(1_i64 << doublings)
        .min(PUSH_RETRY_CAP_MS)
}

/// One phone whose newest receipt for a keyed delivery is retryable and whose
/// backoff has elapsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DuePushRedispatch {
    /// The ask id, or the elicitation id for a tool-permission card.
    pub record_id: String,
    pub delivery_key: String,
    /// The receipt key of the phone route (see `AskPushDelivery::device`).
    pub device: String,
    pub device_fingerprint: String,
    pub lookup_retry: bool,
}

/// How long a phone must be missing from complete lists of the paired phones
/// before what is noted for it is deleted. Such a list also leaves out a phone
/// that is only held back for a while, for instance until the account confirms
/// it after a restore, and forgetting that one would leave it without pushes
/// until its app connects again.
pub const PUSH_PHONE_FORGET_MS: i64 = 30 * 24 * 60 * 60_000;

/// What a list of the paired phones changes for one noted phone.
enum PhonePresence {
    Back,
    Missing,
    Gone,
}

/// The noted phones for which this list changes something.
fn push_phone_changes(
    conn: &Connection,
    listed: &[&str],
    complete: bool,
    now: i64,
) -> rusqlite::Result<Vec<(String, PhonePresence)>> {
    let mut statement = conn.prepare(
        "SELECT DISTINCT a.phone_fingerprint, m.missing_since_ms
         FROM push_sender_key_ack AS a
         LEFT JOIN push_phone_absence AS m USING (phone_fingerprint)",
    )?;
    let mut rows = statement.query([])?;
    let mut changes = Vec::new();
    while let Some(row) = rows.next()? {
        let phone: String = row.get(0)?;
        let missing_since: Option<i64> = row.get(1)?;
        let presence = match missing_since {
            Some(_) if listed.contains(&phone.as_str()) => PhonePresence::Back,
            _ if listed.contains(&phone.as_str()) || !complete => continue,
            None => PhonePresence::Missing,
            Some(since) if now.saturating_sub(since) >= PUSH_PHONE_FORGET_MS => PhonePresence::Gone,
            Some(_) => continue,
        };
        changes.push((phone, presence));
    }
    Ok(changes)
}

/// What one phone acknowledged, and whether it counts as missing.
fn read_push_phone(
    conn: &Connection,
    phone_fingerprint: &str,
) -> rusqlite::Result<(PushPhoneAck, bool)> {
    let mut statement = conn.prepare(
        "SELECT a.key_id, k.seal_key, m.missing_since_ms IS NOT NULL, a.secret_id
         FROM push_sender_key_ack AS a
         LEFT JOIN push_phone_seal_key AS k USING (phone_fingerprint)
         LEFT JOIN push_phone_absence AS m USING (phone_fingerprint)
         WHERE a.phone_fingerprint=?1 ORDER BY a.key_id",
    )?;
    let mut rows = statement.query([phone_fingerprint])?;
    let mut noted = PushPhoneAck::default();
    let mut missing = false;
    while let Some(row) = rows.next()? {
        let key_id: String = row.get(0)?;
        if let Some(secret_id) = row.get(3)? {
            noted.secret_ids.insert(key_id.clone(), secret_id);
        }
        noted.key_ids.push(key_id);
        noted.seal_key = row.get(1)?;
        missing = row.get(2)?;
    }
    Ok((noted, missing))
}

fn delete_push_phone(conn: &Connection, phone_fingerprint: &str) -> rusqlite::Result<()> {
    for sql in [
        "DELETE FROM push_sender_key_ack WHERE phone_fingerprint=?1",
        "DELETE FROM push_phone_seal_key WHERE phone_fingerprint=?1",
        "DELETE FROM push_phone_absence WHERE phone_fingerprint=?1",
    ] {
        conn.execute(sql, [phone_fingerprint])?;
    }
    Ok(())
}

/// What one phone stated in its last acknowledgement.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PushPhoneAck {
    /// The sender key ids the phone holds, sorted. Empty means the phone never
    /// acknowledged a key.
    pub key_ids: Vec<String>,
    /// The public sealing key the phone named, 64 lowercase hex characters.
    pub seal_key: Option<String>,
    /// The ids of the secrets the phone holds, by the id of the sender key each
    /// one belongs to: 16 lowercase hex characters. Only keys in `key_ids`.
    pub secret_ids: BTreeMap<String, String>,
}

/// A pending ask within the recovery window whose current round still needs
/// its first push attempt.
pub struct MissingAskPush {
    pub ask: AskRequest,
    pub revision: i64,
    pub round: i64,
    pub event_at_ms: i64,
}

/// How far back first-send recovery looks, by the ask's first `asked_at`. Nobody
/// was told about such a question, so a day offline must not end its alert, as
/// with a permission card. A week bounds the search, and an open question that
/// waited longer is found in the app.
pub const MISSING_ASK_PUSH_WINDOW_MS: i64 = 7 * 24 * 60 * 60_000;

/// Pending user asks with no push attempt in the current round. In the first
/// round, any receipt counts, including legacy unkeyed receipts. For a follow-up,
/// only delivery keys ending in the current round count; receipts from earlier
/// rounds and unkeyed settlement pushes do not. In-place edits do not push, so
/// a receipt from any revision in the current round counts, even `no_device`.
///
/// `?1` is the 60-second age cutoff and `?2` the seven-day window start. The
/// window is checked twice: on `asked_at`, which is the actual rule, and on
/// the indexed `COALESCE(updated_at, asked_at)`, which lets the index seek
/// skip older rows. An update is stamped after the first ask, so the indexed
/// bound normally rejects nothing the `asked_at` bound admits; if a clock ran
/// backwards it errs toward not re-sending.
const MISSING_ASK_PUSH_SQL: &str = "SELECT a.*,
    COALESCE(a.updated_at, a.asked_at) AS push_event_at
    FROM ask_requests AS a INDEXED BY ask_requests_missing_push_due
    WHERE a.recipient_kind='user' AND a.answered_at IS NULL
      AND a.canceled_at IS NULL AND a.auto_proceeded_at IS NULL
      AND COALESCE(a.updated_at, a.asked_at) < ?1
      AND COALESCE(a.updated_at, a.asked_at) > ?2
      AND COALESCE(a.escalated_at, a.asked_at) > ?2
      AND NOT EXISTS (SELECT 1 FROM ask_previous_outcome o
          WHERE o.request_id=a.request_id AND o.revision=a.revision)
      AND NOT EXISTS (
        SELECT 1 FROM ask_push_delivery AS p WHERE p.ask_id=a.request_id
          AND (COALESCE(a.form_round, 1) = 1 OR
            substr(p.delivery_key, length(a.request_id) + 1)
                GLOB (':revision:*:round:' || a.form_round)))
    ORDER BY COALESCE(a.updated_at, a.asked_at)";

// Keep in step with `is_retryable_push_status`.
const RETRYABLE_STATUS_SQL: &str =
    "(apns_status NOT IN ('seal_unavailable:sender_key_unacknowledged',
        'seal_unavailable:no_acknowledged_sender_key')
    AND (apns_status LIKE 'seal_unavailable%' OR apns_status LIKE 'retryable:%'))";

const DUE_PUSH_REDISPATCHES_SQL: &str =
    "SELECT ask_id, delivery_key, device, device_fingerprint, retry_expires_at, rowid
     FROM ask_push_delivery INDEXED BY ask_push_delivery_retry_due
     WHERE retry_due_at IS NOT NULL AND retry_due_at <= ?1
       AND delivery_key IS NOT NULL AND device_fingerprint IS NOT NULL
     ORDER BY retry_due_at";

/// Insert one receipt. For a phone's keyed delivery, a newer receipt replaces
/// any earlier retry schedule for that phone and key. Status-based retries count
/// retryable receipts; lookup retries count every attempt and expire 15 minutes
/// after the first, with at most four attempts in total.
fn record_push_receipt_conn(
    tx: &rusqlite::Transaction<'_>,
    row: &AskPushDelivery,
    delivery_key: Option<&str>,
    retry_policy: PushRetryPolicy,
) -> rusqlite::Result<()> {
    let mut retry_due_at = None;
    let mut retry_expires_at = None;
    // Alert banners are retried; retractions and settlement pushes are not.
    if let (Some(_), Some(key), "delivery" | "notice" | "notice_summary") = (
        row.device_fingerprint.as_deref(),
        delivery_key,
        row.kind.as_str(),
    ) {
        tx.execute(
            "UPDATE ask_push_delivery SET retry_due_at=NULL
             WHERE ask_id=?1 AND delivery_key=?2 AND device=?3 AND retry_due_at IS NOT NULL",
            params![row.ask_id, key, row.device],
        )?;
        if retry_policy == PushRetryPolicy::LookupFailed {
            let (earlier, first, saved_expiry): (i64, Option<i64>, Option<i64>) = tx.query_row(
                "SELECT COUNT(*), MIN(sent_at), MAX(retry_expires_at) FROM ask_push_delivery
                 WHERE ask_id=?1 AND delivery_key=?2 AND device=?3",
                params![row.ask_id, key, row.device],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?;
            let expires_at = saved_expiry
                .unwrap_or_else(|| first.unwrap_or(row.sent_at).saturating_add(15 * 60_000));
            retry_expires_at = Some(expires_at);
            let next = row
                .sent_at
                .saturating_add(push_retry_backoff_ms(earlier + 1));
            if earlier + 1 < 4 && next < expires_at {
                retry_due_at = Some(next);
            }
        } else if is_retryable_push_status(&row.apns_status) {
            let earlier: i64 = tx.query_row(
                &format!(
                    "SELECT COUNT(*) FROM ask_push_delivery
                     WHERE ask_id=?1 AND delivery_key=?2 AND device=?3 AND {RETRYABLE_STATUS_SQL}"
                ),
                params![row.ask_id, key, row.device],
                |row| row.get(0),
            )?;
            let mut delay = push_retry_backoff_ms(earlier.saturating_add(1));
            if matches!(row.kind.as_str(), "notice" | "notice_summary") {
                if let Some(reply) = row.apns_status.strip_prefix("retryable:") {
                    // The sender honors a hosted route's cooldown in memory.
                    // Persist it too, so the receipt's due time is sendable both
                    // before and after a restart (vault failures have no cooldown).
                    let hosted_delay = serde_json::from_str::<serde_json::Value>(reply)
                        .ok()
                        .and_then(|v| v["retry_after_ms"].as_i64())
                        .unwrap_or(60_000)
                        .max(60_000);
                    delay = delay.max(hosted_delay);
                }
            }
            retry_due_at = Some(row.sent_at.saturating_add(delay));
        }
    }
    tx.execute(
        "INSERT INTO ask_push_delivery
           (ask_id, device, sent_at, kind, apns_status, delivery_key,
             device_fingerprint, device_name, retry_due_at, retry_expires_at)
          VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            row.ask_id,
            row.device,
            row.sent_at,
            row.kind,
            row.apns_status,
            delivery_key,
            row.device_fingerprint,
            row.device_name,
            retry_due_at,
            retry_expires_at
        ],
    )?;
    Ok(())
}

/// Delete the push bookkeeping of one record: every per-phone receipt, the
/// event stamp, and the presence decision recorded under `presence_kind`.
/// Asks are keyed by request id; a single notice push by `notice-{id}`.
/// Retention calls this in the transaction that deletes the record itself:
/// nothing reads these rows once their record is gone, and nothing else
/// deletes them.
pub(crate) fn delete_push_records_conn(
    conn: &Connection,
    record_id: &str,
    presence_kind: &str,
) -> rusqlite::Result<()> {
    conn.prepare_cached("DELETE FROM ask_push_delivery WHERE ask_id=?1")?
        .execute([record_id])?;
    conn.prepare_cached("DELETE FROM push_event_stamp WHERE record_id=?1")?
        .execute([record_id])?;
    conn.prepare_cached("DELETE FROM push_presence_delivery WHERE kind=?1 AND item_id=?2")?
        .execute(params![presence_kind, record_id])?;
    Ok(())
}

impl AlfonsoCoreStore {
    /// Fetch open state and delivery identity together; a follow-up can reopen
    /// the same question ID under a different key.
    pub fn open_ask_push_identity(
        &self,
        id: &str,
    ) -> Result<Option<(i64, i64, i64)>, AskStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT revision, COALESCE(form_round,1), MAX(COALESCE(updated_at,asked_at),asked_at)
                 FROM ask_requests a
                 WHERE request_id=?1 AND recipient_kind='user' AND answered_at IS NULL
                  AND canceled_at IS NULL AND auto_proceeded_at IS NULL
                  AND NOT EXISTS (SELECT 1 FROM ask_previous_outcome o
                      WHERE o.request_id=a.request_id AND o.revision=a.revision)",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
        })
        .map_err(err)
    }

    /// First-send recovery stops at any receipt for the delivery. Publish all
    /// phones' results together so it can't miss a phone that needs a retry.
    pub fn record_push_receipts<'a>(
        &self,
        delivery_key: Option<&str>,
        receipts: impl IntoIterator<Item = (&'a AskPushDelivery, PushRetryPolicy)>,
    ) -> Result<(), AskStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            for (row, policy) in receipts {
                record_push_receipt_conn(&tx, row, delivery_key, policy)?;
            }
            tx.commit()
        })
        .map_err(err)
    }

    /// Refuse receipt inserts for the rest of a disposable test store's life.
    #[cfg(feature = "fault-seams")]
    pub fn fail_ask_push_receipt_writes_for_test(&self) -> Result<(), AskStoreError> {
        self.with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER fail_push_receipt BEFORE INSERT ON ask_push_delivery
             BEGIN SELECT RAISE(ABORT, 'receipt write unavailable'); END",
            )
        })
        .map_err(err)
    }

    /// Find asks whose current round has no push attempt: pending, last changed
    /// more than 60 s before `now`, and first asked within the last seven days.
    /// Alert eligibility belongs to the push planner, so low-urgency opt-outs
    /// are filtered by the caller.
    pub fn missing_ask_pushes(&self, now: i64) -> Result<Vec<MissingAskPush>, AskStoreError> {
        self.with_read(|conn| {
            let mut statement = conn.prepare(MISSING_ASK_PUSH_SQL)?;
            let rows = statement
                .query_map(
                    [
                        now.saturating_sub(60_000),
                        now.saturating_sub(MISSING_ASK_PUSH_WINDOW_MS),
                    ],
                    |row| {
                        Ok(MissingAskPush {
                            ask: row_to_ask(row)?,
                            revision: row.get("revision")?,
                            round: row.get::<_, Option<i64>>("form_round")?.unwrap_or(1),
                            event_at_ms: row.get("push_event_at")?,
                        })
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    /// Every push receipt recorded for one ask or elicitation, oldest first.
    pub fn ask_push_receipts(
        &self,
        record_id: &str,
    ) -> Result<Vec<AskPushDelivery>, AskStoreError> {
        self.with_read(|conn| {
            let mut statement = conn.prepare(
                "SELECT ask_id, device, sent_at, kind, apns_status, device_fingerprint, device_name
                 FROM ask_push_delivery WHERE ask_id=?1 ORDER BY sent_at, rowid",
            )?;
            let rows = statement
                .query_map(params![record_id], |row| {
                    Ok(AskPushDelivery {
                        ask_id: row.get(0)?,
                        device: row.get(1)?,
                        sent_at: row.get(2)?,
                        kind: row.get(3)?,
                        apns_status: row.get(4)?,
                        device_fingerprint: row.get(5)?,
                        device_name: row.get(6)?,
                    })
                })?
                .collect::<Result<_, _>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    /// Accepted delivery receipt times (`sent_at`, oldest first) per phone
    /// fingerprint for the given cards, across every round of each card.
    /// Only receipts with a recorded phone fingerprint and an accepted (or
    /// possibly-sent) status count: retractions and failed submits never rang
    /// a phone. A multi-route phone's `device` values can differ per route,
    /// so receipts are grouped by `device_fingerprint`.
    pub fn accepted_delivery_times_for_cards(
        &self,
        card_ids: &[String],
    ) -> Result<std::collections::HashMap<String, Vec<i64>>, AskStoreError> {
        let mut by_phone: std::collections::HashMap<String, Vec<i64>> =
            std::collections::HashMap::new();
        if card_ids.is_empty() {
            return Ok(by_phone);
        }
        let placeholders = vec!["?"; card_ids.len()].join(", ");
        let sql = format!(
            "SELECT device_fingerprint, sent_at FROM ask_push_delivery
             WHERE ask_id IN ({placeholders}) AND kind='delivery'
               AND device_fingerprint IS NOT NULL
               AND (apns_status LIKE '200%' OR apns_status LIKE 'may_have_been_sent:%')
             ORDER BY sent_at, rowid"
        );
        let rows: Vec<(String, i64)> = self
            .with_read(|conn| {
                let mut statement = conn.prepare(&sql)?;
                let rows = statement
                    .query_map(rusqlite::params_from_iter(card_ids.iter()), |row| {
                        Ok((row.get(0)?, row.get(1)?))
                    })?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(err)?;
        for (phone, sent_at) in rows {
            by_phone.entry(phone).or_default().push(sent_at);
        }
        Ok(by_phone)
    }

    /// Phones due for a push retry at `now`, oldest first. With nothing due
    /// this reads only the retry index and writes nothing.
    pub fn due_push_redispatches(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<Vec<DuePushRedispatch>, AskStoreError> {
        self.scan_due_push_redispatches(now, limit, |_, _| {})
    }

    /// Retire a bounded batch of elapsed lookup schedules encountered by the
    /// normal due scan. They never use up a send slot or require a second scan.
    pub fn prepare_push_redispatches(
        &self,
        now: i64,
        wall_now: i64,
        limit: usize,
    ) -> Result<Vec<DuePushRedispatch>, AskStoreError> {
        let cutoff = now.min(wall_now);
        let mut expired = Vec::new();
        let due = self.scan_due_push_redispatches(now, limit, |id, deadline| {
            if expired.len() < limit && deadline <= cutoff {
                expired.push(id);
            }
        })?;
        if !expired.is_empty() {
            self.with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                {
                    let mut clear = tx.prepare_cached(
                        "UPDATE ask_push_delivery SET retry_due_at=NULL
                        WHERE rowid=?1 AND retry_due_at<=?2 AND retry_expires_at<=?2",
                    )?;
                    for id in expired {
                        clear.execute(params![id, cutoff])?;
                    }
                }
                tx.commit()
            })
            .map_err(err)?;
        }
        Ok(due)
    }

    fn scan_due_push_redispatches(
        &self,
        now: i64,
        limit: usize,
        mut expired: impl FnMut(i64, i64),
    ) -> Result<Vec<DuePushRedispatch>, AskStoreError> {
        self.with_read(|conn| {
            let mut statement = conn.prepare(DUE_PUSH_REDISPATCHES_SQL)?;
            let mut rows = statement.query([now])?;
            let mut due = Vec::new();
            while due.len() < limit {
                let Some(row) = rows.next()? else {
                    break;
                };
                let deadline: Option<i64> = row.get(4)?;
                if let Some(deadline) = deadline.filter(|deadline| *deadline <= now) {
                    expired(row.get(5)?, deadline);
                    continue;
                }
                due.push(DuePushRedispatch {
                    record_id: row.get(0)?,
                    delivery_key: row.get(1)?,
                    device: row.get(2)?,
                    device_fingerprint: row.get(3)?,
                    lookup_retry: deadline.is_some(),
                });
            }
            Ok(due)
        })
        .map_err(err)
    }

    /// Postpone a due retry held by desktop presence without recording another
    /// attempt. Move its expiry by the same amount so the next cadence tick
    /// still has time to pick it up. Leave a schedule that a concurrent send
    /// replaced alone.
    pub fn defer_push_redispatch(
        &self,
        record_id: &str,
        delivery_key: &str,
        device: &str,
        now: i64,
        next_due_at: i64,
    ) -> Result<(), AskStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE ask_push_delivery
                 SET retry_due_at=?5,
                     retry_expires_at=CAST(retry_expires_at + (?5 - retry_due_at) AS INTEGER)
                 WHERE ask_id=?1 AND delivery_key=?2 AND device=?3 AND retry_due_at <= ?4
                   AND (retry_expires_at IS NULL OR retry_expires_at > ?4)",
                params![record_id, delivery_key, device, now, next_due_at],
            )?;
            Ok(())
        })
        .map_err(err)
    }

    /// Keep a due retry of a phone that couldn't be tried, and look again after a
    /// pause. The pause is the time since the last attempt, at least 30 seconds
    /// and at most 15 minutes, so it doubles like that of other retries. As with
    /// [`Self::defer_push_redispatch`], this isn't an attempt, so an expiry moves
    /// along.
    pub fn pause_push_redispatch(
        &self,
        record_id: &str,
        delivery_key: &str,
        device: &str,
        now: i64,
    ) -> Result<(), AskStoreError> {
        let attempted_at = self
            .with_read(|conn| {
                conn.query_row(
                    "SELECT MAX(sent_at) FROM ask_push_delivery
                     WHERE ask_id=?1 AND delivery_key=?2 AND device=?3 AND retry_due_at <= ?4",
                    params![record_id, delivery_key, device, now],
                    |row| row.get::<_, Option<i64>>(0),
                )
            })
            .map_err(err)?;
        let Some(attempted_at) = attempted_at else {
            return Ok(());
        };
        let pause = now
            .saturating_sub(attempted_at)
            .clamp(PUSH_RETRY_BASE_MS, PUSH_RETRY_CAP_MS);
        self.defer_push_redispatch(
            record_id,
            delivery_key,
            device,
            now,
            now.saturating_add(pause),
        )
    }

    /// Stop retrying a delivery: for one phone route when `device` is given
    /// (the phone left the roster), or for every phone once the record settled.
    pub fn clear_push_redispatch(
        &self,
        record_id: &str,
        delivery_key: &str,
        device: Option<&str>,
    ) -> Result<(), AskStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE ask_push_delivery SET retry_due_at=NULL
                 WHERE ask_id=?1 AND delivery_key=?2 AND (?3 IS NULL OR device=?3)
                   AND retry_due_at IS NOT NULL",
                params![record_id, delivery_key, device],
            )?;
            Ok(())
        })
        .map_err(err)
    }

    /// Replace everything noted for one phone with what it states now: without
    /// a `seal_key`, an earlier one is deleted, and so is a secret's id that
    /// `secret_ids` doesn't name again. The write is committed before
    /// this returns. An app repeats its acknowledgement each time it comes to the
    /// front, so an unchanged one doesn't write to the database. A phone that
    /// acknowledges is paired, so it no longer counts as missing.
    pub fn replace_push_sender_key_acks(
        &self,
        phone_fingerprint: &str,
        key_ids: &[String],
        seal_key: Option<&str>,
        secret_ids: &BTreeMap<String, String>,
        now: i64,
    ) -> Result<(), AskStoreError> {
        let wanted: std::collections::BTreeSet<_> = key_ids.iter().collect();
        let (noted, missing) = self
            .with_read(|conn| read_push_phone(conn, phone_fingerprint))
            .map_err(err)?;
        if !missing
            && noted.key_ids.iter().eq(wanted)
            && noted.seal_key.as_deref() == seal_key
            && noted.secret_ids == *secret_ids
        {
            return Ok(());
        }
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            delete_push_phone(&tx, phone_fingerprint)?;
            for key_id in key_ids {
                tx.execute(
                    "INSERT OR IGNORE INTO push_sender_key_ack
                       (phone_fingerprint, key_id, acknowledged_at, secret_id)
                     VALUES (?1, ?2, ?3, ?4)",
                    params![phone_fingerprint, key_id, now, secret_ids.get(key_id)],
                )?;
            }
            if let Some(seal_key) = seal_key {
                tx.execute(
                    "INSERT INTO push_phone_seal_key (phone_fingerprint, seal_key, noted_at)
                     VALUES (?1, ?2, ?3)",
                    params![phone_fingerprint, seal_key, now],
                )?;
            }
            tx.commit()
        })
        .map_err(err)
    }

    /// What one phone last acknowledged. One statement reads all of it, so a
    /// concurrent acknowledgement is seen whole or not at all.
    pub fn push_phone_ack(&self, phone_fingerprint: &str) -> Result<PushPhoneAck, AskStoreError> {
        self.with_read(|conn| read_push_phone(conn, phone_fingerprint))
            .map(|(noted, _)| noted)
            .map_err(err)
    }

    /// Every phone that acknowledged a key, with what it last acknowledged.
    pub fn noted_push_phones(&self) -> Result<Vec<(String, PushPhoneAck)>, AskStoreError> {
        self.with_read(|conn| {
            let phones = conn
                .prepare(
                    "SELECT DISTINCT phone_fingerprint FROM push_sender_key_ack
                     ORDER BY phone_fingerprint",
                )?
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            phones
                .into_iter()
                .map(|phone| {
                    let (noted, _) = read_push_phone(conn, &phone)?;
                    Ok((phone, noted))
                })
                .collect()
        })
        .map_err(err)
    }

    /// Forget the secret's id noted for one phone and key, if it is still
    /// `secret_id`. The phone may have named a newer one since the caller read
    /// it, and that one stays. Returns whether something was forgotten.
    pub fn forget_push_secret_id(
        &self,
        phone_fingerprint: &str,
        key_id: &str,
        secret_id: &str,
    ) -> Result<bool, AskStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE push_sender_key_ack SET secret_id=NULL
                 WHERE phone_fingerprint=?1 AND key_id=?2 AND secret_id=?3",
                params![phone_fingerprint, key_id, secret_id],
            )
        })
        .map(|changed| changed > 0)
        .map_err(err)
    }

    /// Take in a list of the paired phones. A noted phone that has been missing
    /// for [`PUSH_PHONE_FORGET_MS`] is forgotten; `complete` says whether the
    /// list may be read that way at all. Core reads the list before every push,
    /// so a list that changes nothing doesn't write to the database.
    pub fn note_push_phones_listed(
        &self,
        listed: &[&str],
        complete: bool,
        now: i64,
    ) -> Result<(), AskStoreError> {
        let changes = self
            .with_read(|conn| push_phone_changes(conn, listed, complete, now))
            .map_err(err)?;
        if changes.is_empty() {
            return Ok(());
        }
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            // Decided again inside the transaction: the phone may have
            // acknowledged since the read above.
            for (phone, presence) in push_phone_changes(&tx, listed, complete, now)? {
                match presence {
                    PhonePresence::Back => {
                        tx.execute(
                            "DELETE FROM push_phone_absence WHERE phone_fingerprint=?1",
                            [phone],
                        )?;
                    }
                    PhonePresence::Missing => {
                        tx.execute(
                            "INSERT INTO push_phone_absence (phone_fingerprint, missing_since_ms)
                             VALUES (?1, ?2)",
                            params![phone, now],
                        )?;
                    }
                    PhonePresence::Gone => delete_push_phone(&tx, &phone)?,
                }
            }
            tx.commit()
        })
        .map_err(err)
    }

    /// The `eventAtMs` to seal for the next push of one record: `proposed`, or
    /// one millisecond past the last stamp when `proposed` is not larger. The
    /// phone drops a push whose stamp does not exceed the last one it saw.
    pub fn next_push_event_stamp(
        &self,
        record_id: &str,
        proposed: i64,
    ) -> Result<i64, AskStoreError> {
        self.with_conn(|conn| {
            conn.query_row(
                "INSERT INTO push_event_stamp (record_id, last_event_at_ms) VALUES (?1, ?2)
                 ON CONFLICT(record_id) DO UPDATE SET last_event_at_ms =
                   MAX(excluded.last_event_at_ms, push_event_stamp.last_event_at_ms + 1)
                 RETURNING last_event_at_ms",
                params![record_id, proposed],
                |row| row.get(0),
            )
        })
        .map_err(err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> AlfonsoCoreStore {
        super::super::tests::fresh_store("push-auth")
    }

    #[test]
    fn lookup_retry_due_query_seeks_existing_retry_index() {
        let store = store();
        store
            .with_read(|conn| {
                let mut stmt =
                    conn.prepare(&format!("EXPLAIN QUERY PLAN {DUE_PUSH_REDISPATCHES_SQL}"))?;
                let plan = stmt
                    .query_map([31_000], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert!(
                    plan.iter().any(|line| line.contains(
                        "SEARCH ask_push_delivery USING INDEX ask_push_delivery_retry_due"
                    )),
                    "{plan:?}"
                );
                assert!(
                    !plan
                        .iter()
                        .any(|line| line.contains("SCAN ") || line.contains("TEMP B-TREE")),
                    "{plan:?}"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn lookup_retry_budget_survives_reopen_and_expires() {
        let dir = crate::ScratchDir::new("push-lookup-retry");
        let descriptor = crate::dev_descriptor(
            "push-lookup-retry",
            dir.join("store.sqlite").to_string_lossy(),
        );
        let status = "fed_target_unavailable: could not read push device state";
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        store
            .record_ask_push_delivery_with_retry_policy(
                &receipt("fp-a", Some("fp-a"), 1_000, status),
                Some("k"),
                PushRetryPolicy::LookupFailed,
            )
            .unwrap();
        drop(store);
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        assert!(store.due_push_redispatches(30_999, 10).unwrap().is_empty());
        assert!(store.due_push_redispatches(31_000, 10).unwrap()[0].lookup_retry);
        assert_eq!(store.due_push_redispatches(900_999, 10).unwrap().len(), 1);
        assert!(store.due_push_redispatches(901_000, 10).unwrap().is_empty());
        for (at, next) in [(31_000, 91_000), (91_000, 211_000)] {
            store
                .record_ask_push_delivery_with_retry_policy(
                    &receipt("fp-a", Some("fp-a"), at, status),
                    Some("k"),
                    PushRetryPolicy::LookupFailed,
                )
                .unwrap();
            assert!(store
                .due_push_redispatches(next - 1, 10)
                .unwrap()
                .is_empty());
            assert_eq!(store.due_push_redispatches(next, 10).unwrap().len(), 1);
        }
        store
            .record_ask_push_delivery_with_retry_policy(
                &receipt("fp-a", Some("fp-a"), 211_000, status),
                Some("k"),
                PushRetryPolicy::LookupFailed,
            )
            .unwrap();
        assert!(store.due_push_redispatches(211_000, 10).unwrap().is_empty());
        let rows = store.ask_push_receipts("ask_one").unwrap();
        assert_eq!(rows.len(), 4);
        assert!(rows.iter().all(|row| row.apns_status == status));
        let deadlines = store
            .with_read(|conn| {
                let mut stmt = conn
                    .prepare("SELECT retry_expires_at FROM ask_push_delivery ORDER BY sent_at")?;
                let rows = stmt
                    .query_map([], |row| row.get::<_, i64>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .unwrap();
        assert_eq!(deadlines, vec![901_000; 4]);
    }

    #[test]
    fn deferring_lookup_retry_preserves_its_due_to_expiry_window() {
        let store = store();
        store
            .record_ask_push_delivery_with_retry_policy(
                &receipt("fp-a", Some("fp-a"), 1_000, "fed_target_unavailable"),
                Some("k"),
                PushRetryPolicy::LookupFailed,
            )
            .unwrap();
        for (now, next_due) in [(31_000, 331_000), (331_000, 631_000), (631_000, 931_000)] {
            store
                .defer_push_redispatch("ask_one", "k", "fp-a", now, next_due)
                .unwrap();
            assert!(store
                .due_push_redispatches(next_due - 1, 10)
                .unwrap()
                .is_empty());
        }
        assert!(store.due_push_redispatches(931_000, 10).unwrap()[0].lookup_retry);
        store
            .record_ask_push_delivery_with_retry_policy(
                &receipt("fp-a", Some("fp-a"), 931_000, "fed_target_unavailable"),
                Some("k"),
                PushRetryPolicy::LookupFailed,
            )
            .unwrap();
        assert!(store.due_push_redispatches(990_999, 10).unwrap().is_empty());
        assert!(store.due_push_redispatches(991_000, 10).unwrap()[0].lookup_retry);
        assert_eq!(store.due_push_redispatches(1_800_999, 10).unwrap().len(), 1);
        assert!(store
            .due_push_redispatches(1_801_000, 10)
            .unwrap()
            .is_empty());
        assert_eq!(store.ask_push_receipts("ask_one").unwrap().len(), 2);
    }

    #[test]
    fn push_maintenance_clears_only_the_expired_schedule_and_keeps_its_receipt() {
        let store = store();
        for phone in ["elapsed", "deferred"] {
            store
                .record_ask_push_delivery_with_retry_policy(
                    &receipt(phone, Some(phone), 1_000, "fed_target_unavailable"),
                    Some("k"),
                    PushRetryPolicy::LookupFailed,
                )
                .unwrap();
        }
        store
            .defer_push_redispatch("ask_one", "k", "deferred", 31_000, 331_000)
            .unwrap();
        let due = store
            .prepare_push_redispatches(901_000, 901_000, 10)
            .unwrap();
        assert_eq!(
            due.iter()
                .map(|row| row.device.as_str())
                .collect::<Vec<_>>(),
            ["deferred"]
        );
        let remaining = store.with_read(|conn| {
            conn.query_row("SELECT count(*) FROM ask_push_delivery INDEXED BY ask_push_delivery_retry_due WHERE retry_due_at IS NOT NULL", [], |row| row.get::<_, i64>(0))
        }).unwrap();
        assert_eq!(remaining, 1);
        assert_eq!(store.ask_push_receipts("ask_one").unwrap().len(), 2);
    }

    #[test]
    fn missing_first_push_query_seeks_age_and_receipt_indexes() {
        let store = store();
        store
            .with_read(|conn| {
                let mut stmt =
                    conn.prepare(&format!("EXPLAIN QUERY PLAN {MISSING_ASK_PUSH_SQL}"))?;
                let plan = stmt
                    .query_map([NOW - 60_000, NOW - MISSING_ASK_PUSH_WINDOW_MS], |row| {
                        row.get::<_, String>(3)
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                println!(
                    "missing first push EXPLAIN QUERY PLAN:\n{}",
                    plan.join("\n")
                );
                assert!(
                    plan.iter().any(|line| {
                        line.contains(
                        "SEARCH a USING INDEX ask_requests_missing_push_due (<expr>>? AND <expr><?)"
                    )
                    }),
                    "the window must bound the index seek: {plan:?}"
                );
                assert!(
                    plan.iter().any(|line| line.contains(
                        "SEARCH p USING COVERING INDEX ask_push_delivery_by_key (ask_id=?)"
                    )),
                    "{plan:?}"
                );
                assert!(
                    !plan
                        .iter()
                        .any(|line| line.contains("SCAN a") || line.contains("SCAN ask_requests")),
                    "{plan:?}"
                );
                Ok(())
            })
            .unwrap();
    }

    /// A sweep time past the window, so asks can sit on either side.
    const NOW: i64 = 1_000_000_000;

    fn insert_ask(store: &AlfonsoCoreStore, asked_at: i64, revision: i64, updated_at: Option<i64>) {
        store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO ask_requests
                     (request_id, recipient_kind, asker_session_id, question, asked_at,
                      revision, updated_at)
                     VALUES ('ask_one', 'user', 'ses_head', 'ship?', ?1, ?2, ?3)",
                    params![asked_at, revision, updated_at],
                )?;
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn push_settlement_attestation_and_flow_recovery_reads_skip_the_writer() {
        let store = store();
        insert_ask(&store, NOW - 120_000, 1, None);
        let writers = store.writer_access_call_count();
        store.ask_has_accepted_push("ask_one", "delivery").unwrap();
        store
            .resolve_ask_attestation("ask_one", &[], "ses_head", None)
            .unwrap()
            .unwrap_err();
        store.flow_recovery_unconverged_count().unwrap();
        store.flow_recovery_high_water_mark().unwrap();
        assert_eq!(store.writer_access_call_count(), writers);
    }

    #[test]
    fn ask_with_only_a_legacy_unkeyed_receipt_is_not_swept() {
        let store = store();
        insert_ask(&store, NOW - 120_000, 1, None);
        store
            .record_ask_push_delivery_with_key(&receipt("iPhone", None, NOW - 119_000, "200"), None)
            .unwrap();
        assert!(store.missing_ask_pushes(NOW).unwrap().is_empty());
    }

    #[test]
    fn revised_ask_first_pushed_under_an_earlier_revision_is_not_swept() {
        let store = store();
        // Revising an ask in place does not push, so revision 2 has no receipt
        // of its own; the revision-1 push is the ask's first push.
        insert_ask(&store, NOW - 600_000, 2, Some(NOW - 120_000));
        store
            .record_ask_push_delivery_with_key(
                &receipt("fp-a", Some("fp-a"), NOW - 599_000, "200"),
                Some("ask_one:revision:1:round:1"),
            )
            .unwrap();
        assert!(store.missing_ask_pushes(NOW).unwrap().is_empty());
    }

    #[test]
    fn follow_up_is_swept_until_a_receipt_exists_for_its_round() {
        let store = store();
        insert_ask(&store, NOW - 600_000, 4, Some(NOW - 120_000));
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE ask_requests SET form_round=2 WHERE request_id='ask_one'",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        store
            .record_ask_push_delivery_with_key(
                &receipt("fp-a", Some("fp-a"), NOW - 599_000, "200"),
                Some("ask_one:revision:2:round:1"),
            )
            .unwrap();
        let due = store.missing_ask_pushes(NOW).unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!((due[0].revision, due[0].round), (4, 2));

        // A terminal attempt from before an in-place edit still covers the round.
        store
            .record_ask_push_delivery_with_key(
                &receipt("fp-a", Some("fp-a"), NOW - 121_000, "no_device"),
                Some("ask_one:revision:3:round:2"),
            )
            .unwrap();
        assert!(store.missing_ask_pushes(NOW).unwrap().is_empty());
    }

    #[test]
    fn ask_with_a_no_device_receipt_is_not_swept() {
        let store = store();
        insert_ask(&store, NOW - 120_000, 1, None);
        store
            .record_ask_push_delivery_with_key(
                &receipt("fp-a", Some("fp-a"), NOW - 119_000, "no_device"),
                Some("ask_one:revision:1:round:1"),
            )
            .unwrap();
        assert!(store.missing_ask_pushes(NOW).unwrap().is_empty());
    }

    #[test]
    fn recent_ask_without_any_receipt_is_swept_once_after_sixty_seconds() {
        let store = store();
        let asked_at = NOW - 3_600_000;
        insert_ask(&store, asked_at, 1, None);
        assert!(store
            .missing_ask_pushes(asked_at + 60_000)
            .unwrap()
            .is_empty());
        let due = store.missing_ask_pushes(asked_at + 60_001).unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!(
            (due[0].revision, due[0].round, due[0].event_at_ms),
            (1, 1, asked_at)
        );
        assert_eq!(store.missing_ask_pushes(NOW).unwrap().len(), 1);
        // Once the sweep's push leaves any receipt, the ask is never swept again.
        store
            .record_ask_push_delivery_with_key(
                &receipt(
                    "fp-a",
                    Some("fp-a"),
                    NOW,
                    "seal_unavailable:vault_unavailable",
                ),
                Some("ask_one:revision:1:round:1"),
            )
            .unwrap();
        assert!(store.missing_ask_pushes(NOW).unwrap().is_empty());
    }

    #[test]
    fn ask_without_any_receipt_first_asked_over_a_week_ago_is_not_swept() {
        for updated_at in [None, Some(NOW - 120_000)] {
            let store = store();
            // A recent revision does not make an old ask recent.
            insert_ask(
                &store,
                NOW - MISSING_ASK_PUSH_WINDOW_MS - 1_000,
                2,
                updated_at,
            );
            assert!(
                store.missing_ask_pushes(NOW).unwrap().is_empty(),
                "updated_at {updated_at:?}"
            );
        }
    }

    /// Nobody was told about the question, so days without a connection don't end its alert.
    #[test]
    fn a_question_without_a_first_alert_is_owed_it_for_seven_days() {
        const DAY: i64 = 24 * 60 * 60_000;
        let store = store();
        insert_ask(&store, NOW, 1, None);
        for (after, owed) in [(6 * DAY, 1), (7 * DAY - 1, 1), (7 * DAY, 0)] {
            assert_eq!(
                store.missing_ask_pushes(NOW + after).unwrap().len(),
                owed,
                "{after}"
            );
        }
    }

    fn receipt(device: &str, fingerprint: Option<&str>, at: i64, status: &str) -> AskPushDelivery {
        AskPushDelivery {
            ask_id: "ask_one".into(),
            device: device.into(),
            sent_at: at,
            kind: "delivery".into(),
            apns_status: status.into(),
            device_fingerprint: fingerprint.map(str::to_owned),
            device_name: Some("iPhone".into()),
        }
    }

    #[test]
    fn accepted_delivery_times_for_cards_groups_accepted_delivery_receipts_per_phone() {
        let store = store();
        assert!(store
            .accepted_delivery_times_for_cards(&[])
            .unwrap()
            .is_empty());

        let insert = |id: &str,
                      kind: &str,
                      key: Option<&str>,
                      device: &str,
                      fp: Option<&str>,
                      at: i64,
                      status: &str| {
            let mut row = receipt(device, fp, at, status);
            row.ask_id = id.into();
            row.kind = kind.into();
            store.record_ask_push_delivery_with_key(&row, key).unwrap();
        };
        // Phone A across two cards and two rounds, inserted out of time order.
        insert(
            "el_1",
            "delivery",
            Some("el_1:elicitation:delivery"),
            "fp-a",
            Some("fp-a"),
            3_000,
            "200",
        );
        insert(
            "el_1",
            "delivery",
            Some("el_1:elicitation:delivery:round:1"),
            "fp-a",
            Some("fp-a"),
            4_000,
            "200",
        );
        insert(
            "el_2",
            "delivery",
            Some("el_2:elicitation:delivery"),
            "fp-a:sandbox",
            Some("fp-a"),
            1_000,
            "may_have_been_sent:upstream_timeout",
        );
        // Receipts that never rang phone A: retraction, failed submit, other card.
        insert(
            "el_1",
            "retraction",
            Some("el_1:elicitation:retraction"),
            "fp-a",
            Some("fp-a"),
            2_000,
            "200",
        );
        insert(
            "el_1",
            "delivery",
            Some("el_1:elicitation:delivery"),
            "fp-a",
            Some("fp-a"),
            2_500,
            "retryable:unavailable",
        );
        insert(
            "el_other",
            "delivery",
            Some("el_other:elicitation:delivery"),
            "fp-a",
            Some("fp-a"),
            500,
            "200",
        );
        // Phone B, and a legacy receipt with no phone fingerprint.
        insert(
            "el_2",
            "delivery",
            Some("el_2:elicitation:delivery"),
            "fp-b",
            Some("fp-b"),
            2_000,
            "200",
        );
        insert(
            "el_1",
            "delivery",
            Some("el_1:elicitation:delivery"),
            "iPhone",
            None,
            1_500,
            "200",
        );

        let ids = ["el_1".to_owned(), "el_2".to_owned()];
        let times = store.accepted_delivery_times_for_cards(&ids).unwrap();
        assert_eq!(times.len(), 2, "{times:?}");
        assert_eq!(times["fp-a"], vec![1_000, 3_000, 4_000]);
        assert_eq!(times["fp-b"], vec![2_000]);
    }

    #[test]
    fn same_named_phones_keep_separate_receipts() {
        let store = store();
        // Two phones Callosum names alike, accepted and failed at one instant.
        store
            .record_ask_push_delivery_with_key(&receipt("fp-a", Some("fp-a"), 10, "200"), Some("k"))
            .unwrap();
        store
            .record_ask_push_delivery_with_key(
                &receipt("fp-b", Some("fp-b"), 10, "retryable:rate_limited"),
                Some("k"),
            )
            .unwrap();
        let accepted = store
            .ask_accepted_push_devices_for_key("ask_one", "k")
            .unwrap();
        assert_eq!(
            accepted,
            std::collections::HashSet::from(["fp-a".to_string()])
        );
    }

    #[test]
    fn legacy_name_receipts_never_skip_a_phone() {
        let store = store();
        store
            .record_ask_push_delivery_with_key(&receipt("iPhone", None, 10, "200"), Some("k"))
            .unwrap();
        assert!(store
            .ask_accepted_push_devices_for_key("ask_one", "k")
            .unwrap()
            .is_empty());
    }

    #[test]
    fn retry_schedule_doubles_to_the_cap_and_clears_on_acceptance() {
        let store = store();
        let mut at = 1_000;
        let mut waits = Vec::new();
        for _ in 0..7 {
            store
                .record_ask_push_delivery_with_key(
                    &receipt("fp-a", Some("fp-a"), at, "seal_unavailable:vault"),
                    Some("k"),
                )
                .unwrap();
            let due = store.due_push_redispatches(i64::MAX, 10).unwrap();
            assert_eq!(due.len(), 1, "one schedule per phone and key");
            let next = store
                .with_read(|conn| {
                    conn.query_row(
                        "SELECT retry_due_at FROM ask_push_delivery WHERE retry_due_at IS NOT NULL",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                })
                .unwrap();
            waits.push(next - at);
            at = next;
        }
        assert_eq!(
            waits,
            [30_000, 60_000, 120_000, 240_000, 480_000, 900_000, 900_000]
        );
        assert!(store.due_push_redispatches(at - 1, 10).unwrap().is_empty());
        store
            .record_ask_push_delivery_with_key(&receipt("fp-a", Some("fp-a"), at, "200"), Some("k"))
            .unwrap();
        assert!(store
            .due_push_redispatches(i64::MAX, 10)
            .unwrap()
            .is_empty());
    }

    /// Both registration failures: the phone acknowledged no sender key, or
    /// only keys that are no longer served. Neither polls the retry queue, and
    /// neither counts toward a later retryable receipt's backoff.
    #[test]
    fn unacknowledged_sender_key_never_schedules_or_increases_retry_backoff() {
        for status in [
            "seal_unavailable:sender_key_unacknowledged",
            "seal_unavailable:no_acknowledged_sender_key",
        ] {
            unacknowledged_status_never_schedules(status);
        }
    }

    fn unacknowledged_status_never_schedules(status: &str) {
        let store = store();
        assert!(!is_retryable_push_status(status), "{status}");
        store
            .record_ask_push_delivery_with_key(
                &receipt("fp-a", Some("fp-a"), 1_000, status),
                Some("k"),
            )
            .unwrap();
        assert!(store
            .due_push_redispatches(i64::MAX, 10)
            .unwrap()
            .is_empty());

        store
            .record_ask_push_delivery_with_key(
                &receipt("fp-a", Some("fp-a"), 2_000, "seal_unavailable:vault"),
                Some("k"),
            )
            .unwrap();
        assert!(store.due_push_redispatches(31_999, 10).unwrap().is_empty());
        assert_eq!(store.due_push_redispatches(32_000, 10).unwrap().len(), 1);

        store
            .record_ask_push_delivery_with_key(
                &receipt("fp-a", Some("fp-a"), 3_000, status),
                Some("k"),
            )
            .unwrap();
        assert!(store
            .due_push_redispatches(i64::MAX, 10)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn acknowledgements_replace_per_phone() {
        let store = store();
        let ids = |list: &[&str]| list.iter().map(|id| id.to_string()).collect::<Vec<_>>();
        store
            .replace_push_sender_key_acks(
                "fp-a",
                &ids(&["aaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbb"]),
                None,
                &BTreeMap::new(),
                1,
            )
            .unwrap();
        store
            .replace_push_sender_key_acks(
                "fp-b",
                &ids(&["aaaaaaaaaaaaaaaa"]),
                None,
                &BTreeMap::new(),
                1,
            )
            .unwrap();
        store
            .replace_push_sender_key_acks(
                "fp-a",
                &ids(&["bbbbbbbbbbbbbbbb"]),
                None,
                &BTreeMap::new(),
                2,
            )
            .unwrap();
        assert_eq!(
            store.push_phone_ack("fp-a").unwrap().key_ids,
            ids(&["bbbbbbbbbbbbbbbb"])
        );
        assert_eq!(
            store.push_phone_ack("fp-b").unwrap().key_ids,
            ids(&["aaaaaaaaaaaaaaaa"])
        );
        assert_eq!(
            store.push_phone_ack("fp-c").unwrap(),
            PushPhoneAck::default()
        );
    }

    #[test]
    fn each_acknowledgement_replaces_the_noted_sealing_key_too() {
        let store = store();
        let ids = ["aaaaaaaaaaaaaaaa".to_owned()];
        let (first, second) = ("a1".repeat(32), "b2".repeat(32));
        for seal_key in [Some(&first), Some(&second), None, Some(&first)] {
            let seal_key = seal_key.map(String::as_str);
            store
                .replace_push_sender_key_acks("fp-a", &ids, seal_key, &BTreeMap::new(), 1)
                .unwrap();
            assert_eq!(
                store.push_phone_ack("fp-a").unwrap(),
                PushPhoneAck {
                    key_ids: ids.to_vec(),
                    seal_key: seal_key.map(str::to_owned),
                    ..Default::default()
                }
            );
        }
    }

    #[test]
    fn a_phone_is_forgotten_after_thirty_days_missing_from_complete_lists() {
        const DAY: i64 = 24 * 60 * 60_000;
        let ids = ["aaaaaaaaaaaaaaaa".to_owned()];
        let key = "a1".repeat(32);
        let noted = PushPhoneAck {
            key_ids: ids.to_vec(),
            seal_key: Some(key.clone()),
            ..Default::default()
        };
        // Each step is a list: its day, whether it names the phone and whether
        // it is complete. The last column says whether the phone is still noted.
        for (steps, kept) in [
            (vec![(0, false, true), (30, false, true)], false),
            (vec![(0, false, true), (29, false, true)], true),
            (vec![(40, false, true)], true),
            (vec![(0, false, false), (40, false, false)], true),
            (vec![(0, false, true), (40, false, false)], true),
            // A gap in the absence starts it anew, also when an incomplete list
            // names the phone.
            (
                vec![(0, false, true), (20, true, true), (40, false, true)],
                true,
            ),
            (
                vec![(0, false, true), (20, true, false), (40, false, true)],
                true,
            ),
        ] {
            let store = store();
            for phone in ["fp-a", "fp-b"] {
                store
                    .replace_push_sender_key_acks(phone, &ids, Some(&key), &BTreeMap::new(), 0)
                    .unwrap();
            }
            for (day, named, complete) in &steps {
                let listed: &[&str] = if *named { &["fp-a", "fp-b"] } else { &["fp-b"] };
                store
                    .note_push_phones_listed(listed, *complete, day * DAY)
                    .unwrap();
            }
            let left = if kept {
                noted.clone()
            } else {
                PushPhoneAck::default()
            };
            assert_eq!(store.push_phone_ack("fp-a").unwrap(), left, "{steps:?}");
            assert_eq!(store.push_phone_ack("fp-b").unwrap(), noted, "{steps:?}");
            if !kept {
                let rows: i64 = store
                    .with_read(|conn| {
                        conn.query_row(
                            "SELECT (SELECT count(*) FROM push_phone_seal_key)
                                  + (SELECT count(*) FROM push_phone_absence)",
                            [],
                            |row| row.get(0),
                        )
                    })
                    .unwrap();
                assert_eq!(rows, 1, "only the other phone's key is left");
            }
        }
    }

    #[test]
    fn an_unchanged_acknowledgement_ends_an_absence_and_steady_lists_write_nothing() {
        let store = store();
        let ids = ["aaaaaaaaaaaaaaaa".to_owned()];
        let acknowledge = |now| {
            store
                .replace_push_sender_key_acks("fp-a", &ids, None, &BTreeMap::new(), now)
                .unwrap()
        };
        acknowledge(0);
        store.note_push_phones_listed(&[], true, 1).unwrap();
        acknowledge(2);
        store
            .note_push_phones_listed(&[], true, PUSH_PHONE_FORGET_MS + 1)
            .unwrap();
        assert_eq!(store.push_phone_ack("fp-a").unwrap().key_ids, ids);

        let writers = store.writer_access_call_count();
        store
            .note_push_phones_listed(&[], true, PUSH_PHONE_FORGET_MS + 2)
            .unwrap();
        assert_eq!(store.writer_access_call_count(), writers);
        store
            .note_push_phones_listed(&["fp-a"], true, PUSH_PHONE_FORGET_MS + 3)
            .unwrap();
        let writers = store.writer_access_call_count();
        store
            .note_push_phones_listed(&["fp-a"], true, PUSH_PHONE_FORGET_MS + 4)
            .unwrap();
        assert_eq!(store.writer_access_call_count(), writers);
    }

    #[test]
    fn acknowledging_the_same_sender_keys_again_writes_nothing() {
        let store = store();
        let ids = |list: &[&str]| list.iter().map(|id| id.to_string()).collect::<Vec<_>>();
        let acknowledged_at = || {
            store
                .with_read(|conn| {
                    conn.query_row(
                        "SELECT MAX(acknowledged_at) FROM push_sender_key_ack",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                })
                .unwrap()
        };
        let (one, two) = ("aaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbb");
        let (first, second) = ("a1".repeat(32), "b2".repeat(32));
        let (secret, newer) = ("c3c3c3c3c3c3c3c3", "d4d4d4d4d4d4d4d4");
        for (keys, seal_key, secret_id, now, written) in [
            (vec![two, one], None, None, 1, 1),
            (vec![one, two], None, None, 2, 1),
            (vec![one], None, None, 3, 3),
            (vec![one], None, None, 4, 3),
            (vec![one], Some(&first), None, 5, 5),
            (vec![one], Some(&first), None, 6, 5),
            (vec![one], Some(&second), None, 7, 7),
            (vec![one], Some(&second), Some(secret), 8, 8),
            (vec![one], Some(&second), Some(secret), 9, 8),
            (vec![one], Some(&second), Some(newer), 10, 10),
            (vec![one], Some(&second), None, 11, 11),
        ] {
            let secret_ids = secret_id
                .map(|id| (one.to_owned(), id.to_owned()))
                .into_iter()
                .collect();
            store
                .replace_push_sender_key_acks(
                    "fp",
                    &ids(&keys),
                    seal_key.map(String::as_str),
                    &secret_ids,
                    now,
                )
                .unwrap();
            assert_eq!(acknowledged_at(), written, "{keys:?} at {now}");
            assert_eq!(store.push_phone_ack("fp").unwrap().secret_ids, secret_ids);
        }
    }

    #[test]
    fn a_secrets_id_is_noted_with_its_key_and_forgotten_only_if_it_is_still_the_same() {
        let store = store();
        let (one, two) = ("aaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbb");
        let (sent, newer) = ("c3c3c3c3c3c3c3c3", "d4d4d4d4d4d4d4d4");
        let acknowledge = |secrets: &[(&str, &str)]| {
            let secret_ids = secrets
                .iter()
                .map(|(key, id)| (key.to_string(), id.to_string()))
                .collect();
            store
                .replace_push_sender_key_acks(
                    "fp-a",
                    &[one.into(), two.into()],
                    None,
                    &secret_ids,
                    1,
                )
                .unwrap();
        };
        let noted = || store.push_phone_ack("fp-a").unwrap().secret_ids;
        let expect = |secrets: &[(&str, &str)]| {
            assert_eq!(
                noted(),
                secrets
                    .iter()
                    .map(|(key, id)| (key.to_string(), id.to_string()))
                    .collect()
            );
        };

        acknowledge(&[(one, sent), (two, sent)]);
        assert!(!store.forget_push_secret_id("fp-b", one, sent).unwrap());
        assert!(store.forget_push_secret_id("fp-a", one, sent).unwrap());
        expect(&[(two, sent)]);

        // The phone named a newer id before the older one was to be forgotten.
        acknowledge(&[(one, newer)]);
        assert!(!store.forget_push_secret_id("fp-a", one, sent).unwrap());
        expect(&[(one, newer)]);

        // The phone still holds both keys; only what it said about secrets went.
        assert!(store.forget_push_secret_id("fp-a", one, newer).unwrap());
        assert_eq!(
            store.noted_push_phones().unwrap(),
            [(
                "fp-a".to_owned(),
                PushPhoneAck {
                    key_ids: vec![one.into(), two.into()],
                    ..Default::default()
                }
            )]
        );
    }

    #[test]
    fn event_stamps_strictly_increase_per_record() {
        let store = store();
        assert_eq!(
            store.next_push_event_stamp("ask_one", 5_000).unwrap(),
            5_000
        );
        assert_eq!(
            store.next_push_event_stamp("ask_one", 5_000).unwrap(),
            5_001
        );
        assert_eq!(
            store.next_push_event_stamp("ask_one", 4_000).unwrap(),
            5_002
        );
        assert_eq!(
            store.next_push_event_stamp("ask_one", 9_000).unwrap(),
            9_000
        );
        assert_eq!(store.next_push_event_stamp("el_two", 5_000).unwrap(), 5_000);
    }
}
