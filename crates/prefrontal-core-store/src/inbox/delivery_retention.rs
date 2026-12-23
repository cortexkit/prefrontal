//! Background aging of sent copies and finished delivery records.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use rusqlite::{params, Connection, Transaction, TransactionBehavior};

use super::receipt_retention::ReceiptIndex;
use crate::{AlfonsoCoreStore, CoreStoreError};

mod items;
pub(crate) use items::candidate_sql as finished_item_candidate_sql;

const SENT_COPY_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1_000;
const ITEM_RETENTION_MS: i64 = 30 * 24 * 60 * 60 * 1_000;
const PAGE: usize = 128;
const PAGES_PER_PASS: usize = 4;
const CHANGES_PER_PASS: usize = 128;
const WRITE_BATCH: usize = 8;
const WRITE_TIME: Duration = Duration::from_millis(10);
const PASS_TIME: Duration = Duration::from_millis(100);
pub(super) const MEMBER_INDEX_NAME: &str = "inbox_attempt_member_by_item";
pub(super) const MEMBER_INDEX_SQL: &str =
    "CREATE INDEX IF NOT EXISTS inbox_attempt_member_by_item ON inbox_attempt_member(item_id, attempt_id)";
const INDEXES: [(&str, &str); 4] = [
    (
        "inbox_attempt_sent_copy_retention",
        "CREATE INDEX IF NOT EXISTS inbox_attempt_sent_copy_retention
         ON inbox_attempt(settled_at_ms, attempt_id)
         WHERE phase='settled' AND body_cleared=0 AND held_result=0 AND settled_at_ms IS NOT NULL
           AND (bytes IS NOT NULL OR wire_request_json IS NOT NULL)",
    ),
    // Item deletion finds attempt members by item ID.
    (MEMBER_INDEX_NAME, MEMBER_INDEX_SQL),
    // inbox_item_frozen_notice_attempt_idx only covers frozen notices; the
    // attempt foreign-key check must find references in every notice state.
    (
        "inbox_item_by_notice_attempt",
        "CREATE INDEX IF NOT EXISTS inbox_item_by_notice_attempt ON inbox_item(notice_attempt_id)
         WHERE notice_attempt_id IS NOT NULL",
    ),
    // Both the detach and the release DELETE's foreign-key check seek this key.
    (
        "inbox_attempt_release",
        include_str!("825_inbox_attempt_release_index.sql"),
    ),
];

pub(super) use crate::startup_indexes::index_present;

struct DeliveryBudget<C> {
    now: C,
    write_time: Duration,
}

const REAL_BUDGET: DeliveryBudget<fn() -> Instant> = DeliveryBudget {
    now: Instant::now,
    write_time: WRITE_TIME,
};

type ScanKey<K> = (i64, K);

#[derive(Default)]
pub(crate) struct State {
    indexes_ready: Mutex<Option<bool>>,
    finished_item_index_ready: AtomicBool,
    pub(super) receipt_index: ReceiptIndex,
    sent: Mutex<Option<ScanKey<String>>>,
    items: Mutex<Option<ScanKey<i64>>>,
}

impl State {
    pub(super) fn indexes_ready_conn(&self, conn: &Connection) -> rusqlite::Result<bool> {
        let mut ready = self.indexes_ready.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(ready) = *ready {
            return Ok(ready);
        }
        for (name, _) in INDEXES {
            if !index_present(conn, name)? {
                *ready = Some(false);
                return Ok(false);
            }
        }
        *ready = Some(true);
        Ok(true)
    }
}

struct Candidate<K> {
    key: ScanKey<K>,
    id: String,
    eligible: bool,
}

#[derive(Clone, Copy)]
struct Mutation {
    apply: fn(&Transaction<'_>, &str, i64) -> rusqlite::Result<usize>,
    warm: Option<fn(&Connection, &str) -> rusqlite::Result<()>>,
}

const CLEAR_COPY: Mutation = Mutation {
    apply: clear_sent_copy,
    warm: None,
};
const DELETE_ITEM: Mutation = Mutation {
    apply: items::delete,
    warm: Some(items::warm),
};

const SENT_RANGE: &str = "a.phase='settled' AND a.body_cleared=0 AND a.held_result=0
    AND a.settled_at_ms IS NOT NULL AND (a.bytes IS NOT NULL OR a.wire_request_json IS NOT NULL)";

// Settled does not always mean presented. A late receipt can still need the
// original request or the frozen notice; an open ask can still probe its send.
const SENT_UNPINNED: &str = "
    NOT EXISTS (SELECT 1 FROM inbox_item i WHERE i.attempt_id=a.attempt_id
        AND i.state NOT IN ('landed','retired','delivered_remote'))
    AND NOT EXISTS (SELECT 1 FROM inbox_attempt_member m JOIN inbox_item i USING(item_id)
        WHERE m.attempt_id=a.attempt_id AND m.kept=1
          AND i.state NOT IN ('landed','retired','delivered_remote'))
    AND NOT EXISTS (SELECT 1 FROM inbox_item i WHERE i.notice_attempt_id=a.attempt_id
        AND i.notice_state='frozen')
    AND NOT EXISTS (SELECT 1 FROM inbox_attempt_notice n JOIN inbox_item i USING(item_id)
        WHERE n.attempt_id=a.attempt_id AND i.state NOT IN ('landed','retired','delivered_remote'))
    AND NOT EXISTS (SELECT 1 FROM effect_intent e WHERE e.effect_id IN (a.attempt_id,a.effect_id)
        AND (e.status NOT IN ('completed','terminal','superseded','not_sent')
          OR (e.status='not_sent' AND (e.settled_at IS NULL OR e.next_reconcile_at IS NOT NULL))))
    AND NOT EXISTS (SELECT 1 FROM inbox_item i JOIN ask_requests q
          ON q.request_id=CAST(json_extract(i.source_json,'$.key') AS TEXT)
        WHERE i.attempt_id=a.attempt_id AND i.state='landed'
          AND i.family IN ('ask_wake','parent_question_reminder') AND a.target_kind='head'
          AND q.answered_at IS NULL AND q.consumed_at IS NULL
          AND q.canceled_at IS NULL AND q.auto_proceeded_at IS NULL)
    AND NOT EXISTS (SELECT 1 FROM inbox_item i JOIN phone_message p
          ON p.effect_id=CAST(json_extract(i.source_json,'$.key') AS TEXT)
        WHERE i.attempt_id=a.attempt_id AND i.family='user_message'
          AND p.host_message_id IS NULL AND p.transcript_link_expired_at_ms IS NULL)";

fn clear_sent_copy(tx: &Transaction<'_>, id: &str, cutoff: i64) -> rusqlite::Result<usize> {
    tx.prepare_cached(&format!(
        "UPDATE inbox_attempt AS a SET bytes=NULL, wire_request_json=NULL, body_cleared=1,
            body_stub_json=json_object('original_bytes',length(bytes),
                'wire_original_bytes',length(CAST(wire_request_json AS BLOB)),
                'body_cleared',json('true'),'outcome',phase)
         WHERE a.attempt_id=?1 AND a.settled_at_ms<?2 AND {SENT_RANGE} AND {SENT_UNPINNED}"
    ))?
    .execute(params![id, cutoff])
}

fn read_page<K: rusqlite::types::FromSql + rusqlite::ToSql>(
    conn: &Connection,
    sql: &str,
    cutoff: i64,
    key: &ScanKey<K>,
) -> rusqlite::Result<Vec<Candidate<K>>> {
    conn.prepare_cached(sql)?
        .query_map(params![cutoff, key.0, key.1, PAGE as i64], |r| {
            Ok(Candidate {
                key: (r.get(0)?, r.get(1)?),
                id: r.get(2)?,
                eligible: r.get(3)?,
            })
        })?
        .collect()
}

pub(crate) fn sent_copy_candidate_sql() -> String {
    format!(
        "SELECT a.settled_at_ms,a.attempt_id,a.attempt_id,({SENT_UNPINNED})
             FROM inbox_attempt a INDEXED BY inbox_attempt_sent_copy_retention
             WHERE {SENT_RANGE} AND a.settled_at_ms<?1 AND (a.settled_at_ms,a.attempt_id)>(?2,?3)
             ORDER BY a.settled_at_ms,a.attempt_id LIMIT +?4"
    )
}

impl AlfonsoCoreStore {
    fn inbox_delivery_retention_indexes_ready(&self) -> Result<bool, CoreStoreError> {
        let retention = &self.inbox_delivery_retention;
        let ready = *retention
            .indexes_ready
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(ready) = ready {
            return Ok(ready);
        }
        self.with_read(|conn| retention.indexes_ready_conn(conn))
    }

    fn finished_item_index_ready(&self) -> Result<bool, CoreStoreError> {
        let ready = &self.inbox_delivery_retention.finished_item_index_ready;
        if ready.load(Ordering::Acquire) {
            return Ok(true);
        }
        let present = self.with_read(|conn| index_present(conn, items::CANDIDATE_INDEX))?;
        if present {
            ready.store(true, Ordering::Release);
        }
        Ok(present)
    }

    /// Run this on a background blocking worker. Return the longest build
    /// transaction. The narrower finished-item scan is optional: once the
    /// required indexes commit, retention can run even if its build fails.
    pub fn prepare_inbox_delivery_retention_indexes(&self) -> Result<Duration, CoreStoreError> {
        // A failed receipt index replacement must not block sent-copy or finished-item retention.
        let receipt = self.prepare_inbox_receipt_indexes();
        let mut longest = Duration::ZERO;
        // Release the writer between builds. If a build fails or the process
        // restarts, the indexes that have already committed need no rebuild.
        if !self.inbox_delivery_retention_indexes_ready()? {
            for (name, sql) in INDEXES {
                longest =
                    longest.max(self.prepare_delivery_retention_index(name, sql, index_present)?);
            }
            *self
                .inbox_delivery_retention
                .indexes_ready
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = Some(true);
        }
        if !self.finished_item_index_ready()? {
            longest = longest.max(self.prepare_delivery_retention_index(
                items::CANDIDATE_INDEX,
                &items::create_candidate_index_sql(),
                index_present,
            )?);
            self.inbox_delivery_retention
                .finished_item_index_ready
                .store(true, Ordering::Release);
        }
        Ok(longest.max(receipt?))
    }

    pub(super) fn prepare_delivery_retention_index(
        &self,
        name: &str,
        sql: &str,
        installed: impl FnOnce(&Connection, &str) -> rusqlite::Result<bool>,
    ) -> Result<Duration, CoreStoreError> {
        let elapsed = self.with_inbox_writer("prepare_delivery_retention_index", |conn| {
            // The caller's check, not a name lookup: a receipt index replaced in place keeps
            // its name, so only its shape tells whether the new definition is installed.
            if installed(conn, name)? {
                return Ok(None);
            }
            crate::startup_indexes::startup_writer_transaction(conn, |tx| tx.execute_batch(sql))
                .map(|(_, elapsed)| Some(elapsed))
        })?;
        if let Some(elapsed) = elapsed {
            tracing::info!(
                index = name,
                duration_seconds = elapsed.as_secs_f64(),
                "inbox delivery retention index prepared; the store writer was held during the build"
            );
        }
        Ok(elapsed.unwrap_or_default())
    }

    /// Clear aged exact send copies without removing their attempt identities.
    pub fn prune_inbox_sent_copies(&self, now: i64) -> Result<usize, CoreStoreError> {
        self.prune_inbox_delivery_page(
            "prune_sent_copies",
            now.saturating_sub(SENT_COPY_RETENTION_MS),
            &self.inbox_delivery_retention.sent,
            &sent_copy_candidate_sql(),
            CLEAR_COPY,
            REAL_BUDGET,
        )
    }

    /// Remove aged terminal items and their exclusive delivery records.
    pub fn prune_inbox_finished_items(&self, now: i64) -> Result<usize, CoreStoreError> {
        self.prune_inbox_delivery_page(
            "prune_finished_items",
            now.saturating_sub(ITEM_RETENTION_MS),
            &self.inbox_delivery_retention.items,
            &self.finished_item_scan_sql()?,
            DELETE_ITEM,
            REAL_BUDGET,
        )
    }

    fn finished_item_scan_sql(&self) -> Result<String, CoreStoreError> {
        Ok(finished_item_candidate_sql(
            self.finished_item_index_ready()?,
        ))
    }

    fn prune_inbox_delivery_page<
        K: Clone + Default + rusqlite::types::FromSql + rusqlite::ToSql,
    >(
        &self,
        label: &str,
        cutoff: i64,
        cursor: &Mutex<Option<ScanKey<K>>>,
        sql: &str,
        mutation: Mutation,
        budget: DeliveryBudget<impl Fn() -> Instant>,
    ) -> Result<usize, CoreStoreError> {
        // The sent-copy query forces its partial index; item deletion would
        // scan the member and notice-attempt tables without their reverse indexes.
        if !self.inbox_delivery_retention_indexes_ready()? {
            return Ok(0);
        }
        let mut cursor = cursor.lock().unwrap_or_else(|error| error.into_inner());
        let now = budget.now;
        let deadline = now() + PASS_TIME;
        let mut changed = 0;
        let mut checked_on_writer = 0;
        for _ in 0..PAGES_PER_PASS {
            let first = (i64::MIN, K::default());
            let key = cursor.as_ref().unwrap_or(&first);
            // Return the key even when a pin excludes a row. A page bounds the
            // scan by examined rows, and a wrap revisits pins that may have lifted.
            let page = self.with_inbox_reader(label, |c| read_page(c, sql, cutoff, key))?;
            let mut remaining = page.as_slice();
            while !remaining.is_empty() {
                if now() >= deadline || checked_on_writer >= CHANGES_PER_PASS {
                    return Ok(changed);
                }
                let mut batch = &remaining[..remaining.len().min(WRITE_BATCH)];
                if let Some(warm) = mutation
                    .warm
                    .filter(|_| batch.iter().any(|row| row.eligible))
                {
                    // Warm only the next writer batch so the page reads do not
                    // displace graph pages before the writer can use them.
                    let warmed = self.with_inbox_reader(label, |conn| {
                        let warm_deadline = (now() + budget.write_time).min(deadline);
                        let mut consumed = 0;
                        for row in batch {
                            if row.eligible {
                                if consumed != 0 && now() >= warm_deadline {
                                    break;
                                }
                                warm(conn, &row.id)?;
                            }
                            consumed += 1;
                        }
                        Ok(consumed)
                    })?;
                    batch = &batch[..warmed];
                }
                let consumed = if batch.iter().any(|row| row.eligible) {
                    let (applied, consumed) = self.with_inbox_writer(label, |conn| {
                        if now() >= deadline {
                            return Ok((0, 0));
                        }
                        let writer_deadline = (now() + budget.write_time).min(deadline);
                        let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
                        let mut changed = 0;
                        let mut consumed = 0;
                        let before = checked_on_writer;
                        for row in batch {
                            if row.eligible {
                                if (checked_on_writer != before && now() >= writer_deadline)
                                    || checked_on_writer == CHANGES_PER_PASS
                                {
                                    break;
                                }
                                checked_on_writer += 1;
                                changed += (mutation.apply)(&tx, &row.id, cutoff)?;
                            }
                            consumed += 1;
                        }
                        tx.commit()?;
                        Ok((changed, consumed))
                    })?;
                    changed += applied;
                    consumed
                } else {
                    batch.len()
                };
                if consumed == 0 {
                    return Ok(changed);
                }
                *cursor = Some(batch[consumed - 1].key.clone());
                remaining = &remaining[consumed..];
            }
            if page.len() < PAGE {
                *cursor = None;
                break;
            }
        }
        Ok(changed)
    }
}

#[cfg(test)]
mod tests;
