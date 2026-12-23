//! Retention for shared-room write receipts (`room_hub_request`).
//!
//! Every keyed write to a shared room (a post, invite, enter, RSVP and the
//! like that carries a send id) saves one receipt, so a call repeated with the
//! same send id gets the first write's reply instead of writing twice. Once the
//! write has its outcome, the receipt serves only such repeats: a repeated post
//! that committed is also answered from its event in `room_events`. A receipt
//! is kept for [`ROOM_HUB_REQUEST_REPLAY_WINDOW_MS`] after its outcome
//! (`finished_at`), and this prune deletes it after that. Receipts saved before
//! that column existed count as finished when its migration ran, which a
//! one-row epoch table records.
//!
//! Three kinds of receipt stay however old they are:
//! - a write still sending, which a repeat must not send again;
//! - a write the app still lists as pending or refused (`room_hub_pending`),
//!   whose list entry reads its send id from the receipt;
//! - an operator create (`operator_room_create`): the operator's stored reply
//!   in `room_operator_calls`, which is never deleted, reads its current state
//!   from this receipt.

use std::time::{Duration, Instant};

use rusqlite::{params, Connection};

use crate::retention_writer_budget::{apply_prefix, WRITE_BUDGET};
use crate::{AlfonsoCoreStore, CoreStoreError};

/// How long a finished receipt is kept for a repeated call. Tools and apps
/// repeat a write while they recover the call that made it, which ends well
/// within a day; a week matches the other replay receipts' window.
pub const ROOM_HUB_REQUEST_REPLAY_WINDOW_MS: i64 = 7 * 24 * 60 * 60 * 1000;

/// Receipts one writer transaction deletes.
const BATCH: usize = 256;

/// Batches one retention pass takes. The first pass after the migration's
/// window may find every receipt saved before it due at once; later passes
/// continue where it stopped, so no pass holds the writer for long.
const BATCHES_PER_PASS: usize = 8;

/// True for a receipt `r` that may go once it is old enough: finished, not an
/// operator create, and not read by a pending or still-shown refused write
/// (`?2` is now).
macro_rules! receipt_spent {
    () => {
        "r.outcome <> 'sending' AND r.caller_key <> 'operator_room_create'
         AND NOT EXISTS (SELECT 1 FROM room_hub_pending p
                         WHERE p.room_id = r.room_id AND p.event_id = r.event_id
                           AND (p.rejected = 0 OR p.rejected_until > ?2))"
    };
}

/// Up to `?3` spent receipts finished before `?1`. The bound epoch check (`?4`)
/// lets SQLite skip the NULL range of the index before seeking any receipts
/// saved before the migration.
pub(crate) const CANDIDATES_SQL: &str = concat!(
    "SELECT r.room_id, r.caller_key, r.send_id
       FROM room_hub_request r INDEXED BY room_hub_request_finished_at
      WHERE r.finished_at IS NULL AND ?4 AND ",
    receipt_spent!(),
    " UNION ALL
     SELECT r.room_id, r.caller_key, r.send_id
       FROM room_hub_request r INDEXED BY room_hub_request_finished_at
      WHERE r.finished_at < ?1 AND ",
    receipt_spent!(),
    " LIMIT +?3"
);

/// Delete one candidate (`?3`, `?4`, `?5`), checking again inside the writer
/// that it is still spent and finished before `?1`.
const DELETE_SQL: &str = concat!(
    "DELETE FROM room_hub_request AS r
      WHERE r.room_id = ?3 AND r.caller_key = ?4 AND r.send_id = ?5
        AND (r.finished_at < ?1
             OR (r.finished_at IS NULL AND (SELECT migrated_at FROM room_hub_request_epoch) < ?1))
        AND ",
    receipt_spent!()
);

type ReceiptKey = (String, String, String);

fn read_candidates(conn: &Connection, cutoff: i64, now: i64) -> rusqlite::Result<Vec<ReceiptKey>> {
    let legacy_due: bool = conn
        .prepare_cached(
            "SELECT COALESCE((SELECT migrated_at FROM room_hub_request_epoch) < ?1, 0)",
        )?
        .query_row([cutoff], |row| row.get(0))?;
    conn.prepare_cached(CANDIDATES_SQL)?
        .query_map(params![cutoff, now, BATCH as i64, legacy_due], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?
        .collect()
}

impl AlfonsoCoreStore {
    /// Delete shared-room write receipts finished more than
    /// [`ROOM_HUB_REQUEST_REPLAY_WINDOW_MS`] before `now`, except those the
    /// module comment keeps. At most `BATCHES_PER_PASS` batches of `BATCH`
    /// receipts per call, each in its own writer transaction. Candidates are
    /// read first, so a pass with nothing due takes no writer. Returns the
    /// receipts deleted.
    pub fn prune_room_hub_requests(&self, now: i64) -> Result<usize, CoreStoreError> {
        self.prune_room_hub_requests_with_budget(now, WRITE_BUDGET)
    }

    fn prune_room_hub_requests_with_budget(
        &self,
        now: i64,
        budget: Duration,
    ) -> Result<usize, CoreStoreError> {
        let cutoff = now.saturating_sub(ROOM_HUB_REQUEST_REPLAY_WINDOW_MS);
        let mut pruned = 0;
        let mut batches_left = BATCHES_PER_PASS;
        while batches_left > 0 {
            let candidates = self.with_read(|conn| read_candidates(conn, cutoff, now))?;
            if candidates.is_empty() {
                break;
            }
            let mut consumed = 0;
            while consumed < candidates.len() && batches_left > 0 {
                let (deleted, checked) = self.with_conn(|conn| {
                    let deadline = Instant::now() + budget;
                    let tx = conn.unchecked_transaction()?;
                    let result = {
                        let mut delete = tx.prepare_cached(DELETE_SQL)?;
                        apply_prefix(&candidates[consumed..], deadline, |(room, key, send)| {
                            delete.execute(params![cutoff, now, room, key, send])
                        })?
                    };
                    tx.commit()?;
                    Ok(result)
                })?;
                pruned += deleted;
                consumed += checked;
                batches_left -= 1;
            }
            if candidates.len() < BATCH {
                break;
            }
        }
        Ok(pruned)
    }
}

#[cfg(test)]
#[path = "request_retention_tests.rs"]
mod tests;
