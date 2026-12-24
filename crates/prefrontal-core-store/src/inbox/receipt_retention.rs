//! Retention for inbox acceptance receipts.
//!
//! Every inbox post stores one receipt, keyed by its sender, its target and the
//! notice's idempotency key, so a post repeated with the same key gets the first
//! reply back instead of becoming a second item. A receipt is kept for
//! [`INBOX_RECEIPT_RETENTION_MS`] after its item ends (it landed, retired or was
//! delivered on another computer), and this prune deletes it after that. An item
//! still pending, in flight or unconfirmed keeps its receipt however old it is.
//! A phone message's replay row is kept while its item's receipt exists
//! (`prune_phone_messages`), so it can go once this prune has removed the receipt.
//!
//! Room-post and room-lifecycle receipts are not deleted here. They live as
//! long as their item, thirty days after its end, and go with it
//! (`delivery_retention`). Rebuilding a damaged shared room (`hub_room_repair`
//! with a foreign origin, or the end of a move to a new hub) deletes the room's
//! copy, its events and its hub receipts, then replays the hub's records from
//! the start, and the hub keeps a room's records with no age limit (up to
//! 100,000 per room). Each replayed post and lifecycle event reaches the inbox
//! again under its original idempotency key (`room_fold:<room>:<agent>:<seq>`,
//! `room_lifecycle:<room>:<seq>:<agent>`), and that key's receipt stops it from
//! arriving as a new unread wake. A replayed event too old to still have its
//! receipt makes no notice at all (`hub_apply::told_before`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Once, OnceLock};
use std::time::{Duration, Instant};

use rusqlite::{params, Connection};

use super::adopt_d::{ROOM_LIFECYCLE, ROOM_POST};
use super::INBOX_RECEIPT_RETENTION_MS;
use crate::retention_writer_budget::{apply_prefix, WRITE_BUDGET};
use crate::{AlfonsoCoreStore, CoreStoreError};

/// Items one writer transaction deletes receipts for.
const BATCH: usize = 256;

/// Batches one retention pass takes. A store that has never pruned may have
/// months of receipts due at once; later passes continue where one stopped, so
/// no pass holds the writer for long.
const BATCHES_PER_PASS: usize = 8;

const TERMINAL_INDEX: &str = "inbox_item_terminal";
const TERMINAL_INDEX_SQL: &str = include_str!("786_inbox_receipt_terminal_cover.sql");
const RECEIPT_INDEX: &str = "inbox_receipt_item";
const RECEIPT_INDEX_SQL: &str = include_str!("787_inbox_receipt_item_cover.sql");
const INDEX_WAIT: Duration = Duration::from_secs(10 * 60);

#[derive(Default)]
pub(super) struct ReceiptIndex {
    ready: AtomicBool,
    first_wait: OnceLock<Instant>,
    warned: Once,
}

impl ReceiptIndex {
    fn allows_prune_at(&self, now: Instant) -> bool {
        if self.ready.load(Ordering::Acquire) {
            return true;
        }
        if now.duration_since(*self.first_wait.get_or_init(|| now)) < INDEX_WAIT {
            return false;
        }
        self.warned.call_once(|| {
            tracing::warn!(
                "inbox receipt covering indexes are not ready; pruning with the available indexes"
            );
        });
        true
    }
}

fn receipt_index_installed(conn: &Connection, name: &str, ddl: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name=?1 AND sql=?2)",
        params![name, ddl.trim().trim_end_matches(';')],
        |row| row.get(0),
    )
}

/// The ended items this prune may delete a receipt for: past the cutoff (`?2`),
/// at or after the scan floor (`?1`), and not part of a frozen agent move, whose
/// fence refuses changes to the moving rows. Read through the `terminal_at_ms`
/// index, oldest first.
const CANDIDATES_SQL: &str = "SELECT i.item_id, i.terminal_at_ms
    FROM inbox_item i INDEXED BY inbox_item_terminal
    WHERE i.terminal_at_ms >= ?1 AND i.terminal_at_ms <= ?2
      AND i.state IN ('landed','retired','delivered_remote')
      AND EXISTS (SELECT 1 FROM inbox_receipt r
                  WHERE r.item_id = i.item_id AND r.delegated_source NOT IN (?3, ?4))
      AND NOT EXISTS (SELECT 1 FROM agent_move_freeze f JOIN agent_move_member m USING(cut_id)
                      WHERE m.table_name = 'inbox_item' AND m.row_key = json_array(i.item_id))
    ORDER BY i.terminal_at_ms, i.insert_seq
    LIMIT +?5";

/// Delete one candidate's receipts, checking again inside the writer that the
/// item is still ended past the cutoff and not part of a frozen move.
const DELETE_SQL: &str = "DELETE FROM inbox_receipt
    WHERE item_id = ?1 AND delegated_source NOT IN (?3, ?4)
      AND EXISTS (SELECT 1 FROM inbox_item i
                  WHERE i.item_id = ?1 AND i.terminal_at_ms <= ?2
                    AND i.state IN ('landed','retired','delivered_remote'))
      AND NOT EXISTS (SELECT 1 FROM agent_move_freeze f JOIN agent_move_member m USING(cut_id)
                      WHERE m.table_name = 'inbox_item' AND m.row_key = json_array(?1))";

/// How far past the floor a pass can reach a pass raises the stored guard, so
/// the guard needs a writer about once a day rather than on every pass.
const GUARD_AHEAD_MS: i64 = 24 * 60 * 60 * 1000;

/// The stored resume point, see migration 893. Every ended item stamped
/// before `floor` has been judged: its receipt was deleted, or it is a kind
/// this prune keeps. An item is stamped with about the time it ended, so new
/// candidates appear ahead of the floor; the table's triggers lower the floor
/// for an item that appears or changes behind it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StoredFloor {
    floor: Option<i64>,
    guard: Option<i64>,
    generation: i64,
}

fn stored_floor(conn: &Connection) -> rusqlite::Result<StoredFloor> {
    conn.query_row(
        "SELECT floor, guard, generation FROM inbox_receipt_prune_floor WHERE singleton = 1",
        [],
        |row| {
            Ok(StoredFloor {
                floor: row.get(0)?,
                guard: row.get(1)?,
                generation: row.get(2)?,
            })
        },
    )
}

/// Record `floor` unless a trigger reported an unjudged item since `read`
/// was taken. Returns whether the floor was recorded.
fn record_floor(conn: &Connection, floor: i64, read: StoredFloor) -> rusqlite::Result<bool> {
    Ok(conn.execute(
        "UPDATE inbox_receipt_prune_floor SET floor = ?1
          WHERE singleton = 1 AND generation = ?2 AND guard >= ?1",
        params![floor, read.generation],
    )? == 1)
}

impl AlfonsoCoreStore {
    pub(super) fn prepare_inbox_receipt_indexes(&self) -> Result<Duration, CoreStoreError> {
        let index = &self.inbox_delivery_retention.receipt_index;
        if index.ready.load(Ordering::Acquire) {
            return Ok(Duration::ZERO);
        }
        let mut elapsed = Duration::ZERO;
        for (name, ddl) in [
            (TERMINAL_INDEX, TERMINAL_INDEX_SQL),
            (RECEIPT_INDEX, RECEIPT_INDEX_SQL),
        ] {
            if !self.with_read(|conn| receipt_index_installed(conn, name, ddl))? {
                // Replace a same-name index in one transaction so a failed CREATE
                // leaves the narrow index usable. Release the writer between builds.
                elapsed = elapsed.max(self.prepare_delivery_retention_index(
                    name,
                    &format!("DROP INDEX IF EXISTS {name}; {ddl}"),
                    |conn, name| receipt_index_installed(conn, name, ddl),
                )?);
            }
        }
        index.ready.store(true, Ordering::Release);
        Ok(elapsed)
    }

    /// Delay the scheduled catch-up scan until the covering indexes are ready,
    /// but continue pruning if the background index builder cannot finish.
    pub fn prune_scheduled_inbox_receipts(&self, now: i64) -> Result<usize, CoreStoreError> {
        self.prune_scheduled_inbox_receipts_at(now, Instant::now())
    }

    fn prune_scheduled_inbox_receipts_at(
        &self,
        now: i64,
        clock: Instant,
    ) -> Result<usize, CoreStoreError> {
        if !self
            .inbox_delivery_retention
            .receipt_index
            .allows_prune_at(clock)
        {
            return Ok(0);
        }
        self.prune_inbox_receipts(now)
    }

    /// Delete the receipts of inbox items that ended more than
    /// [`INBOX_RECEIPT_RETENTION_MS`] ago. Room-post and room-lifecycle receipts
    /// stay until their item goes (see the module comment). At most `BATCHES_PER_PASS` batches of
    /// `BATCH` items per call, each in its own writer transaction. Candidates are
    /// read first, so a pass with nothing due takes a writer only to record a
    /// floor that moved. Returns the receipts deleted.
    pub fn prune_inbox_receipts(&self, now: i64) -> Result<usize, CoreStoreError> {
        self.prune_inbox_receipts_with_budget(now, WRITE_BUDGET)
    }

    fn prune_inbox_receipts_with_budget(
        &self,
        now: i64,
        budget: Duration,
    ) -> Result<usize, CoreStoreError> {
        let cutoff = now.saturating_sub(INBOX_RECEIPT_RETENTION_MS);
        // A frozen agent move holds its items' receipts until it ends. While one
        // is frozen, the pass still moves its own floor forward between batches,
        // but leaves the stored floor where it was, so the next pass after the
        // move looks at the held items again.
        let (frozen, mut stored) = self.with_inbox_reader("prune_receipts:moves", |conn| {
            let frozen = conn
                .prepare_cached("SELECT EXISTS(SELECT 1 FROM agent_move_freeze)")?
                .query_row([], |row| row.get::<_, bool>(0))?;
            Ok((frozen, stored_floor(conn)?))
        })?;
        // This pass can raise the floor to at most `cutoff + 1`. The guard must
        // cover that before the candidates are read, so an item that appears
        // behind it while the pass runs stops the pass from recording a floor
        // past the item.
        let reach = cutoff.saturating_add(1);
        if stored.guard.is_none_or(|guard| guard < reach) {
            stored = self.with_inbox_writer("prune_receipts:guard", |conn| {
                conn.execute(
                    "UPDATE inbox_receipt_prune_floor SET guard = max(coalesce(guard, ?1), ?1)
                      WHERE singleton = 1",
                    [reach.saturating_add(GUARD_AHEAD_MS)],
                )?;
                stored_floor(conn)
            })?;
        }
        let mut floor = stored.floor.unwrap_or(i64::MIN);
        let mut pruned = 0;
        let mut batches_left = BATCHES_PER_PASS;
        while batches_left > 0 {
            let candidates: Vec<(String, i64)> =
                self.with_inbox_reader("prune_receipts:candidates", |conn| {
                    conn.prepare_cached(CANDIDATES_SQL)?
                        .query_map(
                            params![floor, cutoff, ROOM_POST, ROOM_LIFECYCLE, BATCH as i64],
                            |row| Ok((row.get(0)?, row.get(1)?)),
                        )?
                        .collect()
                })?;
            let mut consumed = 0;
            while consumed < candidates.len() && batches_left > 0 {
                let (deleted, checked) = self.with_inbox_writer("prune_receipts", |conn| {
                    let deadline = Instant::now() + budget;
                    let tx = conn.unchecked_transaction()?;
                    let result = {
                        let mut delete = tx.prepare_cached(DELETE_SQL)?;
                        apply_prefix(&candidates[consumed..], deadline, |(item_id, _)| {
                            delete.execute(params![item_id, cutoff, ROOM_POST, ROOM_LIFECYCLE])
                        })?
                    };
                    tx.commit()?;
                    Ok(result)
                })?;
                pruned += deleted;
                consumed += checked;
                batches_left -= 1;
            }
            if consumed == candidates.len() && candidates.len() < BATCH {
                floor = cutoff.saturating_add(1);
                break;
            }
            // Resume at the last checked timestamp, not the end of the read page.
            // Deleted receipts no longer match; unprocessed ties still do.
            floor = candidates[consumed - 1].1;
        }
        if !frozen && stored.floor != Some(floor) {
            // A pass whose floor did not move takes no writer here.
            self.with_inbox_writer("prune_receipts:floor", |conn| {
                record_floor(conn, floor, stored)
            })?;
        }
        Ok(pruned)
    }
}

#[cfg(test)]
#[path = "receipt_retention_tests.rs"]
mod tests;
