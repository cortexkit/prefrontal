//! The person's unread-post count per room, and the covering index it reads
//! once a background builder has made it.
//!
//! The count reads every post above the person's read position. Without the
//! index, SQLite seeks `room_events_room_kind_idx` and then reads each post's
//! row for `hub_state`, which sits after the post body, so a full room list
//! reads about one page per unread post. The partial index holds only posts
//! not mirrored from the hub (`kind = 'post' AND hub_state IS NULL`) with
//! every column the count compares, so the count reads index pages alone.
//! Building it reads every room event, too slow for store open, so a
//! background task builds it once the store is serving; until it exists in a
//! reader's snapshot, the count runs the query it replaced.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use rusqlite::{Transaction, TransactionBehavior};

use super::*;
use crate::CoreStoreError;

const INDEX_SQL: &str = "CREATE INDEX IF NOT EXISTS room_events_unread_post_idx
     ON room_events(room_id, seq, author_harness, author_session_id)
     WHERE kind = 'post' AND hub_state IS NULL";

/// SQLite keeps `room_events_room_kind_idx` for this query when the partial
/// index exists (the store keeps no planner statistics), so the index is named.
const INDEXED_SQL: &str = "SELECT COUNT(*) FROM room_events INDEXED BY room_events_unread_post_idx
     WHERE room_id = ?1 AND kind = 'post' AND seq > ?2 AND hub_state IS NULL
       AND NOT (author_harness IS ?3 AND author_session_id IS ?4)";

const FALLBACK_SQL: &str = "SELECT COUNT(*) FROM room_events
     WHERE room_id = ?1 AND kind = 'post' AND seq > ?2 AND hub_state IS NULL
       AND NOT (author_harness IS ?3 AND author_session_id IS ?4)";

/// Unread-post counts on one connection, with the query its snapshot can run.
#[derive(Clone, Copy)]
pub(super) struct UnreadPosts {
    indexed: bool,
}

impl UnreadPosts {
    /// Ask the connection's schema whether the index exists. The schema is
    /// already in memory, so this reads no page. A connection that has not run
    /// a statement since the index was built may still hold the older schema
    /// and report it absent; the count then runs the older query, which reads
    /// more pages but counts the same posts.
    pub(super) fn on(conn: &Connection) -> rusqlite::Result<Self> {
        let indexed = conn
            .prepare("PRAGMA index_info(room_events_unread_post_idx)")?
            .exists([])?;
        Ok(Self { indexed })
    }

    /// Unread posts after a read position: every post event above `after_seq`
    /// that the person did not write themselves. Signals, joins and lifecycle
    /// events are not posts, and a post through an operator route reads as the
    /// person's own whichever of its two recorded identities it carries.
    pub(super) fn count(
        self,
        conn: &Connection,
        room_id: &str,
        after_seq: i64,
    ) -> rusqlite::Result<i64> {
        #[cfg(feature = "test-support")]
        if person_mentions::legacy_probe() {
            return count_person_posts_after(conn, room_id, after_seq, &[], false);
        }
        let person = operator_identity();
        let sql = if self.indexed {
            INDEXED_SQL
        } else {
            FALLBACK_SQL
        };
        conn.prepare_cached(sql)?.query_row(
            params![room_id, after_seq, person.harness, person.session_id],
            |row| row.get(0),
        )
    }
}

impl AlfonsoCoreStore {
    /// Build the unread-post index. Run this on a background blocking worker
    /// once the store is serving: the build holds the store writer while it
    /// reads every room event. A build that fails is retried by the next call.
    /// Returns how long the build held the writer, zero when it was built.
    pub fn prepare_room_unread_index(&self) -> Result<Duration, CoreStoreError> {
        if self.room_unread_index_built.load(Ordering::Acquire) {
            return Ok(Duration::ZERO);
        }
        let elapsed = self.with_conn(|conn| {
            // The writer made every schema change, so its schema is current.
            if UnreadPosts::on(conn)?.indexed {
                return Ok(Duration::ZERO);
            }
            let started = Instant::now();
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            tx.execute_batch(INDEX_SQL)?;
            tx.commit()?;
            Ok(started.elapsed())
        })?;
        self.room_unread_index_built.store(true, Ordering::Release);
        if !elapsed.is_zero() {
            tracing::info!(
                index = "room_events_unread_post_idx",
                duration_seconds = elapsed.as_secs_f64(),
                "room unread index prepared; the store writer was held during the build"
            );
        }
        Ok(elapsed)
    }
}

#[cfg(test)]
#[path = "unread_posts_tests.rs"]
mod tests;
