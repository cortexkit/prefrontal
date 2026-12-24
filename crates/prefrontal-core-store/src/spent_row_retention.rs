//! Retention for rows nothing reads once they are spent.
//!
//! `entorhinal_ephemeral_session` keeps one row for each sidekick, gather and
//! consult session core registered with Entorhinal. Once the session's end
//! has settled (`outcome` is set), only agent details reads the row, and only
//! for sessions it still shows: those registered in the last thirty days, the
//! window `agent_registered_work_session` keeps its registration receipts for.
//! A row whose end has not settled stays, because the session sync must still
//! end it.
//!
//! `inbox_room_mandatory_post` keeps one row for each room post that must
//! reach a head. Delivery reads only rows above the member's
//! `max(ack_cursor, inbox_delivered_seq)` (`inbox::fold`), so a row at or
//! below that cursor is spent. Rows of a head with no member row in the room
//! are left alone.
//!
//! `room_hub_recipient` keeps one row for each shared room post and recipient.
//! An `approved` row lets delivery show the post (`inbox::fold`) and stops the
//! post from being queued again (`room_hub::wakes`). Both ignore a post that no
//! seat of the recipient in that room still waits for, so its row is spent.
//! Rows with another status still wait for a decision and stay.
//!
//! `inbox_fold_post` keeps what became of single posts of a room notice. The
//! next notice reads it only above the seat's cursor (`inbox::fold`), so a row
//! at or below that cursor is spent, unless the notice that holds the post is
//! still on its way. A room under repair has no seats until its replay adds
//! them, so its rows wait for the end of the repair. A row also keeps its
//! delivery attempt, which goes with the last thing that names it.
//!
//! `attribution_run_session` finds the runs of a session when a task's project
//! is confirmed late. A run whose facts retention has deleted is skipped there,
//! so its row is spent.
//!
//! `agent_delivery` keeps the receipt of each message to an agent, so that a
//! message sent again under its id isn't delivered twice. A delivered or dropped
//! message's row goes thirty days later, once its `peer_messages` row is gone
//! too. The newest row of each agent stays, because the next message takes its
//! number from it. A row without a time, from before queues had one, stays.
//!
//! `runner_head_provider_absence` can still have rows from before core's
//! identity changed. The old spelling is not an unavailable provider, even
//! on bindings the refresh watcher no longer visits.
//!
//! Each sweep reads pages of keys after its cursor on a reader, then deletes
//! the spent rows in writer transactions that stop at the shared retention
//! budget, checking each row again inside the writer. A pass with nothing to
//! delete takes no writer. A sweep that has read the last row starts again
//! after [`SWEEP_INTERVAL_MS`].

use std::sync::Mutex;
use std::time::{Duration, Instant};

use rusqlite::{params, Connection, OptionalExtension};

use crate::retention_writer_budget::{apply_prefix_until, WRITE_BUDGET};
use crate::startup_indexes::SETTLED_EPHEMERAL_SESSIONS;
use crate::{AlfonsoCoreStore, CoreStoreError};

/// How long a settled ephemeral session row is kept after its registration.
const EPHEMERAL_RETENTION_MS: i64 = 30 * 24 * 60 * 60 * 1000;

/// How long the receipt of a delivered or dropped message is kept.
const DELIVERY_RETENTION_MS: i64 = 30 * 24 * 60 * 60 * 1000;

/// Rows one candidate read looks at, in key order after the cursor.
const SCAN_ROWS: i64 = 2048;

/// Candidate reads of one table in one pass.
const READS_PER_PASS: usize = 4;

/// Writer transactions one pass may take for one table.
const WRITES_PER_PASS: usize = 4;

/// Once a sweep has read every row of its table, the next sweep of that table
/// starts this much later.
const SWEEP_INTERVAL_MS: i64 = 60 * 60 * 1000;

/// True for a settled ephemeral session row `e` registered before `?2`.
macro_rules! ephemeral_spent {
    () => {
        "e.outcome IS NOT NULL AND e.registered_at < ?2"
    };
}

/// Settled rows before the cutoff, ordered by age and then by session for ties.
const EPHEMERAL_PAGE_SQL: &str = "SELECT e.registered_at, e.session
    FROM entorhinal_ephemeral_session e INDEXED BY entorhinal_ephemeral_session_settled_retention_idx
    WHERE e.outcome IS NOT NULL AND e.registered_at < ?2
      AND (e.registered_at, e.session) > (?1, ?3)
    ORDER BY e.registered_at, e.session LIMIT +?4";

const EPHEMERAL_DELETE_SQL: &str = concat!(
    "DELETE FROM entorhinal_ephemeral_session AS e WHERE e.session = ?1 AND ",
    ephemeral_spent!()
);

/// True for a mandatory post row `p` at or below its member's delivery
/// cursor, computed as `inbox::fold` computes it. NULL when the head has no
/// member row in the room.
macro_rules! post_spent {
    () => {
        "p.post_seq <= (SELECT MIN(max(m.ack_cursor, m.inbox_delivered_seq)) FROM room_members m
                        WHERE m.room_id = p.room_id AND m.agent_id = p.agent_id)"
    };
}

/// Up to `?4` mandatory post rows after key (`?1`, `?2`, `?3`), each with
/// whether it can go.
const MANDATORY_PAGE_SQL: &str = concat!(
    "SELECT p.room_id, p.agent_id, p.post_seq, COALESCE(",
    post_spent!(),
    ", 0) FROM inbox_room_mandatory_post p
     WHERE (p.room_id, p.agent_id, p.post_seq) > (?1, ?2, ?3)
     ORDER BY p.room_id, p.agent_id, p.post_seq LIMIT +?4"
);

const MANDATORY_DELETE_SQL: &str = concat!(
    "DELETE FROM inbox_room_mandatory_post AS p
     WHERE p.room_id = ?1 AND p.agent_id = ?2 AND p.post_seq = ?3 AND ",
    post_spent!()
);

/// True for an approved shared-room recipient row `p` that every seat of the
/// recipient has passed, or whose recipient has no seat in the room. The cursor
/// is the one `room_hub::wakes::approve` compares. It leaves out `served_seq`:
/// a post that was only served would be queued again if its row were gone.
macro_rules! recipient_spent {
    () => {
        "p.status = 'approved' AND NOT EXISTS (
             SELECT 1 FROM room_members m
             WHERE m.room_id = p.room_id AND m.agent_id = p.agent_id
               AND p.seq > max(m.ack_cursor, m.inbox_delivered_seq))"
    };
}

/// Up to `?2` recipient rows after id `?1`, each with whether it can go.
const RECIPIENT_PAGE_SQL: &str = concat!(
    "SELECT p.id, ",
    recipient_spent!(),
    " FROM room_hub_recipient p WHERE p.id > ?1 ORDER BY p.id LIMIT +?2"
);

const RECIPIENT_DELETE_SQL: &str = concat!(
    "DELETE FROM room_hub_recipient AS p WHERE p.id = ?1 AND ",
    recipient_spent!()
);

/// True for a fold post row `p` that every seat of its agent has passed, or
/// whose agent has no seat in the room.
macro_rules! fold_post_spent {
    () => {
        "NOT EXISTS (
             SELECT 1 FROM room_members m
             WHERE m.room_id = p.room_id AND m.agent_id = p.agent_id
               AND p.post_seq > max(m.ack_cursor, m.inbox_delivered_seq))
         AND NOT EXISTS (
             SELECT 1 FROM room_hub_repair r WHERE r.room_id = p.room_id AND r.active = 1)
         AND NOT EXISTS (
             SELECT 1 FROM inbox_item i
             WHERE i.attempt_id = p.attempt_id AND i.state IN ('in_flight', 'unconfirmed'))"
    };
}

/// Up to `?4` fold post rows after key (`?1`, `?2`, `?3`), each with whether it
/// can go.
const FOLD_POST_PAGE_SQL: &str = concat!(
    "SELECT p.room_id, p.agent_id, p.post_seq, ",
    fold_post_spent!(),
    " FROM inbox_fold_post p
     WHERE (p.room_id, p.agent_id, p.post_seq) > (?1, ?2, ?3)
     ORDER BY p.room_id, p.agent_id, p.post_seq LIMIT +?4"
);

const FOLD_POST_DELETE_SQL: &str = concat!(
    "DELETE FROM inbox_fold_post AS p
     WHERE p.room_id = ?1 AND p.agent_id = ?2 AND p.post_seq = ?3 AND ",
    fold_post_spent!(),
    " RETURNING attempt_id"
);

/// True for a run link `p` whose run has no fact left.
macro_rules! run_link_spent {
    () => {
        "NOT EXISTS (SELECT 1 FROM attribution_fact f WHERE f.subject_key = p.run_key)"
    };
}

/// Up to `?3` run links after key (`?1`, `?2`), each with whether it can go.
const RUN_LINK_PAGE_SQL: &str = concat!(
    "SELECT p.session_key, p.run_key, ",
    run_link_spent!(),
    " FROM attribution_run_session p WHERE (p.session_key, p.run_key) > (?1, ?2)
     ORDER BY p.session_key, p.run_key LIMIT +?3"
);

const RUN_LINK_DELETE_SQL: &str = concat!(
    "DELETE FROM attribution_run_session AS p
     WHERE p.session_key = ?1 AND p.run_key = ?2 AND ",
    run_link_spent!()
);

/// True for the row `d` of a message that was delivered or dropped before `?2`,
/// that isn't its agent's newest and that nothing else still needs. Until its
/// `peer_messages` row goes, that row's own delivery time counts.
macro_rules! delivery_spent {
    () => {
        concat!(
            "(d.state = 'accepted_delivered' OR d.bounced_at_ms IS NOT NULL)
             AND COALESCE(COALESCE(d.bounced_at_ms, d.queued_at_ms) < ?2, 0)
             AND (d.committed_order IS NULL OR EXISTS (
                 SELECT 1 FROM agent_delivery n
                 WHERE n.agent_id = d.agent_id AND n.committed_order > d.committed_order))
             AND ",
            crate::delivery_scope_retention::delivery_unreferenced!()
        )
    };
}

/// Up to `?3` deliveries after row `?1`, each with whether it can go.
const DELIVERY_PAGE_SQL: &str = concat!(
    "SELECT d.rowid, ",
    delivery_spent!(),
    " FROM agent_delivery d WHERE d.rowid > ?1 ORDER BY d.rowid LIMIT +?3"
);

/// An announcement that was never published still reads its delivery's hash.
/// Only the writer connection has the function that gives an announcement's id.
const DELIVERY_DELETE_SQL: &str = concat!(
    "DELETE FROM agent_delivery AS d WHERE d.rowid = ?1 AND ",
    delivery_spent!(),
    " AND NOT EXISTS (SELECT 1 FROM bus_outbox b
          WHERE b.msg_id = ck_peer_msg_id(d.agent_id, d.delivery_id)
            AND b.published_at IS NULL AND b.quarantined_at IS NULL)"
);

#[cfg(test)]
pub(crate) const CONCATENATED_PAGE_SQL: [&str; 5] = [
    MANDATORY_PAGE_SQL,
    RECIPIENT_PAGE_SQL,
    FOLD_POST_PAGE_SQL,
    RUN_LINK_PAGE_SQL,
    DELIVERY_PAGE_SQL,
];

struct Sweep<K> {
    /// The last key read; `None` means the next sweep starts at the first row
    /// once `next_sweep_at` has come.
    after: Option<K>,
    next_sweep_at: i64,
}

impl<K> Default for Sweep<K> {
    fn default() -> Self {
        Self {
            after: None,
            next_sweep_at: 0,
        }
    }
}

type EphemeralKey = (i64, String);
type PostKey = (String, String, i64);

/// Where each sweep stands. Held in memory: a restart sweeps each table once
/// from the start.
#[derive(Default)]
pub(crate) struct SpentRowCursors {
    ephemeral: Mutex<Sweep<EphemeralKey>>,
    mandatory_posts: Mutex<Sweep<PostKey>>,
    room_recipients: Mutex<Sweep<i64>>,
    fold_posts: Mutex<Sweep<PostKey>>,
    run_links: Mutex<Sweep<(String, String)>>,
    deliveries: Mutex<Sweep<i64>>,
    legacy_core_absences: Mutex<Sweep<(String, String)>>,
}

impl AlfonsoCoreStore {
    /// Delete settled Entorhinal ephemeral session rows registered more than
    /// thirty days before `now`. Returns the rows deleted.
    pub fn prune_settled_ephemeral_sessions(&self, now: i64) -> Result<usize, CoreStoreError> {
        self.prune_settled_ephemeral_sessions_with_budget(now, WRITE_BUDGET)
    }

    fn prune_settled_ephemeral_sessions_with_budget(
        &self,
        now: i64,
        write_budget: Duration,
    ) -> Result<usize, CoreStoreError> {
        // Retention can wait for the background index build rather than scanning
        // the retained month during startup. Do not start the hourly cooldown yet.
        if !self.with_read(|conn| SETTLED_EPHEMERAL_SESSIONS.present(conn))? {
            return Ok(0);
        }
        let cutoff = now.saturating_sub(EPHEMERAL_RETENTION_MS);
        sweep(
            self,
            &self.spent_row_retention.ephemeral,
            now,
            write_budget,
            |conn, after: Option<&EphemeralKey>| {
                let (registered_at, session) = after
                    .map_or((i64::MIN, ""), |(registered_at, session)| {
                        (*registered_at, session.as_str())
                    });
                conn.prepare_cached(EPHEMERAL_PAGE_SQL)?
                    .query_map(params![registered_at, cutoff, session, SCAN_ROWS], |row| {
                        Ok(((row.get(0)?, row.get(1)?), true))
                    })?
                    .collect()
            },
            |conn, (_, session)| {
                conn.prepare_cached(EPHEMERAL_DELETE_SQL)?
                    .execute(params![session, cutoff])
            },
        )
    }

    /// Delete mandatory room post rows at or below their member's delivery
    /// cursor. Returns the rows deleted.
    pub fn prune_spent_room_mandatory_posts(&self, now: i64) -> Result<usize, CoreStoreError> {
        sweep(
            self,
            &self.spent_row_retention.mandatory_posts,
            now,
            WRITE_BUDGET,
            |conn, after: Option<&PostKey>| {
                let (room, agent, seq) = after.map_or(("", "", i64::MIN), |(room, agent, seq)| {
                    (room.as_str(), agent.as_str(), *seq)
                });
                conn.prepare_cached(MANDATORY_PAGE_SQL)?
                    .query_map(params![room, agent, seq, SCAN_ROWS], |row| {
                        Ok(((row.get(0)?, row.get(1)?, row.get(2)?), row.get(3)?))
                    })?
                    .collect()
            },
            |conn, (room, agent, seq)| {
                conn.prepare_cached(MANDATORY_DELETE_SQL)?
                    .execute(params![room, agent, seq])
            },
        )
    }

    /// Delete approved shared-room recipient rows that no seat of the recipient
    /// still waits for. Returns the rows deleted.
    pub fn prune_spent_room_hub_recipients(&self, now: i64) -> Result<usize, CoreStoreError> {
        self.prune_spent_room_hub_recipients_with_budget(now, WRITE_BUDGET)
    }

    fn prune_spent_room_hub_recipients_with_budget(
        &self,
        now: i64,
        write_budget: Duration,
    ) -> Result<usize, CoreStoreError> {
        sweep(
            self,
            &self.spent_row_retention.room_recipients,
            now,
            write_budget,
            |conn, after: Option<&i64>| {
                conn.prepare_cached(RECIPIENT_PAGE_SQL)?
                    .query_map(params![after.copied().unwrap_or(0), SCAN_ROWS], |row| {
                        Ok((row.get(0)?, row.get(1)?))
                    })?
                    .collect()
            },
            |conn, id| conn.prepare_cached(RECIPIENT_DELETE_SQL)?.execute([id]),
        )
    }

    /// Delete fold post rows at or below their seat's delivery cursor, and each
    /// ended attempt nothing names any more. Returns the rows deleted.
    pub fn prune_spent_inbox_fold_posts(&self, now: i64) -> Result<usize, CoreStoreError> {
        self.prune_spent_inbox_fold_posts_with_budget(now, WRITE_BUDGET)
    }

    fn prune_spent_inbox_fold_posts_with_budget(
        &self,
        now: i64,
        write_budget: Duration,
    ) -> Result<usize, CoreStoreError> {
        // Without the background indexes, asking what still names an attempt
        // would scan the inbox under the writer.
        if !self.inbox_delivery_retention_indexes_ready()? {
            return Ok(0);
        }
        sweep(
            self,
            &self.spent_row_retention.fold_posts,
            now,
            write_budget,
            |conn, after: Option<&PostKey>| {
                let (room, agent, seq) = after.map_or(("", "", i64::MIN), |(room, agent, seq)| {
                    (room.as_str(), agent.as_str(), *seq)
                });
                conn.prepare_cached(FOLD_POST_PAGE_SQL)?
                    .query_map(params![room, agent, seq, SCAN_ROWS], |row| {
                        Ok(((row.get(0)?, row.get(1)?, row.get(2)?), row.get(3)?))
                    })?
                    .collect()
            },
            |conn, (room, agent, seq)| {
                let attempt: Option<Option<String>> = conn
                    .prepare_cached(FOLD_POST_DELETE_SQL)?
                    .query_row(params![room, agent, seq], |row| row.get(0))
                    .optional()?;
                if let Some(Some(attempt)) = &attempt {
                    crate::inbox::delivery_retention::delete_orphan_attempt(conn, attempt)?;
                }
                Ok(usize::from(attempt.is_some()))
            },
        )
    }

    /// Delete the links of runs whose facts are gone. Returns the rows deleted.
    pub fn prune_spent_attribution_run_links(&self, now: i64) -> Result<usize, CoreStoreError> {
        sweep(
            self,
            &self.spent_row_retention.run_links,
            now,
            WRITE_BUDGET,
            |conn, after: Option<&(String, String)>| {
                let (session, run) =
                    after.map_or(("", ""), |(session, run)| (session.as_str(), run.as_str()));
                conn.prepare_cached(RUN_LINK_PAGE_SQL)?
                    .query_map(params![session, run, SCAN_ROWS], |row| {
                        Ok(((row.get(0)?, row.get(1)?), row.get(2)?))
                    })?
                    .collect()
            },
            |conn, (session, run)| {
                conn.prepare_cached(RUN_LINK_DELETE_SQL)?
                    .execute(params![session, run])
            },
        )
    }

    /// Delete the receipts of messages delivered or dropped more than thirty
    /// days before `now`, except each agent's newest. Returns the rows deleted.
    pub fn prune_settled_agent_deliveries(&self, now: i64) -> Result<usize, CoreStoreError> {
        let cutoff = now.saturating_sub(DELIVERY_RETENTION_MS);
        sweep(
            self,
            &self.spent_row_retention.deliveries,
            now,
            WRITE_BUDGET,
            |conn, after: Option<&i64>| {
                conn.prepare_cached(DELIVERY_PAGE_SQL)?
                    .query_map(
                        params![after.copied().unwrap_or(i64::MIN), cutoff, SCAN_ROWS],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )?
                    .collect()
            },
            |conn, row| {
                conn.prepare_cached(DELIVERY_DELETE_SQL)?
                    .execute(params![row, cutoff])
            },
        )
    }

    pub fn prune_legacy_core_provider_absences(&self, now: i64) -> Result<usize, CoreStoreError> {
        let legacy = prefrontal_core::LEGACY_MODULE_ID;
        sweep(
            self,
            &self.spent_row_retention.legacy_core_absences,
            now,
            WRITE_BUDGET,
            |conn, after: Option<&(String, String)>| {
                let (agent, provider) = after.map_or(("", ""), |(agent, provider)| {
                    (agent.as_str(), provider.as_str())
                });
                conn.prepare_cached(
                    "SELECT agent_id, provider, provider = ?3 FROM runner_head_provider_absence
                     WHERE (agent_id, provider) > (?1, ?2) ORDER BY agent_id, provider LIMIT +?4",
                )?
                .query_map(params![agent, provider, legacy, SCAN_ROWS], |row| {
                    Ok(((row.get(0)?, row.get(1)?), row.get(2)?))
                })?
                .collect()
            },
            |conn, (agent, _)| {
                conn.prepare_cached(
                    "DELETE FROM runner_head_provider_absence WHERE agent_id = ?1 AND provider = ?2",
                )?
                .execute(params![agent, legacy])
            },
        )
    }
}

/// Continue one table's sweep from where the last call stopped: read pages of
/// keys after the cursor on a reader, each with whether its row can go, and
/// delete those rows in writer transactions bounded by the shared budget.
/// `delete` checks the row again and returns the rows it deleted.
fn sweep<K: Clone>(
    store: &AlfonsoCoreStore,
    cursor: &Mutex<Sweep<K>>,
    now: i64,
    write_budget: Duration,
    read_page: impl Fn(&Connection, Option<&K>) -> rusqlite::Result<Vec<(K, bool)>>,
    delete: impl Fn(&Connection, &K) -> rusqlite::Result<usize>,
) -> Result<usize, CoreStoreError> {
    let (mut after, next_sweep_at) = {
        let state = cursor.lock().unwrap_or_else(|error| error.into_inner());
        (state.after.clone(), state.next_sweep_at)
    };
    if after.is_none() && now < next_sweep_at {
        return Ok(0);
    }
    let mut deleted = 0;
    let mut writes_left = WRITES_PER_PASS;
    let mut finished = false;
    for _ in 0..READS_PER_PASS {
        if writes_left == 0 {
            break;
        }
        let page: Vec<(K, bool)> = store.with_read(|conn| read_page(conn, after.as_ref()))?;
        let candidates: Vec<&K> = page
            .iter()
            .filter(|(_, spent)| *spent)
            .map(|(key, _)| key)
            .collect();
        let mut consumed = 0;
        while consumed < candidates.len() && writes_left > 0 {
            let (rows, checked) = store.with_conn(|conn| {
                let deadline = Instant::now() + write_budget;
                let tx = conn.unchecked_transaction()?;
                let writer: &Connection = &tx;
                let result = apply_prefix_until(
                    &candidates[consumed..],
                    || Instant::now() >= deadline,
                    |key| delete(writer, key),
                )?;
                tx.commit()?;
                Ok(result)
            })?;
            deleted += rows;
            consumed += checked;
            writes_left -= 1;
        }
        if consumed < candidates.len() {
            // Out of writer transactions: the next call resumes after the last
            // candidate handled; the rows before it were read and kept.
            if let Some(last) = consumed.checked_sub(1) {
                after = Some(candidates[last].clone());
            }
            break;
        }
        match page.last() {
            Some((last, _)) if page.len() as i64 == SCAN_ROWS => after = Some(last.clone()),
            _ => {
                after = None;
                finished = true;
                break;
            }
        }
    }
    let mut state = cursor.lock().unwrap_or_else(|error| error.into_inner());
    state.after = after;
    if finished {
        state.next_sweep_at = now.saturating_add(SWEEP_INTERVAL_MS);
    }
    Ok(deleted)
}

#[cfg(test)]
#[path = "spent_row_retention_tests.rs"]
mod tests;
