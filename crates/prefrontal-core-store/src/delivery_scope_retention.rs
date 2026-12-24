//! Bounded retention for settled delivery bodies and removed worker scopes.

use std::sync::Mutex;
use std::time::Instant;

use rusqlite::{params, Connection, Row};

use crate::retention_writer_budget::{apply_prefix, WRITE_BUDGET};
use crate::startup_indexes::{DELIVERY_BODY_RETENTION, SCOPE_RETENTION_INDEXES};
use crate::{AlfonsoCoreStore, CoreStoreError};

macro_rules! delivery_time {
    () => {
        "COALESCE(d.bounced_at_ms, d.queued_at_ms)"
    };
}

macro_rules! terminal_delivery {
    () => {
        "(d.state = 'accepted_delivered' OR d.bounced_at_ms IS NOT NULL)
         AND length(d.canonical_body_bytes) > 0 AND COALESCE(d.bounced_at_ms, d.queued_at_ms) IS NOT NULL"
    };
}

// Let peer_messages retention apply the settlement clock first. Federation
// reads file metadata from the canonical body while the peer copy exists.
// Agent moves verify row digests, so don't change a row in an active move.
macro_rules! delivery_unreferenced {
    () => {
        "NOT EXISTS (SELECT 1 FROM peer_messages p WHERE p.id = d.delivery_id AND p.recipient_agent_id = d.agent_id)
         AND NOT EXISTS (SELECT 1 FROM agent_move_freeze f WHERE f.agent_id = d.agent_id)
         AND NOT EXISTS (SELECT 1 FROM agent_move_incoming i WHERE i.agent_id = d.agent_id AND i.phase <> 'done')"
    };
}
pub(crate) use delivery_unreferenced;

macro_rules! delivery_page {
    ($seek:literal, $($order:expr),+) => {
        concat!(
            "SELECT ",
            delivery_time!(),
            ", d.rowid, d.agent_id, d.delivery_id, ",
            delivery_unreferenced!(),
            " FROM agent_delivery d INDEXED BY agent_delivery_body_retention_idx WHERE ",
            terminal_delivery!(),
            " AND ",
            delivery_time!(),
            $seek,
            " AND ",
            delivery_time!(),
            " < ?3 ORDER BY ",
            $($order),+,
            " LIMIT ?4"
        )
    };
}

pub(crate) const DELIVERY_PAGE: [&str; 2] = [
    delivery_page!(" = ?1 AND d.rowid > ?2", "d.rowid"),
    delivery_page!(" > ?1", delivery_time!(), ", d.rowid"),
];

// Keep the receipt and request hash for dedupe and agent-move export until the
// whole row goes (`spent_row_retention`).
const CLEAR_BODY: &str = concat!(
    "UPDATE agent_delivery AS d SET canonical_body_bytes = x''
     WHERE d.agent_id = ?1 AND d.delivery_id = ?2 AND ",
    terminal_delivery!(),
    " AND ",
    delivery_time!(),
    " < ?3 AND ",
    delivery_unreferenced!()
);

macro_rules! removed_scope {
    () => {
        "s.kind = 'worker' AND s.removed_at IS NOT NULL
         AND (s.task_id IS NOT NULL OR s.sidekick_session IS NOT NULL)"
    };
}

// A worker can revive at a higher epoch until its task is finalized. References
// are checked by ref rather than epoch: an older open call still needs cleanup.
// The worker scope determines who may read its inbox items by ID, even after
// delivery. Keep it until inbox-item retention no longer has any to delete.
// Wait for the seat-permission backfill to represent older open sidekick asks
// in the seat_permission_open/ rows checked below.
macro_rules! scope_unreferenced {
    () => {
        "NOT EXISTS (SELECT 1 FROM manager_task t WHERE t.background_task_id = s.task_id AND t.finalized_at IS NULL)
         AND NOT EXISTS (SELECT 1 FROM inbox_item i INDEXED BY inbox_item_due
                         WHERE i.target_kind = 'worker' AND i.target_id = s.task_id)
         AND NOT EXISTS (SELECT 1 FROM awaited_work w INDEXED BY awaited_work_owner
                         WHERE w.owner_kind = 'worker' AND w.owner_id = s.task_id AND w.state = 'open')
         AND NOT EXISTS (SELECT 1 FROM work_item_executions e INDEXED BY work_item_executions_background_task_id_idx
                         CROSS JOIN work_items w ON w.id = e.work_item_id
                         WHERE e.background_task_id = s.task_id AND w.status NOT IN ('done','cancelled','settled'))
         AND NOT EXISTS (SELECT 1 FROM session_scope c INDEXED BY session_scope_live_parent_idx
                         WHERE c.parent_ref = s.scope_ref AND c.removed_at IS NULL)
         AND NOT EXISTS (SELECT 1 FROM relay_record r INDEXED BY relay_record_open_scope_idx
                         WHERE r.scope_ref = s.scope_ref AND r.open = 1)
         AND NOT EXISTS (SELECT 1 FROM held_worker_ask a INDEXED BY held_worker_ask_live_scope_idx
                         WHERE a.scope_ref = s.scope_ref AND a.state IN ('held', 'published'))
         AND NOT EXISTS (SELECT 1 FROM codemode_run_scope r INDEXED BY codemode_run_scope_unsettled_invoking_idx
                         WHERE r.invoking_ref = s.scope_ref AND (r.lifecycle <> 'terminal' OR r.end_settled = 0))
         AND (s.sidekick_session IS NULL OR EXISTS (SELECT 1 FROM module_config b
                         WHERE b.key = 'seat_permission_backfill/v1' AND json_extract(b.value_json, '$.after') = 'done'))
         AND NOT EXISTS (SELECT 1 FROM module_config c INDEXED BY module_config_open_seat_scope_idx
                         WHERE c.key >= 'seat_permission_open/' AND c.key < 'seat_permission_open0'
                           AND CAST(json_extract(CASE WHEN json_valid(c.value_json) THEN c.value_json END,
                                                 '$.asker.scope_ref') AS TEXT) = s.scope_ref)
         AND NOT EXISTS (SELECT 1 FROM sidekick_session_binding b
                         WHERE b.scope_ref = s.scope_ref AND (
                           EXISTS (SELECT 1 FROM agent_sidekick_work w
                                   WHERE w.request_id = b.request_id
                                     AND w.status NOT IN ('answered','failed','lost','cancelled','timed_out'))
                           OR EXISTS (SELECT 1 FROM awaited_work w WHERE w.module_id = 'prefrontal'
                                       AND w.work_key = b.request_id AND w.state = 'open')
                         ))"
    };
}

macro_rules! scope_page {
    ($seek:literal, $order:literal) => {
        concat!(
            "SELECT s.removed_at, s.rowid, s.scope_ref, ",
            scope_unreferenced!(),
            " FROM session_scope s INDEXED BY session_scope_removed_retention_idx WHERE ",
            removed_scope!(),
            " AND s.removed_at",
            $seek,
            " AND s.removed_at < ?3 ORDER BY ",
            $order,
            " LIMIT ?4"
        )
    };
}

pub(crate) const SCOPE_PAGE: [&str; 2] = [
    scope_page!(" = ?1 AND s.rowid > ?2", "s.rowid"),
    scope_page!(" > ?1", "s.removed_at, s.rowid"),
];

pub(crate) const SCOPE_CAN_DELETE: &str = concat!(
    "SELECT EXISTS (SELECT 1 FROM session_scope s WHERE s.scope_ref = ?1 AND s.removed_at < ?2 AND ",
    removed_scope!(), " AND ", scope_unreferenced!(), ")"
);

type Position = (i64, i64);
type Page<T> = Vec<(Position, T, bool)>;

fn read_page<T>(
    c: &Connection,
    statements: [&str; 2],
    (time, rowid): Position,
    cutoff: i64,
    mut limit: i64,
    mut row: impl FnMut(&Row<'_>) -> rusqlite::Result<(Position, T, bool)>,
) -> rusqlite::Result<Page<T>> {
    // Both seeks bound work even when many rows share a timestamp. A tuple
    // inequality on an expression can seek only the time and rescan its ties.
    let mut page = Vec::new();
    for sql in statements {
        let mut stmt = c.prepare_cached(sql)?;
        for result in stmt.query_map(params![time, rowid, cutoff, limit], &mut row)? {
            page.push(result?);
            limit -= 1;
        }
        if limit == 0 {
            break;
        }
    }
    Ok(page)
}

#[derive(Default)]
pub(crate) struct Cursors {
    delivery: Mutex<Option<Position>>,
    scope: Mutex<Option<Position>>,
}

impl AlfonsoCoreStore {
    /// Clear a bounded page of terminal bodies, retaining the delivery receipts.
    pub fn clear_settled_agent_delivery_bodies(
        &self,
        cutoff: i64,
        limit: usize,
    ) -> Result<usize, CoreStoreError> {
        self.delivery_scope_retention_page(
            &self.delivery_scope_retention.delivery,
            limit,
            |c, position, limit| {
                if !DELIVERY_BODY_RETENTION.present(c)? {
                    return Ok(Vec::new());
                }
                read_page(c, DELIVERY_PAGE, position, cutoff, limit, |r| {
                    Ok((
                        (r.get(0)?, r.get(1)?),
                        (r.get::<_, String>(2)?, r.get::<_, String>(3)?),
                        r.get(4)?,
                    ))
                })
            },
            |c, (agent, delivery)| {
                c.prepare_cached(CLEAR_BODY)?
                    .execute(params![agent, delivery, cutoff])
            },
        )
    }

    /// Delete one bounded page of removed manager-worker and sidekick scopes.
    pub fn prune_removed_session_scopes(
        &self,
        cutoff: i64,
        limit: usize,
    ) -> Result<usize, CoreStoreError> {
        self.delivery_scope_retention_page(
            &self.delivery_scope_retention.scope,
            limit,
            |c, position, limit| {
                for index in SCOPE_RETENTION_INDEXES {
                    if !index.present(c)? {
                        return Ok(Vec::new());
                    }
                }
                read_page(c, SCOPE_PAGE, position, cutoff, limit, |r| {
                    Ok(((r.get(0)?, r.get(1)?), r.get::<_, String>(2)?, r.get(3)?))
                })
            },
            |c, scope| {
                let can_delete = c
                    .prepare_cached(SCOPE_CAN_DELETE)?
                    .query_row(params![scope, cutoff], |r| r.get::<_, bool>(0))?;
                if !can_delete {
                    return Ok(0);
                }
                c.prepare_cached("DELETE FROM sidekick_session_binding WHERE scope_ref = ?1")?
                    .execute([scope])?;
                c.prepare_cached("DELETE FROM session_scope WHERE scope_ref = ?1")?
                    .execute([scope])
            },
        )
    }

    fn delivery_scope_retention_page<T>(
        &self,
        cursor: &Mutex<Option<Position>>,
        limit: usize,
        read: impl FnOnce(&Connection, Position, i64) -> rusqlite::Result<Page<T>>,
        change: impl Fn(&Connection, &T) -> rusqlite::Result<usize>,
    ) -> Result<usize, CoreStoreError> {
        let limit = limit.clamp(1, i64::MAX as usize);
        let mut after = cursor.lock().unwrap_or_else(|error| error.into_inner());
        let page =
            self.with_read(|c| read(c, after.unwrap_or((i64::MIN, i64::MIN)), limit as i64))?;
        let (changed, consumed) = if page.iter().any(|(_, _, unreferenced)| *unreferenced) {
            self.with_conn(|c| {
                let deadline = Instant::now() + WRITE_BUDGET;
                let tx = crate::board_generations::transaction(c)?;
                let result = apply_prefix(&page, deadline, |(_, key, unreferenced)| {
                    if *unreferenced {
                        change(&tx, key)
                    } else {
                        Ok(0)
                    }
                })?;
                tx.commit_input()?;
                Ok(result)
            })?
        } else {
            (0, page.len())
        };
        // Advance over protected candidates too. The next sweep revisits them,
        // but the oldest protected row cannot starve later eligible rows.
        *after = if consumed < page.len() || page.len() == limit {
            Some(page[consumed - 1].0)
        } else {
            None
        };
        Ok(changed)
    }
}

#[cfg(test)]
mod tests;
