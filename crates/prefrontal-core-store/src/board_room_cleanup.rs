//! Remove board rooms once their native history no longer depends on the source rows.
//!
//! A room of an agent goes once its history is verified, including the events
//! the import set aside as `held` because no board record exists for their kind
//! (the texts of the retired chat lane). Nothing shows those events. A room of
//! no agent goes too. A board room the import never recorded stays, because
//! nothing has converted it; the clean-up then rests in the phase `held`.
//!
//! When no board room is left, the tables that only board rooms used go, and
//! after them the conversion's own progress records.

use std::time::{Duration, Instant};

use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};

use crate::{board_history, AlfonsoCoreStore, CoreStoreError};

type Result<T> = std::result::Result<T, CoreStoreError>;

const CLEANUP_BATCH_ROWS: usize = 128;

/// The longest pause after a write.
const WRITE_PAUSE_MAX: Duration = Duration::from_millis(500);

/// What only the conversion of a board room reads: where it had got to, and the
/// ids it gave to old items. The converted history is in `board_change_log`, and
/// `board_history_room` says which rooms are verified.
const CONVERSION_TABLES: [(&str, &str); 2] = [
    ("board_history_ledger", "room_id, seq"),
    (
        "board_history_occurrence",
        "room_id, block_id, legacy_key, start_ordinal, start_seq",
    ),
];

/// The next board room that can go.
const NEXT_ROOM_SQL: &str =
    "SELECT m.room_id FROM board_cutover_room m JOIN rooms r USING (room_id)
     WHERE r.mode = 'board' AND (m.agent IS NULL OR EXISTS (
        SELECT 1 FROM board_history_room h
        WHERE h.room_id = m.room_id AND h.status = 'verified'
     )) ORDER BY m.room_id LIMIT 1";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Phase {
    Deleting,
    Held,
    Complete,
}

impl AlfonsoCoreStore {
    /// Called by the board history worker, not by store open.
    pub fn run_board_room_cleanup(&self) -> Result<()> {
        drive(self, |_| Ok(()))
    }
}

/// Before deletion begins, the phase marker commits separately. Each room
/// mapped to an agent in `board_cutover_room` then has an immutable verification
/// record in `board_history_room`. Both tables survive deletion of the source rooms.
pub(crate) fn started(conn: &Connection) -> rusqlite::Result<bool> {
    phase(conn).map(|phase| phase.is_some())
}

fn phase(conn: &Connection) -> rusqlite::Result<Option<Phase>> {
    let exists: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'board_room_cleanup' AND type = 'table')",
        [],
        |row| row.get(0),
    )?;
    if !exists {
        return Ok(None);
    }
    conn.query_row(
        "SELECT phase FROM board_room_cleanup WHERE singleton = 1",
        [],
        |row| match row.get_ref(0)?.as_str()? {
            "deleting" => Ok(Phase::Deleting),
            "held" => Ok(Phase::Held),
            "complete" => Ok(Phase::Complete),
            _ => Err(rusqlite::Error::InvalidQuery),
        },
    )
    .optional()
}

fn drive(
    store: &AlfonsoCoreStore,
    mut after_delete: impl FnMut(usize) -> Result<()>,
) -> Result<()> {
    let mut phase = store.with_read(phase)?;
    if phase == Some(Phase::Complete) {
        return drop_conversion_tables(store, &mut after_delete);
    }
    if phase.is_none() {
        let may_delete = write(store, |tx| {
            if !board_history::all_rooms_verified(tx)? {
                return Ok(false);
            }
            tx.execute_batch(include_str!(
                "board_room_cleanup/679_board_room_cleanup.sql"
            ))?;
            tx.execute("INSERT INTO board_room_cleanup VALUES (1, 'deleting')", [])?;
            Ok(true)
        })?;
        if !may_delete {
            return Ok(());
        }
    }

    loop {
        let room = store.with_read(|conn| {
            conn.query_row(NEXT_ROOM_SQL, [], |row| row.get::<_, String>(0))
                .optional()
        })?;
        let Some(room) = room else { break };
        if phase == Some(Phase::Held) {
            write(store, |tx| {
                tx.execute(
                    "UPDATE board_room_cleanup SET phase = 'deleting' WHERE phase = 'held'",
                    [],
                )
            })?;
            phase = Some(Phase::Deleting);
        }
        delete_room(store, &room, &mut after_delete)?;
    }

    if phase == Some(Phase::Held) {
        return Ok(());
    }
    let held: bool = store.with_read(|conn| {
        conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM rooms WHERE mode = 'board')",
            [],
            |row| row.get(0),
        )
    })?;
    if held {
        return write(store, |tx| {
            tx.execute(
                "UPDATE board_room_cleanup SET phase = 'held' WHERE phase != 'held'",
                [],
            )?;
            Ok(())
        });
    }
    // The projection tables lack foreign keys, so obsolete rows can outlive
    // their room. Empty them in batches before dropping them.
    for (table, columns) in [
        ("board_unresolved_flow_wait", "flow_id, room_id, block_id"),
        ("board_live_blocks", "room_id, block_id"),
        ("board_send_ids", "room_id, send_id"),
        ("board_projection_rooms", "room_id"),
    ] {
        if table == "board_projection_rooms" && !table_exists(store, table)? {
            continue;
        }
        empty_table(store, table, columns, &mut after_delete)?;
    }
    write(store, |tx| {
        tx.execute_batch(
            "DROP TABLE board_live_blocks;
             DROP TABLE IF EXISTS board_projection_rooms;
             DROP TABLE board_send_ids;
             UPDATE board_room_cleanup SET phase = 'complete';",
        )
    })?;
    drop_conversion_tables(store, &mut after_delete)
}

/// Runs once the clean-up is complete, also on a store that completed it before
/// these tables were part of it.
fn drop_conversion_tables(
    store: &AlfonsoCoreStore,
    after_delete: &mut impl FnMut(usize) -> Result<()>,
) -> Result<()> {
    for (table, columns) in CONVERSION_TABLES {
        if !table_exists(store, table)? {
            continue;
        }
        empty_table(store, table, columns, after_delete)?;
        write(store, |tx| tx.execute_batch(&format!("DROP TABLE {table}")))?;
    }
    Ok(())
}

fn table_exists(store: &AlfonsoCoreStore, table: &str) -> Result<bool> {
    store.with_read(|conn| {
        conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = ?1 AND type = 'table')",
            [table],
            |row| row.get(0),
        )
    })
}

fn empty_table(
    store: &AlfonsoCoreStore,
    table: &str,
    columns: &str,
    after_delete: &mut impl FnMut(usize) -> Result<()>,
) -> Result<()> {
    let sql = format!(
        "DELETE FROM {table} WHERE ({columns}) IN (
            SELECT {columns} FROM {table} LIMIT ?1
        )"
    );
    run_delete_batches(
        store,
        CLEANUP_BATCH_ROWS,
        1,
        |tx| tx.execute(&sql, [crate::sql_int::bind(CLEANUP_BATCH_ROWS)?]),
        after_delete,
    )
}

fn write<T>(
    store: &AlfonsoCoreStore,
    f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
) -> Result<T> {
    let (result, held) = store.with_conn(|conn| {
        let started = Instant::now();
        let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
        let result = f(&tx)?;
        tx.commit()?;
        Ok((result, started.elapsed()))
    })?;
    // The writer lock isn't fair: without a pause, the next of several thousand
    // batches would take it again before a message that waits for it.
    std::thread::sleep(held.min(WRITE_PAUSE_MAX));
    Ok(result)
}

fn delete_room(
    store: &AlfonsoCoreStore,
    room: &str,
    after_delete: &mut impl FnMut(usize) -> Result<()>,
) -> Result<()> {
    // Drain the foreign-key children explicitly so no parent delete cascades
    // through an arbitrarily large room. A trigger invalidates cached wake
    // reads by updating `room_wake_read_revision` for each event delete,
    // so an event delete has a cost of two rows.
    for (table, key, cost) in [
        ("room_person_mention", "seq", 1),
        ("room_person_mention_state", "room_id", 1),
        ("room_snapshot_checkpoints", "room_id", 1),
    ] {
        drain(store, room, table, key, cost, after_delete)?;
    }
    drain_pending_wakes(store, room, after_delete)?;
    for (table, key, cost) in [
        ("inbox_room_mandatory_post", "(agent_id, post_seq)", 1),
        ("room_members", "(harness, session_id)", 1),
        ("room_events", "seq", 2),
        ("board_unresolved_flow_wait", "(flow_id, block_id)", 1),
        ("board_live_blocks", "block_id", 1),
        ("board_send_ids", "send_id", 1),
        ("room_quarantine_strikes", "room_id", 1),
    ] {
        drain(store, room, table, key, cost, after_delete)?;
    }
    // Migration 317 retired `board_projection_rooms`; drain its rows only if
    // the store still has that table.
    if table_exists(store, "board_projection_rooms")? {
        drain(
            store,
            room,
            "board_projection_rooms",
            "room_id",
            1,
            after_delete,
        )?;
    }
    let deleted = write(store, |tx| {
        tx.execute(
            "DELETE FROM rooms WHERE room_id = ?1 AND mode = 'board'",
            [room],
        )
    })?;
    after_delete(deleted)
}

fn drain(
    store: &AlfonsoCoreStore,
    room: &str,
    table: &str,
    key: &str,
    cost: usize,
    after_delete: &mut impl FnMut(usize) -> Result<()>,
) -> Result<()> {
    let select = key.trim_start_matches('(').trim_end_matches(')');
    let sql = format!(
        "DELETE FROM {table} WHERE room_id = ?1 AND {key} IN (
           SELECT {select} FROM {table} WHERE room_id = ?1 LIMIT ?2
         )"
    );
    let limit = CLEANUP_BATCH_ROWS / cost;
    run_delete_batches(
        store,
        limit,
        cost,
        |tx| tx.execute(&sql, params![room, crate::sql_int::bind(limit)?]),
        after_delete,
    )
}

fn run_delete_batches(
    store: &AlfonsoCoreStore,
    limit: usize,
    cost: usize,
    delete: impl Fn(&Connection) -> rusqlite::Result<usize>,
    after_delete: &mut impl FnMut(usize) -> Result<()>,
) -> Result<()> {
    loop {
        let deleted = write(store, &delete)?;
        if deleted != 0 {
            after_delete(deleted * cost)?;
        }
        if deleted < limit {
            return Ok(());
        }
    }
}

fn drain_pending_wakes(
    store: &AlfonsoCoreStore,
    room: &str,
    after_delete: &mut impl FnMut(usize) -> Result<()>,
) -> Result<()> {
    // Preserve the membership deletion trigger's tombstones, one per removed
    // wake, before deleting the member that would otherwise write them at once.
    let limit = CLEANUP_BATCH_ROWS / 2;
    loop {
        let deleted = write(store, |tx| {
            let mut delete = tx.prepare_cached(
                "DELETE FROM wake_fire WHERE fire_id IN (
                   SELECT fire_id FROM wake_fire WHERE source_kind = 'room_post'
                   AND source_key = ?1 AND delivered_at IS NULL AND agent_id IN (
                       SELECT agent_id FROM room_members WHERE room_id = ?1
                   ) LIMIT +?2
                 ) RETURNING fire_id",
            )?;
            let mut insert = tx.prepare_cached(
                "INSERT INTO wake_fire_tombstone(fire_id, reason, deleted_at)
                 VALUES (?1, 'membership_removed', CAST(strftime('%s','now') AS INTEGER)*1000)",
            )?;
            let mut rows = delete.query(params![room, crate::sql_int::bind(limit)?])?;
            let mut count = 0;
            while let Some(row) = rows.next()? {
                insert.execute([row.get::<_, String>(0)?])?;
                count += 1;
            }
            Ok(count)
        })?;
        if deleted != 0 {
            after_delete(deleted * 2)?;
        }
        if deleted < limit {
            return Ok(());
        }
    }
}

#[cfg(test)]
#[path = "board_room_cleanup/tests.rs"]
mod tests;
