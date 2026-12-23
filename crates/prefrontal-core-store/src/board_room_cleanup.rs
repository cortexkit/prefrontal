//! Remove board rooms once their native history no longer depends on the source rows.

use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};

use crate::{board_history, AlfonsoCoreStore, CoreStoreError};

type Result<T> = std::result::Result<T, CoreStoreError>;

const CLEANUP_BATCH_ROWS: usize = 128;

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
        return Ok(());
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
            conn.query_row(
                "SELECT m.room_id FROM board_cutover_room m JOIN rooms r USING (room_id)
                 WHERE r.mode = 'board' AND (m.agent IS NULL OR NOT EXISTS (
                    SELECT 1 FROM board_cutover_inventory i
                    WHERE i.room_id = m.room_id AND i.disposition = 'held'
                 )) ORDER BY m.room_id LIMIT 1",
                [],
                |row| row.get::<_, String>(0),
            )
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
        if table == "board_projection_rooms" && !projection_rooms_exists(store)? {
            continue;
        }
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
            &mut after_delete,
        )?;
    }
    write(store, |tx| {
        tx.execute_batch(
            "DROP TABLE board_live_blocks;
             DROP TABLE IF EXISTS board_projection_rooms;
             DROP TABLE board_send_ids;
             UPDATE board_room_cleanup SET phase = 'complete';",
        )
    })
}

fn projection_rooms_exists(store: &AlfonsoCoreStore) -> Result<bool> {
    store.with_read(|conn| conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE name='board_projection_rooms' AND type='table')",
        [], |row| row.get(0),
    ))
}

fn write<T>(
    store: &AlfonsoCoreStore,
    f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
) -> Result<T> {
    store.with_conn(|conn| {
        let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
        let result = f(&tx)?;
        tx.commit()?;
        Ok(result)
    })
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
    if projection_rooms_exists(store)? {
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
