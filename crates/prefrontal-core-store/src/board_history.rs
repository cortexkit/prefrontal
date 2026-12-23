//! Resumable conversion of the immutable, boot-cutoff board history.

use std::time::{Duration, Instant};

use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};

use crate::board_manifest::{self, RoomManifest};
use crate::board_records::{append_prepared, prepare_changes, PreparedChanges};
use crate::{AlfonsoCoreStore, CoreStoreError};

mod diff;
mod plan;
mod source;
mod verify;

type Result<T> = std::result::Result<T, CoreStoreError>;

const PLAN_BATCH_ROWS: usize = 128;
const CONVERT_BATCH_ROWS: usize = 128;
// Target 25 ms from writer transaction begin through commit, allowing 5 ms
// for the commit itself.
const WRITE_BUDGET: Duration = Duration::from_millis(20);

#[derive(Debug, PartialEq, Eq)]
pub struct OpaqueRoom {
    pub room_id: String,
    pub agent: String,
    pub seq: i64,
}

#[derive(Debug, Default)]
pub struct HistoryReport {
    pub verified_rooms: usize,
    /// The first opaque eligible revision in each stopped room.
    pub opaque_rooms: Vec<OpaqueRoom>,
    /// The longest conversion transaction committed by this invocation.
    pub longest_write: Duration,
}

impl AlfonsoCoreStore {
    /// Run after boot on a background worker, with one driver per store.
    /// A stopped worker can call this again: each batch durably records the
    /// rows it covered, and verified or opaque rooms are not traversed again.
    pub fn run_board_history_conversion(&self) -> Result<HistoryReport> {
        drive(self, |_| Ok(()))
    }
}

/// Whether cleanup may delete legacy board rooms and their source events.
/// A room with an opaque revision stays unverified and blocks deletion.
pub fn all_rooms_verified(conn: &Connection) -> rusqlite::Result<bool> {
    if !schema_installed(conn)? {
        return Ok(false);
    }
    conn.query_row(
        "SELECT NOT EXISTS (
           SELECT 1 FROM board_cutover_room r
           WHERE r.agent IS NOT NULL AND NOT EXISTS (
             SELECT 1 FROM board_history_room h WHERE h.room_id = r.room_id AND h.status = 'verified'
           )
         )",
        [],
        |row| row.get(0),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Batch {
    Schema,
    Plan,
    Convert,
    RoomStatus,
}

struct Run<'a> {
    store: &'a AlfonsoCoreStore,
    after_commit: &'a mut dyn FnMut(Batch) -> Result<()>,
    longest_write: Duration,
    write_budget: Duration,
}

impl Run<'_> {
    fn write<T>(
        &mut self,
        batch: Batch,
        f: impl FnOnce(&Connection, &dyn Fn() -> bool) -> rusqlite::Result<T>,
    ) -> Result<T> {
        let (result, elapsed) = self.store.with_conn(|conn| {
            let started = Instant::now();
            // Only history tables and history-only reservations are written.
            // Neither is a board generation input.
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let result = f(&tx, &|| started.elapsed() >= self.write_budget)?;
            tx.commit()?;
            Ok((result, started.elapsed()))
        })?;
        self.longest_write = self.longest_write.max(elapsed);
        (self.after_commit)(batch)?;
        Ok(result)
    }
}

pub(crate) fn schema_installed(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row("SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'board_history_room' AND type = 'table')", [], |row| row.get(0))
}

fn drive(
    store: &AlfonsoCoreStore,
    after_commit: impl FnMut(Batch) -> Result<()>,
) -> Result<HistoryReport> {
    drive_with_budget(store, after_commit, WRITE_BUDGET)
}

fn drive_with_budget(
    store: &AlfonsoCoreStore,
    mut after_commit: impl FnMut(Batch) -> Result<()>,
    write_budget: Duration,
) -> Result<HistoryReport> {
    let Some(manifest) = store.with_read(|conn| {
        if crate::board_room_cleanup::started(conn)? {
            return Ok(None);
        }
        board_manifest::boot_applied(conn)?
            .then(|| board_manifest::load_persisted(conn))
            .transpose()
    })?
    else {
        return Ok(HistoryReport::default());
    };
    let mut run = Run {
        store,
        after_commit: &mut after_commit,
        longest_write: Duration::ZERO,
        write_budget,
    };
    if !store.with_read(schema_installed)? {
        run.write(Batch::Schema, |tx, _| {
            tx.execute_batch(include_str!("board_history/678_board_history.sql"))
        })?;
    }

    let mut remaining = Vec::new();
    let mut report = HistoryReport::default();
    for (room, record) in &manifest.rooms {
        let Some(agent) = record.agent.as_deref() else {
            continue;
        };
        match store.with_read(|conn| room_status(conn, room))? {
            None => remaining.push((room, record, agent)),
            Some(None) => report.verified_rooms += 1,
            Some(Some(seq)) => report.opaque_rooms.push(opaque(room, agent, seq)),
        }
    }
    for &(room, manifest, agent) in &remaining {
        plan::room(&mut run, room, manifest, agent)?;
    }
    for (room, manifest, agent) in remaining {
        let opaque_seq = convert(&mut run, room, manifest, agent)?;
        if let Some(seq) = opaque_seq {
            report.opaque_rooms.push(opaque(room, agent, seq));
        } else {
            store.with_read(|conn| verify::room(conn, room, manifest, agent))?;
            report.verified_rooms += 1;
        }
        run.write(Batch::RoomStatus, |tx, _| {
            tx.execute(
                "INSERT INTO board_history_room VALUES (?1,?2,?3)",
                params![
                    room,
                    if opaque_seq.is_some() {
                        "opaque"
                    } else {
                        "verified"
                    },
                    opaque_seq
                ],
            )?;
            Ok(())
        })?;
    }
    report
        .opaque_rooms
        .sort_unstable_by(|a, b| a.room_id.cmp(&b.room_id));
    report.longest_write = run.longest_write;
    Ok(report)
}

fn opaque(room: &str, agent: &str, seq: i64) -> OpaqueRoom {
    OpaqueRoom {
        room_id: room.to_owned(),
        agent: agent.to_owned(),
        seq,
    }
}

fn room_status(conn: &Connection, room: &str) -> rusqlite::Result<Option<Option<i64>>> {
    conn.prepare_cached("SELECT opaque_seq FROM board_history_room WHERE room_id = ?1")?
        .query_row([room], |row| row.get(0))
        .optional()
}

fn convert(
    run: &mut Run<'_>,
    room: &str,
    manifest: &RoomManifest,
    agent: &str,
) -> Result<Option<i64>> {
    let after = run
        .store
        .with_read(|conn| source::last_converted(conn, room))?;
    let mut diff = diff::RoomDiff::new(room, manifest, after);
    let base = manifest.historical.as_ref().map_or(0, |room| room.seq_base);
    let mut batch = Vec::new();
    let mut rows = 0;
    while let Some(page) = run.store.with_read(|conn| diff.page(conn))? {
        for event in page {
            let op = match event {
                diff::EventDiff::Changes(op) => op,
                diff::EventDiff::Opaque(seq) => {
                    convert_batch(run, room, agent, base, &batch)?;
                    return Ok(Some(seq));
                }
            };
            // Source revisions and their serialized diffs never enter a writer
            // transaction. Count one ledger row in addition to the log rows.
            let cost = op.changes.len() + 1;
            if cost > CONVERT_BATCH_ROWS {
                return Err(CoreStoreError::new(format!(
                    "board history: room {room:?} seq {} exceeds the conversion batch row limit ({cost})", op.seq
                )));
            }
            if rows + cost > CONVERT_BATCH_ROWS {
                convert_batch(run, room, agent, base, &batch)?;
                batch.clear();
                rows = 0;
            }
            rows += cost;
            let op = prepare_changes(op).map_err(|err| CoreStoreError::new(err.to_string()))?;
            batch.push(op);
        }
    }
    convert_batch(run, room, agent, base, &batch)?;
    Ok(None)
}

fn convert_batch(
    run: &mut Run<'_>,
    room: &str,
    agent: &str,
    base: i64,
    mut batch: &[PreparedChanges],
) -> Result<()> {
    while !batch.is_empty() {
        let written = run.write(Batch::Convert, |tx, expired| {
            let mut ledger =
                tx.prepare_cached("INSERT INTO board_history_ledger VALUES (?1,?2,?3)")?;
            for (index, op) in batch.iter().enumerate() {
                if index != 0 && expired() {
                    return Ok(index);
                }
                append_prepared(tx, agent, op)?;
                // Original event sequences resume the transcript scan. A
                // synthetic retirement uses cutoff + the block tip's sequence,
                // so restart knows to resume closing live blocks instead.
                let progress = op.source_seq().unwrap_or_else(|| op.seq - base);
                ledger.execute(params![room, progress, crate::sql_int::bind(op.len())?])?;
            }
            Ok(batch.len())
        })?;
        batch = &batch[written..];
    }
    Ok(())
}

fn failure(message: String) -> rusqlite::Error {
    rusqlite::Error::InvalidParameterName(format!("board history: {message}"))
}
