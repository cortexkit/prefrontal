use std::path::Path;

use rusqlite::{
    params, Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior,
};

use super::{DAY_MS, RETENTION_MS};
use crate::{AlfonsoCoreStore, CoreStoreError};

mod queries;
#[cfg(test)]
pub(crate) use queries::plan_variant;

const WINDOW_MS: i64 = 8 * DAY_MS;

/// Whether any receipts could not be carried during the exchange.
pub type CarryResult = Result<bool, CoreStoreError>;

pub fn carry(target: &Path, leaving: &Path) -> CarryResult {
    let now = crate::now_ms();
    if !target
        .try_exists()
        .map_err(|error| CoreStoreError::new(error.to_string()))?
    {
        return Ok(false);
    }
    match Connection::open_with_flags(target, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .and_then(|conn| table(&conn, "accepted_before"))
    {
        Ok(true) => {}
        Ok(false) => return Ok(true),
        Err(error) => {
            tracing::warn!(%error, "could not read the receipts table in the saved store");
            return Ok(true);
        }
    }
    let result = (|| {
        let target = Connection::open_with_flags(target, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        let incomplete = carry_into(&target, Some(leaving), now)?;
        let busy: i64 =
            target.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))?;
        if busy != 0 {
            return Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                Some("checkpoint of saved store did not finish".into()),
            ));
        }
        target.close().map_err(|(_, error)| error)?;
        Ok(incomplete)
    })();
    result.map_err(|error: rusqlite::Error| CoreStoreError::new(error.to_string()))
}

impl AlfonsoCoreStore {
    pub fn carry_before_place(&self, leaving: Option<&Path>, now: i64) -> CarryResult {
        self.with_conn(|conn| carry_into(conn, leaving, now))
    }
}

fn table(conn: &Connection, name: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached("SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1")?
        .exists([name])
}

fn carry_into(target: &Connection, leaving: Option<&Path>, now: i64) -> rusqlite::Result<bool> {
    if !table(target, "accepted_before")? {
        return Ok(true);
    }
    let tx = Transaction::new_unchecked(target, TransactionBehavior::Immediate)?;
    let mut incomplete = false;
    if let Some(leaving) = leaving {
        match Connection::open_with_flags(leaving, OpenFlags::SQLITE_OPEN_READ_ONLY) {
            Ok(source) => {
                tx.execute_batch("SAVEPOINT receipts")?;
                if !copy(&tx, &source, now)? {
                    // A read failure discards every family, including rows read before it.
                    tx.execute_batch("ROLLBACK TO receipts")?;
                    incomplete = true;
                }
                tx.execute_batch("RELEASE receipts")?;
            }
            Err(error) => {
                tracing::warn!(%error, "could not open the store leaving the exchange");
                incomplete = true;
            }
        }
    }
    raise_floors(&tx, None, now)?;
    tx.commit()?;
    Ok(incomplete)
}

fn copy(target: &Connection, source: &Connection, now: i64) -> rusqlite::Result<bool> {
    let cutoff = now.saturating_sub(WINDOW_MS);
    let mut keep = target.prepare_cached(
        "INSERT INTO accepted_before(family,key,reply_json,accepted_at_ms,exchanged_at_ms)
         VALUES (?1,?2,?3,?4,?5)
         ON CONFLICT(family,key) DO UPDATE SET reply_json=excluded.reply_json
           WHERE accepted_before.reply_json IS NULL AND excluded.reply_json IS NOT NULL",
    )?;
    // Distinguish a source read failure (the exchange goes on) from a target
    // write failure (the exchange must not publish that target).
    macro_rules! read_source {
        ($read:expr) => {
            match $read {
                Ok(value) => value,
                Err(error) => {
                    tracing::warn!(%error, "could not read receipts from the store leaving the exchange");
                    return Ok(false);
                }
            }
        };
    }
    let inherited = read_source!(table(source, "accepted_before"));
    if inherited {
        let mut statement = read_source!(source.prepare(
            "SELECT family,key,reply_json,accepted_at_ms,exchanged_at_ms FROM accepted_before
             WHERE exchanged_at_ms>=?1",
        ));
        let mut rows = read_source!(statement.query([now.saturating_sub(RETENTION_MS)]));
        while let Some(row) = read_source!(rows.next()) {
            keep.execute(params![
                read_source!(row.get::<_, String>(0)),
                read_source!(row.get::<_, String>(1)),
                read_source!(row.get::<_, Option<String>>(2)),
                read_source!(row.get::<_, i64>(3)),
                read_source!(row.get::<_, i64>(4)),
            ])?;
        }
    }
    for (family, sql) in queries::source_queries() {
        let mut statement = read_source!(source.prepare(&sql));
        let mut rows = read_source!(statement.query([cutoff]));
        while let Some(row) = read_source!(rows.next()) {
            keep.execute(params![
                family,
                read_source!(row.get::<_, String>(0)),
                read_source!(row.get::<_, Option<String>>(1)),
                read_source!(row.get::<_, i64>(2)),
                now
            ])?;
        }
    }
    let floors = read_source!(CounterFloors::read(source));
    raise_floors(target, Some(floors), now)?;
    Ok(true)
}

#[derive(Default)]
struct CounterFloors {
    notice: i64,
    mute: i64,
    dnd: i64,
}

impl CounterFloors {
    fn read(conn: &Connection) -> rusqlite::Result<Self> {
        fn max_id(conn: &Connection, name: &str, query: &str) -> rusqlite::Result<i64> {
            let id: Option<i64> =
                conn.query_row(&format!("SELECT MAX(id) FROM {name}"), [], |row| row.get(0))?;
            let floor: Option<i64> = conn.query_row(query, [name], |row| row.get(0)).optional()?;
            Ok(id.unwrap_or_default().max(floor.unwrap_or_default()))
        }

        let floors = if table(conn, "user_notice_id_floor")? {
            "SELECT last_id FROM user_notice_id_floor WHERE table_name=?1"
        } else {
            "SELECT NULL WHERE ?1=NULL"
        };
        Ok(Self {
            notice: max_id(conn, "user_notice", floors)?,
            mute: max_id(conn, "user_notice_mute", floors)?,
            dnd: conn
                .query_row(
                    "SELECT seq FROM sqlite_sequence WHERE name='inbox_dnd_interval'",
                    [],
                    |row| row.get(0),
                )
                .optional()?
                .unwrap_or_default(),
        })
    }
}

fn raise_floors(
    conn: &Connection,
    source: Option<CounterFloors>,
    now: i64,
) -> rusqlite::Result<()> {
    let floors = source.unwrap_or_default();
    let seconds = now / 1000;
    for (table, floor) in [
        ("user_notice", floors.notice),
        ("user_notice_mute", floors.mute),
    ] {
        conn.execute(
            "UPDATE user_notice_id_floor SET last_id=MAX(last_id,?2) WHERE table_name=?1",
            params![table, seconds.max(floor)],
        )?;
    }
    let floor = seconds.max(floors.dnd);
    if conn.execute(
        "UPDATE sqlite_sequence SET seq=MAX(seq,?1) WHERE name='inbox_dnd_interval'",
        [floor],
    )? == 0
    {
        conn.execute(
            "INSERT INTO sqlite_sequence(name,seq) VALUES('inbox_dnd_interval',?1)",
            [floor],
        )?;
    }
    Ok(())
}
