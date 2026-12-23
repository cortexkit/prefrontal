use rusqlite::{params, Connection, OptionalExtension};
use sha2::{Digest, Sha256};

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static FIXTURE_SEQUENCE: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

/// Keep fixture IDs reproducible through synchronous owner writes without
/// affecting allocation on other threads or after the fixture returns.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn with_fixture_ids<T>(run: impl FnOnce() -> T) -> T {
    struct Restore(Option<u64>);
    impl Drop for Restore {
        fn drop(&mut self) {
            FIXTURE_SEQUENCE.set(self.0);
        }
    }
    let _restore = Restore(FIXTURE_SEQUENCE.replace(Some(1)));
    run()
}

fn candidate(conn: &Connection, prefix: &str) -> rusqlite::Result<String> {
    #[cfg(any(test, feature = "test-support"))]
    if let Some(id) = FIXTURE_SEQUENCE.with(|sequence| {
        let next = sequence.get()?;
        sequence.set(Some(next + 1));
        Some(format!("{prefix}_{next:016x}"))
    }) {
        return Ok(id);
    }
    crate::mint_id(conn, prefix)
}

fn id_taken(conn: &Connection, agent: &str, id: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached(
        "SELECT EXISTS (SELECT 1 FROM board_item WHERE agent = ?1 AND id = ?2)
             OR EXISTS (SELECT 1 FROM board_reserved_id WHERE agent = ?1 AND id = ?2)
             OR EXISTS (SELECT 1 FROM board_lane WHERE agent = ?1 AND id = ?2)
             OR EXISTS (SELECT 1 FROM board_block WHERE agent = ?1 AND block_id = ?2)
             OR EXISTS (SELECT 1 FROM board_cutover_identity WHERE agent = ?1 AND assigned_id = ?2)",
    )?
    .query_row(params![agent, id], |row| row.get(0))
}

/// Mint an id to be written in the caller's writer transaction before another mint.
pub fn mint_item_id(conn: &Connection, agent: &str) -> rusqlite::Result<String> {
    mint_unused_id(conn, agent, "it")
}

pub(crate) fn mint_unused_id(
    conn: &Connection,
    agent: &str,
    prefix: &str,
) -> rusqlite::Result<String> {
    loop {
        let id = candidate(conn, prefix)?;
        if !id_taken(conn, agent, &id)? {
            return Ok(id);
        }
    }
}

/// Reserve an ambiguous or dropped id. A dropped item must be deleted first.
pub fn reserve_item_id(conn: &Connection, agent: &str, id: &str) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO board_reserved_id (agent, id) VALUES (?1, ?2)",
        params![agent, id],
    )?;
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OccurrenceKey<'a> {
    pub room_id: &'a str,
    pub block_id: &'a str,
    pub legacy_key: &'a str,
    pub start_ordinal: i64,
    pub start_seq: i64,
}

impl OccurrenceKey<'_> {
    pub fn canonical(self) -> String {
        let Self {
            room_id,
            block_id,
            legacy_key,
            start_ordinal,
            start_seq,
        } = self;
        format!("{room_id}\x1f{block_id}\x1f{legacy_key}\x1f{start_ordinal}\x1f{start_seq}")
    }
}

/// Claim a history-only id in the caller's writer transaction. Retrying an
/// occurrence returns the reservation already committed for it.
pub fn reserve_history_item_id(
    conn: &Connection,
    agent: &str,
    occurrence: OccurrenceKey<'_>,
) -> rusqlite::Result<String> {
    let key = occurrence.canonical();
    let existing = conn
        .prepare_cached(
            "SELECT id FROM board_reserved_id WHERE agent = ?1 AND occurrence_key = ?2",
        )?
        .query_row(params![agent, key], |row| row.get(0))
        .optional()?;
    if let Some(id) = existing {
        return Ok(id);
    }

    for n in 0u64.. {
        let digest = if n == 0 {
            Sha256::digest(key.as_bytes())
        } else {
            Sha256::digest(format!("{key}\x1f{n}").as_bytes())
        };
        let id = format!(
            "ih_{:012x}",
            u64::from_be_bytes(digest[..8].try_into().unwrap()) >> 16
        );
        if !id_taken(conn, agent, &id)? {
            conn.prepare_cached(
                "INSERT INTO board_reserved_id (agent, id, occurrence_key) VALUES (?1, ?2, ?3)",
            )?
            .execute(params![agent, id, key])?;
            return Ok(id);
        }
    }
    unreachable!("exhausted history id suffixes")
}
