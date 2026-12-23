//! `open_snapshot`: what it pins and what it reads.

use std::path::PathBuf;

use rusqlite::{Connection, OpenFlags};

use crate::store_snapshot::open_snapshot;
use crate::{dev_descriptor, AlfonsoCoreStore, ScratchDir};

fn migrated_store(label: &str) -> (AlfonsoCoreStore, PathBuf) {
    let dir = ScratchDir::new(label);
    let path = dir.join("store.db");
    let desc = dev_descriptor("store-snapshot-tests", path.to_string_lossy());
    let store = crate::open_migrated_for_tests(&desc)
        .unwrap()
        .with_test_scratch(dir);
    (store, path)
}

fn generations(conn: &Connection) -> rusqlite::Result<i64> {
    conn.query_row("SELECT COUNT(*) FROM board_owner_generation", [], |row| {
        row.get(0)
    })
}

fn commit_generation(store: &AlfonsoCoreStore, agent: &str) {
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO board_owner_generation(agent, generation) VALUES(?1, 1)",
                [agent],
            )
        })
        .unwrap();
}

/// A deferred read transaction takes its snapshot at its first read. Once
/// `open_snapshot` has run, a commit that lands afterwards stays out of every
/// later read in the same transaction; without it, the first read after that
/// commit sees it, which shows this check can tell the two apart.
#[test]
fn a_commit_after_open_snapshot_is_not_visible_inside_it() {
    let (store, _path) = migrated_store("snapshot-pin");
    commit_generation(&store, "before");
    let before = store.with_read(generations).unwrap();
    let pinned = store
        .with_read(|conn| {
            open_snapshot(conn)?;
            commit_generation(&store, "after-pinned");
            generations(conn)
        })
        .unwrap();
    assert_eq!(
        pinned, before,
        "a commit after open_snapshot leaked into its snapshot"
    );
    let unpinned = store
        .with_read(|conn| {
            commit_generation(&store, "after-unpinned");
            generations(conn)
        })
        .unwrap();
    assert_eq!(unpinned, before + 2, "an unpinned read sees both commits");
}

/// Pages one statement reads from the file with an empty page cache, as the
/// first read after any commit has, at the start of a read transaction.
pub(crate) fn cold_pages(conn: &Connection, read: impl FnOnce(&Connection)) -> i64 {
    conn.execute_batch("PRAGMA shrink_memory; BEGIN").unwrap();
    let (mut misses, mut high) = (0, 0);
    // The connection is borrowed for this call; SQLite owns the live handle.
    let reset = unsafe {
        rusqlite::ffi::sqlite3_db_status(
            conn.handle(),
            rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS,
            &mut misses,
            &mut high,
            1,
        )
    };
    assert_eq!(reset, rusqlite::ffi::SQLITE_OK);
    read(conn);
    let status = unsafe {
        rusqlite::ffi::sqlite3_db_status(
            conn.handle(),
            rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS,
            &mut misses,
            &mut high,
            0,
        )
    };
    assert_eq!(status, rusqlite::ffi::SQLITE_OK);
    conn.execute_batch("COMMIT").unwrap();
    i64::from(misses)
}

/// Every journal evaluation and `with_snapshot` read opens its snapshot after
/// some commit, with a cold page cache. The schema version sits in the
/// database header, so pinning reads that one page, where counting the
/// schema's rows read every page of `sqlite_schema` (over a hundred on a
/// migrated store).
#[test]
fn open_snapshot_reads_one_page_on_a_cold_cache() {
    let (_store, path) = migrated_store("snapshot-pages");
    let reader = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    // Load the schema first, as every pooled reader already has.
    reader
        .query_row("SELECT COUNT(*) FROM sqlite_schema", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap();
    let schema_pages: i64 = reader
        .query_row(
            "SELECT COUNT(*) FROM dbstat WHERE name = 'sqlite_schema' AND pagetype != 'overflow'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        schema_pages > 50,
        "a migrated schema spans many pages: {schema_pages}"
    );
    let pinned = cold_pages(&reader, |conn| open_snapshot(conn).unwrap());
    assert_eq!(pinned, 1, "open_snapshot reads only the header page");
    let walked = cold_pages(&reader, |conn| {
        conn.query_row("SELECT count(*) FROM sqlite_schema", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap();
    });
    assert!(
        walked >= schema_pages,
        "the schema walk this replaced reads every schema page: {walked} of {schema_pages}"
    );
}
