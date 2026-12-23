use std::path::Path;

use rusqlite::{params, Connection, OpenFlags, Params};

use super::{adopt_a::HAS_WORKER_WORK_SQL, unconfirmed::EXPIRED_RUNNER_RECEIPT_IDS_SQL};
use crate::AlfonsoCoreStore;

fn cold_probe<T>(
    store: &AlfonsoCoreStore,
    db: &Path,
    sql: &str,
    args: impl Params + Copy,
    read: impl Fn(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> (Vec<T>, i32) {
    let c = Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    c.pragma_update(None, "mmap_size", 0).unwrap();
    c.query_row("SELECT name FROM sqlite_schema LIMIT 1", [], |_| Ok(()))
        .unwrap();
    let misses = || {
        let (mut value, mut high) = (0, 0);
        // The connection stays alive and both counters point to writable stack slots.
        assert_eq!(
            unsafe {
                rusqlite::ffi::sqlite3_db_status(
                    c.handle(),
                    rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS,
                    &mut value,
                    &mut high,
                    0,
                )
            },
            rusqlite::ffi::SQLITE_OK,
        );
        value
    };
    let before = misses();
    let rows = store
        .read_undelivered_inbox(sql, |sql| c.prepare(sql)?.query_map(args, &read)?.collect())
        .unwrap();
    (rows, misses() - before)
}

#[test]
fn undelivered_index_probes_do_not_read_parked_pending_heads() {
    let scratch = crate::ScratchDir::new("undelivered-index");
    let db = scratch.join("store.db");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "undelivered-index",
        db.to_string_lossy(),
    ))
    .unwrap();
    store
        .with_board_write_for_test(|c| {
            c.execute_batch(
                "WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<200)
             INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,
                 family,idempotency_key,notice_json,attention,deliver_after_ms,created_at_ms,state)
             SELECT 'held-'||n,'core','test','head','head','room_post','held-'||n,
                 json_object('text', printf('%06000d',n)),'wake',1,n,'pending' FROM seq;",
            )
        })
        .unwrap();
    let worker = || {
        cold_probe(&store, &db, HAS_WORKER_WORK_SQL, [], |r| {
            r.get::<_, bool>(0)
        })
    };
    let runner = || {
        cold_probe(
            &store,
            &db,
            EXPIRED_RUNNER_RECEIPT_IDS_SQL,
            params![super::RUNNER_HEAD_ADAPTER, 1000],
            |r| r.get::<_, String>(0),
        )
    };
    let (old_worker, old_worker_pages) = worker();
    let (old_runner, old_runner_pages) = runner();
    assert_eq!(old_worker, [false]);
    assert!(old_runner.is_empty());

    // Include a worker still in flight and a head with an expired receipt so
    // the two plans must also agree when the index seek finds a match.
    store.with_board_write_for_test(|c| {
        c.execute(
            "INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,
                 adapter,address_json,residence_epoch,delivery_mode,phase,created_at_ms)
             VALUES('inbox-expired','expired','head','head','wake',?1,'{}',1,'queue','sending',1)",
            [super::RUNNER_HEAD_ADAPTER],
        )?;
        c.execute_batch(
            "UPDATE inbox_item SET state='unconfirmed',attempt_id='inbox-expired' WHERE item_id='held-1';
             UPDATE inbox_item SET state='in_flight',target_kind='worker' WHERE item_id='held-2';",
        )
    }).unwrap();
    let fallback_matches = (worker().0, runner().0);
    assert_eq!(
        fallback_matches,
        (vec![true], vec!["inbox-expired".to_owned()])
    );

    // A snapshot taken before the index is built must still support the fallback query.
    let reader = Connection::open_with_flags(&db, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let snapshot = reader.unchecked_transaction().unwrap();
    snapshot
        .query_row("SELECT state FROM inbox_item LIMIT 1", [], |_| Ok(()))
        .unwrap();
    store.prepare_deferred_migration_indexes().unwrap();
    assert!(store
        .read_undelivered_inbox(HAS_WORKER_WORK_SQL, |sql| {
            snapshot.query_row(sql, [], |row| row.get::<_, bool>(0))
        })
        .unwrap());
    snapshot.commit().unwrap();
    assert_eq!((worker().0, runner().0), fallback_matches);
    store
        .with_board_write_for_test(|c| {
            c.execute_batch(
                "UPDATE inbox_item SET state='pending',target_kind='head',attempt_id=NULL
             WHERE item_id IN ('held-1','held-2');",
            )
        })
        .unwrap();
    let (new_worker, new_worker_pages) = worker();
    let (new_runner, new_runner_pages) = runner();
    assert_eq!(new_worker, old_worker);
    assert_eq!(new_runner, old_runner);
    for (probe, old, new) in [
        ("worker existence", old_worker_pages, new_worker_pages),
        (
            "expired runner receipts",
            old_runner_pages,
            new_runner_pages,
        ),
    ] {
        assert!(
            old >= 50 && new <= 4,
            "{probe}: fallback={old} indexed={new} pages"
        );
    }
}
