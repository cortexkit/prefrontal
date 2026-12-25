use super::*;
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

const DAY_MS: i64 = 24 * 60 * 60 * 1000;
const NOW: i64 = 100 * DAY_MS;
const DUE: i64 = NOW - INBOX_RECEIPT_RETENTION_MS;

fn store(name: &str) -> (crate::ScratchDir, AlfonsoCoreStore) {
    let scratch = crate::ScratchDir::new(name);
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        name,
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    (scratch, store)
}

/// One inbox item and its receipt. `ended` is its `terminal_at_ms`; the item
/// is landed unless `state` names another state.
fn item(store: &AlfonsoCoreStore, id: &str, source: &str, state: &str, ended: Option<i64>) {
    store
        .with_conn(|conn| insert_item(conn, id, source, state, ended))
        .unwrap();
}

fn insert_item(
    conn: &Connection,
    id: &str,
    source: &str,
    state: &str,
    ended: Option<i64>,
) -> rusqlite::Result<()> {
    conn.execute(
                "INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,
                   source_json,idempotency_key,notice_json,attention,deliver_after_ms,state,retired_reason,
                   landing_kind,created_at_ms,terminal_at_ms)
                 VALUES(?1,'core',?2,'head','head',?2,'{}',?1,'{}','wake',0,?3,
                   CASE WHEN ?3='retired' THEN 'withdrawn' END,CASE WHEN ?3='landed' THEN 'body' END,1,?4)",
                params![id, source, state, ended],
            )?;
    conn.execute(
        "INSERT INTO inbox_receipt(principal,delegated_source,target_kind,target_id,
                   idempotency_key,equality_hash,item_id,result_json)
                 VALUES('core',?2,'head','head',?1,'hash',?1,'{}')",
        params![id, source],
    )?;
    Ok(())
}

fn receipts(store: &AlfonsoCoreStore) -> Vec<String> {
    store
        .with_read(|conn| {
            conn.prepare("SELECT item_id FROM inbox_receipt ORDER BY item_id")?
                .query_map([], |row| row.get(0))?
                .collect()
        })
        .unwrap()
}

/// The stored floor, with no floor read as the start of time.
fn floor(store: &AlfonsoCoreStore) -> i64 {
    store
        .with_read(stored_floor)
        .unwrap()
        .floor
        .unwrap_or(i64::MIN)
}

#[test]
fn a_timed_out_receipt_page_resumes_at_the_last_checked_clock() {
    let (_scratch, store) = store("inbox-receipt-partial");
    for i in 0..BATCHES_PER_PASS {
        item(
            &store,
            &format!("a-{i}"),
            "worker_notice",
            "landed",
            Some(DUE - 1),
        );
    }
    item(&store, "b-tie", "worker_notice", "landed", Some(DUE - 1));
    item(&store, "c-cutoff", "worker_notice", "landed", Some(DUE));
    item(&store, "d-recent", "worker_notice", "landed", Some(DUE + 1));

    assert_eq!(
        store
            .prune_inbox_receipts_with_budget(NOW, Duration::ZERO)
            .unwrap(),
        BATCHES_PER_PASS
    );
    let remaining = receipts(&store);
    assert_eq!(remaining.len(), 3);
    assert_eq!(remaining[1..], ["c-cutoff", "d-recent"]);
    assert_eq!(floor(&store), DUE - 1);
    assert_eq!(
        store
            .prune_inbox_receipts_with_budget(NOW, Duration::ZERO)
            .unwrap(),
        2
    );
    assert_eq!(receipts(&store), ["d-recent"]);
    assert_eq!(floor(&store), DUE + 1);
    let writers = store.writer_access_call_count();
    assert_eq!(
        store
            .prune_inbox_receipts_with_budget(NOW, Duration::ZERO)
            .unwrap(),
        0
    );
    assert_eq!(store.writer_access_call_count(), writers);
}

#[test]
fn receipts_of_items_ended_past_the_window_are_deleted_and_the_rest_kept() {
    let (_scratch, store) = store("inbox-receipt-window");
    item(&store, "a-landed-old", "worker_notice", "landed", Some(DUE));
    item(
        &store,
        "b-retired-old",
        "user_message",
        "retired",
        Some(DUE - DAY_MS),
    );
    item(
        &store,
        "c-landed-recent",
        "worker_notice",
        "landed",
        Some(DUE + 1),
    );
    item(&store, "d-pending-old", "worker_notice", "pending", None);
    item(
        &store,
        "e-unconfirmed-old",
        "worker_notice",
        "unconfirmed",
        None,
    );
    item(
        &store,
        "f-room-post-old",
        ROOM_POST,
        "landed",
        Some(DUE - DAY_MS),
    );
    item(
        &store,
        "g-room-lifecycle-old",
        ROOM_LIFECYCLE,
        "retired",
        Some(DUE - DAY_MS),
    );

    assert_eq!(store.prune_inbox_receipts(NOW).unwrap(), 2);
    assert_eq!(
        receipts(&store),
        [
            "c-landed-recent",
            "d-pending-old",
            "e-unconfirmed-old",
            "f-room-post-old",
            "g-room-lifecycle-old"
        ]
    );

    let writers = store.writer_access_call_count();
    assert_eq!(store.prune_inbox_receipts(NOW).unwrap(), 0);
    assert_eq!(
        store.writer_access_call_count(),
        writers,
        "a pass with nothing due takes no writer"
    );

    // The recent item falls due a day later, and the next pass finds it.
    assert_eq!(store.prune_inbox_receipts(NOW + DAY_MS).unwrap(), 1);
    assert!(!receipts(&store).contains(&"c-landed-recent".to_owned()));
}

#[test]
fn a_large_backlog_is_deleted_in_bounded_batches_over_passes() {
    let (_scratch, store) = store("inbox-receipt-batches");
    store.prepare_inbox_receipt_indexes().unwrap();
    let per_pass = BATCH * BATCHES_PER_PASS;
    store
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            for i in 0..per_pass + 10 {
                // Kept room posts between the due items: the scan steps over them.
                let due = format!("due-{i:05}");
                insert_item(&tx, &due, "worker_notice", "landed", Some(DUE))?;
                insert_item(&tx, &format!("room-{i:05}"), ROOM_POST, "landed", Some(DUE))?;
            }
            tx.commit()
        })
        .unwrap();
    let ample_time = Duration::from_secs(60);
    assert_eq!(
        store
            .prune_inbox_receipts_with_budget(NOW, ample_time)
            .unwrap(),
        per_pass
    );
    assert_eq!(
        store
            .prune_inbox_receipts_with_budget(NOW, ample_time)
            .unwrap(),
        10
    );
    assert_eq!(
        receipts(&store).len(),
        per_pass + 10,
        "every room-post receipt stays"
    );
    assert!(receipts(&store).iter().all(|id| id.starts_with("room-")));
}

#[test]
fn a_receipt_held_by_a_frozen_agent_move_waits_for_the_move() {
    let (_scratch, store) = store("inbox-receipt-move");
    store.prepare_inbox_receipt_indexes().unwrap();
    item(&store, "moving", "worker_notice", "landed", Some(DUE));
    item(&store, "staying", "worker_notice", "landed", Some(DUE));
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms)
                   VALUES('cut','head','{}','prepared',1);
                 INSERT INTO agent_move_freeze(agent_id,cut_id,inbox_cutoff,entorhinal_epoch)
                   VALUES('head','cut',1,1);
                 INSERT INTO agent_move_member(cut_id,table_name,row_key,ordinal)
                   VALUES('cut','inbox_item',json_array('moving'),1);",
            )
        })
        .unwrap();
    assert_eq!(store.prune_inbox_receipts(NOW).unwrap(), 1);
    assert_eq!(receipts(&store), ["moving"]);

    // The move was abandoned; the next pass after it deletes the held receipt.
    store
        .with_conn(|conn| {
            conn.execute_batch("DELETE FROM agent_move_freeze; DELETE FROM agent_move_member;")
        })
        .unwrap();
    assert_eq!(store.prune_inbox_receipts(NOW + 1).unwrap(), 1);
    assert!(receipts(&store).is_empty());
}

#[test]
fn a_late_old_terminal_stamp_lowers_the_stored_floor_for_the_next_pass() {
    let name = "inbox-receipt-late-stamp";
    let (scratch, store) = store(name);
    store.prepare_inbox_receipt_indexes().unwrap();
    assert_eq!(store.prune_inbox_receipts(NOW).unwrap(), 0);
    assert_eq!(floor(&store), DUE + 1);
    // An item arriving behind the floor, as an agent move imports one with the
    // source computer's stamp, has not been judged: the floor moves back to it.
    item(&store, "late", "worker_notice", "landed", Some(DUE - 1));
    assert_eq!(floor(&store), DUE - 1);
    drop(store);

    let reopened = crate::open_migrated_for_tests(&crate::dev_descriptor(
        name,
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let writers = reopened.writer_access_call_count();
    assert_eq!(
        reopened.prepare_inbox_receipt_indexes().unwrap(),
        Duration::ZERO
    );
    assert_eq!(reopened.writer_access_call_count(), writers);
    assert_eq!(reopened.prune_scheduled_inbox_receipts(NOW + 1).unwrap(), 1);
    assert!(receipts(&reopened).is_empty());
    assert_eq!(floor(&reopened), DUE + 2);
}

#[test]
fn an_item_that_appears_behind_the_floor_during_a_pass_keeps_the_old_floor() {
    let (_scratch, store) = store("inbox-receipt-floor-race");
    assert_eq!(store.prune_inbox_receipts(NOW).unwrap(), 0);
    let read = store.with_read(stored_floor).unwrap();
    // Stamped after the floor but behind the guard: a pass that read before
    // it arrived must not record a floor past it.
    item(&store, "imported", "worker_notice", "landed", Some(DUE + 5));
    assert!(!store
        .with_conn(|conn| record_floor(conn, DUE + 10, read))
        .unwrap());
    assert_eq!(floor(&store), DUE + 1);
    assert_eq!(store.prune_inbox_receipts(NOW + 10).unwrap(), 1);
    assert_eq!(floor(&store), DUE + 11);
}

#[test]
fn a_restart_resumes_from_the_stored_floor_instead_of_rereading_ended_items() {
    let name = "inbox-receipt-restart-floor";
    let (scratch, store) = store(name);
    store.prepare_inbox_receipt_indexes().unwrap();
    const ENDED: i64 = 4096;
    // Ended room posts whose receipts are kept, and ended items whose
    // receipts an earlier pass already deleted: all judged history.
    store
        .with_conn(|conn| {
            conn.execute_batch(&format!(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<{ENDED})
                 INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,
                     source_json,idempotency_key,notice_json,attention,deliver_after_ms,state,landing_kind,
                     created_at_ms,terminal_at_ms)
                 SELECT printf('ended-%05d',i),'core',CASE WHEN i%2=0 THEN '{ROOM_POST}' ELSE 'worker_notice' END,
                     'head','head','notice','{{}}',printf('ended-%05d',i),'{{}}','wake',0,'landed','body',1,i FROM n;
                 INSERT INTO inbox_receipt(principal,delegated_source,target_kind,target_id,idempotency_key,
                     equality_hash,item_id,result_json)
                 SELECT 'core',delegated_source,'head','head',item_id,'hash',item_id,'{{}}'
                   FROM inbox_item WHERE delegated_source='{ROOM_POST}';"
            ))
        })
        .unwrap();
    assert_eq!(store.prune_inbox_receipts(NOW).unwrap(), 0);
    drop(store);

    let reopened = crate::open_migrated_for_tests(&crate::dev_descriptor(
        name,
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    // The ended items the first candidate read after a start walks: every
    // one from the floor up to the cutoff, through the terminal index.
    let walked = |from: i64| -> i64 {
        reopened
            .with_read(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM inbox_item INDEXED BY inbox_item_terminal
                      WHERE terminal_at_ms >= ?1 AND terminal_at_ms <= ?2",
                    params![from, DUE + 1],
                    |row| row.get(0),
                )
            })
            .unwrap()
    };
    let resumed = floor(&reopened);
    eprintln!(
        "first pass after a restart walks {} ended items from the start of time, {} from the stored floor",
        walked(i64::MIN),
        walked(resumed)
    );
    assert_eq!(walked(i64::MIN), ENDED);
    assert_eq!(resumed, DUE + 1);
    assert_eq!(walked(resumed), 0);
    let writers = reopened.writer_access_call_count();
    assert_eq!(reopened.prune_inbox_receipts(NOW).unwrap(), 0);
    assert_eq!(reopened.writer_access_call_count(), writers);
}

#[test]
fn a_failed_covering_index_build_leaves_a_bounded_wait_and_a_usable_fallback() {
    let (_scratch, store) = store("inbox-receipt-index-failure");
    item(&store, "due", "worker_notice", "landed", Some(DUE));
    store
        .with_conn_mut(|conn| {
            conn.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
                AuthAction::CreateIndex {
                    index_name: TERMINAL_INDEX,
                    ..
                } => Authorization::Deny,
                _ => Authorization::Allow,
            }))
        })
        .unwrap();
    assert!(store.prepare_inbox_delivery_retention_indexes().is_err());
    store
        .with_read(|conn| {
            let cols: String = conn.query_row(
                "SELECT group_concat(name) FROM pragma_index_info(?1)",
                [TERMINAL_INDEX],
                |r| r.get(0),
            )?;
            assert_eq!(
                cols, "terminal_at_ms",
                "the DROP rolled back with the failed CREATE"
            );
            Ok(())
        })
        .unwrap();
    let start = Instant::now();
    assert_eq!(
        store.prune_scheduled_inbox_receipts_at(NOW, start).unwrap(),
        0
    );
    assert_eq!(
        store
            .prune_scheduled_inbox_receipts_at(NOW, start + INDEX_WAIT - Duration::from_secs(1))
            .unwrap(),
        0
    );
    assert_eq!(floor(&store), i64::MIN);
    assert_eq!(
        store
            .prune_scheduled_inbox_receipts_at(NOW, start + INDEX_WAIT)
            .unwrap(),
        1
    );
    store
        .with_conn_mut(|conn| conn.authorizer(None::<fn(AuthContext<'_>) -> Authorization>))
        .unwrap();
    store.prepare_inbox_delivery_retention_indexes().unwrap();
    store
        .with_read(|conn| {
            assert!(receipt_index_installed(
                conn,
                TERMINAL_INDEX,
                TERMINAL_INDEX_SQL
            )?);
            assert!(receipt_index_installed(
                conn,
                RECEIPT_INDEX,
                RECEIPT_INDEX_SQL
            )?);
            Ok(())
        })
        .unwrap();
}

#[test]
fn cold_candidate_scan_covers_retained_history() {
    let (scratch, store) = store("inbox-receipt-index-cover");
    store.with_conn(|conn| conn.execute_batch(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<8192)
         INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,
             source_json,idempotency_key,notice_json,attention,deliver_after_ms,state,landing_kind,created_at_ms,terminal_at_ms)
         SELECT printf('history-%05d',i),'core','room_post','head','head','room_post','{}',printf('history-%05d',i),
             json_quote(printf('%03500d',i)),'wake',0,'landed','body',1,i FROM n;
         INSERT INTO inbox_receipt(principal,delegated_source,target_kind,target_id,idempotency_key,equality_hash,item_id,result_json)
         SELECT 'core','room_post','head','head',item_id,'hash',item_id,'{}' FROM inbox_item WHERE insert_seq % 2=0;"
    )).unwrap();
    // Eligibility belongs to each receipt, not the item's family or its first receipt.
    item(&store, "mixed", ROOM_LIFECYCLE, "landed", Some(DUE));
    store.with_conn(|conn| conn.execute_batch(
        "INSERT INTO inbox_receipt(principal,delegated_source,target_kind,target_id,idempotency_key,equality_hash,item_id,result_json)
         VALUES('core','worker_notice','head','head','mixed','hash','mixed','{}');"
    )).unwrap();
    store.prepare_inbox_receipt_indexes().unwrap();

    let conn = Connection::open_with_flags(
        scratch.join("store.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let bindings = params![i64::MIN, DUE, ROOM_POST, ROOM_LIFECYCLE, BATCH as i64];
    let plan = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {CANDIDATES_SQL}"))
        .unwrap()
        .query_map(bindings, |row| row.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert!(
        plan.iter()
            .any(|line| line.contains("USING COVERING INDEX inbox_item_terminal")),
        "{plan:?}"
    );
    assert!(
        plan.iter()
            .any(|line| line.contains("USING COVERING INDEX inbox_receipt_item")),
        "{plan:?}"
    );
    assert!(
        !plan.iter().any(|line| line.contains("TEMP B-TREE")),
        "{plan:?}"
    );

    let finished = crate::inbox::delivery_retention::finished_item_candidate_sql();
    let finished_plan = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {finished}"))
        .unwrap()
        .query_map(params![DUE + 1, DUE, 0, 128], |row| row.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert!(
        finished_plan
            .iter()
            .any(|line| line.contains("terminal_at_ms=?")
                && (line.contains("insert_seq>?") || line.contains("rowid>?"))),
        "{finished_plan:?}"
    );

    conn.execute_batch("PRAGMA mmap_size=0; PRAGMA cache_size=-2048; PRAGMA shrink_memory")
        .unwrap();
    let cache_misses = |reset| {
        let (mut value, mut high) = (0, 0);
        // The connection stays alive and SQLite initializes both counters.
        assert_eq!(
            unsafe {
                rusqlite::ffi::sqlite3_db_status(
                    conn.handle(),
                    rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS,
                    &mut value,
                    &mut high,
                    reset,
                )
            },
            rusqlite::ffi::SQLITE_OK
        );
        value
    };
    cache_misses(1);
    let hits = conn
        .prepare(CANDIDATES_SQL)
        .unwrap()
        .query_map(bindings, |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(hits, ["mixed"]);
    let misses = cache_misses(0);
    assert!(misses < 350, "retained history read {misses} pages");

    assert_eq!(store.prune_scheduled_inbox_receipts(NOW).unwrap(), 1);
    store
        .with_read(|conn| {
            let source: String = conn.query_row(
                "SELECT delegated_source FROM inbox_receipt WHERE item_id='mixed'",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(source, ROOM_LIFECYCLE);
            Ok(())
        })
        .unwrap();
}
