use super::*;
use rusqlite::StatementStatus;

const DAY_MS: i64 = 24 * 60 * 60 * 1000;

fn store(name: &str) -> (crate::ScratchDir, AlfonsoCoreStore) {
    let scratch = crate::ScratchDir::new(name);
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        name,
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    (scratch, store)
}

fn count(store: &AlfonsoCoreStore, sql: &str) -> i64 {
    store
        .with_read(|conn| conn.query_row(sql, [], |row| row.get(0)))
        .unwrap()
}

/// Save `n` receipts for room `room` with this outcome and finish time.
fn insert_receipts(
    store: &AlfonsoCoreStore,
    room: &str,
    caller_key: &str,
    outcome: &str,
    finished_at: Option<i64>,
    n: usize,
) {
    store
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            for i in 0..n {
                tx.execute(
                    "INSERT INTO room_hub_request(room_id,caller_key,send_id,event_id,fingerprint,outcome,finished_at)
                     VALUES(?1,?2,?3,?4,'fp',?5,?6)",
                    params![room, caller_key, format!("send-{i}"), format!("{room}-ev-{i}"), outcome, finished_at],
                )?;
            }
            tx.commit()
        })
        .unwrap();
}

fn rooms_left(store: &AlfonsoCoreStore) -> Vec<String> {
    store
        .with_read(|conn| {
            conn.prepare("SELECT DISTINCT room_id FROM room_hub_request ORDER BY room_id")?
                .query_map([], |row| row.get(0))?
                .collect()
        })
        .unwrap()
}

#[test]
fn finished_receipts_past_their_window_are_deleted_and_the_rest_kept() {
    let (_scratch, store) = store("room-hub-request-window");
    let now = 100 * DAY_MS;
    let old = now - ROOM_HUB_REQUEST_REPLAY_WINDOW_MS - 1;
    insert_receipts(&store, "old-committed", "agent", "committed", Some(old), 2);
    insert_receipts(&store, "old-rejected", "agent", "rejected", Some(old), 1);
    insert_receipts(
        &store,
        "boundary",
        "agent",
        "committed",
        Some(now - ROOM_HUB_REQUEST_REPLAY_WINDOW_MS),
        1,
    );
    insert_receipts(
        &store,
        "recent",
        "agent",
        "committed",
        Some(now - DAY_MS),
        1,
    );
    // A write still on its way keeps its receipt however old the store is.
    insert_receipts(&store, "sending", "agent", "sending", None, 1);
    // The operator's stored create reply reads its state from this receipt.
    insert_receipts(
        &store,
        "operator-create",
        "operator_room_create",
        "committed",
        Some(old),
        1,
    );
    // A refusal the app still lists reads its send id from the receipt, and a
    // write still pending must never lose it.
    insert_receipts(&store, "listed-refusal", "agent", "rejected", Some(old), 1);
    insert_receipts(&store, "pending-write", "agent", "rejected", Some(old), 1);
    store
        .with_conn(|conn| {
            conn.execute_batch(&format!(
                "INSERT INTO room_hub_pending(local_seq,room_id,event_id,payload_json,rejected,rejected_until)
                 VALUES (1,'listed-refusal','listed-refusal-ev-0','{{}}',1,{shown}),
                        (2,'pending-write','pending-write-ev-0','{{}}',0,NULL);",
                shown = now + 1,
            ))
        })
        .unwrap();

    let before = store.writer_access_call_count();
    assert_eq!(store.prune_room_hub_requests(now).unwrap(), 3);
    assert!(store.writer_access_call_count() > before);
    assert_eq!(
        rooms_left(&store),
        [
            "boundary",
            "listed-refusal",
            "operator-create",
            "pending-write",
            "recent",
            "sending"
        ]
    );
    let writers = store.writer_access_call_count();
    assert_eq!(store.prune_room_hub_requests(now).unwrap(), 0);
    assert_eq!(
        store.writer_access_call_count(),
        writers,
        "a pass with nothing due takes no writer"
    );

    // Once the refusal is no longer shown, its receipt goes too (with the
    // boundary receipt, now also past the window).
    assert_eq!(store.prune_room_hub_requests(now + 2).unwrap(), 2);
    assert_eq!(
        rooms_left(&store),
        ["operator-create", "pending-write", "recent", "sending"]
    );
}

#[test]
fn receipts_finished_before_the_column_count_from_the_migration() {
    let (_scratch, store) = store("room-hub-request-epoch");
    let migrated_at = count(&store, "SELECT migrated_at FROM room_hub_request_epoch");
    insert_receipts(&store, "legacy", "agent", "committed", None, 3);
    insert_receipts(&store, "legacy-sending", "agent", "sending", None, 1);
    insert_receipts(
        &store,
        "legacy-create",
        "operator_room_create",
        "committed",
        None,
        1,
    );
    insert_receipts(&store, "legacy-refusal", "agent", "rejected", None, 1);
    for (room, finished_at) in [
        ("old-finished", migrated_at - 2),
        ("boundary-finished", migrated_at),
    ] {
        insert_receipts(&store, room, "agent", "committed", Some(finished_at), 1);
    }
    let boundary = migrated_at + ROOM_HUB_REQUEST_REPLAY_WINDOW_MS;
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO room_hub_pending(local_seq,room_id,event_id,payload_json,rejected,rejected_until)
                 VALUES (1,'legacy-refusal','legacy-refusal-ev-0','{}',1,?1)",
                [boundary + 2],
            )
        })
        .unwrap();

    let receipt_keys = |sql: &str, values: &[i64]| -> Vec<ReceiptKey> {
        store
            .with_read(|conn| {
                conn.prepare(sql)?
                    .query_map(rusqlite::params_from_iter(values), |row| {
                        Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                    })?
                    .collect()
            })
            .unwrap()
    };
    for (now, deleted) in [(boundary - 1, 1), (boundary, 0), (boundary + 1, 4)] {
        // Subtract the old candidate predicate from the pre-prune keys. The
        // fixture fits in one batch, so the batch limit cannot change the set.
        let expected = receipt_keys(
            "SELECT room_id, caller_key, send_id FROM room_hub_request
             EXCEPT
             SELECT r.room_id, r.caller_key, r.send_id FROM room_hub_request r
             WHERE (r.finished_at < ?1
                    OR (r.finished_at IS NULL AND (SELECT migrated_at FROM room_hub_request_epoch) < ?1))
               AND r.outcome <> 'sending' AND r.caller_key <> 'operator_room_create'
               AND NOT EXISTS (SELECT 1 FROM room_hub_pending p
                               WHERE p.room_id = r.room_id AND p.event_id = r.event_id
                                 AND (p.rejected = 0 OR p.rejected_until > ?2))
             ORDER BY room_id, caller_key, send_id",
            &[now - ROOM_HUB_REQUEST_REPLAY_WINDOW_MS, now],
        );
        assert_eq!(store.prune_room_hub_requests(now).unwrap(), deleted);
        assert_eq!(
            receipt_keys(
                "SELECT room_id, caller_key, send_id FROM room_hub_request ORDER BY room_id, caller_key, send_id",
                &[],
            ),
            expected,
            "receipt keys remaining at now={now}"
        );
    }
}

#[test]
fn a_large_backlog_is_deleted_in_bounded_batches_over_passes() {
    let (_scratch, store) = store("room-hub-request-batches");
    let now = 100 * DAY_MS;
    let per_pass = BATCH * BATCHES_PER_PASS;
    insert_receipts(&store, "old", "agent", "committed", Some(1), per_pass + 100);
    let ample_time = Duration::from_secs(60);
    assert_eq!(
        store
            .prune_room_hub_requests_with_budget(now, ample_time)
            .unwrap(),
        per_pass
    );
    assert_eq!(count(&store, "SELECT count(*) FROM room_hub_request"), 100);
    assert_eq!(
        store
            .prune_room_hub_requests_with_budget(now, ample_time)
            .unwrap(),
        100
    );
    assert_eq!(count(&store, "SELECT count(*) FROM room_hub_request"), 0);
}

#[test]
fn receipt_retention_seeks_the_finished_at_index() {
    let (_scratch, store) = store("room-hub-request-plan");
    let plan: Vec<String> = store
        .with_read(|conn| {
            conn.prepare(&format!("EXPLAIN QUERY PLAN {CANDIDATES_SQL}"))?
                .query_map(params![1, 1, 1, true], |row| row.get::<_, String>(3))?
                .collect()
        })
        .unwrap();
    assert!(
        plan.iter()
            .any(|detail| detail.contains("room_hub_request_finished_at")),
        "{plan:?}"
    );
    // Neither the receipts nor the pending writes are read in full.
    assert!(
        !plan.iter().any(|detail| ["r", "p"].iter().any(|alias| {
            detail == &format!("SCAN {alias}") || detail.starts_with(&format!("SCAN {alias} "))
        })),
        "{plan:?}"
    );
}

#[test]
fn receipt_retention_skips_wide_legacy_receipts_until_the_epoch_is_due() {
    let (_scratch, store) = store("room-hub-request-epoch-seek");
    let now = count(&store, "SELECT migrated_at FROM room_hub_request_epoch") + DAY_MS;
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<3999)
                 INSERT INTO room_hub_request(room_id,caller_key,send_id,event_id,fingerprint,outcome)
                 SELECT printf('room-%d',i%180), 'agent', printf('send-%d',i), printf('event-%d',i),
                        printf('%0*d',900+(i*37)%11101,i), 'committed'
                 FROM n;",
            )
        })
        .unwrap();
    insert_receipts(&store, "recent", "agent", "committed", Some(now), 1);

    let cutoff = now - ROOM_HUB_REQUEST_REPLAY_WINDOW_MS;
    let steps = store
        .with_read(|conn| {
            // Read the counter from the same cached statement the prune uses.
            conn.prepare_cached(CANDIDATES_SQL)?
                .reset_status(StatementStatus::VmStep);
            assert!(read_candidates(conn, cutoff, now)?.is_empty());
            Ok(conn
                .prepare_cached(CANDIDATES_SQL)?
                .get_status(StatementStatus::VmStep))
        })
        .unwrap();
    assert!(
        (1..100).contains(&steps),
        "finding no candidates took {steps} VM steps"
    );
    let writers = store.writer_access_call_count();
    assert_eq!(store.prune_room_hub_requests(now).unwrap(), 0);
    assert_eq!(store.writer_access_call_count(), writers);
}
