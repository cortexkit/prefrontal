use std::ffi::{c_void, CStr};

use rusqlite::ffi;

use super::{pending_ask_rows, served_rows, JournalOp, StoreSnapshot};

#[test]
fn journal_idle_stop_keeps_an_evaluation_baseline_and_missing_patch_base_reads_all() {
    use super::{ChangeWake, KeyedPass};
    use std::collections::{BTreeSet, HashMap};

    let store = std::sync::Arc::new(crate::app_read_pages_tests::migrated_store());
    store
        .with_conn(|conn| {
            conn.execute_batch(
        "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at)
           VALUES('first','user','seat','First',1),('second','user','seat','Second',2);",
    )
        })
        .unwrap();
    let watch = store.watch_journal_manually(JournalOp::PendingAsks);
    let label = watch.evaluate_now(|evaluation| evaluation.label()).unwrap();
    {
        let _evaluation = watch.writer.gate.lock().unwrap();
        let mut state = watch.writer.lock();
        assert!(!watch.writer.stop_between_evaluations(&mut state));
        assert_eq!(state.baseline.as_ref().unwrap().len(), 2);
    }
    assert!(watch
        .writer
        .stop_between_evaluations(&mut watch.writer.lock()));
    assert!(watch.baseline_digests().is_none());

    store
        .with_snapshot(|snapshot| {
            let available = watch
                .writer
                .record(
                    &store,
                    snapshot,
                    label,
                    Some(HashMap::new()),
                    Some(KeyedPass {
                        fingerprints: HashMap::new(),
                        full_at: None,
                        room_list: None,
                        affected: Some(BTreeSet::from(["missing".to_owned()])),
                    }),
                    &ChangeWake::default(),
                )
                .unwrap();
            assert!(available);
            assert_eq!(watch.baseline_digests().unwrap().len(), 2);
            assert_eq!(watch.floor(), Some(label + 1));
        })
        .unwrap();
}

#[test]
fn pending_ask_pass_reads_the_pending_set_once() {
    let scratch = crate::ScratchDir::new("pending-ask-pass");
    let descriptor = crate::dev_descriptor(
        "pending-ask-pass",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&descriptor)
        .unwrap()
        .with_test_scratch(scratch);
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO ask_requests(request_id, recipient_kind, asker_session_id,
                                          parent_session_id, question, asked_at, answered_at)
                 VALUES ('user-ask','user','user-head',NULL,'User question',5,NULL),
                        ('parent-ask','parent_session','worker','parent','Parent question',5,NULL),
                        ('answered','user','user-head',NULL,'Old question',1,2)",
            )?;
            let snapshot = StoreSnapshot::new(conn);
            let expected = served_rows(JournalOp::PendingAsks, &snapshot)
                .unwrap()
                .unwrap();
            assert_eq!(expected.len(), 2);

            unsafe extern "C" fn count_pending_set(
                _: u32,
                context: *mut c_void,
                statement: *mut c_void,
                _: *mut c_void,
            ) -> i32 {
                // SQLite supplies the running statement and the counter registered below.
                let sql = unsafe { CStr::from_ptr(ffi::sqlite3_sql(statement.cast())) };
                if sql
                    .to_string_lossy()
                    .contains("recipient_kind IN ('user', 'parent_session')")
                {
                    unsafe { *context.cast::<usize>() += 1 };
                }
                0
            }
            let mut reads = 0_usize;
            // The connection stays borrowed and the counter outlives the callback.
            unsafe {
                ffi::sqlite3_trace_v2(
                    conn.handle(),
                    ffi::SQLITE_TRACE_STMT,
                    Some(count_pending_set),
                    (&mut reads as *mut usize).cast(),
                );
            }
            let pass = pending_ask_rows(&snapshot, None, false);
            unsafe { ffi::sqlite3_trace_v2(conn.handle(), 0, None, std::ptr::null_mut()) };
            assert_eq!(pass.unwrap().0, expected);
            assert_eq!(
                reads, 1,
                "the ask rows and their change tokens share one read"
            );
            Ok(())
        })
        .unwrap();
}

/// A commit that changed only receipts reads just the asks with a parent
/// session, and still serves the receipt that landed for one of them.
#[test]
fn a_receipt_commit_reads_only_the_asks_with_a_parent_session() {
    let scratch = crate::ScratchDir::new("parent-ask-receipt-pass");
    let descriptor = crate::dev_descriptor(
        "parent-ask-receipt-pass",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = std::sync::Arc::new(
        crate::open_migrated_for_tests(&descriptor)
            .unwrap()
            .with_test_scratch(scratch),
    );
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<150)
                 INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at)
                   SELECT 'user-'||i,'user','user-head',printf('%03000d',i),i FROM n;
                 INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,parent_session_id,question,asked_at)
                   VALUES('parent-ask','parent_session','worker','parent','Which plan?',5),
                         ('other-parent-ask','parent_session','worker','other','Which one?',6);",
            )
        })
        .unwrap();
    let watch = store.watch_journal_manually(JournalOp::PendingAsks);
    let cursor = watch.evaluate_now(|e| e.label() + 1).unwrap();
    store
        .with_conn(|conn| {
            let ask = crate::ask::ask_by_id_in(conn, "parent-ask")?.unwrap();
            conn.execute(
                "INSERT INTO effect_intent(effect_id,effect_type,target_session,owner_provider,
                                           intent_epoch,payload_json,status,created_at,settled_at)
                 VALUES ('landed','reminder','parent','provider',1,
                         json_object('ask_reminder',json_object('asks',json_array(
                             json_object('ask_id','parent-ask','framing_key',?1)))),
                         'completed',1,7)",
                [crate::effects::ask_reminder_framing_key(&ask, 1)],
            )
        })
        .unwrap();
    let before = super::PENDING_SET_READS.with(std::cell::Cell::get);
    let changed = watch
        .evaluate_now(|e| {
            let full = served_rows(JournalOp::PendingAsks, e.snapshot)
                .unwrap()
                .unwrap();
            assert_eq!(e.writer.lock().baseline.as_ref(), Some(&full));
            e.replay(cursor)
        })
        .unwrap();
    assert_eq!(
        super::PENDING_SET_READS.with(std::cell::Cell::get),
        before,
        "the asks without a parent session were read"
    );
    let super::JournalReplay::Changes(changes) = changed else {
        panic!("{changed:?}");
    };
    assert_eq!(changes.len(), 1, "{changes:?}");
    assert!(format!("{changes:?}").contains("parent-ask"), "{changes:?}");

    // A named edit also avoids reading the whole set, but must journal its row.
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE ask_requests SET question='Changed' WHERE request_id='user-7'",
                [],
            )
        })
        .unwrap();
    let changed = watch
        .evaluate_now(|evaluation| evaluation.replay(cursor))
        .unwrap();
    assert_eq!(super::PENDING_SET_READS.with(std::cell::Cell::get), before);
    let super::JournalReplay::Changes(changes) = changed else {
        panic!("{changed:?}");
    };
    assert!(
        changes.iter().any(|change| change.id == "user-7"),
        "{changes:?}"
    );
}

#[cfg(feature = "test-support")]
#[test]
fn pending_ask_journal_pages_for_one_edit_and_receipt() {
    let store = std::sync::Arc::new(crate::app_read_pages_tests::migrated_store());
    store.with_conn(|conn| {
        crate::app_read_pages_tests::print_plan(
            conn,
            &format!("{} WHERE a.request_id=?1 AND {}", super::ask_token_select(), super::PENDING_ASK),
            ["user-47"],
        );
        conn.execute_batch(
            "BEGIN;
             WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<186)
             INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at)
                    SELECT 'user-'||i,'user','head',printf('%03000d',i),i FROM n;
             INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,parent_session_id,question,asked_at)
                    VALUES('parent-ask','parent_session','worker','parent','Question?',1);
             COMMIT;",
        )
    }).unwrap();
    let keyed = store.watch_journal_manually(JournalOp::PendingAsks);
    let reference = store.watch_journal_manually_full_enumeration(JournalOp::PendingAsks);
    for watch in [&keyed, &reference] {
        watch.evaluate_now(|_| ()).unwrap();
    }
    let measure = |watch: &super::JournalWatch| {
        crate::measure_pooled_reads_for_test(|| watch.evaluate_now(|_| ()).unwrap()).1
    };

    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE ask_requests SET context='edited' WHERE request_id='user-47'",
                [],
            )
        })
        .unwrap();
    let edit_before = measure(&reference);
    let edit_after = measure(&keyed);
    assert_eq!(keyed.baseline_digests(), reference.baseline_digests());

    store
        .with_conn(|conn| {
            let ask = crate::ask::ask_by_id_in(conn, "parent-ask")?.unwrap();
            conn.execute(
                "INSERT INTO effect_intent(effect_id,effect_type,target_session,owner_provider,
                intent_epoch,payload_json,status,created_at,settled_at)
             VALUES ('landed','reminder','parent','provider',1,
                json_object('ask_reminder',json_object('asks',json_array(
                    json_object('ask_id','parent-ask','framing_key',?1)))), 'completed',1,7)",
                [crate::effects::ask_reminder_framing_key(&ask, 1)],
            )
        })
        .unwrap();
    let receipt_before = measure(&reference);
    let receipt_after = measure(&keyed);
    assert_eq!(keyed.baseline_digests(), reference.baseline_digests());
    eprintln!("pending ask edit {edit_before:?} -> {edit_after:?}; receipt {receipt_before:?} -> {receipt_after:?}");
    assert!(edit_after.pages < 20 && edit_before.pages > edit_after.pages);
    // A receipt names its ask only by content, so it reads the short list of open
    // parent asks, each with its reviews.
    assert!(receipt_after.pages < 25);
}
