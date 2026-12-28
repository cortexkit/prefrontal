use std::ffi::{c_void, CStr};

use rusqlite::ffi;

use super::{pending_ask_rows, served_rows, JournalOp, StoreSnapshot};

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

    // An edit to an ask itself still reads the whole set.
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE ask_requests SET question='Changed' WHERE request_id='user-7'",
                [],
            )
        })
        .unwrap();
    watch.evaluate_now(|_| ()).unwrap();
    assert_eq!(
        super::PENDING_SET_READS.with(std::cell::Cell::get),
        before + 1
    );
}
