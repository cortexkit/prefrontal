use super::*;
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use cortexkit_role_agent_inbox::read::ItemState;
use prefrontal_core::write_ledger::{current_store_label, with_store_label};
use rusqlite::{ffi, params};

fn fixture() -> crate::AlfonsoCoreStore {
    let dir = crate::ScratchDir::new("inbox-scheduler-writer");
    crate::open_migrated_for_tests(&crate::dev_descriptor(
        "inbox-scheduler-writer",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir)
}

fn insert(store: &crate::AlfonsoCoreStore, key: &str, expires: Option<u64>) -> String {
    let mut notice = Notice::new(key, Content::text(key), Attention::Wake);
    notice.expires_at_ms = expires;
    store
        .inbox_insert(
            &InboxContext::core("writer-test", Attention::Wake),
            &InboxTarget::Head("head".into()),
            &notice,
            &[],
            1,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap()
}

#[derive(Debug)]
struct Statement {
    sql: String,
    steps: i32,
    ns: u64,
    label: Option<String>,
}

unsafe extern "C" fn profile(
    event: u32,
    output: *mut std::ffi::c_void,
    statement: *mut std::ffi::c_void,
    elapsed: *mut std::ffi::c_void,
) -> i32 {
    if event == ffi::SQLITE_TRACE_PROFILE as u32 {
        let stmt = statement.cast();
        let sql = std::ffi::CStr::from_ptr(ffi::sqlite3_sql(stmt))
            .to_string_lossy()
            .into_owned();
        let steps = ffi::sqlite3_stmt_status(stmt, ffi::SQLITE_STMTSTATUS_VM_STEP, 1);
        let records = &mut *output.cast::<Vec<Statement>>();
        records.push(Statement {
            sql,
            steps,
            ns: *elapsed.cast::<u64>(),
            label: current_store_label(),
        });
    }
    0
}

struct WriterTrace<'a> {
    store: &'a crate::AlfonsoCoreStore,
    records: Box<Vec<Statement>>,
}

impl<'a> WriterTrace<'a> {
    fn new(store: &'a crate::AlfonsoCoreStore) -> Self {
        let mut trace = Self {
            store,
            records: Box::default(),
        };
        let output = (&mut *trace.records as *mut Vec<Statement>).cast();
        store
            .with_conn(|c| {
                // The boxed callback state stays at a stable address until
                // Drop uninstalls SQLite's callback.
                assert_eq!(
                    unsafe {
                        ffi::sqlite3_trace_v2(
                            c.handle(),
                            ffi::SQLITE_TRACE_PROFILE as u32,
                            Some(profile),
                            output,
                        )
                    },
                    ffi::SQLITE_OK
                );
                Ok(())
            })
            .unwrap();
        trace
    }
}

impl Drop for WriterTrace<'_> {
    fn drop(&mut self) {
        self.store
            .with_conn(|c| {
                unsafe { ffi::sqlite3_trace_v2(c.handle(), 0, None, std::ptr::null_mut()) };
                Ok(())
            })
            .unwrap();
    }
}

fn trace_writer<T>(store: &crate::AlfonsoCoreStore, f: impl FnOnce() -> T) -> (T, Vec<Statement>) {
    let mut trace = WriterTrace::new(store);
    let result = with_store_label("recovery_loop:inbox_scheduler", f);
    // No SQL runs while the records are moved; Drop disables the callback
    // before its allocation is freed, including when the test unwinds.
    let records = std::mem::take(&mut *trace.records);
    drop(trace);
    assert_eq!(current_store_label(), None);
    (result, records)
}

fn assert_transactions(records: &[Statement], step: &str, count: usize) {
    let label = format!("recovery_loop:inbox_scheduler:{step}");
    let begins = records
        .iter()
        .filter(|r| r.sql.starts_with("BEGIN"))
        .collect::<Vec<_>>();
    assert_eq!(
        begins.len(),
        count,
        "one transaction per selected item/attempt: {begins:?}"
    );
    assert!(
        begins
            .iter()
            .all(|r| r.label.as_deref() == Some(label.as_str())),
        "{begins:?}"
    );
    eprintln!(
        "{step}: transactions={count}, writer_sql_steps={}, writer_sql_ns={}",
        records.iter().map(|r| i64::from(r.steps)).sum::<i64>(),
        records.iter().map(|r| r.ns).sum::<u64>()
    );
}

#[test]
fn first_worker_check_ignores_head_items_and_non_deliverable_worker_states() {
    let store = fixture();
    let item = insert(&store, "worker-check", None);
    assert!(!store.inbox_has_worker_work().unwrap(), "pending head only");
    for (state, expected) in [
        ("landed", false),
        ("retired", false),
        ("unconfirmed", false),
        ("pending", true),
        ("in_flight", true),
    ] {
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE inbox_item SET target_kind='worker',state=?1 WHERE item_id=?2",
                    params![state, item],
                )
            })
            .unwrap();
        assert_eq!(store.inbox_has_worker_work().unwrap(), expected, "{state}");
    }
}

#[test]
fn repeated_landing_rechecked_inside_receipt_transaction_does_not_write() {
    let store = fixture();
    let item = insert(&store, "inbox-repeated-landing", None);
    store.with_conn(|c| {
        c.execute("INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,residence_epoch,delivery_mode,phase,created_at_ms,sending_at_ms)
            VALUES('inbox-repeated-landing','inbox-repeated-landing','head','head','wake','runner','{}',1,'queue','sending',1,10)", [])?;
        c.execute("INSERT INTO inbox_attempt_member(attempt_id,item_id,ordinal,kept,classification)
            VALUES('inbox-repeated-landing',?1,0,1,'body')", [&item])?;
        c.execute("UPDATE inbox_item SET state='in_flight',attempt_id='inbox-repeated-landing' WHERE item_id=?1", [&item])?;
        Ok(())
    }).unwrap();
    store
        .with_conn(|c| {
            let tx =
                rusqlite::Transaction::new_unchecked(c, rusqlite::TransactionBehavior::Immediate)?;
            let first = attempt::receipt_tx(
                &tx,
                "inbox-repeated-landing",
                &ReceiptOutcome::Landed,
                11,
                "test",
            )?;
            assert_eq!(first.changed_items, 1);
            let changes = tx.total_changes();
            assert_eq!(
                attempt::receipt_tx(
                    &tx,
                    "inbox-repeated-landing",
                    &ReceiptOutcome::Landed,
                    12,
                    "test",
                )?,
                ReceiptReport::default()
            );
            assert_eq!(tx.total_changes(), changes);
            assert_eq!(
                tx.query_row("SELECT count(*) FROM inbox_alarm", [], |r| r
                    .get::<_, i64>(0))?,
                0
            );
            tx.commit()
        })
        .unwrap();
    let landed = store.inbox_get(&item).unwrap().unwrap();
    assert_eq!(landed.state, ItemState::Landed);
    assert_eq!(landed.terminal_at_ms, Some(11));
    assert_eq!(landed.attempt_id.as_deref(), Some("inbox-repeated-landing"));
}

#[test]
fn head_apply_discovers_on_reader_and_seeks_only_its_frozen_notices() {
    let store = fixture();
    let item = insert(&store, "head-apply", None);
    store.with_conn(|c| {
        for id in ["inbox-head-apply", "inbox-other-head"] {
            c.execute("INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,residence_epoch,delivery_mode,phase,created_at_ms,sending_at_ms)
                VALUES(?1,?1,'head','head','wake','pi','{}',1,'steer','sending',1,10)", [id])?;
        }
        c.execute("INSERT INTO inbox_attempt_member(attempt_id,item_id,ordinal,kept,classification)
            VALUES('inbox-head-apply',?1,0,1,'body')", [&item])?;
        c.execute("UPDATE inbox_item SET state='in_flight',attempt_id='inbox-head-apply',notice_state='frozen',notice_attempt_id='inbox-head-apply' WHERE item_id=?1", [&item])?;
        c.execute("INSERT INTO effect_intent(effect_id,effect_type,target_session,owner_provider,intent_epoch,transport,payload_json,status,created_at)
            VALUES('inbox-head-apply','prompt_session','head','pi:head',0,'pi_plugin','{}','sent_pending',10)", [])?;
        c.execute("WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<2400)
            INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,idempotency_key,notice_json,attention,deliver_after_ms,state,created_at_ms,notice_state,notice_attempt_id)
            SELECT 'history-'||x,principal,delegated_source,target_kind,target_id,family,'history-'||x,notice_json,attention,0,'landed',1,
                CASE WHEN x<=1200 THEN 'named' ELSE 'frozen' END,
                CASE WHEN x<=1200 THEN NULL ELSE 'inbox-other-head' END
            FROM inbox_item,n WHERE item_id=?1", [&item])?;
        Ok(())
    }).unwrap();
    let observation = head_status::HeadObservation {
        boot_id: "head-test".into(),
        activity_seq: 1,
        capabilities: serde_json::json!({}),
    };
    let (report, records) = trace_writer(&store, || {
        store
            .inbox_head_apply_intent("inbox-head-apply", &observation, 100)
            .unwrap()
    });
    assert_eq!(report.changed_items, 0);
    assert!(
        records.is_empty(),
        "an unchanged head must not reserve the writer: {records:?}"
    );
    store.with_conn(|c| c.execute("UPDATE effect_intent SET status='terminal',error_code='capability_absent' WHERE effect_id='inbox-head-apply'", []).map(|_| ())).unwrap();
    let (report, records) = trace_writer(&store, || {
        store
            .inbox_head_apply_intent("inbox-head-apply", &observation, 101)
            .unwrap()
    });
    assert_eq!(report.changed_items, 1);
    assert_transactions(&records, "head_apply_intent", 1);
    let update = records
        .iter()
        .find(|r| {
            r.sql
                .contains("WHERE notice_state='frozen' AND notice_attempt_id=?1")
        })
        .expect("receipt returns frozen notices");
    let plan = store
        .with_read(|c| {
            c.prepare(&format!("EXPLAIN QUERY PLAN {}", update.sql))?
                .query_map(["inbox-head-apply"], |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap()
        .join("\n");
    assert!(
        plan.contains("SEARCH inbox_item USING")
            && plan.contains("inbox_item_frozen_notice_attempt_idx (notice_attempt_id=?)")
            && !plan.contains("SCAN inbox_item"),
        "{plan}"
    );
    assert!(
        records.iter().map(|r| i64::from(r.steps)).sum::<i64>() < 5_000,
        "writer must not walk 2400 unrelated notices: {records:?}"
    );
    store.with_read(|c| {
        let remaining: i64 = c.query_row("SELECT count(*) FROM inbox_item WHERE notice_state='frozen' AND notice_attempt_id='inbox-other-head'", [], |r| r.get(0))?;
        assert_eq!(remaining, 1200);
        Ok(())
    }).unwrap();
    let (repeat, records) = trace_writer(&store, || {
        store
            .inbox_head_apply_intent("inbox-head-apply", &observation, 102)
            .unwrap()
    });
    assert_eq!(repeat.changed_items, 0);
    assert!(
        records.is_empty(),
        "a duplicate receipt stays on the reader"
    );
}

#[test]
fn sweeps_discover_on_readers_and_commit_one_retirement_at_a_time() {
    let store = fixture();
    let seed = insert(&store, "seed", None);
    let now = unconfirmed::UNCONFIRMED_BOUND_MS + 100;
    store
        .with_conn(|c| {
            c.execute(
                "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<1200)
            INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,
                idempotency_key,notice_json,attention,deliver_after_ms,state,created_at_ms)
            SELECT 'not-due-'||x,principal,delegated_source,target_kind,target_id,family,
                'not-due-'||x,notice_json,attention,deliver_after_ms,'unconfirmed',?2
            FROM inbox_item,n WHERE item_id=?1",
                params![seed, now - 1],
            )?;
            Ok(())
        })
        .unwrap();
    for key in ["expired-a", "expired-b", "expired-c"] {
        insert(&store, key, Some(50));
    }
    let (swept, records) = trace_writer(&store, || store.inbox_sweep_stranded(now).unwrap());
    assert_eq!(swept.expired, 3);
    assert_transactions(&records, "sweep_stranded", 3);
    assert!(
        !records.iter().any(|r| r
            .sql
            .contains("INDEXED BY inbox_item_undelivered_created_idx")),
        "candidate discovery must not run on the writer"
    );

    for key in ["old-unconfirmed-a", "old-unconfirmed-b"] {
        let id = insert(&store, key, None);
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE inbox_item SET state='unconfirmed' WHERE item_id=?1",
                    [&id],
                )
                .map(|_| ())
            })
            .unwrap();
    }
    let (report, records) =
        trace_writer(&store, || store.inbox_reconcile_unconfirmed(now).unwrap());
    assert_eq!(report.undeliverable, 2);
    assert_transactions(&records, "reconcile_unconfirmed", 2);
    assert!(
        !records.iter().any(|r| r
            .sql
            .contains("INDEXED BY inbox_item_undelivered_created_idx")),
        "unrelated unconfirmed items must stay on the reader"
    );
    assert!(
        records.iter().map(|r| i64::from(r.steps)).sum::<i64>() < 10_000,
        "the writer must not inspect 1200 unrelated unconfirmed items"
    );
    assert_eq!(store.inbox_reconcile_unconfirmed(now).unwrap().total(), 0);
}

#[test]
fn activity_unknown_clear_seeks_a_block_not_retained_target_history() {
    let store = fixture();
    let seed = insert(&store, "seed", None);
    store.with_conn(|c| {
        c.execute("WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<20000)
            INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,
                idempotency_key,notice_json,attention,deliver_after_ms,state,created_at_ms,terminal_at_ms)
            SELECT 'history-'||x,principal,delegated_source,target_kind,target_id,family,
                'history-'||x,notice_json,attention,deliver_after_ms,'landed',1,2
            FROM inbox_item,n WHERE item_id=?1", [&seed])?;
        c.execute("INSERT INTO inbox_claim_block(item_id,kind,residence_epoch,created_at_ms)
            VALUES(?1,'activity_unknown',1,1)", [&seed])?;
        Ok(())
    }).unwrap();
    let (_, records) = trace_writer(&store, || {
        store
            .inbox_clear_head_activity_unknown(&InboxTarget::Head("head".into()), 1)
            .unwrap()
    });
    let deletes = records
        .iter()
        .filter(|r| r.sql.starts_with("DELETE FROM inbox_claim_block"))
        .collect::<Vec<_>>();
    assert_eq!(deletes.len(), 1);
    eprintln!(
        "clear_activity_unknown: history=20000, delete_vm_steps={}, delete_ns={}",
        deletes[0].steps, deletes[0].ns
    );
    assert!(
        deletes[0].steps < 500,
        "clearing one block must not enumerate retained target history: {deletes:?}"
    );
    assert_eq!(
        deletes[0].label.as_deref(),
        Some("recovery_loop:inbox_scheduler:clear_activity_unknown")
    );
    store
        .with_read(|c| {
            assert_eq!(
                c.query_row("SELECT COUNT(*) FROM inbox_claim_block", [], |r| r
                    .get::<_, i64>(0))?,
                0
            );
            assert_eq!(
                c.query_row(
                    "SELECT COUNT(*) FROM inbox_item WHERE state='landed'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                20000
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn stale_attempt_sweep_commits_each_abandon_and_keeps_sending_identity() {
    let store = fixture();
    store.with_conn(|c| {
        for (id, phase, created) in [("a", "claimed", 1), ("b", "ready", 1), ("c", "claimed", 1),
            ("sending", "sending", 1), ("new", "claimed", 60001)] {
            c.execute("INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,
                adapter,address_json,residence_epoch,delivery_mode,phase,created_at_ms)
                VALUES('inbox-'||?1,'send-'||?1,'head','head','wake','opencode','{}',1,'prompt',?2,?3)",
                params![id, phase, created])?;
        }
        Ok(())
    }).unwrap();
    let (swept, records) = trace_writer(&store, || store.inbox_sweep_attempts(60001).unwrap());
    assert_eq!(swept, 3);
    assert_transactions(&records, "sweep_attempts", 3);
    assert_eq!(
        store.inbox_attempt("inbox-sending").unwrap().unwrap().phase,
        AttemptPhase::Sending
    );
    assert_eq!(
        store.inbox_attempt("inbox-new").unwrap().unwrap().phase,
        AttemptPhase::Claimed
    );
    assert_eq!(store.inbox_sweep_attempts(60001).unwrap(), 0);
}

#[test]
fn unsettled_legacy_adoptions_never_reserve_the_writer() {
    let store = fixture();
    let seed = insert(&store, "seed", None);
    store.with_conn(|c| {
        c.execute("WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<3600)
            INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,
                idempotency_key,notice_json,attention,deliver_after_ms,state,legacy_effect_id,created_at_ms)
            SELECT 'adopted-'||x,principal,delegated_source,target_kind,target_id,
                CASE x%3 WHEN 0 THEN ?2 WHEN 1 THEN ?3 ELSE ?4 END,
                'adopted-'||x,notice_json,attention,deliver_after_ms,'unconfirmed','missing-'||x,1
            FROM inbox_item,n WHERE item_id=?1",
            params![seed, adopt_a::WORKER_COMPLETION, adopt_d::GROUP_D_FAMILIES[0], adopt_e::GROUP_E_FAMILIES[0]])?;
        Ok(())
    }).unwrap();
    let (changed, records) = trace_writer(&store, || {
        store.inbox_reconcile_adopted_group_a(100).unwrap()
            + store.inbox_reconcile_adopted_group_d(100).unwrap()
            + store.inbox_reconcile_adopted_group_e(100).unwrap()
    });
    assert_eq!(changed, 0);
    let writer = records
        .iter()
        .filter(|r| {
            r.label
                .as_deref()
                .is_some_and(|l| l.starts_with("recovery_loop:inbox_scheduler"))
        })
        .collect::<Vec<_>>();
    eprintln!(
        "legacy reconciliation: unsettled=3600, writer_statements={}",
        writer.len()
    );
    assert!(
        writer.is_empty(),
        "legacy intent discovery must stay on a reader: statements={}, vm_steps={}",
        writer.len(),
        writer.iter().map(|r| i64::from(r.steps)).sum::<i64>()
    );
    store
        .with_conn(|c| {
            for n in 1..=8 {
                let status = if n <= 6 {
                    "completed"
                } else if n == 7 {
                    "terminal"
                } else {
                    "not_sent"
                };
                c.execute(
                    "INSERT INTO effect_intent(effect_id,effect_type,owner_provider,intent_epoch,
                payload_json,status,error_code,created_at)
                VALUES(?1,'prompt_session','provider',1,'{}',?2,?3,1)",
                    params![
                        format!("missing-{n}"),
                        status,
                        (n == 7).then_some("undelivered_reconcile_exhausted")
                    ],
                )?;
            }
            Ok(())
        })
        .unwrap();
    for group in ["a", "d", "e"] {
        let (changed, records) = trace_writer(&store, || match group {
            "a" => store.inbox_reconcile_adopted_group_a(100).unwrap(),
            "d" => store.inbox_reconcile_adopted_group_d(100).unwrap(),
            _ => store.inbox_reconcile_adopted_group_e(100).unwrap(),
        });
        assert_eq!(changed, 2);
        assert_transactions(&records, &format!("reconcile_adopted_{group}"), 2);
        assert!(
            records.iter().map(|r| i64::from(r.steps)).sum::<i64>() < 3000,
            "settlement must only recheck the selected legacy items"
        );
    }
    store
        .with_read(|c| {
            assert_eq!(
                c.query_row(
                    "SELECT COUNT(*) FROM inbox_item WHERE state='landed'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                6
            );
            for n in [7, 8] {
                assert_eq!(
                    load_item(c, &format!("adopted-{n}"))?.unwrap().state,
                    cortexkit_role_agent_inbox::read::ItemState::Unconfirmed
                );
            }
            Ok(())
        })
        .unwrap();
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE effect_intent SET error_code=NULL WHERE effect_id='missing-7'",
                [],
            )
            .map(|_| ())
        })
        .unwrap();
    assert_eq!(store.inbox_reconcile_adopted_group_d(100).unwrap(), 1);
    assert_eq!(
        store.inbox_get("adopted-7").unwrap().unwrap().state,
        cortexkit_role_agent_inbox::read::ItemState::Pending
    );
}

fn room_fixture() -> (std::sync::Arc<crate::AlfonsoCoreStore>, InboxItem) {
    use std::sync::Arc;

    let store = Arc::new(fixture());
    store
        .register_inbox_test_head("head", "opencode", "session-head")
        .unwrap();
    let body = serde_json::json!({"text": "x".repeat(1013)}).to_string();
    assert_eq!(body.len(), 1024);
    let id = store.with_conn(|c| {
        c.execute("INSERT INTO rooms(room_id,mode,title,created_by_harness,created_by_session_id,state,
            min_quorum,start_deadline_at,entry_grace_ms,stage_timeout_ms,adjourn_deadline_ms,
            max_meeting_lifetime_ms,start_policy,created_at,updated_at,state_changed_at)
            VALUES('room','meeting','room','opencode','chair','active',1,0,0,0,0,7200000,'start_without',1,1,1)", [])?;
        c.execute("INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,member_key)
            VALUES('room','opencode','session-head','head','member','accepted',1,1,'agent:4:head')", [])?;
        c.execute("WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<8000)
            INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at)
            SELECT 'room',x,'post','agent',?1,1 FROM n", [&body])?;
        c.execute("INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,
            adapter,address_json,residence_epoch,delivery_mode,phase,created_at_ms)
            VALUES('inbox-fold','send-fold','head','head','wake','opencode','{}',1,'prompt','claimed',1)", [])?;
        adopt_d::insert_room_fold_conn(c, "room", "head", 1, 1, Attention::Wake, true, true)
    }).unwrap().unwrap();
    let item = store.inbox_get(&id).unwrap().unwrap();
    (store, item)
}

#[test]
fn retired_legacy_fold_does_not_hold_a_new_interval_reservation() {
    let (store, item) = room_fixture();
    store.with_conn(|c| {
        c.execute("INSERT INTO inbox_fold_post(room_id,agent_id,post_seq,attempt_id,state)
            VALUES('room','head',20,'inbox-fold','unconfirmed')", [])?;
        c.execute("UPDATE inbox_item SET state='unconfirmed',attempt_id='inbox-fold' WHERE item_id=?1", [&item.item_id])?;
        assert!(!fold::has_free(c,&item)?);
        c.execute("UPDATE inbox_item SET state='retired',retired_reason='undeliverable' WHERE item_id=?1", [&item.item_id])?;
        assert!(fold::has_free(c,&item)?, "historical per-post rows must not strand the room");
        Ok(())
    }).unwrap();
}

#[test]
fn room_fold_busy_probe_does_not_acquire_writer() {
    use std::sync::mpsc;
    use std::time::Duration;

    let (store, item) = room_fixture();

    let (entered, held) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let writer_store = store.clone();
    let writer = std::thread::spawn(move || {
        writer_store
            .with_conn(|_| {
                entered.send(()).unwrap();
                resume.recv().unwrap();
                Ok(())
            })
            .unwrap()
    });
    held.recv().unwrap();
    let reader_store = store.clone();
    let reader_item = item.clone();
    let (sent, result) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        sent.send(reader_store.inbox_room_post_interrupts_busy(&reader_item))
            .unwrap()
    });
    let result = result.recv_timeout(Duration::from_secs(1));
    release.send(()).unwrap();
    writer.join().unwrap();
    reader.join().unwrap();
    assert!(result
        .expect("busy-room discovery must not acquire the writer")
        .unwrap());
}

#[test]
fn room_fold_claim_reads_only_its_bounded_bodies() {
    let (store, item) = room_fixture();
    let (snapshot, records) = trace_writer(&store, || {
        store
            .with_inbox_writer("fold_probe", |c| {
                let tx = c.unchecked_transaction()?;
                assert!(fold::has_free(&tx, &item)?);
                assert!(fold::interrupts_busy(&tx, &item)?);
                let snapshot = fold::reserve(&tx, &item, "inbox-fold")?.unwrap();
                // A reservation made after discovery must invalidate busy admission.
                assert!(!fold::interrupts_busy(&tx, &item)?);
                tx.commit()?;
                Ok(snapshot)
            })
            .unwrap()
    });
    assert_eq!(
        snapshot.posts.iter().map(|p| p.seq).collect::<Vec<_>>(),
        std::iter::once(1).chain(7985..=8000).collect::<Vec<_>>()
    );
    let steps = records.iter().map(|r| i64::from(r.steps)).sum::<i64>();
    eprintln!(
        "room_fold: unread=8000, snapshot_posts=17, writer_sql_steps={steps}, writer_sql_ns={}",
        records.iter().map(|r| r.ns).sum::<u64>()
    );
    assert!(
        steps < 10_000,
        "claim must not materialize all 8000 unread bodies; writer steps={steps}"
    );
    store
        .with_read(|c| {
            assert_eq!(
                c.query_row(
                    "SELECT COUNT(*) FROM inbox_fold_post WHERE state='reserved'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                0
            );
            assert_eq!(
                c.query_row(
                    "SELECT inbox_claimed_through_seq FROM room_members WHERE room_id='room'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                8000
            );
            Ok(())
        })
        .unwrap();

    let mut mention = item.clone();
    mention.source["room_fold"]["urgent_user_mention_seq"] = serde_json::json!(20);
    assert!(
        !store.inbox_room_post_interrupts_busy(&mention).unwrap(),
        "summarized history belongs to the same reservation"
    );
    store.with_conn(|c| {
        c.execute("UPDATE room_members SET inbox_claimed_attempt_id=NULL,inbox_claimed_through_seq=0 WHERE room_id='room'", [])?;
        c.execute("UPDATE room_events SET author_harness='opencode',author_session_id='session-head' WHERE room_id='room' AND seq=20", [])?;
        c.execute("UPDATE room_events SET kind='signal',body_json='{\"kind\":\"REQUEST_STAGE\"}' WHERE room_id='room' AND seq=21", [])?;
        c.execute("UPDATE room_events SET kind='signal',body_json='{\"kind\":\"OTHER\"}' WHERE room_id='room' AND seq=22", [])?;
        Ok(())
    }).unwrap();
    assert!(
        !store.inbox_room_post_interrupts_busy(&mention).unwrap(),
        "own posts cannot bypass busy"
    );
    mention.source["room_fold"]["urgent_user_mention_seq"] = serde_json::json!(21);
    assert!(
        store.inbox_room_post_interrupts_busy(&mention).unwrap(),
        "raised hands are unread events"
    );
    mention.source["room_fold"]["urgent_user_mention_seq"] = serde_json::json!(22);
    assert!(
        !store.inbox_room_post_interrupts_busy(&mention).unwrap(),
        "other signals cannot anchor delivery"
    );
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE room_members SET ack_cursor=21 WHERE room_id='room'",
                [],
            )
            .map(|_| ())
        })
        .unwrap();
    mention.source["room_fold"]["urgent_user_mention_seq"] = serde_json::json!(21);
    assert!(
        !store.inbox_room_post_interrupts_busy(&mention).unwrap(),
        "a room read ends busy admission"
    );

    let oversize = serde_json::json!({"text": "x".repeat(17 * 1024)}).to_string();
    let original: String = store
        .with_read(|c| {
            c.query_row(
                "SELECT body_json FROM room_events WHERE room_id='room' AND seq=8000",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    store
        .with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            tx.execute(
                "UPDATE room_members SET ack_cursor=21 WHERE room_id='room'",
                [],
            )?;
            tx.execute(
                "UPDATE inbox_fold_post SET state='free',attempt_id=NULL WHERE room_id='room'",
                [],
            )?;
            tx.execute(
                "UPDATE room_events SET body_json=?1 WHERE room_id='room' AND seq=8000",
                [&oversize],
            )?;
            let snapshot = fold::reserve(&tx, &item, "inbox-fold")?.unwrap();
            assert_eq!(
                snapshot.posts.len(),
                1,
                "an oversized first post remains deliverable"
            );
            assert_eq!(snapshot.posts[0].seq, 8000);
            tx.commit()
        })
        .unwrap();
    store
        .with_conn(|c| {
            c.execute("UPDATE room_events SET body_json=?1 WHERE room_id='room' AND seq=8000", [&original])?;
            c.execute(
                "UPDATE room_members SET ack_cursor=7990,inbox_claimed_attempt_id=NULL,inbox_claimed_through_seq=0 WHERE room_id='room'",
                [],
            )
            .map(|_| ())
        })
        .unwrap();
    let (tail, records) = trace_writer(&store, || {
        store
            .with_inbox_writer("fold_tail", |c| {
                let tx = c.unchecked_transaction()?;
                let tail = fold::reserve(&tx, &item, "inbox-fold")?.unwrap();
                tx.commit()?;
                Ok(tail)
            })
            .unwrap()
    });
    assert_eq!(
        tail.posts.iter().map(|p| p.seq).collect::<Vec<_>>(),
        (7991..=8000).collect::<Vec<_>>()
    );
    assert!(
        records.iter().map(|r| i64::from(r.steps)).sum::<i64>() < 5000,
        "the streaming reservation must seek past acknowledged history"
    );
}
