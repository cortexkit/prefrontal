//! Change feed, change journal and snapshot reader contracts.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use prefrontal_core::ask::{
    store::AskStore,
    types::{AskRequest, RecordAskInput},
};
use prefrontal_core::rooms::{
    CreateRoomInput, EnterRoomInput, GrantStageInput, ReadRoomInput, RoomIdentity,
    RoomInviteeInput, RoomKind, RoomRsvp, RoomStore, RsvpRoomInput,
};

use crate::change_journal::{
    AskJournalKey, JournalChange, JournalConfig, JournalKey, JournalOp, JournalReplay, ResyncReason,
};
use crate::{dev_descriptor, AlfonsoCoreStore, FleetGroup, ScratchDir};

fn fresh_store(label: &str) -> Arc<AlfonsoCoreStore> {
    let dir = ScratchDir::new(label);
    let desc = dev_descriptor("change-feed-tests", dir.join("store.db").to_string_lossy());
    Arc::new(
        crate::open_migrated_for_tests(&desc)
            .unwrap()
            .with_test_scratch(dir),
    )
}

fn record_ask(store: &AlfonsoCoreStore, id: &str, asker: &str) -> AskRequest {
    let input: RecordAskInput = serde_json::from_value(serde_json::json!({
        "requestID": id, "recipientKind": "user", "askerSessionID": asker,
        "question": format!("question {id}"), "askedAt": 1
    }))
    .unwrap();
    store.record(&input).unwrap()
}

fn set_question(store: &AlfonsoCoreStore, id: &str, question: &str) {
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE ask_requests SET question=?2 WHERE request_id=?1",
                [id, question],
            )
        })
        .unwrap();
}

/// A writer that evaluates only when asked to, so tests decide when the
/// journal moves.
fn paused_config() -> JournalConfig {
    JournalConfig {
        min_interval: Duration::from_secs(3600),
        retry_after: Duration::from_secs(3600),
        ..JournalConfig::default()
    }
}

fn entity_ids(replay: &JournalReplay) -> BTreeSet<String> {
    match replay {
        JournalReplay::Changes(entities) => entities.iter().map(|e| e.id.clone()).collect(),
        JournalReplay::Resync(reason) => panic!("expected changes, got resync {reason:?}"),
    }
}

#[test]
fn a_store_method_commit_publishes_its_tables_and_seq() {
    let store = fresh_store("feed-store-method");
    let feed = store.change_feed();
    let all = feed.subscribe(None);
    let rooms_only = feed.subscribe(Some(&["rooms"]));
    let before = feed.current_seq();
    record_ask(&store, "feed-method", "session-a");
    let wake = all.take().expect("the ask commit was published");
    assert!(wake.tables.contains("ask_requests"), "{wake:?}");
    assert!(wake.through_seq > before);
    assert_eq!(wake.through_seq, feed.current_seq());
    assert!(all.take().is_none(), "one take drains the subscription");
    assert!(
        rooms_only.take().is_none(),
        "a filtered subscription ignores other tables"
    );
}

#[test]
fn presence_delivery_decisions_wake_the_delivery_watch() {
    let store = fresh_store("feed-presence-delivery");
    let deliveries = store
        .change_feed()
        .subscribe(Some(&["push_presence_delivery"]));
    for (destination, at) in [("desktop", 1000), ("phone", 2000)] {
        store
            .record_presence_delivery("card", "card-one", "agent-head", destination, at, None)
            .unwrap();
        let wake = deliveries
            .take()
            .expect("committed delivery decisions must wake the delivery watch");
        assert_eq!(
            wake.tables,
            BTreeSet::from(["push_presence_delivery".to_owned()])
        );
        assert!(deliveries.take().is_none());
    }
}

#[test]
fn a_schema_trigger_write_is_published_with_the_table_it_rewrote() {
    let store = fresh_store("feed-trigger");
    record_ask(&store, "feed-trigger", "session-a");
    store.persist_answer("feed-trigger", "yes", 2_000).unwrap();
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO effect_intent(effect_id,effect_type,owner_provider,intent_epoch,payload_json,status,created_at,next_reconcile_at)
                 VALUES('ask-answer-feed-trigger','prompt_session','provider',0,'{}','sent_pending',2000,0)",
                [],
            )
        })
        .unwrap();
    let asks = store.change_feed().subscribe(Some(&["ask_requests"]));
    // The statement names only effect_intent; migration 309's
    // ask_answer_intent_delivered trigger rewrites ask_requests.
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE effect_intent SET status='completed',settled_at=3000,result_json='{}'
                 WHERE effect_id='ask-answer-feed-trigger'",
                [],
            )
        })
        .unwrap();
    let delivered: Option<i64> = store
        .with_read(|c| {
            c.query_row(
                "SELECT delivered_at FROM ask_requests WHERE request_id='feed-trigger'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(delivered, Some(3000), "the schema trigger must have fired");
    let wake = asks.take().expect("the trigger's write was published");
    assert_eq!(
        wake.tables,
        BTreeSet::from(["ask_requests".to_owned()]),
        "{wake:?}"
    );
}

#[test]
fn writes_from_code_outside_the_ask_module_are_published() {
    let store = fresh_store("feed-outside");
    record_ask(&store, "feed-outside", "session-a");
    let asks = store.change_feed().subscribe(Some(&["ask_requests"]));
    // Raw SQL on the writer connection with no ask-store method involved, the
    // way other store modules (spec decisions, campaigns, worker pauses, the
    // spec ledger) update ask_requests.
    store
        .with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            tx.execute(
                "UPDATE ask_requests SET consumed_at=5 WHERE request_id='feed-outside'",
                [],
            )?;
            tx.commit()
        })
        .unwrap();
    let wake = asks.take().expect("the raw write was published");
    assert!(wake.tables.contains("ask_requests"));
}

#[test]
fn change_feed_triggers_sit_exactly_on_the_tables_some_watch_reads() {
    let store = fresh_store("feed-trigger-set");
    let (triggers, real_tables) = store
        .with_conn(|c| {
            let triggers = c
                .prepare(
                    "SELECT tbl_name, name FROM sqlite_temp_schema
                     WHERE type = 'trigger' AND name LIKE 'core\\_change\\_feed\\_touch\\_%' ESCAPE '\\'",
                )?
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let real = c
                .prepare("SELECT name FROM main.sqlite_schema WHERE type = 'table'")?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<BTreeSet<_>>>()?;
            Ok((triggers, real))
        })
        .unwrap();
    let mut per_table = std::collections::BTreeMap::<String, usize>::new();
    for (table, _) in &triggers {
        *per_table.entry(table.clone()).or_default() += 1;
    }
    // Every declared input to a feed reader carries insert, update and delete
    // triggers if the table exists in this schema.
    let mut expected = BTreeSet::new();
    for table in crate::change_journal::feed_observed_tables() {
        if real_tables.contains(table) {
            expected.insert(table.to_owned());
            // The fleet watches a few rows of the settings with triggers of their own.
            let triggers = if table == "module_config" { 6 } else { 3 };
            assert_eq!(
                per_table.get(table),
                Some(&triggers),
                "{table} lacks its triggers"
            );
        }
    }
    // And no table outside those lists carries one.
    let observed = per_table.keys().cloned().collect::<BTreeSet<_>>();
    assert_eq!(
        observed.difference(&expected).collect::<Vec<_>>(),
        Vec::<&String>::new(),
        "triggers on tables no watch reads"
    );
    assert_eq!(observed, expected);
    assert!(
        !observed.contains("bus_outbox"),
        "a table no watch reads keeps SQLite's truncate shortcut"
    );
}

#[test]
fn a_write_to_a_table_no_watch_reads_publishes_nothing() {
    let store = fresh_store("feed-unobserved");
    let all = store.change_feed().subscribe(None);
    let enqueues = store.change_feed().subscribe_outbox_enqueues();
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO bus_outbox(msg_id,family,subject,object_kind,object_key,created_at)
                 VALUES ('feed-unobserved','room','fixture.subject','room_events','room',1)",
                [],
            )
        })
        .unwrap();
    assert!(all.take().is_none());
    assert_eq!(store.change_feed().current_seq(), 0);
    let row = store.bus_lookup("feed-unobserved").unwrap().unwrap();
    assert_eq!(enqueues.take().unwrap().through_seq, row.outbox_seq as u64);
    store
        .bus_local_stamp(row.outbox_seq, &row.family, 1, 2)
        .unwrap();
    store
        .with_conn(|c| c.execute("DELETE FROM bus_outbox", []))
        .unwrap();
    assert!(
        enqueues.take().is_none(),
        "stamps and prunes are not enqueues"
    );
}

#[test]
fn outbox_enqueues_wake_only_after_trigger_inserts_commit() {
    let store = fresh_store("outbox-enqueue-feed");
    let enqueues = store.change_feed().subscribe_outbox_enqueues();
    store
        .with_conn(|c| {
            c.execute_batch(
                "CREATE TEMP TABLE outbox_source(k TEXT);
         CREATE TABLE unrelated_to_outbox(k TEXT);
         CREATE TEMP TRIGGER mirror_source AFTER INSERT ON outbox_source
         BEGIN
             INSERT INTO bus_outbox(msg_id,family,object_kind,object_key,created_at)
             VALUES (NEW.k,'room','room_events','room',1);
         END;",
            )
        })
        .unwrap();
    store
        .with_conn(|c| {
            c.execute_batch("BEGIN; INSERT INTO outbox_source VALUES ('rolled back'); ROLLBACK;")
        })
        .unwrap();
    assert!(enqueues.take().is_none());
    store.with_conn(|c| c.execute_batch(
        "BEGIN; SAVEPOINT discard; INSERT INTO outbox_source VALUES ('savepoint');
         ROLLBACK TO discard; RELEASE discard; INSERT INTO unrelated_to_outbox VALUES ('kept'); COMMIT;",
    )).unwrap();
    assert!(enqueues.take().is_none());
    // Leave the transaction open across the writer boundary so an early wake is observable.
    store
        .with_conn(|c| c.execute_batch("BEGIN; INSERT INTO outbox_source VALUES ('committed');"))
        .unwrap();
    assert!(enqueues.take().is_none());
    assert!(store.bus_lookup("committed").unwrap().is_none());
    store.with_conn(|c| c.execute_batch("COMMIT;")).unwrap();
    let row = store.bus_lookup("committed").unwrap().unwrap();
    assert_eq!(enqueues.take().unwrap().through_seq, row.outbox_seq as u64);
}

#[test]
fn without_rowid_table_writes_are_published() {
    let store = fresh_store("feed-without-rowid");
    let sql: String = store
        .with_read(|c| {
            c.query_row(
                "SELECT sql FROM sqlite_schema WHERE name='board_owner_generation'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert!(
        sql.contains("WITHOUT ROWID"),
        "the fixture must be a WITHOUT ROWID table: {sql}"
    );
    let boards = store
        .change_feed()
        .subscribe(Some(&["board_owner_generation"]));
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO board_owner_generation(agent,generation) VALUES('feed-wr',1)",
                [],
            )
        })
        .unwrap();
    assert!(boards.take().is_some(), "insert was published");
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE board_owner_generation SET generation=generation+1 WHERE agent='feed-wr'",
                [],
            )
        })
        .unwrap();
    assert!(boards.take().is_some(), "update was published");
    // A DELETE with no WHERE would use SQLite's truncate shortcut if no
    // delete trigger were present.
    store
        .with_conn(|c| c.execute("DELETE FROM board_owner_generation", []))
        .unwrap();
    assert!(boards.take().is_some(), "delete was published");
}

#[test]
fn a_rolled_back_transaction_publishes_nothing() {
    let store = fresh_store("feed-rollback");
    record_ask(&store, "feed-rollback", "session-a");
    let all = store.change_feed().subscribe(None);
    let before = store.change_feed().current_seq();
    store
        .with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            tx.execute(
                "INSERT INTO board_owner_generation(agent,generation) VALUES('rolled-back',1)",
                [],
            )?;
            tx.rollback()
        })
        .unwrap();
    // A failing statement in autocommit mode rolls back its implicit
    // transaction.
    let failed = store.with_conn(|c| {
        c.execute(
            "INSERT INTO board_owner_generation(agent,generation) VALUES('bad',-1)",
            [],
        )
    });
    assert!(failed.is_err());
    assert!(all.take().is_none(), "rolled-back writes were published");
    assert_eq!(store.change_feed().current_seq(), before);
    // Within one writer call, a rolled-back transaction's tables stay out of
    // a later commit's event.
    store
        .with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            tx.execute(
                "INSERT INTO board_owner_generation(agent,generation) VALUES('rolled-back',1)",
                [],
            )?;
            tx.rollback()?;
            let tx = c.unchecked_transaction()?;
            tx.execute(
                "UPDATE ask_requests SET question='after rollback' WHERE request_id='feed-rollback'",
                [],
            )?;
            tx.commit()
        })
        .unwrap();
    let wake = all.take().unwrap();
    assert_eq!(wake.tables, BTreeSet::from(["ask_requests".to_owned()]));
    assert_eq!(store.change_feed().current_seq(), before + 1);
}

#[test]
fn two_commits_in_one_writer_call_publish_two_events_in_order() {
    let store = fresh_store("feed-two-commits");
    record_ask(&store, "feed-two", "session-a");
    let before = store.change_feed().current_seq();
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE ask_requests SET question='one' WHERE request_id='feed-two'",
                [],
            )?;
            c.execute(
                "INSERT INTO board_owner_generation(agent,generation) VALUES('two',1)",
                [],
            )
        })
        .unwrap();
    assert_eq!(store.change_feed().current_seq(), before + 2);
}

#[test]
fn an_event_is_published_only_after_its_commit_is_visible() {
    let store = fresh_store("feed-visible");
    record_ask(&store, "feed-visible", "session-a");
    let seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let asks = store.change_feed().subscribe(Some(&["ask_requests"]));
    {
        let store = Arc::clone(&store);
        let seen = Arc::clone(&seen);
        // The waker runs on the writer's thread at publish time; a pooled
        // reader opened there must already see the commit.
        asks.set_waker(Arc::new(move || {
            let question: String = store
                .with_read(|c| {
                    c.query_row(
                        "SELECT question FROM ask_requests WHERE request_id='feed-visible'",
                        [],
                        |r| r.get(0),
                    )
                })
                .unwrap();
            seen.lock().unwrap().push(question);
        }));
    }
    set_question(&store, "feed-visible", "visible before publish");
    assert_eq!(
        *seen.lock().unwrap(),
        vec!["visible before publish".to_owned()]
    );
    drop(asks);
}

#[test]
fn a_subscriber_that_never_reads_neither_blocks_commits_nor_grows() {
    let store = fresh_store("feed-stalled");
    record_ask(&store, "feed-stalled", "session-a");
    let stalled = store.change_feed().subscribe(None);
    let started = Instant::now();
    for n in 0..300 {
        set_question(&store, "feed-stalled", &format!("q{n}"));
    }
    assert!(started.elapsed() < Duration::from_secs(30));
    let wake = stalled.take().unwrap();
    assert_eq!(wake.through_seq, store.change_feed().current_seq());
    assert_eq!(wake.tables, BTreeSet::from(["ask_requests".to_owned()]));
    assert!(stalled.take().is_none());
}

#[test]
fn the_counter_and_incarnation_are_process_local() {
    let dir = ScratchDir::new("feed-incarnation");
    let desc = dev_descriptor("change-feed-tests", dir.join("store.db").to_string_lossy());
    let first = crate::open_migrated_for_tests(&desc).unwrap();
    let incarnation = first.change_feed().incarnation().to_owned();
    assert_eq!(incarnation.len(), 32);
    assert!(incarnation
        .chars()
        .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));
    assert_eq!(first.change_feed().current_seq(), 0);
    record_ask(&first, "feed-incarnation", "session-a");
    assert_eq!(first.change_feed().current_seq(), 1);
    let stored: String = first
        .with_read(|c| {
            c.query_row("SELECT incarnation FROM board_generation_state", [], |r| {
                r.get(0)
            })
        })
        .unwrap();
    assert_ne!(stored, incarnation, "never taken from the store");
    drop(first);
    let reopened = crate::open_migrated_for_tests(&desc).unwrap();
    assert_ne!(reopened.change_feed().incarnation(), incarnation);
    assert_eq!(
        reopened.change_feed().current_seq(),
        0,
        "the counter restarts with the process"
    );
    drop(reopened);
    drop(dir);
}

#[test]
fn ask_keys_apply_the_pending_for_user_predicate() {
    let user = AskJournalKey {
        recipient_kind: "user".into(),
        asker_session_id: "s1".into(),
        parent_session_id: Some("p1".into()),
    };
    let parent = AskJournalKey {
        recipient_kind: "parent_session".into(),
        ..user.clone()
    };
    assert!(user.passes(None));
    assert!(user.passes(Some("s1")));
    assert!(!user.passes(Some("p1")));
    assert!(!parent.passes(None));
    assert!(parent.passes(Some("p1")));
    assert!(!parent.passes(Some("s1")));
    let board = JournalKey::RoomKind("board");
    let meeting = JournalKey::RoomKind("meeting");
    assert!(!board.passes_room_kind(None));
    assert!(board.passes_room_kind(Some(RoomKind::Board)));
    assert!(meeting.passes_room_kind(None));
    assert!(!meeting.passes_room_kind(Some(RoomKind::Channel)));
}

#[test]
fn the_room_list_journal_refuses_non_operator_callers() {
    // The room-list journal folds the operator's permissions into its rows. A non-operator
    // caller is served different permissions, so its replay must resync.
    assert!(JournalOp::RoomList.serves_caller(true));
    assert!(!JournalOp::RoomList.serves_caller(false));
    assert!(JournalOp::PendingAsks.serves_caller(false));
    let store = fresh_store("journal-non-operator");
    store.set_journal_config(paused_config());
    let watch = store.watch_journal_manually(JournalOp::RoomList);
    let floor = watch.evaluate_now(|e| e.floor()).unwrap().unwrap();
    // An unrelated commit moves the shared counter up to the floor.
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO board_owner_generation(agent,generation) VALUES('non-operator',1)",
                [],
            )
        })
        .unwrap();
    let replay = watch
        .evaluate_now(|e| e.replay_for_caller(floor, false))
        .unwrap();
    assert_eq!(replay, JournalReplay::Resync(ResyncReason::CallerDependent));
    let replay = watch
        .evaluate_now(|e| e.replay_for_caller(floor, true))
        .unwrap();
    assert_eq!(replay, JournalReplay::Changes(Vec::new()));
}

#[test]
fn the_first_evaluation_starts_the_journal_with_a_floor_above_its_label() {
    let store = fresh_store("journal-start");
    store.set_journal_config(paused_config());
    record_ask(&store, "journal-start", "session-a");
    let watch = store.watch_journal_manually(JournalOp::PendingAsks);
    let (label, before) = watch
        .evaluate_now(|e| (e.label(), e.replay(e.label())))
        .unwrap();
    assert_eq!(label, store.change_feed().current_seq());
    assert_eq!(watch.floor(), Some(label + 1));
    // A cursor equal to the starting label may predate the baseline, so it
    // cannot replay.
    assert_eq!(before, JournalReplay::Resync(ResyncReason::BelowFloor));
    assert!(watch.entries().is_empty(), "a baseline journals nothing");
    let ahead = watch.evaluate_now(|e| e.replay(e.label() + 1)).unwrap();
    assert_eq!(ahead, JournalReplay::Resync(ResyncReason::AheadOfCurrent));
}

#[test]
fn eviction_raises_the_floor_past_evicted_entries() {
    let store = fresh_store("journal-evict");
    store.set_journal_config(JournalConfig {
        max_entries: 2,
        ..paused_config()
    });
    let watch = store.watch_journal_manually(JournalOp::PendingAsks);
    record_ask(&store, "evict-0", "session-a");
    watch.evaluate_now(|_| ()).unwrap();
    record_ask(&store, "evict-1", "session-a");
    // A watch that read its cursor after the baseline.
    let cursor = store.change_feed().current_seq();
    let first = watch.evaluate_now(|e| e.label()).unwrap();
    assert_eq!(
        watch
            .evaluate_now(|e| e.replay(cursor))
            .map(|r| entity_ids(&r))
            .unwrap(),
        BTreeSet::from(["evict-1".to_owned()])
    );
    // Two asks change in one evaluation: their entries share a label.
    record_ask(&store, "evict-2", "session-a");
    set_question(&store, "evict-0", "changed");
    let second = watch.evaluate_now(|e| e.label()).unwrap();
    let entries = watch.entries();
    assert_eq!(entries.len(), 2, "{entries:?}");
    assert!(entries.iter().all(|entry| entry.seq == second));
    assert_eq!(
        watch.floor(),
        Some(first + 1),
        "the evicted label's group went"
    );
    assert_eq!(
        watch.evaluate_now(|e| e.replay(cursor)).unwrap(),
        JournalReplay::Resync(ResyncReason::BelowFloor),
        "the cursor needed the evicted entry"
    );
    assert_eq!(
        watch
            .evaluate_now(|e| e.replay(first + 1))
            .map(|r| entity_ids(&r))
            .unwrap(),
        BTreeSet::from(["evict-0".to_owned(), "evict-2".to_owned()])
    );
    // A single evaluation larger than the cap is evicted whole.
    for n in 3..6 {
        record_ask(&store, &format!("evict-{n}"), "session-a");
    }
    let third = watch.evaluate_now(|e| e.label()).unwrap();
    assert!(watch.entries().is_empty());
    assert_eq!(watch.floor(), Some(third + 1));
}

#[test]
fn entries_older_than_the_age_limit_are_evicted() {
    let store = fresh_store("journal-age");
    store.set_journal_config(JournalConfig {
        max_age: Duration::from_millis(200),
        ..paused_config()
    });
    let watch = store.watch_journal_manually(JournalOp::PendingAsks);
    watch.evaluate_now(|_| ()).unwrap();
    record_ask(&store, "age-1", "session-a");
    let label = watch.evaluate_now(|e| e.label()).unwrap();
    assert_eq!(watch.entries().len(), 1);
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(watch.floor(), Some(label + 1));
    assert!(watch.entries().is_empty());
}

#[test]
fn a_paused_writer_replays_changes_committed_while_it_was_paused() {
    let store = fresh_store("journal-paused");
    store.set_journal_config(paused_config());
    record_ask(&store, "paused-answered", "session-a");
    let watch = store.watch_journal_manually(JournalOp::PendingAsks);
    watch.evaluate_now(|_| ()).unwrap();
    record_ask(&store, "paused-unrelated", "session-b");
    // The phone's watch read this cursor, then closed.
    let cursor = store.change_feed().current_seq();
    watch.evaluate_now(|_| ()).unwrap();
    // While nothing evaluates, one ask is answered and another is filed.
    store
        .persist_answer("paused-answered", "done", 5_000)
        .unwrap();
    record_ask(&store, "paused-new", "session-a");
    let (label, replay, baseline) = watch
        .evaluate_now(|e| {
            let baseline = e
                .snapshot()
                .pending_asks_for_user(Some("session-a"))
                .unwrap()
                .into_iter()
                .map(|ask| ask.request_id)
                .collect::<Vec<_>>();
            (e.label(), e.replay(cursor), baseline)
        })
        .unwrap();
    assert!(label >= cursor);
    let JournalReplay::Changes(entities) = replay else {
        panic!("expected a replay");
    };
    let ids = entities
        .iter()
        .map(|e| e.id.as_str())
        .collect::<BTreeSet<_>>();
    assert!(ids.contains("paused-answered"), "{entities:?}");
    assert!(ids.contains("paused-new"), "{entities:?}");
    for entity in &entities {
        assert!(entity.seq >= cursor && entity.seq <= label);
        let for_session_a = entity
            .keys
            .iter()
            .any(|key| key.passes_pending_for_user(Some("session-a")));
        assert_eq!(for_session_a, entity.id != "paused-unrelated", "{entity:?}");
    }
    // The baseline was read in the same state the replay describes.
    assert_eq!(baseline, vec!["paused-new".to_owned()]);
}

#[test]
fn labels_follow_the_snapshot_under_a_fault_seam() {
    let store = fresh_store("journal-label-order");
    store.set_journal_config(paused_config());
    let watch = store.watch_journal_manually(JournalOp::PendingAsks);
    watch.evaluate_now(|_| ()).unwrap();
    let cursor = Arc::new(AtomicU64::new(0));
    let watch_saw_missed = Arc::new(AtomicBool::new(true));
    let used = Arc::new(AtomicBool::new(false));
    {
        let store_for_pause = Arc::clone(&store);
        let cursor = Arc::clone(&cursor);
        let watch_saw_missed = Arc::clone(&watch_saw_missed);
        let used = Arc::clone(&used);
        watch.set_snapshot_pause(Some(Arc::new(move || {
            if used.swap(true, Ordering::SeqCst) {
                return;
            }
            // Between the evaluation's two steps: one commit, then a
            // watch reads its cursor and its snapshot, then a commit
            // that watch's snapshot misses.
            record_ask(&store_for_pause, "label-before", "session-a");
            cursor.store(
                store_for_pause.change_feed().current_seq(),
                Ordering::SeqCst,
            );
            let pending = store_for_pause
                .with_snapshot(|s| s.pending_asks_for_user(None).unwrap())
                .unwrap();
            watch_saw_missed.store(
                pending.iter().any(|ask| ask.request_id == "label-missed"),
                Ordering::SeqCst,
            );
            record_ask(&store_for_pause, "label-missed", "session-a");
        })));
    }
    watch.evaluate_now(|_| ()).unwrap();
    assert!(used.load(Ordering::SeqCst), "the seam ran");
    watch.set_snapshot_pause(None);
    assert!(!watch_saw_missed.load(Ordering::SeqCst));
    let cursor = cursor.load(Ordering::SeqCst);
    let replay = watch.evaluate_now(|e| e.replay(cursor)).unwrap();
    assert!(
        entity_ids(&replay).contains("label-missed"),
        "a change the cursor's snapshot missed must replay: {replay:?}"
    );
    for entry in watch.entries() {
        assert!(
            entry.seq >= cursor,
            "label {} below cursor {cursor}",
            entry.seq
        );
    }
}

#[test]
fn a_review_round_replays_the_new_ask_revision_and_current_attachment() {
    use crate::ask::ASK_ATTACHMENTS_MAX_BYTES;
    use crate::reviews::{CreateReviewInput, ReviewParty, RoundInput};
    use crate::{ArtifactKind, CreateArtifact};

    let store = fresh_store("journal-review-round");
    store.set_journal_config(paused_config());
    store
        .register_inbox_test_head("head", "opencode", "session-a")
        .unwrap();
    let artifact = |title: &str, digest: char| {
        store
            .create_artifact(&CreateArtifact {
                owner_agent_id: "head".into(),
                project_id: None,
                title: title.into(),
                mime: "text/markdown".into(),
                kind: ArtifactKind::File,
                sealed: true,
                digest: Some(digest.to_string().repeat(64)),
                byte_count: Some(10),
                url: None,
                staged_from: None,
                source_path: None,
                declared_size: None,
                created_at: 1,
                sealed_at: Some(1),
            })
            .unwrap()
            .artifact_id
    };
    let first = artifact("first.md", 'a');
    let second = artifact("second.md", 'b');
    let input: RecordAskInput = serde_json::from_value(serde_json::json!({
        "requestID": "review-ask", "recipientKind": "user", "askerSessionID": "session-a",
        "question": "Review this file", "askedAt": 1
    }))
    .unwrap();
    store
        .record_with_attachments_and_artifacts(
            &input,
            &[],
            std::slice::from_ref(&first),
            ASK_ATTACHMENTS_MAX_BYTES,
        )
        .unwrap();
    store
        .review_create(&CreateReviewInput {
            review_id: Some("review".into()),
            agent_id: "head".into(),
            opened_by: ReviewParty::agent("head"),
            subject_kind: "file".into(),
            subject: serde_json::json!({"kind": "file"}),
            file_computer: None,
            file_path: None,
            attachment_source: None,
            version: "first".into(),
            snapshot: None,
            notes: vec![],
            send: None,
            ask_request_id: Some("review-ask".into()),
            notify_agent: false,
            now: 1,
        })
        .unwrap()
        .unwrap();

    let watch = store.watch_journal_manually(JournalOp::PendingAsks);
    let cursor = watch
        .evaluate_now(|e| {
            let ask = e.snapshot().ask("review-ask").unwrap().unwrap();
            let row = e.snapshot().ask_wire_projection(&ask).unwrap();
            assert_eq!(row["attachments"].as_array().unwrap().len(), 1);
            assert_eq!(row["attachments"][0]["artifactId"], first);
            e.label() + 1
        })
        .unwrap();
    let wakes = store
        .change_feed()
        .subscribe(Some(JournalOp::PendingAsks.input_tables()));
    store
        .review_round_with_ask_artifact(
            &RoundInput {
                review_id: "review".into(),
                version: "second".into(),
                sender: ReviewParty::agent("head"),
                subject: serde_json::json!({"kind": "file"}),
                snapshot: None,
                notes: vec![],
                send: None,
                notify_agent: false,
                now: 2,
            },
            "review-ask",
            &second,
        )
        .unwrap()
        .unwrap();
    let wake = wakes
        .take()
        .expect("the round wakes the pending ask journal");
    assert!(wake.tables.contains("ask_requests"), "{wake:?}");
    assert!(wake.tables.contains("ask_artifact"), "{wake:?}");
    assert!(wake.tables.contains("review_round"), "{wake:?}");
    assert!(wake.through_seq >= cursor);

    watch
        .evaluate_now(|e| {
            let replay = e.replay(cursor);
            let JournalReplay::Changes(entities) = &replay else {
                panic!("expected changes, got {replay:?}");
            };
            let entity = entities
                .iter()
                .find(|entity| entity.id == "review-ask")
                .expect("the round journals its ask");
            assert!(entity.seq >= cursor && entity.seq <= e.label());
            assert!(entity
                .keys
                .iter()
                .any(|key| key.passes_pending_for_user(Some("session-a"))));
            let ask = e.snapshot().ask(&entity.id).unwrap().unwrap();
            let row = e.snapshot().ask_wire_projection(&ask).unwrap();
            assert_eq!(row["revision"], 2);
            // The round's file replaced the first one, so the row lists it as
            // an earlier version. These fixture blobs carry no SHA256.
            assert_eq!(
                row["attachments"],
                serde_json::json!([{
                    "artifactId": second,
                    "attachedAtMs": 2,
                    "title": "second.md",
                    "mime": "text/markdown",
                    "kind": "file",
                    "byteCount": 10,
                    "sealed": true,
                    "earlier": [{"artifactId": first, "attachedAtMs": 1, "byteCount": 10}]
                }])
            );
        })
        .unwrap();

    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE review_round SET created_at_ms=3 WHERE review_id='review'",
                [],
            )
        })
        .unwrap();
    let wake = wakes
        .take()
        .expect("a review-round-only change wakes the pending ask journal");
    assert!(wake.tables.contains("review_round"), "{wake:?}");
}

#[test]
fn pending_asks_refresh_when_a_landed_wakes_attempt_changes() {
    let store = fresh_store("journal-ask-wake");
    store.set_journal_config(paused_config());
    let input: RecordAskInput = serde_json::from_value(serde_json::json!({
        "requestID": "ask-wake", "recipientKind": "parent_session",
        "askerSessionID": "session-child", "parentSessionID": "session-a",
        "question": "Which plan?", "askedAt": 1
    }))
    .unwrap();
    let ask = store.record(&input).unwrap();
    let framing = crate::ask_reminder_framing_key(&ask, 1);
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO inbox_attempt (attempt_id, send_id, target_kind, target_id, trigger,
                    adapter, address_json, residence_epoch, delivery_mode, phase, created_at_ms, sending_at_ms)
                 VALUES ('inbox-ask-wake', 'send-ask-wake', 'head', 'head-a', 'wake',
                    'broca', '{\"session\":\"session-other\"}', 1, 'send', 'settled', 2, 3)",
                [],
            )?;
            conn.execute(
                "INSERT INTO inbox_item (item_id, principal, delegated_source, target_kind, target_id,
                    family, source_json, idempotency_key, notice_json, attention, deliver_after_ms,
                    state, landing_kind, attempt_id, created_at_ms, terminal_at_ms)
                 VALUES ('item-ask-wake', 'child', 'child', 'head', 'head-a', 'ask_wake', ?1, 'ask-wake',
                    '{\"content\":{\"text\":\"Which plan?\"}}', 'wake', 2, 'landed', 'body', 'inbox-ask-wake', 2, 4)",
                [serde_json::json!({"key": ask.request_id, "framing_key": framing}).to_string()],
            )
        })
        .unwrap();
    let watch = store.watch_journal_manually(JournalOp::PendingAsks);
    let cursor = watch
        .evaluate_now(|e| {
            let row = e.snapshot().ask_wire_projection(&ask).unwrap();
            assert!(row.get("noticeDeliveredAtMs").is_none());
            e.label() + 1
        })
        .unwrap();
    let wakes = store
        .change_feed()
        .subscribe(Some(JournalOp::PendingAsks.input_tables()));
    // Change only the attempt's address, not the landed item or the ask.
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE inbox_attempt SET address_json='{\"session\":\"session-a\"}'
                 WHERE attempt_id='inbox-ask-wake'",
                [],
            )
        })
        .unwrap();
    let wake = wakes
        .take()
        .expect("the attempt wakes the pending ask journal");
    assert_eq!(wake.tables, BTreeSet::from(["inbox_attempt".to_owned()]));
    watch
        .evaluate_now(|e| {
            assert_eq!(
                entity_ids(&e.replay(cursor)),
                BTreeSet::from([ask.request_id.clone()])
            );
            let row = e.snapshot().ask_wire_projection(&ask).unwrap();
            assert_eq!(row["noticeDeliveredAtMs"], 4);
        })
        .unwrap();
}

/// Asks projected by the `PendingAsks` writer on this thread since `before`.
fn projected_since(before: usize) -> usize {
    crate::change_journal::PROJECTED_ASKS.with(std::cell::Cell::get) - before
}

fn projected_now() -> usize {
    crate::change_journal::PROJECTED_ASKS.with(std::cell::Cell::get)
}

/// A send attempt that names no ask, as inbox deliveries write all the time.
fn insert_unrelated_inbox_attempt(store: &AlfonsoCoreStore, id: &str) {
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO inbox_attempt (attempt_id, send_id, target_kind, target_id, trigger,
                    adapter, address_json, residence_epoch, delivery_mode, phase, created_at_ms, sending_at_ms)
                 VALUES (?1, ?1, 'head', 'head-a', 'wake',
                    'broca', '{\"session\":\"session-other\"}', 1, 'send', 'settled', 2, 3)",
                [id],
            )
        })
        .unwrap();
}

/// Commits to inputs that name no pending ask reuse the asks' rows instead of
/// projecting every pending ask again; a change to one ask projects only that
/// ask, and a commit to an input that is not keyed by ask projects them all.
#[test]
fn pending_asks_reproject_only_asks_whose_inputs_changed() {
    let store = fresh_store("journal-ask-tokens");
    for n in 0..3 {
        record_ask(&store, &format!("token-user-{n}"), "session-a");
    }
    let parent: RecordAskInput = serde_json::from_value(serde_json::json!({
        "requestID": "token-parent", "recipientKind": "parent_session",
        "askerSessionID": "session-child", "parentSessionID": "session-a",
        "question": "Which plan?", "askedAt": 1
    }))
    .unwrap();
    store.record(&parent).unwrap();
    let watch = store.watch_journal_manually(JournalOp::PendingAsks);
    let before = projected_now();
    let cursor = watch.evaluate_now(|e| e.label() + 1).unwrap();
    assert_eq!(
        projected_since(before),
        4,
        "the baseline projects every ask"
    );

    // A delivery that names no ask: only the parent-session ask, whose notice
    // time reads send attempts, is projected again, and nothing is journaled.
    let wakes = store
        .change_feed()
        .subscribe(Some(JournalOp::PendingAsks.input_tables()));
    insert_unrelated_inbox_attempt(&store, "inbox-unrelated-1");
    let wake = wakes.take().expect("the send attempt wakes the journal");
    assert_eq!(wake.tables, BTreeSet::from(["inbox_attempt".to_owned()]));
    let before = projected_now();
    watch.evaluate_now(|_| ()).unwrap();
    assert_eq!(projected_since(before), 1);
    assert!(watch.entries().is_empty(), "{:?}", watch.entries());

    // Editing one ask projects and journals that ask alone.
    set_question(&store, "token-user-1", "changed");
    let before = projected_now();
    watch
        .evaluate_now(|e| {
            assert_eq!(
                entity_ids(&e.replay(cursor)),
                BTreeSet::from(["token-user-1".to_owned()])
            );
        })
        .unwrap();
    assert_eq!(projected_since(before), 1);

    // Keeping an ask for later moves its token through its own table.
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO ask_kept_for_later(request_id, at_ms, note) VALUES('token-user-2', 9, 'later')",
                [],
            )
        })
        .unwrap();
    let before = projected_now();
    watch
        .evaluate_now(|e| {
            assert_eq!(
                entity_ids(&e.replay(cursor)),
                BTreeSet::from(["token-user-1".to_owned(), "token-user-2".to_owned()])
            );
        })
        .unwrap();
    assert_eq!(projected_since(before), 1);

    // An artifact can change any ask's record, so every ask is projected.
    // Its owner is registered first, in an evaluation of its own.
    store
        .register_inbox_test_head("head", "opencode", "session-a")
        .unwrap();
    watch.evaluate_now(|_| ()).unwrap();
    let wakes = store
        .change_feed()
        .subscribe(Some(JournalOp::PendingAsks.input_tables()));
    store
        .create_artifact(&crate::CreateArtifact {
            owner_agent_id: "head".into(),
            project_id: None,
            title: "unrelated.md".into(),
            mime: "text/markdown".into(),
            kind: crate::ArtifactKind::File,
            sealed: true,
            digest: Some("c".repeat(64)),
            byte_count: Some(10),
            url: None,
            staged_from: None,
            source_path: None,
            declared_size: None,
            created_at: 1,
            sealed_at: Some(1),
        })
        .unwrap();
    let wake = wakes.take().expect("the artifact wakes the journal");
    assert!(wake.tables.contains("artifact"), "{wake:?}");
    let before = projected_now();
    watch.evaluate_now(|_| ()).unwrap();
    assert_eq!(projected_since(before), 4);
}

fn ask_reads_skipped() -> usize {
    crate::change_journal::READS_SKIPPED.with(std::cell::Cell::get)
}

/// With no parent-session ask pending, a commit to the receipt inputs alone
/// (inbox items, send attempts, effects) cannot change a served ask, so the
/// evaluation reads no ask and journals nothing. A commit to an ask still
/// reads, and once a parent-session ask is pending, so does a receipt commit.
#[test]
fn receipt_only_commits_read_no_asks_until_a_parent_session_ask_is_pending() {
    let store = fresh_store("journal-ask-receipts");
    for n in 0..3 {
        record_ask(&store, &format!("receipt-user-{n}"), "session-a");
    }
    let watch = store.watch_journal_manually(JournalOp::PendingAsks);
    let cursor = watch.evaluate_now(|e| e.label() + 1).unwrap();

    insert_unrelated_inbox_attempt(&store, "inbox-receipt-1");
    let (skipped, projected) = (ask_reads_skipped(), projected_now());
    let replay = watch.evaluate_now(|e| e.replay(cursor)).unwrap();
    assert_eq!(replay, JournalReplay::Changes(Vec::new()));
    assert_eq!(ask_reads_skipped() - skipped, 1, "the asks were read");
    assert_eq!(projected_since(projected), 0);

    set_question(&store, "receipt-user-1", "changed");
    let skipped = ask_reads_skipped();
    let replay = watch.evaluate_now(|e| e.replay(cursor)).unwrap();
    assert_eq!(
        entity_ids(&replay),
        BTreeSet::from(["receipt-user-1".to_owned()])
    );
    assert_eq!(ask_reads_skipped(), skipped, "an ask edit must be read");

    let parent: RecordAskInput = serde_json::from_value(serde_json::json!({
        "requestID": "receipt-parent", "recipientKind": "parent_session",
        "askerSessionID": "session-child", "parentSessionID": "session-a",
        "question": "Which plan?", "askedAt": 1
    }))
    .unwrap();
    store.record(&parent).unwrap();
    watch.evaluate_now(|_| ()).unwrap();
    insert_unrelated_inbox_attempt(&store, "inbox-receipt-2");
    let (skipped, projected) = (ask_reads_skipped(), projected_now());
    watch.evaluate_now(|_| ()).unwrap();
    assert_eq!(
        ask_reads_skipped(),
        skipped,
        "a parent-session ask reads receipts"
    );
    assert_eq!(projected_since(projected), 1);
}

#[test]
fn op_1_entries_carry_the_old_and_new_recipient_keys() {
    let store = fresh_store("journal-ask-keys");
    store.set_journal_config(paused_config());
    record_ask(&store, "keys-moved", "session-old");
    let watch = store.watch_journal_manually(JournalOp::PendingAsks);
    watch.evaluate_now(|_| ()).unwrap();
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE ask_requests SET asker_session_id='session-new' WHERE request_id='keys-moved'",
                [],
            )
        })
        .unwrap();
    watch.evaluate_now(|_| ()).unwrap();
    let entries = watch.entries();
    let [entry] = entries.as_slice() else {
        panic!("one entry expected: {entries:?}");
    };
    let JournalChange::Entity { id, keys } = &entry.change else {
        panic!("entity expected");
    };
    assert_eq!(id, "keys-moved");
    let sessions = keys
        .iter()
        .map(|key| match key {
            JournalKey::Ask(key) => key.asker_session_id.as_str(),
            other => panic!("ask key expected: {other:?}"),
        })
        .collect::<Vec<_>>();
    assert_eq!(sessions, vec!["session-old", "session-new"]);
    // Answering leaves the set; the entry keeps the ask's key so a filtered
    // replay still finds it.
    store.persist_answer("keys-moved", "ok", 9).unwrap();
    watch.evaluate_now(|_| ()).unwrap();
    let last = watch.entries().pop().unwrap();
    let JournalChange::Entity { keys, .. } = last.change else {
        panic!("entity expected");
    };
    assert!(keys
        .iter()
        .any(|key| key.passes_pending_for_user(Some("session-new"))));
}

#[test]
fn the_writer_evaluates_on_commits_at_most_once_per_interval() {
    let store = fresh_store("journal-pacing");
    store.set_journal_config(JournalConfig {
        min_interval: Duration::from_millis(300),
        ..JournalConfig::default()
    });
    let watch = store.watch_journal(JournalOp::PendingAsks);
    watch.evaluate_now(|_| ()).unwrap();
    let started = Instant::now();
    for n in 0..20 {
        record_ask(&store, &format!("pace-{n}"), "session-a");
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while watch.entries().len() < 20 {
        assert!(Instant::now() < deadline, "the writer never caught up");
        std::thread::sleep(Duration::from_millis(20));
    }
    let elapsed = started.elapsed();
    let labels = watch
        .entries()
        .iter()
        .map(|entry| entry.seq)
        .collect::<BTreeSet<_>>();
    let allowed = (elapsed.as_millis() / 300) as usize + 1;
    assert!(
        labels.len() <= allowed,
        "{} evaluations in {elapsed:?}",
        labels.len()
    );
}

#[test]
fn the_writer_stops_after_its_idle_period_and_restarts_with_a_new_floor() {
    let store = fresh_store("journal-idle");
    store.set_journal_config(JournalConfig {
        min_interval: Duration::from_millis(10),
        idle_stop: Duration::from_millis(100),
        ..JournalConfig::default()
    });
    let watch = store.watch_journal(JournalOp::PendingAsks);
    assert!(store.journal_writer_running(JournalOp::PendingAsks));
    let first_floor = watch.evaluate_now(|e| e.floor()).unwrap().unwrap();
    drop(watch);
    let deadline = Instant::now() + Duration::from_secs(5);
    while store.journal_writer_running(JournalOp::PendingAsks) {
        assert!(Instant::now() < deadline, "the idle writer never stopped");
        std::thread::sleep(Duration::from_millis(20));
    }
    record_ask(&store, "idle-gap", "session-a");
    let watch = store.watch_journal(JournalOp::PendingAsks);
    let floor = watch.evaluate_now(|e| e.floor()).unwrap().unwrap();
    assert!(floor > first_floor);
    assert_eq!(
        watch.evaluate_now(|e| e.replay(first_floor)).unwrap(),
        JournalReplay::Resync(ResyncReason::BelowFloor),
        "a change made while stopped must not replay empty"
    );
}

fn operator() -> RoomIdentity {
    crate::rooms::operator_identity()
}

/// An active meeting whose members are a chair, one agent and the operator
/// as a plain member (who may post only while holding the stage).
fn active_meeting_with_operator(store: &AlfonsoCoreStore, room_id: &str, now: i64) -> RoomIdentity {
    let chair = RoomIdentity::new("opencode", format!("{room_id}-chair"));
    let agent = RoomIdentity::new("opencode", format!("{room_id}-agent"));
    let mut input = CreateRoomInput::meeting(
        room_id,
        vec![
            RoomInviteeInput::member("opencode", &agent.session_id),
            RoomInviteeInput::member(&operator().harness, &operator().session_id),
        ],
    );
    input.room_id = Some(room_id.into());
    input.min_quorum = Some(2);
    input.now = Some(now);
    crate::bus_outbox::set_test_thread_room_caller(&chair);
    store.create_room(&chair, &input).unwrap();
    for (member, at) in [(&agent, now + 1), (&operator(), now + 2)] {
        store
            .rsvp(
                room_id,
                member,
                &RsvpRoomInput {
                    rsvp: RoomRsvp::Accepted,
                    now: Some(at),
                },
            )
            .unwrap();
    }
    for (member, at) in [(&chair, now + 3), (&agent, now + 4), (&operator(), now + 5)] {
        store
            .enter(
                room_id,
                member,
                &EnterRoomInput {
                    last_route: None,
                    send_id: None,
                    now: Some(at),
                },
            )
            .unwrap();
    }
    chair
}

fn journaled_ids_since(
    watch: &crate::change_journal::JournalWatch,
    after: u64,
) -> BTreeSet<String> {
    watch
        .entries()
        .into_iter()
        .filter(|entry| entry.seq > after)
        .map(|entry| match entry.change {
            JournalChange::Entity { id, .. } => id,
            JournalChange::Wildcard => panic!("the room-list journal has no wildcard tables"),
        })
        .collect()
}

#[test]
fn an_operator_permission_change_marks_exactly_its_room() {
    let store = fresh_store("journal-room-permissions");
    store.set_journal_config(paused_config());
    active_meeting_with_operator(&store, "rm_perm_a", 1_000);
    let chair_b = active_meeting_with_operator(&store, "rm_perm_b", 2_000);
    let watch = store.watch_journal_manually(JournalOp::RoomList);
    let baseline = watch.evaluate_now(|e| e.label()).unwrap();
    let can_post = |room: &str| {
        store
            .room_permissions(room, &operator(), true)
            .unwrap()
            .can_post
    };
    assert!(!can_post("rm_perm_a") && !can_post("rm_perm_b"));

    // The operator's role in room A changes; no row column of either room
    // does, so only the folded permissions can attribute it.
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE room_members SET role='human' WHERE room_id='rm_perm_a' AND harness=?1 AND session_id=?2",
                [&operator().harness, &operator().session_id],
            )
        })
        .unwrap();
    assert!(can_post("rm_perm_a"));
    let role_label = watch.evaluate_now(|e| e.label()).unwrap();
    assert_eq!(
        journaled_ids_since(&watch, baseline),
        BTreeSet::from(["rm_perm_a".to_owned()])
    );

    // The chair hands room B's stage to the operator.
    store
        .grant_stage(
            "rm_perm_b",
            &chair_b,
            &GrantStageInput {
                target: operator(),
                send_id: None,
                expected_lease_generation: None,
                ack_seq: None,
                watermark_seq: None,
                now: Some(3_000),
            },
        )
        .unwrap();
    assert!(can_post("rm_perm_b"));
    watch.evaluate_now(|_| ()).unwrap();
    assert_eq!(
        journaled_ids_since(&watch, role_label),
        BTreeSet::from(["rm_perm_b".to_owned()])
    );
}

#[test]
fn snapshot_readers_return_what_the_ordinary_readers_return() {
    let store = fresh_store("snapshot-readers");
    let ask = record_ask(&store, "snapshot-ask", "session-a");
    active_meeting_with_operator(&store, "rm_snapshot", 1_000);
    store
        .with_snapshot(|s| {
            assert_eq!(
                s.ask_wire_projection(&ask).unwrap(),
                store.ask_wire_projection(&ask).unwrap()
            );
            assert_eq!(
                s.ask("snapshot-ask").unwrap(),
                store.get("snapshot-ask").unwrap()
            );
            assert_eq!(
                s.pending_asks_for_user(Some("session-a")).unwrap(),
                store.list_pending_for_user(Some("session-a")).unwrap()
            );
            assert_eq!(
                s.pending_asks_for_user(None).unwrap(),
                store.list_pending_for_user(None).unwrap()
            );
            for kind in [None, Some(RoomKind::Board), Some(RoomKind::Meeting)] {
                assert_eq!(
                    json(&s.rooms_for_user(kind).unwrap()),
                    json(&store.list_rooms_for_user(kind).unwrap())
                );
            }
            let mine = s
                .room_permissions("rm_snapshot", &operator(), true)
                .unwrap();
            let theirs = store
                .room_permissions("rm_snapshot", &operator(), true)
                .unwrap();
            assert_eq!(
                (mine.can_post, mine.can_ack),
                (theirs.can_post, theirs.can_ack)
            );
            let read = store
                .read_for_user(
                    "rm_snapshot",
                    &operator(),
                    &ReadRoomInput {
                        since_seq: 2,
                        limit: Some(3),
                    },
                )
                .unwrap();
            assert_eq!(
                json(&s.room_events_after("rm_snapshot", 2, 3).unwrap()),
                json(&read.events)
            );
            assert!(s.room_events_after("rm_missing", 0, 3).is_err());
        })
        .unwrap();
}

/// Run each op's evaluation on a fresh read connection under an authorizer,
/// and require every table SQLite reports reading to be a declared input.
#[test]
fn every_table_an_evaluation_reads_is_a_declared_input() {
    let store = fresh_store("journal-inputs");
    record_ask(&store, "inputs-user", "session-a");
    let parent: RecordAskInput = serde_json::from_value(serde_json::json!({
        "requestID": "inputs-parent", "recipientKind": "parent_session",
        "askerSessionID": "session-child", "parentSessionID": "session-a",
        "question": "parent?", "askedAt": 1
    }))
    .unwrap();
    store.record(&parent).unwrap();
    active_meeting_with_operator(&store, "rm_inputs", 1_000);
    store.warm_room_person_mentions(None).unwrap();
    store
        .warm_room_person_mentions(Some(RoomKind::Board))
        .unwrap();
    let path = match &store.store {
        crate::CoreConnection::ReadWrite(_) => store
            .with_read(|c| Ok(c.path().unwrap().to_owned()))
            .unwrap(),
        crate::CoreConnection::ReadOnly(_) => unreachable!(),
    };
    let real_tables = store
        .with_read(|c| {
            c.prepare("SELECT name FROM sqlite_schema WHERE type='table'")?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<BTreeSet<_>>>()
        })
        .unwrap();
    for op in JournalOp::ALL {
        let mut conn = rusqlite::Connection::open_with_flags(
            &path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let read = Arc::new(Mutex::new(BTreeSet::<String>::new()));
        let sink = Arc::clone(&read);
        conn.authorizer(Some(move |ctx: rusqlite::hooks::AuthContext<'_>| {
            if let rusqlite::hooks::AuthAction::Read { table_name, .. } = ctx.action {
                if ctx.database_name == Some("main") {
                    sink.lock().unwrap().insert(table_name.to_owned());
                }
            }
            rusqlite::hooks::Authorization::Allow
        }))
        .unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        let snapshot = crate::store_snapshot::StoreSnapshot::new(&tx);
        let rows = crate::change_journal::served_rows(op, &snapshot).unwrap();
        assert!(rows.is_some_and(|rows| !rows.is_empty()));
        drop(snapshot);
        tx.commit().unwrap();
        let read = read.lock().unwrap().clone();
        assert!(!read.is_empty(), "{op:?} read nothing");
        if op == JournalOp::RoomList {
            assert!(read.contains("room_person_mention"));
            assert!(read.contains("room_person_mention_state"));
        }
        // Only stored tables can change; table-valued functions such as
        // json_each and the schema table are not inputs.
        let waking = op.input_tables();
        let stable = op.stable_read_tables();
        assert!(
            stable.iter().all(|table| !waking.contains(table)),
            "{op:?} must not wake on stable reads"
        );
        let undeclared = read
            .iter()
            .filter(|table| real_tables.contains(*table))
            .filter(|table| !waking.contains(&table.as_str()) && !stable.contains(&table.as_str()))
            .collect::<Vec<_>>();
        assert!(
            undeclared.is_empty(),
            "{op:?} reads undeclared tables {undeclared:?} (read {read:?})"
        );
        // This fixture is a historical (pre-cut) store; the identity cut's
        // migration 266 creates these tables and turns `agent` into a view
        // over the first three.
        const CUT_ONLY: &[&str] = &[
            "agent_identity_replica_agent",
            "agent_residence",
            "agent_runtime",
            "agent_identity_replica_state",
            "agent_identity_cutover",
        ];
        let missing = waking
            .iter()
            .chain(stable)
            .filter(|table| !real_tables.contains(**table) && !CUT_ONLY.contains(*table))
            .collect::<Vec<_>>();
        assert!(
            missing.is_empty(),
            "{op:?} declares tables the schema lacks: {missing:?}"
        );
    }
}

fn json<T: serde::Serialize>(value: &T) -> String {
    serde_json::to_string(value).unwrap()
}

/// A fleet store with one resident agent whose board carries a status, so
/// `read_fleet_status` returns a row with a board.
fn fleet_store(label: &str) -> (Arc<AlfonsoCoreStore>, RoomIdentity) {
    let store = fresh_store(label);
    let owner = RoomIdentity::new("opencode", "fleet-board-session");
    store
        .seed_board_agent_for_tests("agt_fleet", &owner, crate::agent_registry::AgentRole::Head)
        .unwrap();
    store
        .replace_agent_placement(
            &serde_json::from_value(serde_json::json!({
                "watermark": "1", "last_success_ms": 1, "lag_ms": 0, "projects": []
            }))
            .unwrap(),
        )
        .unwrap();
    store
        .board_owner_post(
            &owner,
            &serde_json::from_value(serde_json::json!({
                "lane": "status", "kind": "status",
                "props": {"text": "Working", "state": "focused"},
                "blockId": "fleet-status", "sendId": "fleet-status-1"
            }))
            .unwrap(),
        )
        .unwrap();
    (store, owner)
}

/// A typed status update must reach the fleet board subscriber.
#[test]
fn a_native_status_commit_reaches_the_fleet_board_group() {
    let (store, _owner) = fleet_store("fleet-board-block");
    let read = store
        .read_fleet_status(&BTreeSet::from(FleetGroup::ALL), None)
        .unwrap();
    assert!(
        read.boards
            .as_ref()
            .is_some_and(|boards| boards.values().any(|part| part.status.is_some())),
        "the fixture's row carries its board status"
    );
    let tables = crate::fleet_status::fleet_status_input_tables();
    let feed = store
        .change_feed()
        .subscribe(Some(&tables.iter().copied().collect::<Vec<_>>()));
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE board_block SET updated_at=updated_at+1 WHERE agent='agt_fleet' AND lane='status'",
                [],
            )
        })
        .unwrap();
    let wake = feed
        .take()
        .expect("the commit was published to the fleet subscription");
    assert!(wake.tables.contains("board_block"), "{:?}", wake.tables);
    assert_eq!(
        FleetGroup::touched_by(wake.tables.iter().map(String::as_str)),
        BTreeSet::from([FleetGroup::Board])
    );
}

/// Read each fleet group (with the residence group it depends on) on a fresh
/// read connection under an authorizer, and require every stored table SQLite
/// reports reading to be declared by those groups. A table missing from a
/// group's declaration would leave the fleet view stale after a commit to it.
#[test]
fn every_table_a_fleet_group_reads_is_a_declared_input() {
    let observed = crate::change_journal::feed_observed_tables();
    for table in crate::fleet_status_input_tables() {
        assert!(
            observed.contains(&table),
            "fleet input {table} is not observed by the change feed"
        );
    }
    let (store, _owner) = fleet_store("fleet-inputs");
    // Only a failed hire makes the residence group read the hire's approval.
    store
        .with_board_write_for_test(|c| {
            c.execute_batch(
                r#"INSERT INTO hire_requests(request_key,params_json,placement,workspace_id,agent_id,
                       state,last_completed_step,reply_json,created_at_ms,updated_at_ms)
                   VALUES('hire-ask:ask-1','{"persona":{"package":"local:triage"}}','workspace_head',
                       'workspace-a','agt_fleet','failed','c',
                       '{"state":"failed","step":"d","code":"start_failed"}',1,1)"#,
            )
        })
        .unwrap();
    let path = store
        .with_read(|c| Ok(c.path().unwrap().to_owned()))
        .unwrap();
    let real_tables = store
        .with_read(|c| {
            c.prepare("SELECT name FROM sqlite_schema WHERE type='table'")?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<BTreeSet<_>>>()
        })
        .unwrap();
    let cut = store.fleet_status_cut();
    let agents = store
        .read_fleet_status(&BTreeSet::new(), None)
        .unwrap()
        .agents;
    for group in FleetGroup::ALL {
        let mut conn = rusqlite::Connection::open_with_flags(
            &path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let read = Arc::new(Mutex::new(BTreeSet::<String>::new()));
        let sink = Arc::clone(&read);
        conn.authorizer(Some(move |ctx: rusqlite::hooks::AuthContext<'_>| {
            if let rusqlite::hooks::AuthAction::Read { table_name, .. } = ctx.action {
                if ctx.database_name == Some("main") {
                    sink.lock().unwrap().insert(table_name.to_owned());
                }
            }
            rusqlite::hooks::Authorization::Allow
        }))
        .unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        let groups = BTreeSet::from([group]);
        let result =
            crate::fleet_status::fleet_status_in(&tx, cut, &groups, Some(&agents), None, &store)
                .unwrap();
        assert_eq!(
            result.groups(),
            BTreeSet::from([FleetGroup::Residence, group])
        );
        tx.commit().unwrap();
        let declared: BTreeSet<&str> = FleetGroup::Residence
            .input_tables()
            .iter()
            .chain(group.input_tables())
            .copied()
            .collect();
        let read = read.lock().unwrap().clone();
        let undeclared = read
            .iter()
            .filter(|table| real_tables.contains(*table))
            // Generation counters validate cached summaries but are not served
            // inputs. Subscribing to them would wake the fleet for work and
            // other changes that affect only the full board renderer.
            .filter(|table| group != FleetGroup::Board || *table != "board_owner_generation")
            .filter(|table| !declared.contains(table.as_str()))
            .collect::<Vec<_>>();
        assert!(
            undeclared.is_empty(),
            "{group:?} reads undeclared tables {undeclared:?} (read {read:?})"
        );
        // This fixture is a historical (pre-cut) store; the identity cut's
        // migration 266 creates these tables and turns `agent` into a view
        // over the first three.
        const CUT_ONLY: &[&str] = &[
            "agent_identity_replica_agent",
            "agent_residence",
            "agent_runtime",
            "agent_identity_replica_state",
            "agent_identity_cutover",
        ];
        let missing = group
            .input_tables()
            .iter()
            .filter(|table| !real_tables.contains(**table) && !CUT_ONLY.contains(*table))
            .collect::<Vec<_>>();
        assert!(
            missing.is_empty(),
            "{group:?} declares tables the schema lacks: {missing:?}"
        );
    }
}

fn fingerprint_channel(store: &AlfonsoCoreStore, room_id: &str, owner: &str) {
    let mut input = CreateRoomInput::meeting("fingerprint", vec![]);
    input.room_id = Some(room_id.into());
    input.mode = RoomKind::Channel;
    input.now = Some(1_000);
    store
        .create_room(&RoomIdentity::new("opencode", owner), &input)
        .unwrap();
}

/// The writer thread evaluates once when it starts. Wait for that, so the
/// per-room counts this thread reads cover only the evaluations it runs.
fn wait_for_first_evaluation(watch: &crate::change_journal::JournalWatch) {
    let started = Instant::now();
    while watch.floor().is_none() {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the writer never evaluated"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn full_room_list_digests(
    store: &AlfonsoCoreStore,
) -> std::collections::HashMap<String, blake3::Hash> {
    store
        .with_read(|c| {
            let snapshot = crate::store_snapshot::StoreSnapshot::new(c);
            let mut digests = std::collections::HashMap::new();
            for kind in [None, Some(RoomKind::Board)] {
                for row in snapshot.rooms_for_user(kind).unwrap() {
                    let id = row.room.room_id.clone();
                    let permissions = snapshot.room_permissions(&id, &operator(), true).unwrap();
                    let mut bytes = serde_json::to_vec(&row).unwrap();
                    bytes.push(u8::from(permissions.can_post));
                    bytes.push(u8::from(permissions.can_ack));
                    digests.insert(id, blake3::hash(&bytes));
                }
            }
            Ok(digests)
        })
        .unwrap()
}

#[test]
fn room_list_fingerprint_attribution_matches_fresh_listing_in_both_scopes() {
    let store = fresh_store("journal-room-attribution");
    crate::agent_details_fixtures::seed(&store).unwrap();
    active_meeting_with_operator(&store, "rm_list_meeting", 100);
    fingerprint_channel(&store, "rm_list_channel", "head-a");
    for (id, owner) in [
        ("rm_board_current", "head-a"),
        ("rm_board_old", "past-a"),
        ("rm_board_fallback", "past-b"),
        ("rm_board_unknown", "unknown"),
    ] {
        fingerprint_channel(&store, id, owner);
    }
    store.with_conn(|c| c.execute_batch(
        "UPDATE rooms SET mode='board' WHERE room_id LIKE 'rm_board_%';
         UPDATE rooms SET updated_at=2000 WHERE room_id='rm_board_old';
         UPDATE agent SET role='head',project_id='project-a' WHERE agent_id='agent_aaaaaaaa';
         UPDATE agent SET role='head',project_id='project-b' WHERE agent_id='agent_bbbbbbbb';
         INSERT INTO primary_session_evidence(session_id,directory,last_activity_ms,origin_dir,project_id,project_id_provisional)
         VALUES ('past-a','/projects/a',1,'/projects/a','project-a',0),
                ('past-b','/projects/b',1,'/projects/b','project-b',0);"
    )).unwrap();

    store
        .with_snapshot(|snapshot| {
            for (kind, expected_ids, stale_id) in [
                (
                    None,
                    ["rm_list_channel", "rm_list_meeting"],
                    "rm_list_meeting",
                ),
                (
                    Some(RoomKind::Board),
                    ["rm_board_current", "rm_board_fallback"],
                    "rm_board_fallback",
                ),
            ] {
                let listed = snapshot.rooms_for_user(kind).unwrap();
                assert_eq!(
                    listed
                        .iter()
                        .map(|r| r.room.room_id.as_str())
                        .collect::<Vec<_>>(),
                    expected_ids
                );
                let mut keys = snapshot
                    .room_list_fingerprints(kind)
                    .unwrap()
                    .into_iter()
                    .map(|room| room.attribution)
                    .collect::<Vec<_>>();
                // The projection sorts rows independently of the order of its keys.
                keys.sort_by(|a, b| b.room_id.cmp(&a.room_id));
                assert_eq!(
                    json(&snapshot.rooms_from_attribution(kind, &keys).unwrap()),
                    json(&listed)
                );
                keys.retain(|key| key.room_id == stale_id);
                assert_eq!(
                    json(&snapshot.rooms_from_attribution(kind, &keys).unwrap()),
                    json(&&listed[1..])
                );
            }
        })
        .unwrap();
}

#[test]
fn room_list_passes_recompute_only_rooms_whose_fingerprint_moved() {
    use crate::rooms::room_list_counters;
    let store = fresh_store("journal-room-fingerprints");
    store.set_journal_config(paused_config());
    for (room_id, owner) in [
        ("rm_fp_a", "owner-a"),
        ("rm_fp_b", "owner-b"),
        ("rm_fp_c", "owner-c"),
    ] {
        fingerprint_channel(&store, room_id, owner);
    }
    let watch = store.watch_journal(JournalOp::RoomList);
    wait_for_first_evaluation(&watch);

    // A commit to a room-keyed input that changes no listed value: every
    // fingerprint stays, so no room is recomputed.
    touch_room_without_change(&store, "rm_fp_a");
    room_list_counters::reset();
    watch.evaluate_now(|_| ()).unwrap();
    assert_eq!(
        room_list_counters::rows_computed(),
        0,
        "a pass over unchanged rooms recomputed rooms"
    );

    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at)
                 SELECT 'rm_fp_b', MAX(seq)+1, 'post', 'member', 'opencode', 'owner-b', '{\"text\":\"news\"}', 5000
                 FROM room_events WHERE room_id='rm_fp_b'",
                [],
            )
        })
        .unwrap();
    let before = watch.entries().len();
    room_list_counters::reset();
    watch.evaluate_now(|_| ()).unwrap();
    assert_eq!(
        room_list_counters::rows_computed(),
        1,
        "a post in one room recomputes only that room"
    );
    let changed = watch.entries()[before..]
        .iter()
        .filter_map(|entry| match &entry.change {
            JournalChange::Entity { id, .. } => Some(id.clone()),
            JournalChange::Wildcard => None,
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(changed, BTreeSet::from(["rm_fp_b".to_owned()]));
    assert_eq!(
        watch.baseline_digests().unwrap(),
        full_room_list_digests(&store),
        "reused and recomputed rows equal the full computation"
    );
}

#[test]
fn a_room_list_commit_to_a_non_room_input_recomputes_every_room() {
    use crate::rooms::room_list_counters;
    let store = fresh_store("journal-room-full-pass");
    store.set_journal_config(paused_config());
    for (room_id, owner) in [("rm_full_a", "owner-a"), ("rm_full_b", "owner-b")] {
        fingerprint_channel(&store, room_id, owner);
    }
    let watch = store.watch_journal(JournalOp::RoomList);
    wait_for_first_evaluation(&watch);
    // `primary_session_evidence` is not keyed by room: it can change the project
    // attribution of any room whose owner session it names.
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO primary_session_evidence(session_id,directory,last_activity_ms,origin_dir,project_id,project_id_provisional)
                 VALUES ('owner-a','/projects/a',1,'/projects/a','project-a',0)",
                [],
            )
        })
        .unwrap();
    room_list_counters::reset();
    watch.evaluate_now(|_| ()).unwrap();
    assert_eq!(room_list_counters::rows_computed(), 2);
    assert_eq!(
        watch.baseline_digests().unwrap(),
        full_room_list_digests(&store)
    );
}

/// Rewrites a room row with its own values: a commit the feed reports for
/// `rooms` that changes nothing any fingerprint reads.
fn touch_room_without_change(store: &AlfonsoCoreStore, room_id: &str) {
    store
        .with_conn(|c| c.execute("UPDATE rooms SET title=title WHERE room_id=?1", [room_id]))
        .unwrap();
}

/// An evaluation no commit woke (an immediate one from a watch, or a retry)
/// may follow a write the feed never reported, so it recomputes every room.
#[test]
fn a_room_list_evaluation_with_no_reported_tables_recomputes_every_room() {
    use crate::rooms::room_list_counters;
    let store = fresh_store("journal-room-no-tables");
    store.set_journal_config(paused_config());
    for (room_id, owner) in [("rm_quiet_a", "owner-a"), ("rm_quiet_b", "owner-b")] {
        fingerprint_channel(&store, room_id, owner);
    }
    let watch = store.watch_journal(JournalOp::RoomList);
    wait_for_first_evaluation(&watch);
    room_list_counters::reset();
    watch.evaluate_now(|_| ()).unwrap();
    assert_eq!(room_list_counters::rows_computed(), 2);
}

/// Rows are reused for at most a minute: after that, even a commit to a
/// room-keyed input that moves no fingerprint gets a full pass.
#[test]
fn a_room_list_full_pass_runs_at_least_once_a_minute() {
    use crate::rooms::room_list_counters;
    let store = fresh_store("journal-room-full-pass-timer");
    store.set_journal_config(paused_config());
    for (room_id, owner) in [("rm_timer_a", "owner-a"), ("rm_timer_b", "owner-b")] {
        fingerprint_channel(&store, room_id, owner);
    }
    let watch = store.watch_journal(JournalOp::RoomList);
    wait_for_first_evaluation(&watch);
    let start = crate::now_ms();
    let clock = crate::InjectedClock::set(start);

    touch_room_without_change(&store, "rm_timer_a");
    room_list_counters::reset();
    watch.evaluate_now(|_| ()).unwrap();
    assert_eq!(
        room_list_counters::rows_computed(),
        0,
        "within the minute the rows are reused"
    );

    clock.set_now(start + 60_000);
    touch_room_without_change(&store, "rm_timer_a");
    room_list_counters::reset();
    watch.evaluate_now(|_| ()).unwrap();
    assert_eq!(
        room_list_counters::rows_computed(),
        2,
        "a minute after the last full pass every room is recomputed"
    );

    // That full pass restarts the minute.
    touch_room_without_change(&store, "rm_timer_b");
    room_list_counters::reset();
    watch.evaluate_now(|_| ()).unwrap();
    assert_eq!(room_list_counters::rows_computed(), 0);
}

fn room_list_skipped_reads() -> (usize, usize) {
    (
        crate::change_journal::READS_SKIPPED.with(std::cell::Cell::get),
        crate::change_journal::ROOM_MEMBER_CHECKS.with(std::cell::Cell::get),
    )
}

/// Three channels and a running room-list journal that has read them once.
fn room_list_journal(label: &str) -> (Arc<AlfonsoCoreStore>, crate::change_journal::JournalWatch) {
    let store = fresh_store(label);
    store.set_journal_config(paused_config());
    for (room_id, owner) in [
        ("rm_members_a", "owner-a"),
        ("rm_members_b", "owner-b"),
        ("rm_members_c", "owner-c"),
    ] {
        fingerprint_channel(&store, room_id, owner);
    }
    let watch = store.watch_journal(JournalOp::RoomList);
    wait_for_first_evaluation(&watch);
    (store, watch)
}

/// Moves a member's read cursor and nothing else, as acknowledgements,
/// inbox claims and deliveries do many times a second.
fn move_member_cursor(store: &AlfonsoCoreStore, room_id: &str) {
    let rooms = store
        .change_feed()
        .subscribe(Some(JournalOp::RoomList.input_tables()));
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE room_members SET ack_cursor = ack_cursor + 1 WHERE room_id = ?1",
                [room_id],
            )
        })
        .unwrap();
    let wake = rooms
        .take()
        .expect("the cursor wakes the room-list journal");
    assert_eq!(wake.tables, BTreeSet::from(["room_members".to_owned()]));
}

/// A commit that changed only member rows can move a fingerprint only
/// through a room's member list, so the journal compares member digests and,
/// when none moved, runs no fingerprint query and journals nothing. A change
/// to a listed member value still gets the usual pass.
#[test]
fn a_member_cursor_commit_runs_no_room_list_fingerprint_query() {
    use crate::rooms::room_list_counters;
    let (store, watch) = room_list_journal("journal-room-member-cursor");
    let clock = crate::InjectedClock::set(crate::now_ms());
    let cursor = watch.evaluate_now(|e| e.label() + 1).unwrap();
    let room = "rm_members_a";
    let owner = RoomIdentity::new("opencode", "owner-a");

    let check_cursor_only = || {
        let (skipped, checked) = room_list_skipped_reads();
        room_list_counters::reset();
        let replay = watch.evaluate_now(|e| e.replay(cursor)).unwrap();
        assert_eq!(replay, JournalReplay::Changes(Vec::new()));
        assert_eq!(room_list_counters::fingerprint_passes(), 0);
        assert_eq!(room_list_counters::rows_computed(), 0);
        assert_eq!(room_list_skipped_reads(), (skipped + 1, checked + 1));
    };
    clock.set_now(crate::now_ms() + 1);
    let read = store.read_room_wait_tail(room, &owner, 1).unwrap();
    assert!(read.served_seq > 0);
    check_cursor_only();

    clock.set_now(crate::now_ms() + 1);
    store
        .with_conn(|conn| {
            // Isolate the member write; the room operation also refreshes driver state.
            let tx = conn.unchecked_transaction()?;
            crate::rooms::apply_ack_in_tx(
                &tx,
                room,
                &owner,
                read.served_seq,
                None,
                crate::now_ms(),
            )?;
            tx.commit()
        })
        .unwrap();
    check_cursor_only();
    let skipped = room_list_skipped_reads().0;

    store
        .with_conn(|c| {
            c.execute(
                "UPDATE room_members SET display_name = 'Renamed' WHERE room_id = 'rm_members_b'",
                [],
            )
        })
        .unwrap();
    room_list_counters::reset();
    watch.evaluate_now(|_| ()).unwrap();
    assert_eq!(
        room_list_counters::fingerprint_passes(),
        1,
        "channels and boards share a fingerprint query"
    );
    assert_eq!(room_list_counters::rows_computed(), 1);
    assert_eq!(room_list_skipped_reads().0, skipped);

    store
        .with_conn(|c| {
            c.execute(
                "UPDATE room_members SET role='human' WHERE room_id='rm_members_c'",
                [],
            )
        })
        .unwrap();
    room_list_counters::reset();
    watch.evaluate_now(|_| ()).unwrap();
    assert_eq!(room_list_counters::fingerprint_passes(), 1);
    assert_eq!(room_list_counters::rows_computed(), 1);
    assert_eq!(room_list_skipped_reads().0, skipped);
    assert_eq!(
        watch.baseline_digests().unwrap(),
        full_room_list_digests(&store)
    );
}

/// While the room-list journal is running, a watch's page takes its
/// fingerprints from the journal's listing instead of its own query: after a
/// post, the journal's two lists share one fingerprint query, and
/// after a member-cursor commit there is none at all.
#[test]
fn the_room_list_watch_page_reads_fingerprints_from_the_journal() {
    use crate::rooms::room_list_counters;
    let (store, _watch) = room_list_journal("journal-room-watch-shared");
    let page = |previous: &std::collections::HashMap<String, blake3::Hash>, changed: &[&str]| {
        let changed = changed.iter().map(|table| (*table).to_owned()).collect();
        let (rows, _) = store
            .room_list_watch_page(None, &operator(), true, previous, &changed)
            .unwrap();
        rows
    };
    let own = store
        .with_read(|c| crate::rooms::room_list_fingerprints_in(c, None))
        .unwrap();
    room_list_counters::reset();
    let first = page(&Default::default(), &[]);
    assert_eq!(room_list_counters::fingerprint_passes(), 0);
    assert_eq!(
        first
            .iter()
            .map(|row| (row.room_id.clone(), row.fingerprint, row.listed.is_some()))
            .collect::<Vec<_>>(),
        own.iter()
            .map(|room| (room.attribution.room_id.clone(), room.fingerprint, true))
            .collect::<Vec<_>>(),
        "the journal's listing in the page's order, every room listed"
    );
    let previous = first
        .iter()
        .map(|row| (row.room_id.clone(), row.fingerprint))
        .collect();

    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at)
                 SELECT 'rm_members_c', MAX(seq)+1, 'post', 'member', 'opencode', 'owner-c', '{\"text\":\"news\"}', 5000
                 FROM room_events WHERE room_id='rm_members_c'",
                [],
            )
        })
        .unwrap();
    room_list_counters::reset();
    let posted = page(&previous, &["room_events"]);
    let (channels, _) = store
        .room_list_watch_page(
            Some(RoomKind::Channel),
            &operator(),
            true,
            &previous,
            &BTreeSet::from(["room_events".to_owned()]),
        )
        .unwrap();
    assert_eq!(
        room_list_counters::fingerprint_passes(),
        1,
        "two watch filters share the journal's fingerprint query"
    );
    let relisted = posted
        .iter()
        .filter(|row| row.listed.is_some())
        .map(|row| row.room_id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(relisted, ["rm_members_c"]);
    assert_eq!(
        channels
            .iter()
            .filter(|row| row.listed.is_some())
            .map(|row| row.room_id.as_str())
            .collect::<Vec<_>>(),
        relisted
    );
    let previous = posted
        .iter()
        .map(|row| (row.room_id.clone(), row.fingerprint))
        .collect();

    move_member_cursor(&store, "rm_members_a");
    room_list_counters::reset();
    let moved = page(&previous, &["room_members"]);
    assert_eq!(room_list_counters::fingerprint_passes(), 0);
    assert_eq!(room_list_counters::rows_computed(), 0);
    assert_eq!(moved.len(), 3);
    assert!(moved.iter().all(|row| row.listed.is_none()));
}

fn notice_entities(watch: &crate::change_journal::JournalWatch) -> Vec<u64> {
    watch
        .entries()
        .into_iter()
        .filter_map(|entry| match entry.change {
            JournalChange::Entity { id, keys } if id == "notices" => {
                assert_eq!(keys, vec![JournalKey::Notices]);
                Some(entry.seq)
            }
            other => panic!("unexpected notices journal entry {other:?}"),
        })
        .collect()
}

/// A `Notices` evaluation that commits woke journals the page entity whatever
/// the page's digest says, so it reads and hashes the retained notices only to
/// keep a baseline: when there is none yet, or once a minute. An evaluation no
/// commit woke still reads and compares, and journals the page only for a
/// change the feed never reported. Each step's entries are the ones the
/// journal recorded when every evaluation read the page.
#[test]
fn the_notices_journal_reads_the_page_only_where_its_digest_can_change_the_entries() {
    use crate::change_journal::{NOTICE_PAGE_READS, NOTICE_READS_SKIPPED};
    let dir = ScratchDir::new("journal-notices-reads");
    let db = dir.join("store.db");
    let desc = dev_descriptor("change-feed-tests", db.to_string_lossy());
    let store = Arc::new(
        crate::open_migrated_for_tests(&desc)
            .unwrap()
            .with_test_scratch(dir),
    );
    store.set_journal_config(paused_config());
    let notice = |key: &str| {
        store
            .send_system_attention_notice("agent_notices", key, "notice text", crate::now_ms)
            .unwrap()
    };
    notice("exec:first");
    let watch = store.watch_journal(JournalOp::Notices);
    wait_for_first_evaluation(&watch);
    let clock = crate::InjectedClock::set(crate::now_ms());
    let counts = || {
        (
            NOTICE_PAGE_READS.with(std::cell::Cell::get),
            NOTICE_READS_SKIPPED.with(std::cell::Cell::get),
        )
    };
    let label = |watch: &crate::change_journal::JournalWatch| {
        watch.evaluate_now(|evaluation| evaluation.label()).unwrap()
    };

    // No commit since the writer's first evaluation: read, compare, nothing.
    label(&watch);
    assert_eq!(counts(), (1, 0));
    assert_eq!(notice_entities(&watch), Vec::<u64>::new());

    // Commits within the minute: the page entity, without reading the page.
    notice("exec:second");
    let second = label(&watch);
    notice("exec:third");
    let third = label(&watch);
    assert_eq!(counts(), (1, 2));
    assert_eq!(notice_entities(&watch), vec![second, third]);

    // No commit since: the read digest is newer than the stored one, but every
    // change between them was journaled above, so nothing more is.
    label(&watch);
    assert_eq!(counts(), (2, 2));
    assert_eq!(notice_entities(&watch), vec![second, third]);

    // A write the feed never reported, against a current digest: journaled.
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute(
            "UPDATE user_notice SET title='changed elsewhere' WHERE id=(SELECT MIN(id) FROM user_notice)",
            [],
        )
        .unwrap();
    let unreported = label(&watch);
    assert_eq!(counts(), (3, 2));
    assert_eq!(notice_entities(&watch), vec![second, third, unreported]);

    // A minute after the last read, a commit-woken evaluation reads again, so
    // the baseline stays current; the next commit within the minute does not.
    clock.set_now(crate::now_ms() + 60_000);
    notice("exec:fourth");
    let fourth = label(&watch);
    assert_eq!(counts(), (4, 2));
    notice("exec:fifth");
    let fifth = label(&watch);
    assert_eq!(counts(), (4, 3));
    assert_eq!(
        notice_entities(&watch),
        vec![second, third, unreported, fourth, fifth]
    );

    // An evaluation no commit woke after a skipped read: it reads, journals
    // nothing, and a cursor from before the last commits still replays the page.
    let replay = watch
        .evaluate_now(|evaluation| evaluation.replay(third))
        .unwrap();
    assert_eq!(counts(), (5, 3));
    assert_eq!(entity_ids(&replay), BTreeSet::from(["notices".to_string()]));
    assert_eq!(
        notice_entities(&watch),
        vec![second, third, unreported, fourth, fifth]
    );
}
