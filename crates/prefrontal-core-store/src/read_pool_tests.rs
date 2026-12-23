//! Committed-reader contracts and an opt-in benchmark on an explicitly supplied copy.

use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use crate::wake_policy::WakeSourceKind;
use prefrontal_core::ask::{store::AskStore, types::RecordAskInput};
use prefrontal_core::consult::ConsultStore;
use prefrontal_core::effects::store::EffectStore;
use prefrontal_core::manager::{task_record::RecordTaskInput, ManagerTaskStore};
use prefrontal_core::rooms::{
    BoardDetailInput, BoardStateInput, ReadRoomInput, RoomIdentity, RoomKind, RoomStore,
};
use prefrontal_core::work_graph::{
    store::WorkGraphStore,
    types::{CreateWorkItemInput, WorkItemStatus, WorkItemType},
};

use crate::{dev_descriptor, AlfonsoCoreStore, ScratchDir};

fn fresh_store(label: &str) -> AlfonsoCoreStore {
    let dir = ScratchDir::new(label);
    let desc = dev_descriptor("read-pool-tests", dir.join("store.db").to_string_lossy());
    crate::open_migrated_for_tests(&desc)
        .unwrap()
        .with_test_scratch(dir)
}

fn spec_recovery_read_while_writer_is_held<T: Send>(
    read: impl FnOnce(&AlfonsoCoreStore) -> T + Send,
) -> T {
    let store = Arc::new(fresh_store("spec-recovery-held-writer"));
    let held = store.hold_writer_for_test("spec-recovery-reader-contract");
    std::thread::scope(|scope| {
        let (sent, received) = mpsc::channel();
        scope.spawn(move || {
            let _ = sent.send(read(&store));
        });
        let result = received.recv_timeout(Duration::from_secs(2));
        // The result must arrive before releasing the writer, not merely after
        // a fast writer commit. Release before asserting to let regressions exit.
        drop(held);
        result.expect("spec recovery read waited for the held writer")
    })
}

#[test]
fn dead_graph_recovery_read_does_not_wait_for_the_writer() {
    assert!(spec_recovery_read_while_writer_is_held(|store| {
        store.list_dead_graph_dispatch_consults().unwrap()
    })
    .is_empty());
}

#[test]
fn live_spec_graph_recheck_does_not_wait_for_the_writer() {
    assert!(!spec_recovery_read_while_writer_is_held(|store| {
        store.spec_graph_has_live_items("missing", 1).unwrap()
    }));
}

#[test]
fn intent_sweep_reads_do_not_wait_for_the_writer() {
    spec_recovery_read_while_writer_is_held(|store| {
        assert!(store
            .list_intents_to_resweep("missing", 10)
            .unwrap()
            .is_empty());
        assert!(store
            .list_pre_restart_sent_pending("missing", 10)
            .unwrap()
            .is_empty());
    });
}

#[test]
fn agent_registry_recovery_reads_do_not_wait_for_the_writer() {
    spec_recovery_read_while_writer_is_held(|store| {
        let model = store.read_agent_identity_model().unwrap();
        assert!(model.agents.is_empty());
        assert!(model.claims.is_empty());
        assert!(store.list_nonterminal_residence_flips().unwrap().is_empty());
        assert!(store.expire_agent_deliveries(i64::MAX).unwrap().is_empty());
    });
}

#[test]
fn plugin_ack_attempt_read_does_not_wait_for_the_writer() {
    assert!(spec_recovery_read_while_writer_is_held(|store| {
        store.inbox_attempt("missing-attempt").unwrap()
    })
    .is_none());
}

#[test]
fn work_show_returns_before_a_held_writer_commits() {
    let store = Arc::new(fresh_store("read-pool-held-writer"));
    let item = store
        .create_item(&CreateWorkItemInput::new(WorkItemType::Task, "committed"))
        .unwrap();
    let (ready_tx, ready_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let (read_tx, read_rx) = mpsc::channel();
    std::thread::scope(|scope| {
        let writer = Arc::clone(&store);
        let item_id = item.id.clone();
        scope.spawn(move || {
            writer
                .with_conn(|c| {
                    let tx = c.unchecked_transaction()?;
                    tx.execute(
                        "UPDATE work_items SET title='uncommitted' WHERE id=?1",
                        [&item_id],
                    )?;
                    ready_tx.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                    tx.commit()
                })
                .unwrap();
        });
        ready_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let started = Instant::now();
        scope.spawn(|| {
            read_tx.send(store.get_item(&item.id)).unwrap();
        });
        // The writer is released only AFTER this receive: a writer-routed read
        // cannot satisfy the bound, regardless of commit/fsync speed on the host.
        let read = read_rx.recv_timeout(Duration::from_secs(1));
        let elapsed = started.elapsed();
        release_tx.send(()).unwrap();
        let result = read.expect("work show waited for the deliberately held writer");
        assert!(elapsed < Duration::from_secs(1));
        assert_eq!(result.unwrap().unwrap().title, "committed");
    });
    assert_eq!(
        store.get_item(&item.id).unwrap().unwrap().title,
        "uncommitted"
    );
}

#[test]
fn work_item_visibility_reads_committed_campaign_scope_without_the_writer() {
    let store = fresh_store("work-visibility-held-writer");
    let seed =
        "INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_directory,prompt_json,
           resolved_scope_json,phase,round,phase_epoch,created_at,updated_at,caller_origin_dir,
           caller_project_id,caller_project_id_provisional)
         VALUES('campaign','spec','primary','/original','{}','{}','dispatch',0,0,1,1,
           '/original','fixture-project',0);
         INSERT INTO work_items(id,type,title,status,campaign_id,parent_id,created_at,updated_at)
         VALUES('parent','epic','campaign','open','campaign',NULL,1,1),
               ('child','task','legacy child','open',NULL,'parent',1,1);";
    store.with_conn(|conn| conn.execute_batch(seed)).unwrap();
    let read = || {
        ["parent", "child"].map(|id| {
            ["/original", "/new"]
                .map(|directory| store.work_item_belongs_to_directory(id, directory).unwrap())
        })
    };
    let before = store.writer_access_call_count();
    let snapshot = std::thread::scope(|scope| {
        store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                tx.execute(
                    "UPDATE consult SET caller_directory='/new' WHERE consult_id='campaign'",
                    [],
                )?;
                let (send, receive) = mpsc::channel();
                scope.spawn(move || {
                    let _ = send.send(read());
                });
                let snapshot = receive.recv_timeout(Duration::from_secs(2));
                tx.commit()?;
                Ok(snapshot)
            })
            .unwrap()
    });
    assert_eq!(
        snapshot.expect("visibility waited for the held writer"),
        [[true, false]; 2]
    );
    assert_eq!(read(), [[false, true]; 2]);
    assert_eq!(
        store.writer_access_call_count() - before,
        1,
        "only the ownership update enters the writer"
    );
}

#[test]
fn ask_completion_reads_and_slice_demand_use_committed_readers_while_writer_is_held() {
    let store = Arc::new(fresh_store("completion-reads-held-writer"));
    let item = store
        .create_item(&CreateWorkItemInput::new(WorkItemType::Task, "demand"))
        .unwrap();
    for id in ["resolved", "active"] {
        let input: RecordAskInput = serde_json::from_value(serde_json::json!({
            "requestID": id, "recipientKind": "parent_session", "parentSessionID": "parent",
            "askerSessionID": "child", "taskID": "reader-task", "blocking": true,
            "question": "Proceed?", "askedAt": 1
        }))
        .unwrap();
        store.record(&input).unwrap();
        if id == "resolved" {
            store.persist_answer("resolved", "yes", 2_000).unwrap();
        }
    }
    store.with_conn(|c| c.execute(
        "INSERT INTO work_slice_owner_demand(item_id,iq,eq,owner_session,updated_at,revision) VALUES(?1,10,20,'parent',1,1)",
        [&item.id],
    )).unwrap();
    let (ready_tx, ready_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let (read_tx, read_rx) = mpsc::channel();
    std::thread::scope(|scope| {
        let writer = Arc::clone(&store);
        let id = item.id.clone();
        scope.spawn(move || {
            writer
                .with_conn(|c| {
                    let tx = c.unchecked_transaction()?;
                    tx.execute(
                        "UPDATE ask_requests SET canceled_at=3000 WHERE request_id='active'",
                        [],
                    )?;
                    tx.execute(
                        "UPDATE ask_requests SET answered_at=9000 WHERE request_id='resolved'",
                        [],
                    )?;
                    tx.execute(
                        "UPDATE work_slice_owner_demand SET iq=90 WHERE item_id=?1",
                        [&id],
                    )?;
                    ready_tx.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                    tx.commit()
                })
                .unwrap();
        });
        ready_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        scope.spawn(|| {
            read_tx
                .send((
                    store.get_active_for_task("reader-task"),
                    store.latest_resolved_ask_at("reader-task"),
                    store.slice_owner_demand(&item.id),
                ))
                .unwrap();
        });
        let result = read_rx.recv_timeout(Duration::from_secs(1));
        release_tx.send(()).unwrap();
        let (active, watermark, demand) = result.expect("pure reads waited for the held writer");
        assert_eq!(active.unwrap().unwrap().request_id, "active");
        assert_eq!(watermark.unwrap(), Some(2_000));
        assert_eq!(demand.unwrap().unwrap().iq, Some(10));
    });
    assert!(store.get_active_for_task("reader-task").unwrap().is_none());
    assert_eq!(
        store.latest_resolved_ask_at("reader-task").unwrap(),
        Some(9_000)
    );
    assert_eq!(
        store.slice_owner_demand(&item.id).unwrap().unwrap().iq,
        Some(90)
    );
}

#[test]
fn consult_session_lookup_returns_before_a_held_writer_is_released() {
    let store = Arc::new(fresh_store("consult-lookup-held-writer"));
    let (ready_tx, ready_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let (read_tx, read_rx) = mpsc::channel();
    std::thread::scope(|scope| {
        let writer = Arc::clone(&store);
        scope.spawn(move || {
            writer
                .with_conn(|_| {
                    ready_tx.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                    Ok(())
                })
                .unwrap();
        });
        ready_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        scope.spawn(|| {
            read_tx
                .send(store.get_llm_attempt_by_session("ordinary-host-session"))
                .unwrap();
        });
        let read = read_rx.recv_timeout(Duration::from_secs(1));
        release_tx.send(()).unwrap();
        println!(
            "consult lookup completed before writer release: {}",
            read.is_ok()
        );
        assert!(read
            .expect("consult lookup waited for the held writer")
            .unwrap()
            .is_none());
    });
}

#[test]
fn point_lookups_return_committed_data_while_the_writer_is_held() {
    use crate::agent_identity_replica::AppliedPair;
    use crate::agent_registry::AgentDeliveryReplay;

    const SCOPE_REF: &str = "00000000000000000000000000000001";
    let dir = ScratchDir::new("point-lookup-held-writer");
    let desc = dev_descriptor("point-lookups", dir.join("store.db").to_string_lossy());
    let store = Arc::new(
        crate::open_cut_migrated_for_tests(&desc)
            .unwrap()
            .with_test_scratch(dir),
    );
    store
        .with_conn(|conn| {
            conn.execute_batch(&format!(
                "INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,
                    caller_directory,prompt_json,resolved_scope_json,phase,phase_epoch,round,
                    created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
                 VALUES('ct_probe','spec','primary','head-probe','/fixture','{{}}','{{}}',
                    'gather',0,-1,1,1,'/fixture','project_fixture',0);
                 INSERT INTO spec_draft_snapshot(consult_id,draft_path,draft_digest,draft_bytes,created_at)
                 VALUES('ct_probe','/fixture/spec-draft',printf('%064d',0),zeroblob(308272),1);
                 INSERT INTO session_scope(scope_ref,kind,harness,scope_epoch,task_id,created_at,updated_at)
                 VALUES('{SCOPE_REF}','worker','opencode',3,'bg_probe',1,1);
                 UPDATE agent_identity_replica_state SET incarnation='inc-probe',applied_generation=9
                 WHERE singleton=1;
                 INSERT INTO agent_delivery(agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,
                    urgency,state,accepted_disposition,committed_order,queued_at_ms,expires_at_ms)
                 VALUES('ag_probe','ad_probe',printf('%064d',1),X'7B7D','normal','accepted_queued','queued',7,1,20);"
            ))
        })
        .unwrap();

    let held = store.hold_writer_for_test("point-lookups");
    let writer_entries = store.writer_access_call_count();
    std::thread::scope(|scope| {
        let (done_tx, done_rx) = mpsc::channel();
        let store = &*store;
        scope.spawn(move || {
            let control = store.session_scope_for_ref(SCOPE_REF).unwrap().unwrap();
            assert_eq!(control.scope_epoch, 3);
            assert_eq!(
                store.session_scope_for_task("bg_probe").unwrap(),
                Some(control)
            );
            assert_eq!(
                store.agent_identity_applied_pair().unwrap(),
                Some(AppliedPair {
                    incarnation: "inc-probe".into(),
                    generation: 9
                })
            );

            assert!(store.has_spec_draft_snapshot("ct_probe").unwrap());
            assert!(!store.has_spec_draft_snapshot("missing").unwrap());
            let draft = store.get_spec_draft_snapshot("ct_probe").unwrap().unwrap();
            assert_eq!(draft.draft_bytes, vec![0; 308_272]);

            let delivery = store
                .get_agent_delivery("ag_probe", "ad_probe")
                .unwrap()
                .unwrap();
            assert_eq!(delivery.canonical_body_bytes, b"{}");
            // The sweep skips this delivery because its recipient identity is missing.
            assert!(!store
                .agent_delivery_due_for_expiry("ag_probe", "ad_probe", 20)
                .unwrap());
            assert_eq!(
                store
                    .get_agent_delivery_replay("ag_probe", "ad_probe")
                    .unwrap(),
                Some(AgentDeliveryReplay {
                    canonical_request_hash: format!("{:064}", 1),
                    accepted_disposition: Some("queued".into()),
                    committed_order: Some(7),
                })
            );
            let _ = done_tx.send(());
        });
        let completed = done_rx.recv_timeout(Duration::from_secs(5));
        // Release before asserting so the scoped reader can exit if it took the writer path.
        drop(held);
        completed.expect("a point lookup did not finish before writer release");
        assert_eq!(store.writer_access_call_count(), writer_entries);
    });
}

#[test]
fn a_misrouted_write_fails_loudly_and_the_reader_remains_usable() {
    let store = fresh_store("read-pool-query-only");
    store.with_conn(|c| c.execute_batch("CREATE TABLE reader_contract(value INTEGER); INSERT INTO reader_contract VALUES(1)")).unwrap();
    let error = store
        .with_read(|c| c.execute("UPDATE reader_contract SET value=2", []))
        .unwrap_err();
    assert!(error.to_string().contains("readonly"), "{error}");
    assert_eq!(
        store
            .with_read(
                |c| c.query_row("SELECT value FROM reader_contract", [], |r| r
                    .get::<_, i64>(0))
            )
            .unwrap(),
        1
    );
    store
        .with_conn(|c| c.execute("UPDATE reader_contract SET value=3", []))
        .unwrap();
    assert_eq!(
        store
            .with_read(
                |c| c.query_row("SELECT value FROM reader_contract", [], |r| r
                    .get::<_, i64>(0))
            )
            .unwrap(),
        3
    );
}

#[test]
fn one_read_call_keeps_a_snapshot_across_a_concurrent_commit() {
    let store = fresh_store("read-pool-snapshot");
    store.with_conn(|c| c.execute_batch("CREATE TABLE reader_contract(id INTEGER PRIMARY KEY,value INTEGER); INSERT INTO reader_contract VALUES(1,1),(2,1)")).unwrap();
    let values = store
        .with_read(|c| {
            let first: i64 =
                c.query_row("SELECT value FROM reader_contract WHERE id=1", [], |r| {
                    r.get(0)
                })?;
            store
                .with_conn(|writer| writer.execute("UPDATE reader_contract SET value=2", []))
                .unwrap();
            let second: i64 =
                c.query_row("SELECT value FROM reader_contract WHERE id=2", [], |r| {
                    r.get(0)
                })?;
            Ok((first, second))
        })
        .unwrap();
    assert_eq!(values, (1, 1));
    assert_eq!(
        store
            .with_read(
                |c| c.query_row("SELECT SUM(value) FROM reader_contract", [], |r| r
                    .get::<_, i64>(0))
            )
            .unwrap(),
        4
    );
}

#[test]
fn every_moved_method_executes_on_a_query_only_reader() {
    let store = fresh_store("read-pool-domain-reads");
    let owner = RoomIdentity::new("opencode", "reader-owner");
    crate::bus_outbox::set_test_thread_room_caller(&owner);
    store
        .seed_board_agent_for_tests(
            "ag_board_reader",
            &owner,
            crate::agent_registry::AgentRole::Head,
        )
        .unwrap();
    let room_id = "rm_read_pool_channel";
    let mut channel = prefrontal_core::rooms::CreateRoomInput::meeting("Read pool channel", vec![]);
    channel.room_id = Some(room_id.into());
    channel.mode = RoomKind::Channel;
    store.create_room(&owner, &channel).unwrap();
    let item = store
        .create_item(&CreateWorkItemInput::new(WorkItemType::Task, "Read me"))
        .unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: "reader-task".into(),
                status_snapshot: "pending".into(),
                parent_directory: Some("/reader-project".into()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    store.with_board_write_for_test(|c| c.execute("UPDATE manager_task SET session_id='reader-session' WHERE background_task_id='reader-task'", [])).unwrap();
    let ask_input: RecordAskInput = serde_json::from_value(serde_json::json!({
        "requestID": "owner-loop-reader", "recipientKind": "user",
        "askerSessionID": "reader-owner", "taskID": "reader-task",
        "question": "Read this ask", "askedAt": 1
    }))
    .unwrap();
    let ask = store.record(&ask_input).unwrap();
    store
        .with_board_write_for_test(|c| c.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,created_at_ms,updated_at_ms) VALUES('ag_reader','READER','reader','head','project-reader',1,1)", []))
        .unwrap();
    let agent = store.get_agent_row("ag_reader").unwrap().unwrap();
    macro_rules! reads {
        ($($call:expr);+ $(;)?) => { $(let _ = $call.unwrap();)+ };
    }
    // Keep this list explicit: every production method moved to with_read is
    // invoked here, so a hidden mutation fails under SQLite's query_only flag.
    reads! {
        store.get_item(&item.id);
        store.list_items(None);
        store.list_items(Some(WorkItemStatus::Open));
        store.children(&item.id);
        store.deps(&item.id);
        store.deps_from(&item.id);
        store.child_rollup(&item.id);
        store.list_ready();
        store.is_ready(&item.id);
        store.executions(&item.id);
        store.list_board_work_items(&owner.session_id);
        store.list_scoped_work_items("all_today", None, None, 1);
        store.list_pending_owner_loop_asks();
        store.list_pending_consult_owner_asks(&owner.session_id);
        store.list_pending_work_surface_asks(&owner.session_id, "/reader-project");
        store.ask_wire_projection(&ask);
        store.list_pending_for_parent(None);
        store.list_pending_for_parent(Some(&owner.session_id));
        store.list_parent_delivery_page(10, None, 1);
        store.list_pending_for_user(None);
        store.list_pending_for_user(Some(&owner.session_id));
        store.room_mode(&room_id);
        store.board_agent_detail("ag_board_reader", &BoardDetailInput { block_ids: vec![format!("ask-{}", ask.request_id)] });
        store.fleet_board_statuses(std::slice::from_ref(&owner));
        store.board_agent_state("ag_board_reader", &BoardStateInput::default());
        store.board_agent_health("ag_board_reader");
        store.read_for_user(&room_id, &owner, &ReadRoomInput { since_seq: 0, limit: None });
        store.list_rooms_for_member_kind(&owner, Some(RoomKind::Board));
        store.list_rooms_for_user(Some(RoomKind::Board));
        store.list_room_events(&room_id);
        store.room_event(&room_id, 1);
        store.rooms_with_due_deadlines(1);
        store.room_health_counts(1);
        store.list_pending_wake_fires("reader-agent");
        store.list_wake_fires("reader-agent", None);
        store.last_wake_delivery_for_source("reader-agent", WakeSourceKind::RoomPost, &room_id);
        store.bus_pending();
        store.bus_lookup("reader-missing-outbox");
        store.bus_health_at(1);
        store.list_intents_due_for_reconcile(1, 10);
        store.count_unsettled_intents();
        store.list_unsettled_critical_intents();
        store.count_recently_settled_intents(0);
        store.list_host_queued_intents();
        store.list_owner_held_intents();
        store.list_recent_undelivered_wakes(0, 10);
        store.get_task("reader-task");
        store.get_task_by_session("reader-session");
        store.get_active_for_task("reader-task");
        store.latest_resolved_ask_at("reader-task");
        store.slice_owner_demand(&item.id);
        store.list_worktree_pool_slots(None);
        store.list_non_terminal_tasks();
        store.get_result("reader-task");
        // The reads a flow sink makes before its commit transaction.
        store.flow_template_check_deadline("reader-flow", 1);
        store.flow_template_instance("reader-flow");
        store.flow_sink_receipt("reader-key", "reader-digest");
        store.flow_install_resolve_agent("ag_reader");
        store.get_agent_row("ag_reader");
        store.wake_policy_rows_for_source(WakeSourceKind::Flow, "flow:reader-flow");
        store.agent_placement_workspace(&agent);
    }
}

#[cfg(feature = "fault-seams")]
#[test]
fn sql_fault_seams_reach_pooled_reads_and_clear_between_loans() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static DENIED: AtomicUsize = AtomicUsize::new(0);
    let store = fresh_store("read-pool-fault-seams");
    store.deny_sql_function("count", &DENIED);
    assert!(store.count_recently_settled_intents(0).is_err());
    assert!(DENIED.load(Ordering::SeqCst) > 0);
    store.clear_sql_fault();
    store.count_recently_settled_intents(0).unwrap();
    let before = DENIED.load(Ordering::SeqCst);
    store.deny_sql_table_read("work_items", &DENIED);
    assert!(store.list_items(None).is_err());
    assert!(DENIED.load(Ordering::SeqCst) > before);
    store.clear_sql_fault();
    store.list_items(None).unwrap();

    // Model a shared connection without leasing the runner's working directory.
    // SQLite's in-memory connection is writable, unlike a pooled file reader.
    let connection = rusqlite::Connection::open_in_memory().unwrap();
    assert_eq!(
        unsafe {
            rusqlite::ffi::sqlite3_db_readonly(connection.handle(), b"main\0".as_ptr().cast())
        },
        0
    );
    let memory = AlfonsoCoreStore::from_connection(
        crate::CoreConnection::ReadOnly(std::sync::Mutex::new(connection)),
        false,
    );
    memory
        .with_conn(|c| c.execute_batch("CREATE TABLE reader_contract(value INTEGER)"))
        .unwrap();
    memory.deny_sql_function("count", &DENIED);
    let count = |c: &rusqlite::Connection| {
        c.query_row("SELECT COUNT(*) FROM reader_contract", [], |r| {
            r.get::<_, i64>(0)
        })
    };
    assert!(memory.with_read(count).is_err());
    // Returning a shared read must not remove the authorizer from subsequent
    // writer-side calls on that same connection.
    assert!(memory.with_conn(count).is_err());
    memory.clear_sql_fault();
    assert_eq!(memory.with_read(count).unwrap(), 0);
    assert_eq!(memory.with_conn(count).unwrap(), 0);
}

#[test]
fn hot_reads_return_committed_results_before_the_writer_is_released() {
    use crate::agent_registry::AgentListFilter;
    let store = Arc::new(fresh_store("hot-reads-held-writer"));
    store
        .with_conn(|c| {
            c.execute_batch(
        "INSERT INTO entorhinal_user_profile(context,reply_json) VALUES('hot-read','\"before\"');"
    )
        })
        .unwrap();
    let (ready_tx, ready_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let (read_tx, read_rx) = mpsc::channel();
    std::thread::scope(|scope| {
        let writer = Arc::clone(&store);
        scope.spawn(move || {
            writer.with_conn(|c| {
                let tx = c.unchecked_transaction()?;
                tx.execute("UPDATE entorhinal_user_profile SET reply_json='\"after\"' WHERE context='hot-read'", [])?;
                ready_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                tx.commit()
            }).unwrap();
        });
        ready_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        scope.spawn(|| {
            let read = || -> Result<(), String> {
                macro_rules! reads {
                    ($($call:expr);+ $(;)?) => { $(let _ = $call.map_err(|e| format!("{}: {e:?}", stringify!($call)))?;)+ };
                }
                reads! {
                    store.list_agents(&AgentListFilter { role: None, project_id: None, workspace_id: None, include_gone: true, after_agent_id: None, limit: 200 });
                    store.find_live_agent_id_by_residence_session("opencode", "missing");
                    store.agent_registry_activation_marker_exists();
                    store.agent_identity_cutover_state();
                    store.resolve_live_agent_id_by_session_id("missing");
                    store.observe_run("oneshot", "missing");
                    store.list_primary_session_evidence();
                    store.list_pending_parent_asks_for_task("missing");
                    store.get_evaluation("missing");
                    store.is_task_paused("missing");
                    store.pending_flow_status_counts("missing");
                    store.list_campaign_items("missing");
                    store.late_result_providers();
                    store.flow_template_instance("missing");
                    store.room_person_display_name();
                    store.flow_board_agents();
                    store.list_rooms_for_user(None);
                    store.get_room("missing");
                    store.get_consult("missing");
                    store.list_consults_by_ids(&["missing".into()]);
                    store.get_consult_snapshot("missing");
                    store.get_consult_kind("missing");
                    store.non_terminal_consults_for_caller("missing", 0);
                    store.list_overdue_canceling_attempts(1, 0);
                    store.list_parent_terminal_runs_to_cancel(0, 8);
                    store.list_late_verdict_recovery_candidates(1, 8);
                    store.list_unreported_route_outcomes();
                    store.list_due_attempts("missing", 1, 8);
                    store.list_open_gather_attempts();
                    store.list_recovery_page_after(1, 8, None);
                    store.earliest_live_llm_attempt_action_at()
                }
                let profiles = store.user_profile_contexts().map_err(|e| e.to_string())?;
                assert!(profiles.contains(&("hot-read".into(), Some(serde_json::json!("before")))));
                Ok(())
            };
            read_tx.send(read()).unwrap();
        });
        // Hold the writer until the reader finishes so host speed cannot make a
        // writer-routed read pass; the reader must observe the pre-update snapshot.
        let read = read_rx.recv_timeout(Duration::from_secs(1));
        release_tx.send(()).unwrap();
        read.expect("a committed hot read waited for the held writer")
            .unwrap();
    });
    assert!(store
        .user_profile_contexts()
        .unwrap()
        .contains(&("hot-read".into(), Some(serde_json::json!("after")))));
}

#[test]
fn flow_board_read_uses_one_committed_snapshot_without_waiting_for_a_writer() {
    use crate::flow_install::FlowBoardStamp;
    use prefrontal_core::rooms::BoardUpdateInput;
    let store = Arc::new(fresh_store("flow-board-reader"));
    let owner = RoomIdentity::new("opencode", "ag_reader");
    crate::bus_outbox::set_test_thread_room_caller(&owner);
    store
        .seed_board_agent_for_tests("ag_reader", &owner, crate::agent_registry::AgentRole::Head)
        .unwrap();
    store.board_owner_update(&owner, &BoardUpdateInput {
        ops: vec![serde_json::json!({"op":"lane","lane":{"title":"Commitments","status":"Working","items":[]}})],
        now: Some(10),
    }).unwrap();
    let stamp = FlowBoardStamp {
        flow_id: "reader-flow".into(),
        flow_version: 1,
        code_hash: "0".repeat(64),
    };
    let read = || {
        store.read_flow_board_with_authority(
            &stamp,
            "ag_reader",
            100,
            crate::flow_install::test_basal_authority(None, None),
        )
    };
    let expected = read().unwrap();
    let (ready_tx, ready_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let (read_tx, read_rx) = mpsc::channel();
    std::thread::scope(|scope| {
        let writer = Arc::clone(&store);
        scope.spawn(move || {
            writer
                .with_conn(|c| {
                    let tx = crate::board_generations::transaction(c)?;
                    tx.execute(
                        "UPDATE agent SET name='Updated name' WHERE agent_id='ag_reader'",
                        [],
                    )?;
                    ready_tx.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                    tx.commit()
                })
                .unwrap();
        });
        ready_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let before = store.connection_access_call_count();
        scope.spawn(|| {
            read_tx.send(read()).unwrap();
        });
        let read = read_rx.recv_timeout(Duration::from_secs(1));
        let checkouts = store.connection_access_call_count() - before;
        release_tx.send(()).unwrap();
        assert_eq!(
            read.expect("board read waited for the held writer")
                .unwrap(),
            expected
        );
        assert_eq!(
            checkouts, 1,
            "authority and board must use the same reader checkout"
        );
    });
    assert_eq!(read().unwrap().1.as_deref(), Some("Updated name"));
}
