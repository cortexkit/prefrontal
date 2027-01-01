use super::*;
use crate::bus::reader_recovery::{RewindError, RewindReply, RewindRoute};
use prefrontal_core::{
    ask::{store::AskStore, types::RecordAskInput},
    manager::ManagerTaskStore,
};
use prefrontal_core_store::{
    agent_registry::AgentRole, bus_reader_position::ReaderStream,
    entorhinal_residence::EntorhinalResidence,
};
use prefrontal_test_support::{copy_store_for_restart, prepare_store_restart, ScratchDir};
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Mutex,
};

#[cfg(debug_assertions)]
mod bus_replay;
mod local_repairs;

const T0: i64 = 1_790_000_000_000;
const HOUR: i64 = 3_600_000;
const REWIND_STORE_OWNER: &str = "bus-rewind";

#[test]
fn only_older_store_start_stages_a_hold_before_any_recovery_pass() {
    use prefrontal_core_store::runner_head::{follow_newest::Phase, RunnerHeadBinding};

    let dir = ScratchDir::new("store-clock-newest-chat");
    let path = dir.join("store.db");
    let store = open_store(&dir);
    store
        .register_inbox_test_head("head", "opencode2", "ses_old")
        .unwrap();
    store
        .record_runner_head_plan(
            &RunnerHeadBinding {
                agent_id: "head".into(),
                runner_module: "thalamus-harness".into(),
                harness: "opencode2".into(),
                native_session: "ses_old".into(),
                project_root: prefrontal_test_support::test_absolute_path!("/project").into(),
                model: serde_json::json!({"provider":"test","model":"a"}),
                plan: serde_json::json!({}),
                plan_identity: "old-plan".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            T0,
        )
        .unwrap();

    let current = start(&store, &dir, None, None, T0).unwrap();
    assert!(store.follow_newest_attempt("head").unwrap().is_none());
    current.clock.note(&store, T0).unwrap();
    let older = copy_store_for_restart(&path, REWIND_STORE_OWNER);
    store.save_module_config("later", "1", T0 + HOUR).unwrap();
    current.clock.note(&store, T0 + HOUR).unwrap();
    assert!(start(&store, &dir, None, None, T0 + HOUR)
        .unwrap()
        .clock
        .went_back()
        .is_none());
    assert!(store.follow_newest_due(T0 + HOUR, 10).unwrap().is_empty());

    let started = start(&older, &dir, None, None, T0 + HOUR).unwrap();
    assert!(started.clock.went_back().is_some());
    let attempt = older.follow_newest_attempt("head").unwrap().unwrap();
    assert_eq!(attempt.phase, Phase::CheckRollback);
    assert!(attempt.holds_delivery());
}

fn held_here(store: &AlfonsoCoreStore, name: &str) {
    store
        .seed_board_boot_agent_for_tests(name, name, AgentRole::Head)
        .unwrap();
    store
        .with_board_write_for_test(|conn| {
            conn.execute("DELETE FROM agent_residence WHERE agent_id=?1", [name])
        })
        .unwrap();
    store
        .record_entorhinal_residence(&EntorhinalResidence {
            agent_id: name.into(),
            status: "held_here".into(),
            holder: None,
            holder_box: None,
            holder_name: None,
            epoch: 1,
            observed_at_ms: T0,
        })
        .unwrap();
}

/// The person refused the default in the hours that the older copy doesn't know.
#[tokio::test(start_paused = true)]
async fn an_older_store_is_put_right_before_its_clock_goes_on() {
    let dir = ScratchDir::new("store-set-back");
    let path = dir.join("store.db");
    let newer = prefrontal_core_store::open_migrated_for_tests(
        &prefrontal_core_store::dev_descriptor("store-set-back", path.to_string_lossy()),
    )
    .unwrap();
    held_here(&newer, "Never started");
    let ask: RecordAskInput = serde_json::from_value(serde_json::json!({
        "requestID": "ask", "recipientKind": "user", "askerSessionID": "session-a",
        "question": "Delete the old backups?", "defaultDecision": "Delete it",
        "silencePolicy": {"mode": "veto_window", "waitUntil": T0 + HOUR, "effectiveAutonomy": 0.5},
        "askedAt": T0 - HOUR,
    }))
    .unwrap();
    newer.record(&ask).unwrap();
    let first = start(&newer, &dir, None, Some("this-computer"), T0).unwrap();
    assert!(first.clock.went_back().is_none() && first.ring.is_empty());
    first.clock.note(&newer, T0).unwrap();
    let store = Arc::new(copy_store_for_restart(&path, "store-set-back"));
    newer.save_module_config("later", "1", T0).unwrap();
    first.clock.note(&newer, T0 + 3 * HOUR).unwrap();

    let now = T0 + 4 * HOUR;
    let started = start(&store, &dir, None, Some("this-computer"), now).unwrap();
    assert_eq!(started.ring.len(), 1);
    assert!(store.due_user_veto_request_ids(now, 8).unwrap().is_empty());
    let manager = Arc::new(ManagerRuntime::new_for_tests(
        Arc::clone(&store),
        dir.join("conn.json"),
        path,
        dir.to_path_buf(),
    ));
    let repairs = tokio::spawn(run(
        manager,
        Arc::clone(&store),
        started,
        watch::channel(None).1,
        move || now,
    ));
    tokio::time::sleep(Duration::from_secs(30)).await;
    assert_eq!(
        store.store_time().unwrap().unwrap().at,
        T0,
        "a stop before the repairs are done has to find the difference again"
    );
    held_here(&store, "Ada");
    store.set_entorhinal_residence_current(true);
    tokio::time::sleep(Duration::from_secs(30)).await;
    let bodies = store
        .with_board_write_for_test(|conn| {
            conn.prepare("SELECT body FROM user_notice")?
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()
        })
        .unwrap();
    assert_eq!(bodies.len(), 1);
    assert!(
        bodies[0].ends_with(
            "Ada can’t answer, because they joined after that time. Retire them and hire them again."
        ),
        "{}",
        bodies[0]
    );
    assert_eq!(store.store_time().unwrap().unwrap().at, now);
    assert!(start(&store, &dir, None, Some("this-computer"), now + HOUR)
        .unwrap()
        .clock
        .went_back()
        .is_none());
    repairs.abort();
}

#[derive(Default)]
struct TestRewind {
    declared: AtomicBool,
    wake_unready: AtomicBool,
    refusal: Option<&'static str>,
    probes: AtomicUsize,
    calls: Mutex<Vec<(ReaderStream, u64)>>,
}

impl RewindRoute for Arc<TestRewind> {
    async fn declared(&self) -> Result<bool, String> {
        self.probes.fetch_add(1, Ordering::Relaxed);
        Ok(self.declared.load(Ordering::Relaxed))
    }

    async fn rewind(
        &self,
        stream: ReaderStream,
        after_seq: u64,
    ) -> Result<RewindReply, RewindError> {
        self.calls.lock().unwrap().push((stream, after_seq));
        if let Some(code) = self.refusal {
            if code == "unknown_method" {
                self.declared.store(false, Ordering::Relaxed);
            }
            return Err(RewindError::Remote {
                code: code.into(),
                message: "refused".into(),
            });
        }
        if stream == ReaderStream::Wake && self.wake_unready.load(Ordering::Relaxed) {
            return std::future::pending().await;
        }
        Ok(RewindReply {
            outcome: "future_outcome".into(),
            previous_ack_floor: Some(after_seq + 1),
            from_seq: None,
            lost: false,
        })
    }
}

fn open_store(dir: &Path) -> AlfonsoCoreStore {
    prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
        REWIND_STORE_OWNER,
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
}

fn copy_rewind_store(dir: &Path) -> AlfonsoCoreStore {
    copy_store_for_restart(&dir.join("store.db"), REWIND_STORE_OWNER)
}

fn manager_for(store: &Arc<AlfonsoCoreStore>, dir: &Path) -> Arc<ManagerRuntime> {
    Arc::new(ManagerRuntime::new_for_tests(
        Arc::clone(store),
        dir.join("conn.json"),
        dir.join("store.db"),
        dir.to_path_buf(),
    ))
}

async fn rewind_readers(store: &AlfonsoCoreStore, route: &impl RewindRoute) {
    futures_util::future::join_all(ReaderStream::ALL.map(|stream| {
        reader_recovery::supervise(
            store,
            route,
            stream,
            Instant::now() + ANSWER_WAIT,
            || async {},
            || (),
        )
    }))
    .await;
}

#[tokio::test(start_paused = true)]
async fn rewind_requires_a_setback_a_kept_position_and_the_service_declaration() {
    let dir = ScratchDir::new("bus-rewind-gates");
    let current = Arc::new(open_store(&dir));
    let first = start(&current, &dir, None, Some("box"), T0).unwrap();
    first.clock.note(&current, T0).unwrap();
    let no_positions = copy_rewind_store(&dir);
    current
        .note_bus_reader_positions(&[(ReaderStream::Peer, 0)])
        .unwrap();
    first.clock.note(&current, T0 + HOUR).unwrap();

    let declared = Arc::new(TestRewind {
        declared: true.into(),
        ..Default::default()
    });
    let now = T0 + 2 * HOUR;
    let started = start(&current, &dir, None, Some("box"), now).unwrap();
    assert!(started.clock.went_back().is_none());
    let task = tokio::spawn(run(
        manager_for(&current, &dir),
        Arc::clone(&current),
        started,
        watch::channel(None).1,
        move || now,
    ));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(current.store_time().unwrap().unwrap().at, now);
    task.abort();
    task.await.unwrap_err();
    assert_eq!(declared.probes.load(Ordering::Relaxed), 0);

    rewind_readers(&current, &declared).await;
    rewind_readers(&no_positions, &declared).await;
    assert_eq!(declared.probes.load(Ordering::Relaxed), 0);
    assert!(declared.calls.lock().unwrap().is_empty());

    let undeclared = Arc::new(TestRewind::default());
    current.stage_bus_reader_rewinds().unwrap();
    rewind_readers(&current, &undeclared).await;
    assert_eq!(undeclared.probes.load(Ordering::Relaxed), 1);
    assert!(undeclared.calls.lock().unwrap().is_empty());
    assert!(current.pending_bus_reader_rewinds().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_rewind_survives_two_restarts_without_repeating_local_repairs() {
    let dir = ScratchDir::new("bus-rewind-unready");
    let newer = open_store(&dir);
    let first = start(&newer, &dir, None, Some("box"), T0).unwrap();
    let positions = [(ReaderStream::Peer, 0), (ReaderStream::Wake, 5)];
    newer.note_bus_reader_positions(&positions).unwrap();
    let ask: RecordAskInput = serde_json::from_value(serde_json::json!({
        "requestID": "ask", "recipientKind": "user", "askerSessionID": "session-a",
        "question": "Delete the old backups?", "defaultDecision": "Delete it",
        "silencePolicy": {"mode": "veto_window", "waitUntil": T0 + HOUR, "effectiveAutonomy": 0.5},
        "askedAt": T0 - HOUR,
    }))
    .unwrap();
    newer.record(&ask).unwrap();
    first.clock.note(&newer, T0).unwrap();
    let mut store = Arc::new(copy_rewind_store(&dir));
    let restored_path = store.test_scratch_guard().unwrap().join("store.db");
    newer
        .note_bus_reader_positions(&[(ReaderStream::Wake, 10)])
        .unwrap();
    first.clock.note(&newer, T0 + HOUR).unwrap();

    let route = Arc::new(TestRewind {
        declared: true.into(),
        ..Default::default()
    });
    route.wake_unready.store(true, Ordering::Relaxed);
    for restart in 0..=2 {
        store.set_entorhinal_residence_current(true);
        let now = T0 + (2 + restart) * HOUR;
        let started = start(&store, &dir, None, Some("box"), now).unwrap();
        assert_eq!(started.clock.went_back().is_some(), restart == 0);
        assert_eq!(started.ring.len(), usize::from(restart == 0));
        let previously = route.calls.lock().unwrap().len();
        let task = tokio::spawn(run(
            manager_for(&store, &dir),
            store.clone(),
            started,
            watch::channel(None).1,
            move || now,
        ));
        let rewind = {
            let (store, route) = (store.clone(), route.clone());
            tokio::spawn(async move {
                rewind_readers(&store, &route).await;
            })
        };
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(store.store_time().unwrap().unwrap().at, now);
        assert_eq!(
            store.pending_bus_reader_rewinds().unwrap(),
            [(ReaderStream::Wake, 5)]
        );
        assert!(route.calls.lock().unwrap().len() > previously);

        // A later broker acknowledgment changes the observed position, not the rewind target.
        store
            .note_bus_reader_positions(&[(ReaderStream::Wake, 10)])
            .unwrap();
        if restart == 2 {
            route.wake_unready.store(false, Ordering::Relaxed);
            tokio::time::sleep(Duration::from_secs(60)).await;
            assert!(store.pending_bus_reader_rewinds().unwrap().is_empty());
        }
        task.abort();
        task.await.unwrap_err();
        if restart != 2 {
            rewind.abort();
            rewind.await.unwrap_err();
            let reopen = prepare_store_restart(&store, REWIND_STORE_OWNER, &restored_path);
            drop(store);
            store = Arc::new(reopen());
        } else {
            rewind.await.unwrap();
        }
    }
    let calls = route.calls.lock().unwrap();
    assert_eq!(calls[0], (ReaderStream::Peer, 0));
    assert!(calls[1..]
        .iter()
        .all(|call| *call == (ReaderStream::Wake, 5)));
}

#[tokio::test(start_paused = true)]
async fn a_refusal_is_distinct_from_an_outage() {
    let dir = ScratchDir::new("bus-rewind-refused");
    let store = open_store(&dir);
    store
        .note_bus_reader_positions(&[(ReaderStream::Event, 5)])
        .unwrap();
    for (code, probes) in [
        ("ckbus_bad_request", 1),
        ("ckbus_caller_not_permitted", 1),
        ("unknown_method", 2),
    ] {
        store.stage_bus_reader_rewinds().unwrap();
        let route = Arc::new(TestRewind {
            declared: true.into(),
            refusal: Some(code),
            ..Default::default()
        });
        tokio::time::timeout(Duration::from_secs(1), rewind_readers(&store, &route))
            .await
            .unwrap();
        assert_eq!(route.probes.load(Ordering::Relaxed), probes);
        assert_eq!(*route.calls.lock().unwrap(), [(ReaderStream::Event, 5)]);
        assert!(store.pending_bus_reader_rewinds().unwrap().is_empty());
    }
}
