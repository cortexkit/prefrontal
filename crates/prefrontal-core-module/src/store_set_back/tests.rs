use super::*;
use crate::bus::reader_recovery::{RewindReply, RewindRoute};
use prefrontal_core::{
    ask::{store::AskStore, types::RecordAskInput},
    manager::ManagerTaskStore,
};
use prefrontal_core_store::{
    agent_registry::AgentRole, bus_reader_position::ReaderStream,
    entorhinal_residence::EntorhinalResidence,
};
use prefrontal_test_support::{copy_store_for_restart, ScratchDir};
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Mutex,
};

mod bus_replay;

const T0: i64 = 1_790_000_000_000;
const HOUR: i64 = 3_600_000;
const REWIND_STORE_OWNER: &str = "bus-rewind";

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
    let first = start(&newer, &dir, Some("this-computer"), T0).unwrap();
    assert!(first.clock.went_back().is_none() && first.ring.is_empty());
    first.clock.note(&newer, T0).unwrap();
    let store = Arc::new(copy_store_for_restart(&path, "store-set-back"));
    newer.save_module_config("later", "1", T0).unwrap();
    first.clock.note(&newer, T0 + 3 * HOUR).unwrap();

    let now = T0 + 4 * HOUR;
    let started = start(&store, &dir, Some("this-computer"), now).unwrap();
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
        Arc::new(TestRewind::default()),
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
            " Ada joined after that time, and can't answer now: retire them and hire them again."
        ),
        "{}",
        bodies[0]
    );
    assert_eq!(store.store_time().unwrap().unwrap().at, now);
    assert!(start(&store, &dir, Some("this-computer"), now + HOUR)
        .unwrap()
        .clock
        .went_back()
        .is_none());
    repairs.abort();
}

#[derive(Default)]
struct TestRewind {
    declared: bool,
    wake_unready: AtomicBool,
    probes: AtomicUsize,
    calls: Mutex<Vec<(ReaderStream, u64)>>,
}

impl RewindRoute for Arc<TestRewind> {
    async fn declared(&self) -> Result<bool, String> {
        self.probes.fetch_add(1, Ordering::Relaxed);
        Ok(self.declared)
    }

    async fn rewind(&self, stream: ReaderStream, after_seq: u64) -> Result<RewindReply, String> {
        self.calls.lock().unwrap().push((stream, after_seq));
        if stream == ReaderStream::Wake && self.wake_unready.load(Ordering::Relaxed) {
            return Err("not ready".to_owned());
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

#[tokio::test(start_paused = true)]
async fn rewind_requires_a_setback_a_kept_position_and_the_service_declaration() {
    let dir = ScratchDir::new("bus-rewind-gates");
    let current = Arc::new(open_store(&dir));
    let first = start(&current, &dir, Some("box"), T0).unwrap();
    first.clock.note(&current, T0).unwrap();
    let no_positions = copy_rewind_store(&dir);
    current
        .note_bus_reader_positions(&[(ReaderStream::Peer, 0)])
        .unwrap();
    first.clock.note(&current, T0 + HOUR).unwrap();

    let declared = Arc::new(TestRewind {
        declared: true,
        ..Default::default()
    });
    let now = T0 + 2 * HOUR;
    let started = start(&current, &dir, Some("box"), now).unwrap();
    assert!(started.clock.went_back().is_none());
    let task = tokio::spawn(run(
        manager_for(&current, &dir),
        Arc::clone(&current),
        started,
        declared.clone(),
        watch::channel(None).1,
        move || now,
    ));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(current.store_time().unwrap().unwrap().at, now);
    task.abort();
    task.await.unwrap_err();
    assert_eq!(declared.probes.load(Ordering::Relaxed), 0);

    rewind_readers(&no_positions, &declared).await;
    assert_eq!(declared.probes.load(Ordering::Relaxed), 0);
    assert!(declared.calls.lock().unwrap().is_empty());

    let undeclared = Arc::new(TestRewind::default());
    rewind_readers(&current, &undeclared).await;
    assert_eq!(undeclared.probes.load(Ordering::Relaxed), 1);
    assert!(undeclared.calls.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_rewind_keeps_the_old_clock_and_positions_past_the_answer_window() {
    let dir = ScratchDir::new("bus-rewind-unready");
    let newer = open_store(&dir);
    let first = start(&newer, &dir, Some("box"), T0).unwrap();
    let positions = [(ReaderStream::Peer, 0), (ReaderStream::Wake, 5)];
    newer.note_bus_reader_positions(&positions).unwrap();
    first.clock.note(&newer, T0).unwrap();
    let store = Arc::new(copy_rewind_store(&dir));
    newer
        .note_bus_reader_positions(&[(ReaderStream::Wake, 10)])
        .unwrap();
    first.clock.note(&newer, T0 + HOUR).unwrap();

    let now = T0 + 2 * HOUR;
    let route = Arc::new(TestRewind {
        declared: true,
        ..Default::default()
    });
    route.wake_unready.store(true, Ordering::Relaxed);
    let started = start(&store, &dir, Some("box"), now).unwrap();
    assert!(started.clock.went_back().is_some());
    store.set_entorhinal_residence_current(true);
    let task = tokio::spawn(run(
        manager_for(&store, &dir),
        Arc::clone(&store),
        started,
        route.clone(),
        watch::channel(None).1,
        move || now,
    ));
    tokio::time::sleep(ANSWER_WAIT + Duration::from_secs(1)).await;
    assert_eq!(store.store_time().unwrap().unwrap().at, T0);
    assert_eq!(store.bus_reader_positions().unwrap(), positions);
    assert!(start(&store, &dir, Some("box"), now)
        .unwrap()
        .clock
        .went_back()
        .is_some());
    let attempts = route.calls.lock().unwrap().len();
    assert!(attempts > positions.len());

    route.wake_unready.store(false, Ordering::Relaxed);
    tokio::time::sleep(REPAIR_RETRY + Duration::from_secs(1)).await;
    assert_eq!(store.store_time().unwrap().unwrap().at, now);
    let calls = route.calls.lock().unwrap();
    assert_eq!(calls[0], (ReaderStream::Peer, 0));
    assert_eq!(calls.len(), attempts + 1);
    assert!(calls[1..]
        .iter()
        .all(|call| *call == (ReaderStream::Wake, 5)));
    task.abort();
}
