use super::*;
use prefrontal_core::{
    ask::{store::AskStore, types::RecordAskInput},
    manager::ManagerTaskStore,
};
use prefrontal_core_store::{agent_registry::AgentRole, entorhinal_residence::EntorhinalResidence};
use prefrontal_test_support::{copy_store_for_restart, ScratchDir};

const T0: i64 = 1_790_000_000_000;
const HOUR: i64 = 3_600_000;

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
    let repairs = tokio::spawn(run(manager, Arc::clone(&store), started, move || now));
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
