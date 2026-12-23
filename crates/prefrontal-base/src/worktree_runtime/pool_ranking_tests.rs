use super::*;
use prefrontal_core::manager::store::{TaskCasOutcome, TaskStateUpdate, WorktreeCasOutcome};
use prefrontal_core::manager::task_record::RecordTaskInput;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};

fn launch(store: &AlfonsoCoreStore, serial: i64, root: &str, at: i64) {
    let id = format!("bg-pool-ranking-{serial}");
    let task = store
        .record_task(
            &RecordTaskInput {
                background_task_id: id.clone(),
                status_snapshot: "running".to_owned(),
                task_state: Some("running".to_owned()),
                ..Default::default()
            },
            at,
        )
        .unwrap();
    let json = serde_json::json!({"path": format!("/fixture/wt/{serial}"), "repoRoot": root});
    assert!(matches!(
        store
            .set_worktree(&id, &json.to_string(), task.worktree_version, at)
            .unwrap(),
        WorktreeCasOutcome::Applied { .. }
    ));
}

#[test]
fn pool_rankings_read_once_until_task_change_or_window_expiry() {
    let scratch = ScratchDir::new("pool-ranking");
    let store = open_migrated_for_tests(&dev_descriptor(
        "pool-ranking",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let owner = PoolMaintenanceState::default();
    let now = RECENT_WINDOW_MS + 10_000;
    let oldest_latest = now - RECENT_WINDOW_MS + 3 * 30_000;
    for serial in 0..140 {
        let root = if serial % 2 == 0 {
            "/fixture/a"
        } else {
            "/fixture/b"
        };
        launch(&store, serial, root, oldest_latest + (serial - 138) * 100);
    }
    let rank = |at| {
        let rows = owner.recent_launches(&store, at).unwrap().unwrap();
        warm_repository_order(&rows, None)
    };
    let before = store.connection_access_call_count();
    assert_eq!(rank(now), ["/fixture/b", "/fixture/a"]);
    assert_eq!(rank(now + 30_000), ["/fixture/b", "/fixture/a"]);
    assert_eq!(rank(now + 60_000), ["/fixture/b", "/fixture/a"]);
    assert_eq!(store.connection_access_call_count() - before, 1);

    let task = store.get_task("bg-pool-ranking-139").unwrap().unwrap();
    let progress = TaskStateUpdate {
        progress_json: Some(r#"{"stage":"still-running"}"#.to_owned()),
        ..Default::default()
    };
    assert!(matches!(
        store
            .update_task_state(&task.background_task_id, &progress, task.row_version, now)
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    let before = store.connection_access_call_count();
    assert_eq!(rank(now + 60_000), ["/fixture/b", "/fixture/a"]);
    assert_eq!(store.connection_access_call_count() - before, 0);

    store
        .save_module_config("pool-ranking-test", "true", now)
        .unwrap();
    let before = store.connection_access_call_count();
    assert_eq!(
        rank(oldest_latest + RECENT_WINDOW_MS),
        ["/fixture/b", "/fixture/a"]
    );
    assert_eq!(store.connection_access_call_count() - before, 0);

    let before = store.connection_access_call_count();
    assert_eq!(rank(oldest_latest + RECENT_WINDOW_MS + 1), ["/fixture/b"]);
    assert_eq!(store.connection_access_call_count() - before, 1);

    launch(&store, 140, "/fixture/c", now);
    let before = store.connection_access_call_count();
    assert_eq!(
        rank(oldest_latest + RECENT_WINDOW_MS + 1),
        ["/fixture/c", "/fixture/b"]
    );
    assert_eq!(store.connection_access_call_count() - before, 1);

    let task = store.get_task("bg-pool-ranking-140").unwrap().unwrap();
    assert!(matches!(
        store
            .set_worktree(
                &task.background_task_id,
                r#"{"path":"/fixture/wt/140","repoRoot":"/fixture/d"}"#,
                task.worktree_version,
                now,
            )
            .unwrap(),
        WorktreeCasOutcome::Applied { .. }
    ));
    let before = store.connection_access_call_count();
    assert_eq!(
        rank(oldest_latest + RECENT_WINDOW_MS + 1),
        ["/fixture/d", "/fixture/b"]
    );
    assert_eq!(store.connection_access_call_count() - before, 1);
}
