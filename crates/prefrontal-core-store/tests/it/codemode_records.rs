use prefrontal_core_store::run_scope::{NewOwnedRunScope, RunScopeLifecycle, RunScopeOwner};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use rusqlite::Connection;

fn input(id: &str) -> NewOwnedRunScope {
    NewOwnedRunScope {
        run_id: id.into(),
        outer_call_key: None,
        owner: RunScopeOwner::Head("agent_head".into()),
        invoking_ref: "head-ref".into(),
        invoking_epoch: 2,
        expires_at_ms: 100_000,
        catalog_json: "[]".into(),
    }
}

#[test]
fn fresh_scratch_store_drops_execution_and_schema_cache_tables() {
    let dir = ScratchDir::new("codemode-scope-migration");
    let path = dir.path().join("core.db");
    let store = open_migrated_for_tests(&dev_descriptor(
        prefrontal_core::MODULE_ID,
        path.to_str().unwrap(),
    ))
    .unwrap();
    let conn = Connection::open(&path).unwrap();
    let old: i64 = conn.query_row("SELECT count(*) FROM sqlite_schema WHERE name IN ('codemode_runs','codemode_schema_cache')", [], |r| r.get(0)).unwrap();
    assert_eq!(old, 0);
    let scope = store.insert_owned_run_scope(&input("run")).unwrap();
    assert!(scope.inserted);
    assert_eq!(scope.row.scope_ref, "run:run");
    assert!(conn
        .execute("UPDATE codemode_run_scope SET expires_at_ms=NULL", [])
        .is_err());
    assert!(conn
        .execute("UPDATE codemode_run_scope SET expires_at_ms=0", [])
        .is_err());
}

#[test]
fn scope_insert_is_idempotent_and_boot_retirement_never_settles_the_end() {
    let dir = ScratchDir::new("codemode-scope-state");
    let path = dir.path().join("core.db");
    let descriptor = dev_descriptor(prefrontal_core::MODULE_ID, path.to_str().unwrap());
    let store = open_migrated_for_tests(&descriptor).unwrap();
    let first = store.insert_owned_run_scope(&input("run")).unwrap();
    let second = store.insert_owned_run_scope(&input("run")).unwrap();
    assert!(!second.inserted);
    assert_eq!(first.row, second.row);
    assert!(store.start_run_scope("run").unwrap());
    assert_eq!(store.running_owned_run_scopes(1).unwrap().len(), 1);
    drop(store);
    let store = open_migrated_for_tests(&descriptor).unwrap();
    assert_eq!(store.restart_run_scopes().unwrap(), 1);
    assert_eq!(store.restart_run_scopes().unwrap(), 0);
    assert!(store.running_owned_run_scopes(1).unwrap().is_empty());
    assert_eq!(
        store.owned_run_scope("run").unwrap().unwrap().lifecycle,
        RunScopeLifecycle::Terminal
    );
    assert_eq!(store.unsettled_owned_run_scopes().unwrap().len(), 1);
    assert!(!store.end_run_scope("run").unwrap());
    assert!(store.settle_run_scope_end("run").unwrap());
    assert!(!store.settle_run_scope_end("run").unwrap());
    assert!(store.unsettled_owned_run_scopes().unwrap().is_empty());
}

#[test]
fn a_run_keeps_the_hooks_it_was_opened_with() {
    let dir = ScratchDir::new("codemode-scope-hooks");
    let path = dir.path().join("core.db");
    let store = open_migrated_for_tests(&dev_descriptor(
        prefrontal_core::MODULE_ID,
        path.to_str().unwrap(),
    ))
    .unwrap();
    let plain = store.insert_owned_run_scope(&input("plain")).unwrap();
    assert_eq!(plain.row.program_hooks_json, None);
    let first = r#"{"step_hooks":{"plan_id":"first"}}"#;
    for hooks in [Some(first), Some("{}"), None] {
        let row = store
            .insert_owned_run_scope_with_hooks(&input("run"), hooks)
            .unwrap()
            .row;
        assert_eq!(row.program_hooks_json.as_deref(), Some(first));
        assert_eq!(store.owned_run_scope("run").unwrap(), Some(row));
    }
}

#[test]
fn worker_and_head_scopes_share_storage_and_preserve_conflicting_owners() {
    let dir = ScratchDir::new("codemode-scope-owners");
    let path = dir.path().join("core.db");
    let descriptor = dev_descriptor(prefrontal_core::MODULE_ID, path.to_str().unwrap());
    let store = open_migrated_for_tests(&descriptor).unwrap();
    let worker = NewOwnedRunScope {
        run_id: "worker-run".into(),
        outer_call_key: None,
        owner: RunScopeOwner::Worker("task-1".into()),
        invoking_ref: "worker-ref".into(),
        invoking_epoch: 3,
        expires_at_ms: 200_000,
        catalog_json: "[]".into(),
    };
    let first = store.insert_owned_run_scope(&worker).unwrap();
    assert!(first.inserted);
    assert_eq!(first.row.agent_id, None);
    assert_eq!(first.row.task_id.as_deref(), Some("task-1"));
    assert_eq!(first.row.invoking_ref, "worker-ref");
    assert_eq!(first.row.invoking_epoch, 3);
    let head = store.insert_owned_run_scope(&input("head-run")).unwrap();
    let stored_head = store.owned_run_scope("head-run").unwrap().unwrap();
    assert_eq!(stored_head.agent_id.as_deref(), Some("agent_head"));
    assert_eq!(stored_head.task_id, None);
    assert_eq!(stored_head.scope_ref, head.row.scope_ref);
    let mut conflicting = worker.clone();
    conflicting.owner = RunScopeOwner::Head("another-agent".into());
    let second = store.insert_owned_run_scope(&conflicting).unwrap();
    assert!(!second.inserted);
    assert_eq!(first.row, second.row);
    conflicting.owner = RunScopeOwner::Worker("task-2".into());
    assert_eq!(
        store.insert_owned_run_scope(&conflicting).unwrap().row,
        first.row
    );
    assert_eq!(
        store
            .insert_owned_run_scope(&input("worker-run"))
            .unwrap()
            .row
            .owner(),
        RunScopeOwner::Worker("task-1".into())
    );
    assert_eq!(
        stored_head.owner(),
        RunScopeOwner::Head("agent_head".into())
    );
    assert_eq!(store.active_owned_run_scopes().unwrap().len(), 2);
    assert!(store.start_run_scope("worker-run").unwrap());
    assert_eq!(store.running_owned_run_scopes(1).unwrap().len(), 1);
    assert!(store.running_owned_run_scopes(200_000).unwrap().is_empty());
    drop(store);
    let store = open_migrated_for_tests(&descriptor).unwrap();
    assert_eq!(
        store
            .owned_run_scope("worker-run")
            .unwrap()
            .unwrap()
            .task_id
            .as_deref(),
        Some("task-1")
    );
    assert_eq!(store.end_invoking_run_scopes("worker-ref").unwrap(), 1);
    assert_eq!(store.unsettled_owned_run_scopes().unwrap().len(), 1);
    assert!(store.settle_run_scope_end("worker-run").unwrap());
    assert_eq!(store.restart_run_scopes().unwrap(), 1);
    assert_eq!(store.unsettled_owned_run_scopes().unwrap().len(), 1);
}
