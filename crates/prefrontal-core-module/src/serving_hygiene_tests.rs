use super::*;

/// The inbox pass is a test driver: a production daemon (diagnostics off)
/// refuses it, like the other diagnostic ops.
#[tokio::test]
async fn run_inbox_pass_is_refused_with_diagnostics_disabled() {
    let (handler, _) = bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    let op = "manager.run_inbox_pass";
    assert!(ManagerRuntime::handles(op));
    assert!(served_operations().iter().any(|row| row.name == op));
    // Unit tests run without PREFRONTAL_CORE_DIAGNOSTICS, as a production daemon does.
    assert!(std::env::var("PREFRONTAL_CORE_DIAGNOSTICS").is_err());
    let error = state.manager.dispatch(op, json!({})).await.unwrap_err();
    assert!(error.message.contains("diagnostic-only"), "{error:?}");
}

#[tokio::test]
async fn retired_wake_delivery_op_is_unknown_and_unadvertised() {
    let (handler, _) = bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    let op = "manager.run_wake_delivery_pass";
    let error = state.manager.dispatch(op, json!({})).await.unwrap_err();
    assert_eq!(error.code, "unknown_method");
    assert!(!ManagerRuntime::handles(op));
    assert!(!served_operations().iter().any(|row| row.name == op));
}

#[test]
fn restart_resolves_the_remote_head_retirement_breaker_notice() {
    const KEY: &str = "remote-head-retirement:breaker";
    let scratch = prefrontal_core_store::ScratchDir::new("retirement-breaker-notice");
    let descriptor = dev_descriptor(
        "retirement-breaker",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = open_store(&descriptor).unwrap();
    store
        .raise_remote_head_retirement_breaker(now_ms() as i64)
        .unwrap();
    let notice = |store: &SharedStore| {
        store
            .get_user_notice_by_key("system", "system", KEY)
            .unwrap()
            .unwrap()
    };
    let before = notice(&store);
    assert_eq!(before.resolved_at, None);
    drop(store);

    let store = open_store(&descriptor).unwrap();
    let after = notice(&store);
    assert_eq!(after.id, before.id);
    assert_eq!(after.state, "resolved");
    assert!(after.resolved_at.is_some());
    assert!(after.resolution.is_some());
}

#[test]
fn initialization_failure_records_typed_phase_not_error_wording() {
    let (handler, root) = bind_identity_tests::initialized_handler_at();
    // A directory cannot be opened as SQLite, even when its name resembles
    // the rehydration phase. Error wording must not choose the ledger phase.
    let path = root.join("rehydrate_on_boot");
    std::fs::create_dir_all(&path).unwrap();
    let failure = match handler.prepare_startup(
        &dev_descriptor("typed-boot-phase", path.to_string_lossy()),
        path,
        &BootDecision::Normal,
        None,
    ) {
        Err(error) => error,
        Ok(_) => panic!("a directory unexpectedly opened as SQLite"),
    };
    assert_eq!(failure.phase, InitializationPhase::StoreOpen);
    assert!(failure.to_string().contains("rehydrate_on_boot"));
    let ledger = root.join("typed-boot-strikes.json");
    let attempt = BootAttempt::begin(ledger.clone(), 1);
    failure.record(&attempt);
    let read = || -> boot_breaker::StrikeLedger {
        serde_json::from_slice(&std::fs::read(&ledger).unwrap()).unwrap()
    };
    assert_eq!(read().attempts.last().unwrap().phase, "store_open");
    for (phase, expected) in [
        (InitializationPhase::MachineIdentity, "machine_identity"),
        (InitializationPhase::CoreConfig, "core_config"),
        (InitializationPhase::ManagerRehydrate, "manager_rehydrate"),
    ] {
        phase
            .failure(ModuleError::Message("unrelated message".into()))
            .record(&attempt);
        assert_eq!(read().attempts.last().unwrap().phase, expected);
    }
}
