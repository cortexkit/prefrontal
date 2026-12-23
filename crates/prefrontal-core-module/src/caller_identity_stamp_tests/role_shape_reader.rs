use super::*;
use crate::agent_create_reader_tests::role_shape_refusals;

pub(super) fn agent_create_fixture(name: &str) -> (SharedStore, Arc<ManagerRuntime>) {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let root = prefrontal_test_support::scratch_root().join(format!(
        "agent-create-route-{name}-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&root).expect("test directory exists");
    let store = open_store(&dev_descriptor(
        &format!("agent-create-route-{name}"),
        root.join("store.db").to_string_lossy(),
    ))
    .expect("test store opens");
    let manager = Arc::new(
        ManagerRuntime::new(store.clone(), root.join("connection.json"), root).fenced_for_tests(),
    );
    (store, manager)
}

#[tokio::test(flavor = "multi_thread")]
async fn role_shape_reader_management_create_relays_detail_unchanged() {
    let (store, manager) = agent_create_fixture("role-shape-reader");
    let caller = fed_route("operator-device");
    for sample in role_shape_refusals() {
        let expected = sample.body();
        manager.set_identity_relay(Arc::new(sample));
        let params = assistant_create_params(&store, "ses_head");
        let error = dispatch_agent_registry_for_route(
            &manager,
            &store,
            agent_registry_ops::OP_CREATE,
            params,
            Some(&caller),
        )
        .await
        .unwrap_err();
        let HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } = registry_error_outcome(error)
        else {
            panic!("expected a structured refusal: {expected}");
        };
        assert_eq!(
            json!({"code": code, "message": message, "detail": detail}),
            expected
        );
    }
}
