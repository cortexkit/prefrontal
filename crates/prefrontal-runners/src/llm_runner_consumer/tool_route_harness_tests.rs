use super::*;

#[test]
fn runner_head_tool_routes_translate_broca_and_preserve_other_harnesses() {
    assert_eq!(tool_route_harness("broca"), "runner");
    assert_eq!(
        bind_identity(Path::new("/project"), "head").harness,
        "broca"
    );
    for harness in [
        "opencode",
        "opencode2",
        "claude-code",
        "pi",
        "runner",
        "mcp:client",
        "fed:fingerprint",
    ] {
        assert_eq!(tool_route_harness(harness), harness);
    }
}

#[test]
fn attribution_worker_fact_session_is_exactly_the_session_send_binding() {
    use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
    let dir = ScratchDir::new("attribution-session-binding");
    let store = open_migrated_for_tests(&dev_descriptor(
        "attribution-session-binding",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let task = store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_binding".into(),
                substrate: Some("broca".into()),
                status_snapshot: "starting".into(),
                task_state: Some("starting".into()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    store
        .set_task_session("bg_binding", "bg_binding", task.row_version, 2)
        .unwrap();
    let bound = bind_identity(Path::new("/private/root"), "bg_binding");
    assert_eq!(bound.session, "alfonso:bg_binding");
    assert_eq!(wrap_broca_session(&bound.session), bound.session);
    assert_eq!(unwrap_broca_session(&bound.session), "bg_binding");
    let page = store.attribution_read(0, 500).unwrap();
    assert_eq!(page.facts.len(), 1);
    assert_eq!(
        serde_json::to_value(&page.facts[0]).unwrap()["subject"],
        serde_json::json!({"kind":"session","runner":"broca","harness":bound.harness,"session":bound.session})
    );
}
