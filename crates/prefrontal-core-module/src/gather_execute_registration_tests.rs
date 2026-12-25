use super::*;

#[test]
fn digest_delivered_event_and_get_query_are_registered_once() {
    let printed: Value =
        serde_json::from_str(&printed_manifest_json(prefrontal_core::MODULE_ID).unwrap()).unwrap();
    let events = printed["manifest"]["events"].as_array().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["name"], "digest_delivered");
    assert_eq!(events[0]["version"], 1);
    assert_eq!(events[0]["headers"], json!(["flow_id", "agent"]));
    let operations: Vec<_> = served_operations()
        .into_iter()
        .filter(|op| op.name == "events_get")
        .collect();
    assert_eq!(operations.len(), 1);
    assert!(matches!(
        operations[0].kind,
        subc_protocol::manifest::ManagementOperationKind::Query
    ));
    assert!(ManagerRuntime::handles("events_get"));
}

/// The sidekick ops only the TypeScript host tool called are gone. The
/// `work` tool waits on and cancels background sidekick calls inside core.
#[test]
fn retired_sidekick_ops_are_unregistered() {
    let names = manifest_operations()
        .into_iter()
        .chain(manager_manifest_operations())
        .map(|operation| operation.name)
        .collect::<Vec<_>>();
    for retired in [
        "gather.execute",
        "gather.detach",
        "gather.context",
        "gather.comment_result",
        "comment_clarity.check",
        "comment_clarity.extract",
        "sidekick.classify",
        "sidekick.comment_prepare",
        "sidekick.comment_merge",
        "sidekick.call_release",
    ] {
        assert!(!names.iter().any(|name| name == retired), "{retired}");
        assert!(!ManagerRuntime::handles(retired), "{retired}");
    }
}
