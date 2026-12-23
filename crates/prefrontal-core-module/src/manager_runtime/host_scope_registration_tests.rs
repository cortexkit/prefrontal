//! Recovery completes a committed head create whose local scope write failed.

use super::tests::{runtime_with_projects_consumer, FakeProjectsConsumer};
use super::*;

fn opencode_head_runtime() -> Arc<ManagerRuntime> {
    let consumer = Arc::new(FakeProjectsConsumer::default());
    let rt = runtime_with_projects_consumer(Arc::clone(&consumer));
    *consumer.enumerate_result.lock().unwrap() =
        Ok(crate::projects_consumer::ProjectsEnumerateResult {
            workspaces: Vec::new(),
            projects: vec![crate::projects_consumer::EnumeratedProject {
                rootless: false,
                project_id: "pj-opencode".into(),
                name: "opencode".into(),
                workspace_id: Some("ws-opencode".into()),
                ref_kind: "local".into(),
                roots: vec![rt.core_ctx.project_root.to_string_lossy().into_owned()],
                root_records: None,
                implicit: false,
                device_fingerprint: None,
                last_route_activity_ms: None,
            }],
            generation: 1,
        });
    rt
}

/// Entorhinal commits a head create before the local residence bind, which
/// writes the head's session scope in the same transaction. When that local
/// write fails, the create reports the storage failure, and once the fault
/// clears, create recovery finishes both the bind and the scope without
/// sending the create again.
#[tokio::test]
async fn committed_head_create_is_completed_by_recovery_after_a_failed_scope_write() {
    let rt = opencode_head_runtime();
    let binding = rt.store.ensure_local_machine_binding().unwrap();
    let connection = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    connection
        .execute_batch(
            "CREATE TRIGGER reject_head_scope BEFORE INSERT ON session_scope
             BEGIN SELECT RAISE(ABORT, 'forced scope registration failure'); END;",
        )
        .unwrap();

    let relay = Arc::new(crate::identity_test_support::AcceptingIdentityRelay::new(
        rt.store.clone(),
    ));
    rt.set_identity_relay(relay.clone());
    let refused = rt
        .dispatch_agent_registry_as(
            crate::agent_registry_ops::OP_CREATE,
            json!({
                "role":"head", "name":"Ada", "tag":"head", "project_id":"pj-opencode",
                "residence":{
                    "machine_id":binding.machine_id, "harness":"opencode",
                    "address_json":{"version":1,"server":"local","session":"ses_head"}
                }
            }),
            crate::agent_registry_ops::RegistryCaller::Operator,
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, "transient_storage_failure");
    assert!(rt
        .store
        .agent_for_host_session(ResidenceHarness::OpenCode, "ses_head")
        .unwrap()
        .is_none());

    connection
        .execute_batch("DROP TRIGGER reject_head_scope;")
        .unwrap();
    assert_eq!(
        crate::agent_identity_relay::recover_local_creates(&rt.store, relay.as_ref())
            .await
            .unwrap(),
        1
    );
    let agent_id = rt
        .store
        .agent_for_host_session(ResidenceHarness::OpenCode, "ses_head")
        .unwrap()
        .expect("recovery binds the committed agent's residence");
    let scope = rt
        .store
        .session_scope_for_agent(&agent_id)
        .unwrap()
        .unwrap();
    assert_eq!(scope.bound_session.as_deref(), Some("opencode:ses_head"));
    assert_eq!(
        relay
            .ops()
            .iter()
            .filter(|op| *op == "agent.create")
            .count(),
        1,
        "recovery must not send the create again"
    );
}
