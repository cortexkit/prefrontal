use crate::entorhinal_residence::fixture::{follower_with_heads, Service};
use serde_json::{json, Value};
use std::sync::Arc;
use subc_protocol::ErrorBody;

#[tokio::test]
async fn fleet_status_where_many_reads_waiting_modules_and_accepts_older_replies() {
    use crate::{fleet_status::FleetView, session_activity::SessionActivityTracker};

    let agent = "agent_0000000000000042";
    let (_root, mut follower) = follower_with_heads(&[(agent, "local")]);
    let store = follower.store.clone();
    store.replace_agent_placement(&serde_json::from_value(json!({
        "watermark":"1", "last_success_ms":1, "lag_ms":0,
        "projects":[{"project_id":format!("project-{agent}"), "workspace_id":null, "roots":["/p1"]}]
    })).unwrap()).unwrap();
    let view =
        FleetView::new_manual_for_test(store.clone(), Arc::new(SessionActivityTracker::default()));
    let mut entry = json!({
        "agent_id": agent, "cut_id": null, "epoch": 1,
        "holder":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "holder_box":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "holder_name":"Computer A", "known":true, "read_at_ms":700, "stale":false,
        "status":"held_here", "waiting_modules":[
            {"module":"browser", "since_ms":702, "reason":"format_unreadable"},
            {"module":"automations", "since_ms":701, "reason":"not_installed"}
        ]
    });
    let reply = |entry: &Value| {
        Service(Ok(json!({"result":{"agents":[entry]}})
            .to_string()
            .into_bytes()))
    };
    follower.snapshot(&reply(&entry)).await.unwrap();
    view.refresh_now().await;
    let first = view.snapshot();
    assert_eq!(first.full_rows()[0]["waitingModulesKnown"], true);
    assert_eq!(
        first.full_rows()[0]["waitingModules"],
        json!([
            {"module":"automations", "sinceMs":701, "reason":"not_installed"},
            {"module":"browser", "sinceMs":702, "reason":"format_unreadable"}
        ])
    );

    // A caller that records only the claim has not observed that waiting ended.
    let claim = store.entorhinal_residence(agent).unwrap().unwrap();
    store.record_entorhinal_residence(&claim).unwrap();
    view.refresh_now().await;
    assert_eq!(view.snapshot().version(), first.version());

    let failed = Service(Err(ErrorBody::new("transport_failure", "offline")));
    assert!(follower.snapshot(&failed).await.is_err());
    view.refresh_now().await;
    let unknown = view.snapshot();
    assert_eq!(unknown.full_rows()[0]["waitingModulesKnown"], false);
    assert!(unknown.full_rows()[0].get("waitingModules").is_none());
    assert_eq!(
        unknown.changes_since(first.version()).unwrap(),
        [json!({"agentId":agent, "waitingModules":null, "waitingModulesKnown":false})]
    );

    follower.snapshot(&reply(&entry)).await.unwrap();
    view.refresh_now().await;
    let recovered = view.snapshot();
    assert_eq!(recovered.full_rows(), first.full_rows());

    entry.as_object_mut().unwrap().remove("waiting_modules");
    follower.snapshot(&reply(&entry)).await.unwrap();
    view.refresh_now().await;
    assert!(view.snapshot().full_rows()[0]
        .get("waitingModules")
        .is_none());
    assert_eq!(view.snapshot().full_rows()[0]["waitingModulesKnown"], true);
    assert_eq!(
        view.snapshot().changes_since(recovered.version()).unwrap(),
        [json!({"agentId":agent, "waitingModules":null})]
    );

    entry["waiting_modules"] = json!([
        {"module":"browser", "since_ms":702, "reason":"format_unreadable"}
    ]);
    entry["status"] = json!("held_elsewhere");
    entry["epoch"] = json!(2);
    follower.snapshot(&reply(&entry)).await.unwrap();
    view.refresh_now().await;
    assert!(view.snapshot().full_rows()[0]
        .get("waitingModules")
        .is_none());
    let remote = view.snapshot();
    assert_eq!(remote.full_rows()[0]["waitingModulesKnown"], true);
    assert!(follower.snapshot(&failed).await.is_err());
    view.refresh_now().await;
    assert_eq!(
        view.snapshot().changes_since(remote.version()).unwrap(),
        [json!({"agentId":agent, "waitingModules":null, "waitingModulesKnown":false})]
    );
}
