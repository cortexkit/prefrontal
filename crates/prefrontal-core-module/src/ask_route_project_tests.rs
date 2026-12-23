#[test]
fn ask_record_uses_the_bound_worker_route_project_not_a_foreign_registered_project() {
    use crate::dispatch::{dispatch_with_attestation, RouteBindingSnapshot};
    use prefrontal_core_store::agent_identity_replica::{Placement, PlacementSnapshot};

    let store = fresh_store("ask-foreign-route-project.db");
    let scratch = prefrontal_test_support::ScratchDir::new("ask-foreign-route-project");
    let route_root = scratch.path().join("route");
    let foreign_root = scratch.path().join("foreign");
    for root in [&route_root, &foreign_root] {
        std::fs::create_dir(root).unwrap();
    }
    store
        .replace_agent_placement(&PlacementSnapshot {
            watermark: "1".into(),
            last_success_ms: 1,
            lag_ms: 0,
            projects: [("route", &route_root), ("foreign", &foreign_root)]
                .into_iter()
                .map(|(project_id, root)| Placement {
                    rootless: false,
                    project_id: project_id.into(),
                    workspace_id: None,
                    roots: vec![root.to_string_lossy().into_owned()],
                })
                .collect(),
        })
        .unwrap();
    apply_project_autonomy(&route_root, 0.0);
    apply_project_autonomy(&foreign_root, 0.9);
    seed_worker_task(&store, "bg_ask_route", "ses_user", "ses_parent");

    let foreign = record_user_ask(&store, &foreign_root, None);
    assert_eq!(foreign["request"]["silencePolicy"]["mode"], "fyi");
    let bound = dispatch_with_attestation(
        "ask.record",
        json!({
            "recipientKind": "user", "askerSessionID": "ses_user", "taskID": "bg_ask_route",
            "callerDirectory": foreign_root, "question": "Choose?", "reversibility": 1.0,
            "options": ["Proceed", "Hold"], "defaultDecision": "Proceed",
            "whyItMatters": "Availability", "scope": "production",
        }),
        &store,
        Some(&route_root),
        Some("ses_user"),
        Some(RouteBindingSnapshot {
            origin_path: route_root.clone(),
            project_id: "route".into(),
            provisional: false,
            provisional_since: None,
        }),
        None,
        false,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(bound["request"]["silencePolicy"]["mode"], "block");
}
