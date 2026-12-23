fn seed_registry_placement(runtime: &ManagerRuntime, watermark: &str) {
    use prefrontal_core_store::agent_identity_replica::{Placement, PlacementSnapshot};

    runtime
        .store
        .replace_agent_placement(&PlacementSnapshot {
            watermark: watermark.into(),
            last_success_ms: 2,
            lag_ms: 0,
            projects: vec![Placement {
                rootless: false,
                project_id: "project-a".into(),
                workspace_id: Some("ws-a".into()),
                roots: vec!["/fixture".into()],
            }],
        })
        .unwrap();
}
