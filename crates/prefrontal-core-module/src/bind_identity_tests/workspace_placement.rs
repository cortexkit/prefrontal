fn seed_desktop_workspace_placement(store: &SharedStore, root: &Path) {
    use prefrontal_core_store::agent_identity_replica::{Placement, PlacementSnapshot};

    store.replace_agent_placement(&PlacementSnapshot {
        watermark: "1".into(),
        last_success_ms: now_ms() as i64,
        lag_ms: 0,
        projects: vec![Placement {
            rootless: false,
            project_id: "pj-caller".into(),
            workspace_id: Some("ws-desktop".into()),
            roots: vec![root.to_string_lossy().into_owned()],
        }],
    })
    .unwrap();
}
