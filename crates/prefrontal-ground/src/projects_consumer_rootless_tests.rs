#[tokio::test]
async fn rootless_placement_requires_an_explicit_registry_marker() {
    let dir = prefrontal_test_support::ScratchDir::new("rootless-placement");
    let descriptor = prefrontal_core_store::dev_descriptor(
        "rootless-placement",
        dir.path().join("store.db").to_string_lossy(),
    );
    let vectors: Vec<Value> = serde_json::from_slice(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/entorhinal-projects-place-v1.7/rootless-projects.json"
    )))
    .unwrap();
    let enumerate = vectors.iter().find(|row| row["case"] == "enumerate").unwrap();
    let authority = decode_enumerate_envelope(enumerate["reply"].clone()).unwrap();
    let consumer = SharedProjectsConsumer::new(Arc::new(PlacementFeed(Mutex::new(Ok(authority)))));
    let store = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    refresh_agent_placement(&store, &consumer).await.unwrap();
    drop(store);
    let store = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    assert!(store.project_is_rootless("pj-c75aac5ccd74adfb").unwrap());
    assert!(store.project_is_rootless("pj-cd1f13e8cf6f8d47").unwrap());
    assert!(!store.project_is_rootless("pj-atlas").unwrap());
}
