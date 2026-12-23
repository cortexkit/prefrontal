#[test]
fn work_create_refuses_an_unregistered_brief_root_before_validating_refs() {
    let store = fresh_store("unregistered-brief-root.db");
    let scratch = prefrontal_test_support::ScratchDir::new("unregistered-brief-root");
    let route = scratch.path().join("route");
    let unregistered = scratch.path().join("unregistered");
    std::fs::create_dir(&route).unwrap();
    std::fs::create_dir(&unregistered).unwrap();

    let error = dispatch_with_project(
        "create",
        json!({
            "type": "task", "title": "validate an unregistered root",
            "briefValidation": {"root": unregistered, "base": "HEAD", "prompt": "Read the source."},
        }),
        &store,
        Some(&route),
    )
    .unwrap_err();
    assert_eq!(error.code, "invalid_request");
    assert!(error.message.contains("briefValidation.root must be"));
    assert!(store.list_items(None).unwrap().is_empty());
}
