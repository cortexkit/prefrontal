#[test]
fn finished_worker_missing_a_deep_package_file_cannot_seed_a_clone() {
    let fixture = fixture();
    std::fs::remove_file(admin(&fixture.primary).unwrap().join(RECEIPT)).unwrap();
    let from = worker(&fixture, "bg_node_clone_edited_source");
    hydrate_worker(&fixture, &from);
    set_test_source_state(Path::new(&from.path), terminal("bg_node_clone_edited_source"));
    std::fs::remove_file(
        Path::new(&from.path).join("node_modules/.bun/pkg@1.0.0/node_modules/pkg/index.js"),
    ).unwrap();

    let _clone = CloneOverride::new(fixture_clone);
    let next = worker(&fixture, "bg_node_clone_after_edit");
    assert!(attempted_sources(&fixture, &next).is_empty());
    assert_complete_package(&next);
    assert!(install_trace(&next).is_some());
}
