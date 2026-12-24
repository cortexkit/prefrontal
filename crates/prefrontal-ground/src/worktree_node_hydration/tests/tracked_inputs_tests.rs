#[test]
fn tracked_fixture_node_modules_survives_hydration_and_stale_purge_selection() {
    let fixture = workspace_fixture();
    let relative = Path::new("tests/fixtures/gather/roots/repoA/node_modules");
    let leaf = relative.join("pkg/lib/x.js");
    let bytes = b"tracked fixture\0with exact bytes\n";
    std::fs::create_dir_all(fixture.primary.join(&leaf).parent().unwrap()).unwrap();
    std::fs::write(fixture.primary.join(&leaf), bytes).unwrap();
    std::fs::write(
        fixture
            .primary
            .join(relative.parent().unwrap())
            .join("package.json"),
        r#"{"name":"fixture-not-a-workspace"}"#,
    )
    .unwrap();
    super::super::git(&fixture.primary.to_string_lossy(), &["add", "-f", "tests"]).unwrap();
    super::super::git(
        &fixture.primary.to_string_lossy(),
        &["commit", "-qm", "tracked dependency fixture"],
    )
    .unwrap();
    hydrate_with_tool(
        &fixture.primary.to_string_lossy(),
        &fixture.primary.to_string_lossy(),
        &fixture.config,
        None,
        Some(&fixture.tool),
        ExistingDependencies::MayReplace,
    )
    .unwrap();
    assert_eq!(std::fs::read(fixture.primary.join(&leaf)).unwrap(), bytes);
    assert!(super::super::git(
        &fixture.primary.to_string_lossy(),
        &["status", "--porcelain"]
    )
    .unwrap()
    .is_empty());
    let worker = worker(&fixture, "bg_node_tracked_fixture");
    let root = Path::new(&worker.path);
    let expected = hydrate_worker(&fixture, &worker);
    let receipt = installed_receipt(root, &expected).unwrap();
    assert_eq!(
        receipt.directories.len(),
        3,
        "only real workspace roots are inventoried"
    );
    assert!(!receipt
        .directories
        .iter()
        .any(|directory| directory.path == relative));
    assert_eq!(std::fs::read(root.join(&leaf)).unwrap(), bytes);
    assert!(super::super::git(&worker.path, &["status", "--porcelain"])
        .unwrap()
        .is_empty());

    // A saved cache selection is not deletion authority. The index can
    // change after selection, or an old receipt can name tracked source.
    let purged = super::super::purge_terminal_worktree_caches(&[(
        relative.to_string_lossy().into_owned(),
        root.join(relative),
    )]);
    assert!(
        purged.deletions.is_empty(),
        "tracked fixture must not be purged"
    );
    assert!(purged.errors.iter().any(|error| error
        .contains(&relative.to_string_lossy().to_string())
        && error.contains("Git-tracked")));
    assert_eq!(std::fs::read(root.join(&leaf)).unwrap(), bytes);
    assert!(super::super::git(&worker.path, &["status", "--porcelain"])
        .unwrap()
        .is_empty());
    assert_eq!(std::fs::read(fixture.primary.join(&leaf)).unwrap(), bytes);
    assert!(super::super::remove_task_worktree(&worker, true).removed);
}

#[test]
fn receipt_recording_and_install_refuse_a_tracked_workspace_root_by_name() {
    let fixture = workspace_fixture();
    let (expected, _) = inputs(&fixture.primary, Some(&fixture.tool)).unwrap();
    let mut receipt = installed_receipt(&fixture.primary, &expected).unwrap();
    let relative = Path::new("packages/a/node_modules");
    let leaf = relative.join("tracked.js");
    std::fs::write(fixture.primary.join(&leaf), "tracked source").unwrap();
    super::super::git(
        &fixture.primary.to_string_lossy(),
        &["add", "-f", leaf.to_str().unwrap()],
    )
    .unwrap();
    super::super::git(
        &fixture.primary.to_string_lossy(),
        &["commit", "-qm", "tracked workspace dependency"],
    )
    .unwrap();
    // Match the directory's current fingerprint so the test isolates whether
    // Git-tracked files invalidate the completed-install receipt.
    receipt
        .directories
        .iter_mut()
        .find(|directory| directory.path == relative)
        .unwrap()
        .directory_identity =
        installed_directory_identity(&fixture.primary.join(relative)).unwrap();
    atomic_state(&admin(&fixture.primary).unwrap().join(RECEIPT), &receipt).unwrap();
    assert!(installed_receipt(&fixture.primary, &expected).is_none());
    assert!(record(&fixture.primary, expected, &BTreeMap::new())
        .unwrap_err()
        .contains("packages/a/node_modules"));
    let called = std::cell::Cell::new(false);
    let hook = |_: &str, _: &Path| {
        called.set(true);
        Ok(())
    };
    assert!(remove_module_directories(&fixture.primary, Some(&hook))
        .unwrap_err()
        .contains("Git-tracked"));
    assert!(
        !called.get(),
        "refusal must precede preservation and deletion"
    );
    let worker = worker(&fixture, "bg_node_tracked_member");
    let status = || super::super::git(&worker.path, &["status", "--porcelain"]).unwrap();
    assert_eq!(status(), "", "new worker checkout must be clean");
    let error = hydrate_with_tool(
        &fixture.primary.to_string_lossy(),
        &worker.path,
        &fixture.config,
        None,
        Some(&fixture.tool),
        ExistingDependencies::MayReplace,
    )
    .unwrap_err();
    assert!(error.contains("packages/a/node_modules") && error.contains("Git-tracked"));
    assert!(!admin(Path::new(&worker.path))
        .unwrap()
        .join("node-install-trace")
        .exists());
    assert_eq!(
        std::fs::read(Path::new(&worker.path).join(leaf)).unwrap(),
        b"tracked source"
    );
    assert_eq!(
        status(),
        "",
        "hydration refusal must leave the checkout clean"
    );
    assert!(super::super::remove_task_worktree(&worker, true).removed);
}
