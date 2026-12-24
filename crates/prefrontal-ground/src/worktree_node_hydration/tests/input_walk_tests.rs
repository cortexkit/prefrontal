#[test]
fn unchanged_large_dependency_tree_has_bounded_second_hydration() {
    let fixture = fixture();
    let _clone = CloneOverride::new(|_, _| Ok(false));
    let worker = worker(&fixture, "large-unchanged");
    let root = Path::new(&worker.path);
    settle_input_files(root);
    let first = hydrate_worker(&fixture, &worker);
    // Grow below a package, not the store inventory: package contents do
    // not decide whether an already-completed install needs hydration.
    for index in 0..256 {
        let dir = root.join(format!(
            "node_modules/.bun/pkg@1.0.0/node_modules/pkg/deep/{index}"
        ));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("package.json"), r#"{"name":"irrelevant"}"#).unwrap();
        std::fs::write(dir.join("payload.js"), "dependency source").unwrap();
        let build = root.join(format!("target/debug/deep/{index}"));
        std::fs::create_dir_all(&build).unwrap();
        std::fs::write(build.join("package.json"), "{}").unwrap();
    }
    super::super::prepare::take_input_walk_counts();
    crate::tracked_io::take_tree_payload_entries();
    INPUT_DIGEST_COMPUTATIONS.with(|count| count.set(0));

    assert_eq!(hydrate_worker(&fixture, &worker), first);
    let (stats, listings, entries) = super::super::prepare::take_input_walk_counts();
    assert!(
        stats <= 4,
        "dependency/build directories must not be statted: {stats}"
    );
    assert!(
        listings <= 2,
        "only checkout directories may be listed: {listings}"
    );
    assert!(
        entries <= 32,
        "dependency/build entries must not be visited: {entries}"
    );
    assert_eq!(crate::tracked_io::take_tree_payload_entries(), 0);
    assert_eq!(
        INPUT_DIGEST_COMPUTATIONS.with(std::cell::Cell::get),
        0,
        "unchanged manifest and lock inputs reuse their fingerprint"
    );
    assert_eq!(install_trace(&worker).unwrap().lines().count(), 1);
}

#[test]
fn fingerprint_cache_invalidates_manifest_lock_and_optional_config_changes() {
    let fixture = fixture();
    settle_input_files(&fixture.primary);
    let fingerprint = || inputs(&fixture.primary, Some(&fixture.tool)).unwrap().0;
    let first = fingerprint();
    INPUT_DIGEST_COMPUTATIONS.with(|count| count.set(0));
    assert_eq!(fingerprint(), first);
    assert_eq!(INPUT_DIGEST_COMPUTATIONS.with(std::cell::Cell::get), 0);

    let manifest = fixture.primary.join("package.json");
    let original = std::fs::read(&manifest).unwrap();
    let old_time = std::fs::metadata(&manifest).unwrap().modified().unwrap();
    let mut changed = original.clone();
    // Same length and restored mtime still changes ctime/inode metadata.
    let at = changed
        .windows(5)
        .position(|bytes| bytes == b"1.0.0")
        .unwrap();
    changed[at] = b'2';
    std::fs::write(&manifest, &changed).unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&manifest)
        .unwrap()
        .set_modified(old_time)
        .unwrap();
    assert_ne!(fingerprint().manifests_sha256, first.manifests_sha256);
    std::fs::write(&manifest, original).unwrap();
    let before_lock = fingerprint();
    std::fs::write(
        fixture.primary.join("bun.lock"),
        format!("{FIXTURE_LOCK}\n"),
    )
    .unwrap();
    assert_ne!(fingerprint().lockfile_sha256, before_lock.lockfile_sha256);

    let before_config = fingerprint();
    std::fs::write(fixture.primary.join(".npmrc"), "fund=false\n").unwrap();
    assert_ne!(
        fingerprint().manifests_sha256,
        before_config.manifests_sha256
    );
    std::fs::remove_file(fixture.primary.join(".npmrc")).unwrap();
    assert_eq!(fingerprint(), before_config);

    // Recently written inputs cannot be cached on a coarse-timestamp filesystem.
    // A future mtime keeps the test independent of how long the tool probes take.
    std::fs::OpenOptions::new()
        .write(true)
        .open(fixture.primary.join("bun.lock"))
        .unwrap()
        .set_modified(std::time::SystemTime::now() + std::time::Duration::from_secs(3600))
        .unwrap();
    INPUT_DIGEST_COMPUTATIONS.with(|count| count.set(0));
    fingerprint();
    fingerprint();
    assert_eq!(INPUT_DIGEST_COMPUTATIONS.with(std::cell::Cell::get), 2);
}

#[test]
fn launch_does_not_walk_untracked_primary_trees() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let fixture = fixture();
    let primary = &fixture.primary;
    let _clone = CloneOverride::new(fixture_clone);
    let receipt_path = admin(primary).unwrap().join(RECEIPT);
    let receipt = std::fs::read(&receipt_path).unwrap();
    std::fs::remove_file(&receipt_path).unwrap();

    for index in 0..32 {
        let state = primary.join(format!(".state/{index}/deep"));
        std::fs::create_dir_all(&state).unwrap();
        std::fs::write(state.join("package.json"), "{}").unwrap();
    }
    for index in 0..4 {
        let nested = primary.join(format!("benchmarks/repo-{index}"));
        std::fs::create_dir_all(nested.join("deep/tree")).unwrap();
        std::fs::write(nested.join("package.json"), "{}").unwrap();
        super::super::git(&nested.to_string_lossy(), &["init", "-q"]).unwrap();
    }

    let counts = super::super::prepare::take_input_walk_counts;
    for (id, has_receipt) in [("bg_walk_install", false), ("bg_walk_clone", true)] {
        if has_receipt {
            std::fs::write(&receipt_path, &receipt).unwrap();
        }
        let worker = worker(&fixture, id);
        let root = Path::new(&worker.path);
        let (expected, _, paths) =
            inputs_with_paths(root, Some(&fixture.tool), InputRoot::Task).unwrap();

        // The task has only one walkable directory, its root. A frozen install
        // can visit it twice because prepare also computes a cache marker.
        let task_visits = Arc::new(AtomicUsize::new(0));
        let visits = Arc::clone(&task_visits);
        let _walk = crate::tracked_io::on_hydration_walk(
            root,
            Arc::new(move || {
                visits.fetch_add(1, Ordering::Relaxed);
            }),
        );
        counts();
        let hydrated = hydrate_worker(&fixture, &worker);
        let (launch_stats, _, _) = counts();
        let task_visits = task_visits.load(Ordering::Relaxed);
        assert!(
            (1..=if has_receipt { 1 } else { 2 }).contains(&task_visits),
            "unexpected number of task input walk passes: {task_visits}"
        );
        assert_eq!(
            launch_stats, task_visits,
            "every input directory stat must be accounted for by a visit to the task root"
        );
        assert_eq!(
            paths.matching_layout(primary, &expected),
            Some(hydrated.layout)
        );
        assert_eq!(install_trace(&worker).is_none(), has_receipt);
    }
}

#[test]
fn primary_layout_rejects_changed_or_missing_task_manifest() {
    let fixture = fixture();
    let primary = &fixture.primary;
    let manifest = "packages/app/package.json";
    std::fs::create_dir_all(primary.join("packages/app")).unwrap();
    std::fs::write(primary.join(manifest), r#"{"name":"app"}"#).unwrap();
    let git = |args: &[&str]| super::super::git(&primary.to_string_lossy(), args).unwrap();
    git(&["add", manifest]);
    git(&["commit", "-qm", "add tracked manifest"]);
    let (fingerprint, _) = inputs(primary, Some(&fixture.tool)).unwrap();
    record(primary, fingerprint, &BTreeMap::new()).unwrap();

    let _clone = CloneOverride::new(fixture_clone);
    let worker = worker(&fixture, "bg_changed_primary_manifest");
    let root = Path::new(&worker.path);
    assert_eq!(
        std::fs::read(root.join("bun.lock")).unwrap(),
        std::fs::read(primary.join("bun.lock")).unwrap(),
        "the fixture checkout must preserve lockfile bytes"
    );
    let (expected, _, paths) = inputs_with_paths(root, Some(&fixture.tool), InputRoot::Task).unwrap();
    assert_eq!(
        paths.matching_layout(primary, &expected),
        Some(expected.layout.clone())
    );

    // The receipt still matches the worker fingerprint, but the listed bytes
    // no longer match. Do not borrow the layout or clone through that receipt.
    std::fs::write(primary.join(manifest), r#"{"name":"changed"}"#).unwrap();
    assert_eq!(paths.matching_layout(primary, &expected), None);
    assert!(attempted_sources(&fixture, &worker).is_empty());
    assert!(install_trace(&worker).is_some());

    std::fs::remove_file(primary.join(manifest)).unwrap();
    assert_eq!(paths.matching_layout(primary, &expected), None);
    std::fs::remove_file(primary.join(paths.lock)).unwrap();
    std::fs::write(primary.join(manifest), r#"{"name":"app"}"#).unwrap();
    assert_eq!(paths.matching_layout(primary, &expected), None);
}
