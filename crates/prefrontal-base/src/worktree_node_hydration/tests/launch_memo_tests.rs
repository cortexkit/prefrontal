use crate::worktree;

#[test]
fn one_launch_asks_git_once_per_tracked_directory_until_the_index_changes() {
    let fixture = fixture();
    let _clone = CloneOverride::new(fixture_clone);
    let unscoped = worker(&fixture, "bg_node_tracked_unscoped");
    let scoped = worker(&fixture, "bg_node_tracked_scoped");
    let without = hydrate_counting(&fixture, &unscoped, false)["tracked_directory_query"];
    let with = hydrate_counting(&fixture, &scoped, true)["tracked_directory_query"];
    // Three distinct questions: the destination's node_modules, its staging
    // directory, and the source's node_modules.
    assert_eq!(
        with, 3,
        "one Git query per distinct directory (without a launch: {without})"
    );
    assert!(
        without > with,
        "{without} queries without a launch, {with} with one"
    );

    let root = Path::new(&scoped.path);
    let vendor = Path::new("vendor");
    let memo = worktree::LaunchMemo::new();
    let _launch = memo.enter();
    worktree::launch_memo::take_work("tracked_directory_query");
    assert!(worktree::refuse_tracked_hydration_directory(root, vendor).is_ok());
    assert!(worktree::refuse_tracked_hydration_directory(root, vendor).is_ok());
    assert_eq!(
        worktree::launch_memo::take_work("tracked_directory_query"),
        1
    );
    // Tracking a file there rewrites the index, so the next check asks Git
    // again and refuses the directory.
    std::fs::create_dir_all(root.join("vendor")).unwrap();
    std::fs::write(root.join("vendor/kept.js"), "tracked").unwrap();
    worktree::git(&scoped.path, &["add", "-f", "vendor/kept.js"]).unwrap();
    let error = worktree::refuse_tracked_hydration_directory(root, vendor).unwrap_err();
    assert!(error.contains("Git-tracked"), "{error}");
    assert_eq!(
        worktree::launch_memo::take_work("tracked_directory_query"),
        1
    );
    // Both checkouts live in the fixture's scratch directory, which is
    // deleted when the test ends, so removing them here is best-effort.
    for checkout in [scoped, unscoped] {
        let _ = worktree::remove_task_worktree(&checkout, true);
    }
}

#[test]
fn one_launch_parses_the_lockfile_once_until_it_changes() {
    let fixture = fixture();
    let _clone = CloneOverride::new(fixture_clone);
    let unscoped = worker(&fixture, "bg_node_lock_unscoped");
    let scoped = worker(&fixture, "bg_node_lock_scoped");
    let without = hydrate_counting(&fixture, &unscoped, false)["lockfile_parse"];
    let with = hydrate_counting(&fixture, &scoped, true)["lockfile_parse"];
    assert_eq!(with, 1, "without a launch it was parsed {without} times");
    assert!(
        without >= 3,
        "source check, receipt and final log each parse: {without}"
    );

    let root = Path::new(&scoped.path);
    let (expected, _) = inputs(root, Some(&fixture.tool)).unwrap();
    let memo = worktree::LaunchMemo::new();
    let _launch = memo.enter();
    assert_eq!(
        store_check(root, root, &expected),
        StoreCheck::Complete { required: 1 }
    );
    assert_eq!(
        store_check(root, root, &expected),
        StoreCheck::Complete { required: 1 }
    );
    assert_eq!(worktree::launch_memo::take_work("lockfile_parse"), 1);
    // Same length, different required version: only the file's stamp shows
    // the change, and the next check reads the new requirement.
    std::fs::write(
        root.join("bun.lock"),
        FIXTURE_LOCK.replace("1.0.0", "2.0.0"),
    )
    .unwrap();
    assert_eq!(
        store_check(root, root, &expected),
        StoreCheck::Missing("node_modules/.bun/pkg@2.0.0".into())
    );
    assert_eq!(worktree::launch_memo::take_work("lockfile_parse"), 1);
    for checkout in [scoped, unscoped] {
        let _ = worktree::remove_task_worktree(&checkout, true);
    }
}
