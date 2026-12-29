mod checkout_locks;
mod commits_on_any;
mod kept_checkout;
mod large_diffs;
mod leftovers_patch;
mod missing_checkouts;
mod retry_carry;
mod retry_ignored;
#[cfg(unix)] // Windows has no per-file execute bit.
mod script_mode;
mod settlement_ref;
mod virtual_merge;
use super::delivery_diff::{normalized_digest, LinesDigest};
use super::fixture::*;
use super::*;

pub(crate) fn now_nonce() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|value| value.as_nanos())
        .unwrap_or(0)
}

fn hydration_dir_alias(target: impl AsRef<Path>, link: impl AsRef<Path>) {
    #[cfg(unix)]
    std::os::unix::fs::symlink(target, link).unwrap();
    #[cfg(windows)]
    hydration_fs::junction_for_test(target.as_ref(), link.as_ref());
}

fn remove_hydration_dir_alias(path: &Path) {
    #[cfg(unix)]
    std::fs::remove_file(path).unwrap();
    #[cfg(windows)]
    std::fs::remove_dir(path).unwrap();
}

fn hydration_test_root() -> hydration_fs::Root {
    let root = std::fs::canonicalize(prefrontal_test_support::scratch_root()).unwrap();
    hydration_fs::Root::open(&root).unwrap()
}

fn copy_hydrated_path(
    source: &Path,
    destination: &Path,
    strategy: HydrationStrategy,
) -> Result<(), String> {
    let root = hydration_test_root();
    super::copy_hydrated_path(&root, source, &root, destination, strategy)
}

fn hydration_path_is_dir(path: &Path) -> std::io::Result<bool> {
    super::hydration_path_is_dir(&hydration_test_root(), path)
}

fn write_hydration_sentinel(path: &Path) -> Result<(), String> {
    super::write_hydration_sentinel(&hydration_test_root(), path)
}

fn hydration_payload_weight(path: &Path) -> (u64, Vec<(u64, PathBuf)>) {
    super::hydration_payload_weight(&hydration_test_root(), path)
}

#[test]
fn retry_index_lock_clears_dead_owner() {
    let root = unique_tmp("retry-dead-lock");
    let path = root.join("index.lock");
    let mut child = crate::shell_command::test_sh("sh", "exit 0")
        .spawn()
        .unwrap();
    let pid = child.id();
    child.wait().unwrap();
    std::fs::write(
            &path,
            serde_json::json!({"pid":pid,"start":"departed","createdAt":std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64}).to_string(),
        )
        .unwrap();
    acquire_retry_index_lock(&path, &root).expect("dead owner's lock is reclaimed");
    let owner: serde_json::Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(owner["pid"], std::process::id());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn retry_index_lock_never_clears_live_owner_even_past_deadline() {
    let root = unique_tmp("retry-live-lock");
    let path = root.join("index.lock");
    let raw = serde_json::json!({"pid":std::process::id(),"start":this_process_start_time(),"createdAt":0}).to_string();
    std::fs::write(&path, &raw).unwrap();
    let error = acquire_retry_index_lock(&path, &root).unwrap_err();
    assert!(error.to_string().contains(&path.display().to_string()));
    assert_eq!(std::fs::read_to_string(&path).unwrap(), raw);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn retry_index_lock_clears_legacy_lock_from_before_host_boot() {
    let boot = crate::host_boot::boot_at().expect("supported host exposes boot time");
    let root = unique_tmp("retry-legacy-lock");
    let path = root.join("index.lock");
    let file = std::fs::File::create(&path).unwrap();
    let before_boot = std::time::UNIX_EPOCH + Duration::from_millis((boot - 600_000).max(0) as u64);
    file.set_times(std::fs::FileTimes::new().set_modified(before_boot))
        .unwrap();
    acquire_retry_index_lock(&path, &root)
        .expect("an expired lock written before this boot has no surviving owner");
    let owner: serde_json::Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(owner["pid"], std::process::id());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn retry_index_lock_clears_a_fresh_lock_from_before_boot() {
    let now = std::time::UNIX_EPOCH + Duration::from_secs(1_800_000_000);
    let modified = now - Duration::from_secs(60);
    let boot = now - Duration::from_secs(30);
    let owner = serde_json::Value::Null;
    assert!(retry_index_lock_is_stale(
        modified,
        now,
        Some(
            boot.duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64
        ),
        Path::new("unused"),
        &owner
    ));
}

#[test]
fn retry_index_lock_fallback_keeps_an_old_lock_when_a_process_is_active() {
    use crate::worktree::activity::{simulate_worktree_activity, TestBuildRecency, TestCwdProbe};

    let root = unique_tmp("retry-fallback-live-lock");
    let _activity = simulate_worktree_activity(
        &root,
        TestCwdProbe::LiveProcess(9876),
        TestBuildRecency::NoBuildOutput,
    );
    let now = std::time::SystemTime::now();
    let modified = now - Duration::from_secs(11 * 60);
    let owner = serde_json::Value::Null;
    assert!(!retry_index_lock_is_stale(
        modified, now, None, &root, &owner
    ));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn retry_index_lock_clears_unlabelled_same_boot_lock_older_than_ten_minutes() {
    use crate::worktree::activity::{simulate_worktree_activity, TestBuildRecency, TestCwdProbe};

    let root = unique_tmp("retry-same-boot-old-lock");
    let path = root.join("index.lock");
    let now = std::time::SystemTime::now();
    let modified = now - Duration::from_secs(11 * 60);
    let boot = now - Duration::from_secs(12 * 60);
    let modified_ms = modified
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let boot_ms = boot
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    assert!(
        modified_ms > boot_ms,
        "the lock was created after this boot"
    );
    let file = std::fs::File::create(&path).unwrap();
    file.set_times(std::fs::FileTimes::new().set_modified(modified))
        .unwrap();
    let _activity =
        simulate_worktree_activity(&root, TestCwdProbe::Idle, TestBuildRecency::NoBuildOutput);

    clear_stale_retry_index_lock(&path, &root, Some(boot_ms))
        .expect("an old, same-boot lock with no active worktree process is stale");

    assert!(!path.exists());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn retry_index_lock_keeps_and_names_an_unlabelled_two_minute_lock() {
    let root = unique_tmp("retry-same-boot-recent-lock");
    let path = root.join("index.lock");
    let now = std::time::SystemTime::now();
    let modified = now - Duration::from_secs(2 * 60);
    let boot = now - Duration::from_secs(3 * 60);
    let boot_ms = boot
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let file = std::fs::File::create(&path).unwrap();
    file.set_times(std::fs::FileTimes::new().set_modified(modified))
        .unwrap();

    let error = clear_stale_retry_index_lock(&path, &root, Some(boot_ms)).unwrap_err();

    assert_eq!(
        error.to_string(),
        format!("git index.lock present at {}", path.display())
    );
    assert!(path.exists());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn retry_preservation_clears_pre_boot_git_index_lock_and_add_succeeds() {
    if !isolated_git_identity_process(
        "worktree::tests::retry_preservation_clears_pre_boot_git_index_lock_and_add_succeeds",
    ) {
        return;
    }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    configure_fixture_owner(Path::new(&worktree.repo_root));
    let content = "survives the reboot lock\n";
    std::fs::write(Path::new(&worktree.path).join("after-reboot.rs"), content).unwrap();
    let git_dir = git(
        &worktree.path,
        &["rev-parse", "--path-format=absolute", "--git-dir"],
    )
    .unwrap();
    let lock = PathBuf::from(git_dir).join("index.lock");
    let file = std::fs::File::create(&lock).unwrap();
    let boot = crate::host_boot::boot_at().expect("supported host exposes boot time");
    file.set_times(std::fs::FileTimes::new().set_modified(
        std::time::UNIX_EPOCH + Duration::from_millis((boot - 60_000).max(0) as u64),
    ))
    .unwrap();

    let preserved = preserve_retry_tip(
        &worktree,
        "bg_identity",
        &worktree.repo_root,
        &RetryPreservationControl::new(),
    )
    .expect("the abandoned per-worktree lock is removed before staging");

    assert_eq!(
        git(
            &worktree.repo_root,
            &["show", &format!("{}:after-reboot.rs", preserved.tip)],
        )
        .unwrap(),
        content.trim_end()
    );
    assert!(!lock.exists(), "the installed index replaces its lock");
}

#[test]
fn retry_preservation_leaves_a_fresh_live_index_lock_and_names_its_path() {
    if !isolated_git_identity_process(
        "worktree::tests::retry_preservation_leaves_a_fresh_live_index_lock_and_names_its_path",
    ) {
        return;
    }
    use crate::worktree::activity::{simulate_worktree_activity, TestBuildRecency, TestCwdProbe};

    let (_scratch, worktree) = identity_free_worktree_fixture();
    configure_fixture_owner(Path::new(&worktree.repo_root));
    let checkout = Path::new(&worktree.path);
    std::fs::write(checkout.join("blocked.rs"), "keep on disk\n").unwrap();
    let git_dir = git(
        &worktree.path,
        &["rev-parse", "--path-format=absolute", "--git-dir"],
    )
    .unwrap();
    let lock = PathBuf::from(git_dir).join("index.lock");
    std::fs::write(&lock, b"").unwrap();
    let _activity = simulate_worktree_activity(
        checkout,
        TestCwdProbe::LiveProcess(4321),
        TestBuildRecency::NoBuildOutput,
    );
    assert_eq!(
        crate::worktree::activity::live_process_in_worktree(checkout),
        Ok(Some(4321))
    );

    let error = preserve_retry_tip(
        &worktree,
        "bg_identity",
        &worktree.repo_root,
        &RetryPreservationControl::new(),
    )
    .unwrap_err();

    assert_reported_index_lock(&error, &lock);
    assert_eq!(std::fs::read(&lock).unwrap(), b"");
    assert_eq!(
        std::fs::read_to_string(checkout.join("blocked.rs")).unwrap(),
        "keep on disk\n"
    );
}

#[test]
fn retry_preservation_never_touches_the_primary_checkout_index_lock() {
    if !isolated_git_identity_process(
        "worktree::tests::retry_preservation_never_touches_the_primary_checkout_index_lock",
    ) {
        return;
    }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    configure_fixture_owner(Path::new(&worktree.repo_root));
    let checkout = Path::new(&worktree.path);
    std::fs::write(checkout.join("worker.rs"), "worker data\n").unwrap();
    let primary_git_dir = git(
        &worktree.repo_root,
        &["rev-parse", "--path-format=absolute", "--git-dir"],
    )
    .unwrap();
    let primary_lock = PathBuf::from(primary_git_dir).join("index.lock");
    let contents = b"primary checkout lock belongs to another operation";
    std::fs::write(&primary_lock, contents).unwrap();
    let worker_git_dir = git(
        &worktree.path,
        &["rev-parse", "--path-format=absolute", "--git-dir"],
    )
    .unwrap();
    assert!(!prefrontal_process::paths_equal(
        Path::new(&worker_git_dir),
        primary_lock.parent().unwrap(),
    ));

    preserve_retry_tip(
        &worktree,
        "bg_identity",
        &worktree.repo_root,
        &RetryPreservationControl::new(),
    )
    .expect("the worker's Git directory is distinct from the primary checkout");

    assert_eq!(std::fs::read(&primary_lock).unwrap(), contents);
}

#[test]
fn reclaim_clears_pre_boot_git_index_lock_before_staging() {
    if !isolated_git_identity_process(
        "worktree::tests::reclaim_clears_pre_boot_git_index_lock_before_staging",
    ) {
        return;
    }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    configure_fixture_owner(Path::new(&worktree.repo_root));
    let content = "reclaim survives the reboot lock\n";
    std::fs::write(Path::new(&worktree.path).join("reclaim.rs"), content).unwrap();
    let git_dir = git(
        &worktree.path,
        &["rev-parse", "--path-format=absolute", "--git-dir"],
    )
    .unwrap();
    let lock = PathBuf::from(git_dir).join("index.lock");
    let file = std::fs::File::create(&lock).unwrap();
    let boot = crate::host_boot::boot_at().expect("supported host exposes boot time");
    file.set_times(std::fs::FileTimes::new().set_modified(
        std::time::UNIX_EPOCH + Duration::from_millis((boot - 60_000).max(0) as u64),
    ))
    .unwrap();

    let outcome = commit_worktree_changes(&worktree.path, "bg_identity");
    let WipCommitOutcome::Committed(tip) = outcome else {
        panic!("the abandoned per-worktree lock should allow reclaim staging: {outcome:?}");
    };

    assert_eq!(
        git(&worktree.repo_root, &["show", &format!("{tip}:reclaim.rs")],).unwrap(),
        content.trim_end()
    );
    assert!(!lock.exists());
}

#[test]
fn reclaim_reports_a_fresh_live_git_index_lock_path() {
    if !isolated_git_identity_process(
        "worktree::tests::reclaim_reports_a_fresh_live_git_index_lock_path",
    ) {
        return;
    }
    use crate::worktree::activity::{simulate_worktree_activity, TestBuildRecency, TestCwdProbe};

    let (_scratch, worktree) = identity_free_worktree_fixture();
    configure_fixture_owner(Path::new(&worktree.repo_root));
    let checkout = Path::new(&worktree.path);
    std::fs::write(checkout.join("blocked-reclaim.rs"), "keep on disk\n").unwrap();
    let git_dir = git(
        &worktree.path,
        &["rev-parse", "--path-format=absolute", "--git-dir"],
    )
    .unwrap();
    let lock = PathBuf::from(git_dir).join("index.lock");
    std::fs::write(&lock, b"").unwrap();
    let _activity = simulate_worktree_activity(
        checkout,
        TestCwdProbe::LiveProcess(4322),
        TestBuildRecency::NoBuildOutput,
    );

    let WipCommitOutcome::Failed(error) = commit_worktree_changes(&worktree.path, "bg_identity")
    else {
        panic!("reclaim must leave a fresh Git lock untouched");
    };

    assert_reported_index_lock(&error, &lock);
    assert_eq!(std::fs::read(&lock).unwrap(), b"");
    assert_eq!(
        std::fs::read_to_string(checkout.join("blocked-reclaim.rs")).unwrap(),
        "keep on disk\n"
    );
}

fn assert_reported_index_lock(error: &str, expected: &Path) {
    let (_, reported) = error
        .split_once("git index.lock present at ")
        .unwrap_or_else(|| panic!("missing index.lock diagnostic: {error}"));
    assert!(
        prefrontal_process::paths_equal(Path::new(reported), expected),
        "{error}"
    );
}

#[test]
fn retry_preserved_diff_lands_on_moved_base() {
    let root = unique_tmp("retry-moved-base");
    let base = init_repo(&root);
    let repo = root.to_str().unwrap();
    git(repo, &["config", "user.name", "Retry fixture"]).unwrap();
    git(repo, &["config", "user.email", "retry@example.invalid"]).unwrap();
    std::fs::write(root.join("worker.rs"), "preserved work\n").unwrap();
    git(repo, &["add", "worker.rs"]).unwrap();
    let coauthor = "Co-authored-by: Worker <worker@example.invalid>";
    git(
        repo,
        &["commit", "-qm", &format!("worker changes\n\n{coauthor}")],
    )
    .unwrap();
    let tip = repository_head_sha(repo).unwrap();
    git(repo, &["reset", "--hard", &base]).unwrap();
    std::fs::write(root.join("campaign.rs"), "campaign progress\n").unwrap();
    git(repo, &["add", "campaign.rs"]).unwrap();
    git(repo, &["commit", "-qm", "campaign progress"]).unwrap();
    let moved = repository_head_sha(repo).unwrap();
    let carried =
        carry_retry_to_base(repo, &base, &tip, &moved, &RetryPreservationControl::new()).unwrap();
    assert!(is_ancestor(repo, &moved, &carried.tip).unwrap());
    assert_eq!(
        git(repo, &["show", &format!("{}:worker.rs", carried.tip)]).unwrap(),
        "preserved work"
    );
    assert_eq!(
        git(repo, &["show", &format!("{}:campaign.rs", carried.tip)]).unwrap(),
        "campaign progress"
    );
    assert_eq!(carried.dispatch_base, moved);
    assert_eq!(
        git(
            repo,
            &[
                "show",
                "-s",
                "--format=%(trailers:key=Co-authored-by)",
                &carried.tip,
            ],
        )
        .unwrap(),
        coauthor,
    );
    assert!(carried.skipped_report.contains("carried onto moved base"));
    assert_eq!(
        repository_head_sha(repo).unwrap(),
        moved,
        "the caller's checkout must not move"
    );
    std::fs::remove_dir_all(root).unwrap();
}

// ── pure helpers ─────────────────────────────────────────────────────────

#[test]
fn reclaim_marker_prune_removes_only_stale_markers_and_leaves_fresh_ones() {
    let dir = prefrontal_test_support::scratch_root().join(format!(
        "wt-reclaim-marker-{}-{}",
        std::process::id(),
        now_nonce()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let fresh = dir.join("bg_fresh.reclaimed");
    let stale = dir.join("bg_stale.reclaimed");
    let unrelated = dir.join("bg_other.aft-bridge.pid");
    std::fs::write(&fresh, "{}\n").unwrap();
    std::fs::write(&stale, "{}\n").unwrap();
    std::fs::write(&unrelated, "1234\n").unwrap();

    // Age the stale marker past the 7-day TTL by rewinding its mtime. The prune
    // reads mtime as the reclaim time, so this IS the mechanism under test, not
    // a stand-in for it.
    let eight_days_ago =
        std::time::SystemTime::now() - std::time::Duration::from_secs(8 * 24 * 60 * 60);
    let times = std::fs::FileTimes::new().set_modified(eight_days_ago);
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(&stale)
        .unwrap();
    file.set_times(times).unwrap();
    drop(file);

    prune_stale_reclaim_markers(&dir);

    assert!(
            !stale.exists(),
            "a marker past the TTL must be pruned (mutation check: raise the TTL above 8 days and this fails)"
        );
    assert!(fresh.exists(), "a fresh marker must survive the prune");
    assert!(
        unrelated.exists(),
        "non-marker siblings (bridge pidfiles) must never be touched"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn unreadable_hydration_inputs_do_not_mint_default_authority() {
    let root = prefrontal_test_support::scratch_root()
        .join(format!("wt-hydration-read-collapse-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let repo = root.join("repo");
    let worktree = root.join("worktree");
    std::fs::create_dir_all(repo.join(".worktreeinclude")).unwrap();
    std::fs::create_dir_all(&worktree).unwrap();
    let config = WorktreesConfig {
        hydrate_enabled: true,
        hydrate_copy: vec!["x".repeat(5_000)],
        ..WorktreesConfig::default()
    };
    assert!(hydration_config_digest(&config, repo.to_str().unwrap()).is_err());

    assert!(hydration_path_is_dir(&repo.join("x".repeat(5_000))).is_err());
    assert!(is_git_ignored(worktree.to_str().unwrap(), "target").is_err());
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn reclaimed_marker_path_is_a_sibling_outside_the_git_tree() {
    assert_eq!(
        worktree_reclaimed_marker_path("/tmp/worktrees/abc/bg_1"),
        "/tmp/worktrees/abc/bg_1.reclaimed"
    );
}

#[test]
fn dirty_parent_launch_proceeds_from_head_and_names_uncommitted_entries_except_cortexkit() {
    let dir = prefrontal_test_support::scratch_root()
        .join(format!("wt-dirty-gate-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let run = |args: &[&str]| {
        let out = std::process::Command::new("git")
            .current_dir(&dir)
            .args(args)
            .output()
            .unwrap();
        assert!(out.status.success(), "git {args:?} failed");
    };
    run(&["init", "-q"]);
    std::fs::write(dir.join("a.txt"), "a\n").unwrap();
    run(&["add", "."]);
    fixture_git(&dir, &["commit", "-qm", "base"]);

    let config = WorktreesConfig {
        root: Some(dir.join("wt-root").to_string_lossy().into_owned()),
        hydrate_enabled: false,
        ..WorktreesConfig::default()
    };
    let parent = dir.to_string_lossy().into_owned();
    let head = git(&parent, &["rev-parse", "HEAD"]).unwrap();

    // A clean parent plans from HEAD and lists nothing.
    let clean = plan_task_worktree(&config, "bg_gate0", "gate", &parent)
        .unwrap()
        .expect("worktrees enabled");
    assert_eq!(clean.base_sha, head);
    assert!(clean.uncommitted_parent_entries.is_empty());

    // Only alfonso-owned hydration content dirty: nothing is listed.
    std::fs::create_dir_all(dir.join(".cortexkit/prefrontal/drafts")).unwrap();
    std::fs::write(dir.join(".cortexkit/prefrontal/drafts/spec.md"), "d\n").unwrap();
    let cortexkit_only = plan_task_worktree(&config, "bg_gate1", "gate", &parent)
        .unwrap()
        .expect("worktrees enabled");
    assert!(cortexkit_only.uncommitted_parent_entries.is_empty());

    // Other dirt no longer refuses: the launch is pinned to HEAD and the
    // planned worktree names each uncommitted path, never `.cortexkit`.
    std::fs::write(dir.join("scratch.md"), "s\n").unwrap();
    std::fs::write(dir.join("a.txt"), "edited\n").unwrap();
    let dirty = plan_task_worktree(&config, "bg_gate2", "gate", &parent)
        .unwrap()
        .expect("a dirty parent must still plan a worktree");
    assert_eq!(dirty.base_sha, head, "the base stays the committed HEAD");
    assert_eq!(
        dirty.uncommitted_parent_entries,
        vec!["a.txt".to_string(), "scratch.md".to_string()]
    );
    assert!(!dirty
        .uncommitted_parent_entries
        .iter()
        .any(|path| path.starts_with(".cortexkit")));
    // Launch-time information only: the persisted record never carries it.
    let persisted = serde_json::to_string(&dirty).unwrap();
    assert!(!persisted.contains("scratch.md"));

    // A launch that names its base ref chose its content, so nothing is listed.
    let named =
        plan_task_worktree_from_ref(&config, "bg_gate3", "gate", &parent, Some(head.clone()))
            .unwrap()
            .expect("worktrees enabled");
    assert!(named.uncommitted_parent_entries.is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reclaim_dirty_classification_admits_only_proven_runtime_droppings() {
    let dir = prefrontal_test_support::scratch_root().join(format!(
        "wt-reclaim-dirty-classification-{}-{}",
        std::process::id(),
        now_nonce()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let run = |args: &[&str]| {
        let output = std::process::Command::new("git")
            .current_dir(&dir)
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    run(&["init", "-q"]);
    std::fs::write(dir.join("tracked.txt"), "base\n").unwrap();
    run(&["add", "-A"]);
    fixture_git(&dir, &["commit", "-qm", "base"]);

    std::fs::write(dir.join("worker.lease"), "lease\n").unwrap();
    std::fs::write(dir.join("CACHEDIR.TAG"), "cache\n").unwrap();
    assert_eq!(
        classify_reclaim_dirty_status(
            &dir.to_string_lossy(),
            &dir.join("absent-primary").to_string_lossy(),
        )
        .unwrap(),
        WorktreeDirtyClassification::Droppings,
        "lease and CACHEDIR.TAG are runtime residue"
    );
    std::fs::remove_file(dir.join("worker.lease")).unwrap();
    std::fs::remove_file(dir.join("CACHEDIR.TAG")).unwrap();

    std::fs::write(dir.join(".gitignore"), "ignored/\n").unwrap();
    run(&["add", ".gitignore"]);
    fixture_git(&dir, &["commit", "-qm", "ignore cache"]);
    std::fs::create_dir_all(dir.join("ignored")).unwrap();
    std::fs::write(dir.join("ignored/cache.bin"), "cache\n").unwrap();
    assert_eq!(
        classify_reclaim_dirty_status(
            &dir.to_string_lossy(),
            &dir.join("absent-primary").to_string_lossy(),
        )
        .unwrap(),
        WorktreeDirtyClassification::Droppings,
        "git-ignored files are runtime residue"
    );
    std::fs::remove_dir_all(dir.join("ignored")).unwrap();

    std::fs::create_dir_all(dir.join(".cortexkit/prefrontal/plans")).unwrap();
    std::fs::write(
        dir.join(".cortexkit/prefrontal/plans/authored.md"),
        "plan\n",
    )
    .unwrap();
    assert_eq!(
        classify_reclaim_dirty_status(
            &dir.to_string_lossy(),
            &dir.join("absent-primary").to_string_lossy(),
        )
        .unwrap(),
        WorktreeDirtyClassification::Authored,
        "WIP allowlist files remain protected"
    );
    std::fs::remove_dir_all(dir.join(".cortexkit")).unwrap();

    std::fs::write(dir.join("tracked.txt"), "edited\n").unwrap();
    assert_eq!(
        classify_reclaim_dirty_status(
            &dir.to_string_lossy(),
            &dir.join("absent-primary").to_string_lossy(),
        )
        .unwrap(),
        WorktreeDirtyClassification::Authored,
        "tracked edits remain protected"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reclaim_dirty_classification_treats_identical_hydration_as_droppings() {
    if !git_available() {
        return;
    }
    let (root, primary, worktree) =
        reclaim_hydration_dirt_fixture("wt-reclaim-identical-hydration");

    assert_eq!(
        git(
            &worktree.to_string_lossy(),
            &[
                "status",
                "--porcelain=v1",
                "--untracked-files=all",
                "--ignored=matching"
            ]
        )
        .unwrap(),
        "!! .cortexkit/",
        "the fixture must exercise Git's collapsed ignored-directory record"
    );
    assert_eq!(
        classify_reclaim_dirty_status(&worktree.to_string_lossy(), &primary.to_string_lossy(),)
            .unwrap(),
        WorktreeDirtyClassification::Droppings,
        "byte-identical hydration copies already held by the primary are disposable"
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn reclaim_dirty_classification_treats_internal_docs_hydration_as_droppings() {
    if !git_available() {
        return;
    }
    let root = unique_tmp("wt-reclaim-internal-docs-hydration");
    let repo = root.join("primary");
    std::fs::create_dir_all(&repo).unwrap();
    init_repo(&repo);
    std::fs::write(repo.join(".gitignore"), ".cortexkit/internal-docs/\n").unwrap();
    git(&repo.to_string_lossy(), &["add", ".gitignore"]).unwrap();
    fixture_git(&repo, &["commit", "-m", "ignore internal documents"]);

    let relative = ".cortexkit/internal-docs/designs/x.md";
    write_hydration_input(&repo.to_string_lossy(), relative, "design notes\n");
    let worktree = root.join("worktree");
    fixture_git(
        &repo,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "alfonso/task/reclaim-internal-docs-fixture",
            prefrontal_process::git_path_str(&worktree.to_string_lossy()).as_ref(),
            "HEAD",
        ],
    );
    let config = WorktreesConfig {
        hydrate_copy: vec![relative.to_string()],
        hydrate_strategy: HydrationStrategy::Copy,
        ..Default::default()
    };
    let (hydrated, errors) = hydrate_worktree(
        &repo.to_string_lossy(),
        &worktree.to_string_lossy(),
        &config,
    );
    assert_eq!(hydrated, vec![relative.to_string()]);
    assert!(errors.is_empty(), "hydration errors: {errors:?}");
    assert_eq!(
        git(
            &worktree.to_string_lossy(),
            &[
                "status",
                "--porcelain=v1",
                "--untracked-files=all",
                "--ignored=matching"
            ]
        )
        .unwrap(),
        "!! .cortexkit/internal-docs/",
        "the fixture must expose the ignored internal-docs directory"
    );
    assert_eq!(
        classify_reclaim_dirty_status(&worktree.to_string_lossy(), &repo.to_string_lossy())
            .unwrap(),
        WorktreeDirtyClassification::Droppings,
        "an unchanged internal document copied from the primary is disposable"
    );

    std::fs::write(worktree.join(relative), "worker changed the design\n").unwrap();
    assert_eq!(
        classify_reclaim_dirty_status(&worktree.to_string_lossy(), &repo.to_string_lossy())
            .unwrap(),
        WorktreeDirtyClassification::Authored,
        "reclaim must still protect a changed internal document"
    );

    fixture_git(
        &repo,
        &[
            "worktree",
            "remove",
            "--force",
            &prefrontal_process::git_path_str(&worktree.to_string_lossy()),
        ],
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn reclaim_dirty_classification_protects_changed_new_and_tracked_work() {
    if !git_available() {
        return;
    }
    let (root, primary, worktree) =
        reclaim_hydration_dirt_fixture("wt-reclaim-authored-hydration-controls");
    let classify = || {
        classify_reclaim_dirty_status(&worktree.to_string_lossy(), &primary.to_string_lossy())
            .unwrap()
    };

    let prompt = worktree.join(".cortexkit/prefrontal/prompts/p.md");
    std::fs::write(&prompt, "worker changed the hydrated prompt\n").unwrap();
    assert_eq!(
        classify(),
        WorktreeDirtyClassification::Authored,
        "changed hydration bytes must remain protected"
    );
    std::fs::copy(primary.join(".cortexkit/prefrontal/prompts/p.md"), &prompt).unwrap();

    let new_plan = worktree.join(".cortexkit/prefrontal/plans/new.md");
    std::fs::create_dir_all(new_plan.parent().unwrap()).unwrap();
    std::fs::write(&new_plan, "new worker plan\n").unwrap();
    assert_eq!(
        classify(),
        WorktreeDirtyClassification::Authored,
        "an allowlisted file absent from the primary must remain protected"
    );
    std::fs::remove_dir_all(new_plan.parent().unwrap()).unwrap();

    std::fs::write(worktree.join("README.md"), "tracked worker edit\n").unwrap();
    assert_eq!(
        classify(),
        WorktreeDirtyClassification::Authored,
        "tracked dirt remains protected"
    );

    let _ = std::fs::remove_dir_all(&root);
}

// The primary checkout keeps changing after a worktree is hydrated, so comparing against it
// alone made every hydrated brief the primary later rewrote (and the hydration sentinel the
// primary never has) look like worker output and kept settled worktrees forever. The
// hydration manifest is the record of what core copied in.
#[test]
fn reclaim_dirty_classification_exempts_unchanged_hydrated_copies_after_the_primary_moves_on() {
    if !git_available() {
        return;
    }
    let (root, primary, worktree) = reclaim_hydration_dirt_fixture("wt-reclaim-hydration-manifest");
    let worktree_str = worktree.to_string_lossy().to_string();
    std::fs::write(
        worktree.join(".cortexkit/prefrontal/.hydrated"),
        "complete\n",
    )
    .unwrap();
    let files =
        hydration_leaf_fingerprints(&worktree, &worktree.join(PARTIALLY_TRACKED_HYDRATE_DIR))
            .unwrap();
    assert_eq!(
        files.len(),
        3,
        "the manifest records every hydrated leaf: {files:?}"
    );
    write_hydration_manifest(
        &worktree_str,
        &HydrationManifest {
            version: HYDRATION_MANIFEST_VERSION,
            roots: BTreeSet::from([PARTIALLY_TRACKED_HYDRATE_DIR.to_string()]),
            files,
            ..Default::default()
        },
    )
    .unwrap();
    // The primary rewrites a hydrated prompt after the worktree was cut.
    std::fs::write(
        primary.join(".cortexkit/prefrontal/prompts/p.md"),
        "the primary moved on\n",
    )
    .unwrap();
    let classify =
        || classify_reclaim_dirty_status(&worktree_str, &primary.to_string_lossy()).unwrap();
    let named = || {
        authored_reclaim_leftovers(&worktree_str, &primary.to_string_lossy())
            .unwrap()
            .into_iter()
            .map(|entry| (entry.code, entry.path))
            .collect::<Vec<_>>()
    };

    assert_eq!(
        classify(),
        WorktreeDirtyClassification::Droppings,
        "unchanged hydrated copies are not worker output even when the primary differs; leftovers: {:?}",
        named(),
    );
    assert!(named().is_empty(), "nothing is named: {:?}", named());

    let report = worktree.join(".cortexkit/prefrontal/reports/worker-report.md");
    std::fs::create_dir_all(report.parent().unwrap()).unwrap();
    std::fs::write(&report, "written by the worker\n").unwrap();
    assert_eq!(
        classify(),
        WorktreeDirtyClassification::Authored,
        "a file the worker added beyond the hydrated set is real output"
    );
    assert_eq!(
        named(),
        vec![(
            "!!".to_string(),
            ".cortexkit/prefrontal/reports/worker-report.md".to_string()
        )],
        "only the worker's file is named, not the collapsed `.cortexkit/` record"
    );
    std::fs::remove_dir_all(report.parent().unwrap()).unwrap();

    std::fs::write(
        worktree.join(".cortexkit/prefrontal/audit/x.json"),
        "worker edited a hydrated file\n",
    )
    .unwrap();
    assert_eq!(
        named(),
        vec![(
            "!!".to_string(),
            ".cortexkit/prefrontal/audit/x.json".to_string()
        )],
        "a hydrated file the worker changed is real output"
    );

    remove_hydration_manifest(&worktree_str);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn husk_classifier_requires_exact_task_shape_and_absent_git_entry() {
    let dir = prefrontal_test_support::scratch_root().join(format!(
        "wt-husk-classifier-{}-{}",
        std::process::id(),
        now_nonce()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let husk = dir.join("bg_husk_classifier");
    std::fs::create_dir_all(&husk).unwrap();
    assert!(is_husk_worktree(
        &husk.to_string_lossy(),
        "bg_husk_classifier"
    ));

    // A .git entry means Git state may still be recoverable; it must never cross the husk
    // boundary, even when the entry is only a placeholder in this classifier fixture.
    std::fs::write(husk.join(".git"), "gitdir: /missing\n").unwrap();
    assert!(
        !is_husk_worktree(&husk.to_string_lossy(), "bg_husk_classifier"),
        "a present .git entry must keep cleanup on the retry path"
    );
    assert!(!is_husk_worktree(&husk.to_string_lossy(), "bg_other"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sha256_matches_known_vectors() {
    // "" and "abc": the canonical SHA-256 test vectors (proves the repo-key hash).
    assert_eq!(
        hex(&sha256(b"")),
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    assert_eq!(
        hex(&sha256(b"abc")),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
}

#[test]
fn sha256_matches_legacy_digest_bytes() {
    let binary: Vec<u8> = (0..=255).collect();
    for input in [
        b"".as_slice(),
        b"abc",
        "checkout/ünicode".as_bytes(),
        &binary[..55],
        &binary[..56],
        &binary[..63],
        &binary[..64],
        &binary[..65],
        &binary,
    ] {
        assert_eq!(sha256(input), legacy_sha256_reference(input));
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

#[test]
fn repo_key_is_stable_16_hex() {
    let k = sha256_hex16("/some/repo/root");
    assert_eq!(k.len(), 16);
    assert_eq!(k, sha256_hex16("/some/repo/root"), "stable across calls");
    assert_ne!(k, sha256_hex16("/other/repo"));
}

#[test]
fn path_safety_guards() {
    assert!(is_safe_relative_path("node_modules"));
    assert!(is_safe_relative_path(".turbo/cache"));
    assert!(!is_safe_relative_path("../escape"));
    assert!(!is_safe_relative_path("/absolute"));
    #[cfg(windows)]
    for path in [r"\rooted", r"C:drive-relative", r"C:\absolute"] {
        assert!(!is_safe_relative_path(path), "{path}");
    }
    assert!(!is_safe_relative_path("  "));
    assert!(is_within(
        Path::new("/root"),
        &Path::new("/root").join("a/b")
    ));
    assert!(!is_within(Path::new("/root"), Path::new("/root/../etc")));
}

#[test]
fn toml_basic_string_escape_handles_control_characters() {
    assert_eq!(
        toml_basic_string_escape("a\\b\"c\n\t\u{7f}"),
        "a\\\\b\\\"c\\n\\t\\u007F"
    );
}

#[test]
fn mason_eligibility_tolerates_zwsp() {
    assert!(is_mason_worktree_eligible("mason"));
    assert!(is_mason_worktree_eligible("Mason"));
    assert!(is_mason_worktree_eligible("\u{200B}mason"));
    assert!(!is_mason_worktree_eligible("explore"));
    assert!(!is_mason_worktree_eligible(""));
}

#[test]
fn missing_paths_and_branches_do_not_depend_on_git_diagnostics() {
    if !isolated_git_identity_process(
        "worktree::tests::missing_paths_and_branches_do_not_depend_on_git_diagnostics",
    ) {
        return;
    }
    let (scratch, worktree) = identity_free_worktree_fixture();
    let repo = Path::new(&worktree.repo_root);
    fixture_git(
        repo,
        &[
            "update-ref",
            "-d",
            &format!("refs/heads/{}", worktree.branch),
        ],
    );
    std::fs::remove_file(Path::new(&worktree.path).join(".git")).unwrap();

    // Simulate translated diagnostics without requiring a particular locale to be installed.
    let bin = scratch.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    let path = crate::shell_command::test_git_path(&bin, "for arg in \"$@\"; do\n case \"$arg\" in cat-file|branch) echo 'Fehler: nicht vorhanden' >&2; exit 128;; esac\ndone");
    std::env::set_var("PATH", path);

    let missing = repository_tree_path_exists(&worktree.repo_root, &worktree.base_sha, "absent");
    let present = repository_tree_path_exists(&worktree.repo_root, &worktree.base_sha, "README.md");
    let invalid = repository_tree_path_exists(&worktree.repo_root, "invalid-tree", "absent");
    let removed =
        reclaim_husk_worktree_after_teardown(&worktree, "bg_identity", Some(&worktree.base_sha));
    assert!(matches!(missing, Ok(false)), "{missing:?}");
    assert!(matches!(present, Ok(true)), "{present:?}");
    assert!(invalid.is_err(), "an invalid tree is not an absent path");
    assert!(removed.removed && removed.branch_deleted, "{removed:?}");
    assert!(!local_branch_ref_is_missing(
        "/nonexistent-repository",
        "absent"
    ));
}

#[test]
fn durable_repository_identity_uses_git_roots_for_nonstandard_layouts() {
    if !isolated_git_identity_process(
        "worktree::tests::durable_repository_identity_uses_git_roots_for_nonstandard_layouts",
    ) {
        return;
    }
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let base = scratch.path();
    let separate = base.join("checkout");
    let admin = base.join("admin");
    fixture_git(
        base,
        &[
            "init",
            "-q",
            "-b",
            "main",
            "--separate-git-dir",
            &prefrontal_process::git_path_str(admin.to_str().unwrap()),
            &prefrontal_process::git_path_str(separate.to_str().unwrap()),
        ],
    );
    fixture_commit(&separate, "README.md", "base\n");
    let linked = base.join("linked");
    fixture_git(
        &separate,
        &[
            "worktree",
            "add",
            "-b",
            "linked",
            &prefrontal_process::git_path_str(linked.to_str().unwrap()),
        ],
    );
    let parent = base.join("parent");
    fixture_git(
        base,
        &["init", "-q", "-b", "main", parent.to_str().unwrap()],
    );
    fixture_git(
        &parent,
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            &prefrontal_process::git_path_str(separate.to_str().unwrap()),
            "sub",
        ],
    );
    let submodule = parent.join("sub");
    let bare = base.join("bare.git");
    fixture_git(
        base,
        &[
            "clone",
            "--bare",
            &prefrontal_process::git_path_str(separate.to_str().unwrap()),
            &prefrontal_process::git_path_str(bare.to_str().unwrap()),
        ],
    );
    for checkout in [&separate, &linked, &submodule, &bare] {
        assert_eq!(
            Path::new(&durable_repository_root(checkout).unwrap()),
            checkout.canonicalize().unwrap(),
            "{}",
            checkout.display()
        );
    }
    assert!(discover_durable_worktree_metadata(&linked).is_err());
    let worker =
        crate::git_policy::worker::WorkerGit::registered(&separate, &linked, None, None, "fixture")
            .unwrap();
    seal_git_metadata(&worker).unwrap();
    let facts = discover_durable_worktree_metadata(&linked).unwrap();
    assert_eq!(
        Path::new(&facts.repo_root),
        separate.canonicalize().unwrap()
    );
    assert_eq!(facts.head_sha, fixture_git(&linked, &["rev-parse", "HEAD"]));
}

#[test]
fn cargo_dependency_paths_are_parsed_as_toml() {
    let paths = extract_relative_path_deps(
        r#"
# commented = { path = "../comment" }
[package.metadata]
path = "../metadata"
[dependencies]
pathfinder = { path = '../normal' }
other = { path = "src/local" }
[dev-dependencies.multi]
path = '''../multiline'''
[workspace.dependencies]
shared = { path = "../workspace" }
[target.'cfg(unix)'.build-dependencies]
builder = { path = '../target' }
[patch.crates-io]
patched = { path = '../patch' }
[replace]
"replacement:1.0.0" = { path = '../replace' }
"#,
    );
    assert_eq!(
        paths,
        [
            "../multiline",
            "../normal",
            "../patch",
            "../replace",
            "../target",
            "../workspace"
        ]
    );
    assert!(extract_relative_path_deps("not valid TOML").is_empty());
}

#[test]
fn pool_cleanup_deletes_reftable_branches() {
    if !isolated_git_identity_process("worktree::tests::pool_cleanup_deletes_reftable_branches") {
        return;
    }
    if !prefrontal_process::git_at_least(2, 45) {
        return; // Older versions don't know the format.
    }
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let repo = scratch.path().join("repo");
    fixture_git(
        scratch.path(),
        &[
            "init",
            "-q",
            "-b",
            "main",
            "--ref-format=reftable",
            repo.to_str().unwrap(),
        ],
    );
    fixture_commit(&repo, "README.md", "base\n");
    let branch = "alfonso/pool/reftable";
    fixture_git(&repo, &["branch", branch]);
    remove_slot(
        repo.to_str().unwrap(),
        scratch.path().join("absent-slot").to_str().unwrap(),
        branch,
    )
    .unwrap();
    let remaining = fixture_git(
        &repo,
        &["for-each-ref", "--format=%(refname)", "refs/heads/"],
    );
    assert_eq!(remaining, "refs/heads/main");
}

#[test]
fn git_ignore_accepts_option_like_paths() {
    if !isolated_git_identity_process("worktree::tests::git_ignore_accepts_option_like_paths") {
        return;
    }
    let (scratch, worktree) = identity_free_worktree_fixture();
    std::fs::write(Path::new(&worktree.path).join(".gitignore"), "-cache/\n").unwrap();
    assert!(is_git_ignored(&worktree.path, "-cache/file").unwrap());
    assert!(!is_git_ignored(&worktree.path, "-plain").unwrap());
    drop(scratch);
}

#[test]
fn pool_restore_refuses_a_moved_checkout_without_resetting_it() {
    if !isolated_git_identity_process(
        "worktree::tests::pool_restore_refuses_a_moved_checkout_without_resetting_it",
    ) {
        return;
    }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    let path = Path::new(&worktree.path);
    fixture_commit(path, "new-work.txt", "worker output\n");
    let head = fixture_git(path, &["rev-parse", "HEAD"]);
    std::fs::write(path.join("untracked.txt"), "keep\n").unwrap();
    let result = restore_pool_worktree(
        &worktree.repo_root,
        &worktree.path,
        &worktree.branch,
        &worktree.base_sha,
    );
    assert!(
        matches!(result, Err(WorktreeError::InvalidExistingPath(_))),
        "{result:?}"
    );
    assert_eq!(fixture_git(path, &["rev-parse", "HEAD"]), head);
    assert_eq!(
        std::fs::read_to_string(path.join("untracked.txt")).unwrap(),
        "keep\n"
    );
    restore_pool_worktree(&worktree.repo_root, &worktree.path, &worktree.branch, &head).unwrap();
    assert!(!path.join("untracked.txt").exists());
}

#[test]
fn review_grace_defaults_when_config_omits_it() {
    let cfg = WorktreesConfig::from_json(Some(&serde_json::json!({
        "cleanup": { "inactive_timeout_ms": 1234 }
    })));

    assert_eq!(cfg.inactive_timeout_ms, 1234);
    assert_eq!(cfg.review_grace_ms, DEFAULT_REVIEW_GRACE_MS);
}

#[test]
fn config_from_json_overlays_defaults() {
    let v = serde_json::json!({
        "enabled": true,
        // A retired key: configs that still carry it must keep loading.
        "require_clean_parent": false,
        "pool": {
            "enabled": true,
            "size": 4,
            "slot_max_age_ms": 7_200_000,
            "load_threshold_1m": 12
        },
        "hydrate": { "strategy": "copy", "copy": ["node_modules"] },
        "cleanup": { "inactive_timeout_ms": 1234 },
        "review_grace_ms": 5678
    });
    let cfg = WorktreesConfig::from_json(Some(&v));
    assert!(cfg.pool.enabled);
    assert_eq!(cfg.pool.size, 4);
    // Removed settings that a stored row may still carry keep the fixed values.
    assert_eq!(cfg.pool.slot_max_age_ms, 86_400_000);
    assert_eq!(cfg.pool.load_threshold_1m, 8.0);
    assert_eq!(cfg.hydrate_strategy, HydrationStrategy::CopyOnWrite);
    // The copy list moved to the repository's `.worktreeinclude`.
    assert_eq!(cfg.hydrate_copy, WorktreesConfig::default().hydrate_copy);
    assert_eq!(cfg.inactive_timeout_ms, 1234);
    assert_eq!(cfg.review_grace_ms, 5678);
    // Untouched field keeps its default.
    assert!(cfg.hydrate_enabled);
}

#[test]
fn pool_config_defaults_are_opt_in_and_round_trip() {
    let defaults = WorktreesConfig::from_json(None);
    assert!(!defaults.pool.enabled);
    assert_eq!(defaults.pool.size, 0);
    assert_eq!(defaults.pool.slot_max_age_ms, 86_400_000);
    assert_eq!(defaults.pool.load_threshold_1m, 8.0);

    let input = serde_json::json!({
        "pool": {
            "enabled": true,
            "size": 3,
            "slotMaxAgeMs": 42,
            "loadThreshold1m": 9
        }
    });
    let parsed = WorktreesConfig::from_json(Some(&input));
    assert_eq!(parsed.pool.size, 3);
    assert_eq!(parsed.pool.slot_max_age_ms, 86_400_000);
    assert_eq!(parsed.pool.load_threshold_1m, 8.0);
}

#[test]
fn config_absolutizes_relative_worktree_root() {
    let repo = unique_tmp("wt-config-root");
    let mut cfg = WorktreesConfig::from_json(Some(&serde_json::json!({ "root": "tasks" })));
    cfg.absolutize_root(&repo).unwrap();
    let root = PathBuf::from(cfg.root.unwrap());
    assert!(root.is_absolute());
    assert_eq!(root, repo.join("tasks"));
    let _ = std::fs::remove_dir_all(&repo);
}

#[test]
fn worktree_roots_never_fall_back_to_daemon_cwd() {
    let home = std::env::var("HOME").unwrap();
    for repo in ["", ".", "/", home.as_str()] {
        let mut cfg = WorktreesConfig::from_json(Some(&serde_json::json!({ "root": "tasks" })));
        assert_eq!(
            cfg.absolutize_root(Path::new(repo)).unwrap_err().code,
            "project_root_too_broad"
        );
        assert!(matches!(
            pool_path_prefix(&cfg, repo),
            Err(WorktreeError::ProjectRoot(_))
        ));
        assert_eq!(cfg.root.as_deref(), Some("tasks"));
    }
}

#[test]
fn cargo_budget_is_not_written_inside_the_source_repo() {
    let repo = unique_tmp("wt-cargo-repo");
    std::fs::write(repo.join("Cargo.toml"), "[workspace]\n").unwrap();
    let inside = repo.join("relative-root/task-parent");
    std::fs::create_dir_all(&inside).unwrap();
    maybe_write_worktree_cargo_config(&repo.to_string_lossy(), &inside);
    assert!(
        !inside.join(".cargo/config.toml").exists(),
        "shared cargo config must not be written inside the source repository"
    );
    let _ = std::fs::remove_dir_all(&repo);
}

#[test]
fn task_worktree_round_trips_camel_case() {
    let wt = TaskWorktree {
        path: "/wt".into(),
        branch: "alfonso/task/bg_1-x".into(),
        base_sha: "deadbeef".into(),
        repo_root: "/repo".into(),
        hydrated_paths: vec!["node_modules".into()],
        hydration_errors: vec![],
        launch_hydration_omissions: Vec::new(),
        hydration_pending: true,
        pending_create: false,
        project_id_hint: None,
        execution_binding: None,
        uncommitted_parent_entries: Vec::new(),
        build_output_removed: None,
        checkout_sha: None,
        git_admin_id: None,
    };
    let j = serde_json::to_value(&wt).unwrap();
    assert_eq!(j["baseSha"], "deadbeef");
    assert_eq!(j["repoRoot"], "/repo");
    assert_eq!(j["hydrationPending"], true);
    let back: TaskWorktree = serde_json::from_value(j).unwrap();
    assert_eq!(back, wt);
}

#[test]
fn bridge_alive_false_without_pidfile() {
    let dir = unique_tmp("wt-bridge");
    let wt_path = dir.join("worktree");
    assert!(!is_worktree_bridge_alive(&wt_path.to_string_lossy()));
    // A pidfile naming a dead pid → not alive.
    std::fs::write(
        worktree_bridge_pidfile_path(&wt_path.to_string_lossy()),
        "999999",
    )
    .unwrap();
    assert!(!is_worktree_bridge_alive(&wt_path.to_string_lossy()));
    // A pidfile naming OUR live pid → alive.
    std::fs::write(
        worktree_bridge_pidfile_path(&wt_path.to_string_lossy()),
        std::process::id().to_string(),
    )
    .unwrap();
    assert!(is_worktree_bridge_alive(&wt_path.to_string_lossy()));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn unreadable_or_invalid_bridge_pidfile_fails_closed() {
    let dir = unique_tmp("wt-bridge-invalid");
    let wt_path = dir.join("worktree");
    std::fs::create_dir_all(&wt_path).unwrap();
    std::fs::write(
        worktree_bridge_pidfile_path(&wt_path.to_string_lossy()),
        "not-a-pid",
    )
    .unwrap();
    assert!(is_worktree_bridge_alive(&wt_path.to_string_lossy()));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn teardown_marker_blocks_recent_claim_and_clears_crash_orphan() {
    let dir = unique_tmp("wt-teardown-stale");
    let path = dir.to_string_lossy().to_string();
    let marker = worktree_bridge_teardown_path(&path);
    std::fs::write(&marker, "crashed\n").unwrap();
    assert!(
        begin_worktree_teardown(&path).is_err(),
        "recent marker must retain its claim"
    );

    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(&marker)
        .unwrap();
    let old = std::time::SystemTime::now()
        .checked_sub(WORKTREE_TEARDOWN_STALE_AFTER + std::time::Duration::from_secs(1))
        .unwrap();
    file.set_times(std::fs::FileTimes::new().set_modified(old))
        .unwrap();
    let guard = begin_worktree_teardown(&path)
        .expect("stale marker can be reclaimed")
        .expect("present path gets marker");
    drop(guard);
    assert!(!Path::new(&marker).exists());
    let _ = std::fs::remove_dir_all(&dir);
}

use super::supervision_tests::{dead_pid, live_other_process, stop};

#[test]
fn teardown_marker_with_dead_owner_is_cleared_before_a_day() {
    let dir = unique_tmp("wt-teardown-dead-owner");
    let path = dir.to_string_lossy().to_string();
    let marker = worktree_bridge_teardown_path(&path);
    let pid = dead_pid();
    // Both the current marker shape and the older one without `start=` (the shape the
    // markers already on disk have) are cleared when the pid is gone.
    for body in [
        format!("pid={pid}\nstart=Mon Jan  1 00:00:00 2024\nworktree={path}\n"),
        format!("pid={pid}\nworktree={path}\n"),
    ] {
        std::fs::write(&marker, &body).unwrap();
        let guard = begin_worktree_teardown(&path)
            .expect("a young marker whose owner is dead must not block")
            .expect("present path gets marker");
        let written = std::fs::read_to_string(&marker).unwrap();
        assert!(
            written.starts_with(&format!("pid={}\n", std::process::id())),
            "the new claim is recorded under this process: {written}"
        );
        drop(guard);
        assert!(!Path::new(&marker).exists());
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn teardown_marker_with_reused_pid_is_treated_as_dead() {
    let dir = unique_tmp("wt-teardown-reused-pid");
    let path = dir.to_string_lossy().to_string();
    let marker = worktree_bridge_teardown_path(&path);
    let child = live_other_process();
    let pid = child.id();
    let actual = teardown_owner_start_time(i64::from(pid)).expect("child start time");
    assert_ne!(actual, "Mon Jan 1 00:00:00 2024");
    std::fs::write(
        &marker,
        format!("pid={pid}\nstart=Mon Jan  1 00:00:00 2024\nworktree={path}\n"),
    )
    .unwrap();
    let claimed = begin_worktree_teardown(&path);
    stop(child);
    let guard = claimed
        .expect("a live pid with a different start time is an unrelated process")
        .expect("present path gets marker");
    drop(guard);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn teardown_marker_owned_by_live_other_process_still_blocks() {
    let dir = unique_tmp("wt-teardown-live-owner");
    let path = dir.to_string_lossy().to_string();
    let marker = worktree_bridge_teardown_path(&path);
    let child = live_other_process();
    let pid = child.id();
    let start = teardown_owner_start_time(i64::from(pid)).expect("child start time");
    std::fs::write(
        &marker,
        format!("pid={pid}\nstart={start}\nworktree={path}\n"),
    )
    .unwrap();
    let with_start = begin_worktree_teardown(&path);
    // Without `start=` a live pid cannot be told apart from a reused one, so it blocks too.
    std::fs::write(&marker, format!("pid={pid}\nworktree={path}\n")).unwrap();
    let without_start = begin_worktree_teardown(&path);
    stop(child);
    assert_eq!(
        with_start.unwrap_err(),
        "worktree teardown is already claimed"
    );
    assert_eq!(
        without_start.unwrap_err(),
        "worktree teardown is already claimed"
    );
    assert!(
        Path::new(&marker).exists(),
        "a held marker is left in place"
    );
    let _ = std::fs::remove_file(&marker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn teardown_marker_naming_this_process_without_a_guard_is_orphaned() {
    let dir = unique_tmp("wt-teardown-own-pid");
    let path = dir.to_string_lossy().to_string();
    let marker = worktree_bridge_teardown_path(&path);
    // A marker this process wrote for an operation that ended without its guard running.
    std::fs::write(
        &marker,
        format!("pid={}\nworktree={path}\n", std::process::id()),
    )
    .unwrap();
    let guard = begin_worktree_teardown(&path)
        .expect("own-pid marker with no live guard must not block")
        .expect("present path gets marker");
    // While the guard is held, the same marker blocks a second claimer in this process.
    assert_eq!(
        begin_worktree_teardown(&path).unwrap_err(),
        "worktree teardown is already claimed"
    );
    drop(guard);
    assert!(!Path::new(&marker).exists());
    let _ = std::fs::remove_dir_all(&dir);
}

const FAKE_TOOLS_CHILD_ENV: &str = "PREFRONTAL_FAKE_TOOLS_TEST_CHILD";

/// True inside the child process started by `run_with_fake_tools` for `test_name`.
fn in_fake_tools_child(test_name: &str) -> bool {
    std::env::var(FAKE_TOOLS_CHILD_ENV).as_deref() == Ok(test_name)
}

fn fake_tool(bin: &Path, name: &str, script: &str) {
    prefrontal_test_support::write_fake_tool(bin, name, format!("#!/bin/sh\n{script}")).unwrap();
}

/// Rerun one test of this binary in a child process with `bin` first on PATH and `vars` set.
/// PATH is shared by every test running in this process, so a test that replaces a system
/// tool does it in a child of its own.
fn run_with_fake_tools(test_name: &str, bin: &Path, vars: &[(&str, String)]) {
    let path = std::env::var_os("PATH").unwrap_or_default();
    let mut search = vec![bin.to_path_buf()];
    search.extend(std::env::split_paths(&path));
    let mut command = Command::new(prefrontal_test_support::current_test_exe().unwrap());
    command
        .args(["--exact", test_name, "--nocapture"])
        .env("PATH", std::env::join_paths(search).unwrap())
        .env(FAKE_TOOLS_CHILD_ENV, test_name);
    for (key, value) in vars {
        command.env(key, value);
    }
    let output = command.output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed; 0 failed"),
        "child test {test_name}: {stdout}\n{}",
        String::from_utf8_lossy(&output.stderr),
    );
}

// Only Unix reads a teardown owner's start time through ps.
#[cfg(unix)]
#[test]
#[cfg_attr(
    target_os = "macos",
    ignore = "macOS runs /bin/ps, which a test can't replace"
)]
fn a_slow_teardown_owner_probe_neither_hangs_the_claim_nor_blocks_other_worktrees() {
    const NAME: &str =
            "worktree::tests::a_slow_teardown_owner_probe_neither_hangs_the_claim_nor_blocks_other_worktrees";
    const SLOW_PID: &str = "PREFRONTAL_TEST_SLOW_PS_PID";
    if !in_fake_tools_child(NAME) {
        // A `ps` that never answers about one live process and behaves normally otherwise.
        let bin = unique_tmp("wt-teardown-slow-ps");
        let real_path = std::env::var("PATH").unwrap_or_default();
        let owner = live_other_process();
        let pid = owner.id().to_string();
        fake_tool(
                &bin,
                "ps",
                &format!(
                    "case \" $* \" in *\" {pid} \"*) exec sleep 60 ;; esac\nPATH='{real_path}'\nexport PATH\nexec ps \"$@\"\n"
                ),
            );
        let ran = std::panic::catch_unwind(|| run_with_fake_tools(NAME, &bin, &[(SLOW_PID, pid)]));
        stop(owner);
        let _ = std::fs::remove_dir_all(&bin);
        if let Err(panic) = ran {
            std::panic::resume_unwind(panic);
        }
        return;
    }

    let slow_pid = std::env::var(SLOW_PID).unwrap();
    let held = unique_tmp("wt-teardown-held").to_string_lossy().to_string();
    let free = unique_tmp("wt-teardown-free").to_string_lossy().to_string();
    // The marker names a live process with a different recorded start time, so judging it
    // needs that process's start time from `ps`, which hangs.
    std::fs::write(
        worktree_bridge_teardown_path(&held),
        format!("pid={slow_pid}\nstart=Mon Jan  1 00:00:00 2024\nworktree={held}\n"),
    )
    .unwrap();
    // Read this process's own start time now, so neither claim below pays for it.
    assert!(this_process_start_time().is_some());

    let held_claim = {
        let held = held.clone();
        std::thread::spawn(move || {
            let started = Instant::now();
            let claimed = begin_worktree_teardown(&held).map(|guard| guard.is_some());
            (claimed, started.elapsed())
        })
    };
    // Let the held claim reach its owner probe, then claim a different worktree.
    std::thread::sleep(Duration::from_millis(500));
    let started = Instant::now();
    let guard = begin_worktree_teardown(&free)
        .expect("a worktree without a marker is claimable")
        .expect("present path gets marker");
    drop(guard);
    let free_elapsed = started.elapsed();
    let (held_result, held_elapsed) = held_claim.join().unwrap();

    assert!(
        held_elapsed > Duration::from_secs(1),
        "the held claim must still have been probing while the other claim ran: {held_elapsed:?}"
    );
    assert!(
        free_elapsed < Duration::from_secs(2),
        "a claim on another worktree must not wait for the probe: {free_elapsed:?}"
    );
    assert!(
        held_elapsed < Duration::from_secs(20),
        "a `ps` that never answers must be cut off: {held_elapsed:?}"
    );
    assert_eq!(
        held_result.unwrap_err(),
        "worktree teardown is already claimed",
        "an owner whose start time cannot be read keeps its claim"
    );
    let _ = std::fs::remove_file(worktree_bridge_teardown_path(&held));
    let _ = std::fs::remove_dir_all(&held);
    let _ = std::fs::remove_dir_all(&free);
}

#[test]
fn teardown_claims_and_releases_still_work_after_the_claim_set_is_poisoned() {
    let dir = unique_tmp("wt-teardown-poisoned");
    let path = dir.to_string_lossy().to_string();
    let marker = worktree_bridge_teardown_path(&path);
    // A panic while the set is held poisons it for the rest of the process.
    let _ = std::thread::spawn(|| {
        let _held = teardowns_in_process().lock();
        panic!("panic while holding the teardown claim set");
    })
    .join();
    assert!(teardowns_in_process().is_poisoned());

    let guard = begin_worktree_teardown(&path)
        .expect("a poisoned claim set must not stop new claims")
        .expect("present path gets marker");
    assert!(Path::new(&marker).exists());
    drop(guard);
    assert!(
        !Path::new(&marker).exists(),
        "dropping the guard releases its marker even though the set is poisoned"
    );
    let guard = begin_worktree_teardown(&path)
        .expect("the released claim can be taken again")
        .expect("present path gets marker");
    drop(guard);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn bridge_liveness_does_not_depend_on_the_kill_command_or_its_language() {
    const NAME: &str =
        "worktree::tests::bridge_liveness_does_not_depend_on_the_kill_command_or_its_language";
    if !in_fake_tools_child(NAME) {
        // A `kill` that answers correctly but reports failures in German.
        let bin = unique_tmp("wt-bridge-kill");
        fake_tool(
                &bin,
                "kill",
                "command kill \"$@\" 2>/dev/null && exit 0\necho \"kill: Kein passender Prozess gefunden\" >&2\nexit 1\n",
            );
        let ran = std::panic::catch_unwind(|| run_with_fake_tools(NAME, &bin, &[]));
        let _ = std::fs::remove_dir_all(&bin);
        if let Err(panic) = ran {
            std::panic::resume_unwind(panic);
        }
        return;
    }

    let dir = unique_tmp("wt-bridge-language");
    let worktree = dir.join("worktree").to_string_lossy().to_string();
    let pidfile = worktree_bridge_pidfile_path(&worktree);
    std::fs::write(&pidfile, dead_pid().to_string()).unwrap();
    assert_eq!(
        probe_worktree_bridge_alive(&worktree),
        Ok(false),
        "a bridge whose pid is gone is dead"
    );
    std::fs::write(&pidfile, std::process::id().to_string()).unwrap();
    assert_eq!(probe_worktree_bridge_alive(&worktree), Ok(true));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn settlement_lock_is_released_when_its_owner_dies() {
    const NAME: &str = "worktree::tests::settlement_lock_is_released_when_its_owner_dies";
    const REPO: &str = "PREFRONTAL_TEST_SETTLE_LOCK_REPO";
    if let Ok(repo) = std::env::var(REPO) {
        // The child takes the lock and exits at once; `process::exit` runs no destructors,
        // as with a crash or a kill.
        let _lock = acquire_repo_ref_lock(&repo).expect("child takes the settlement lock");
        std::process::exit(0);
    }
    if !git_available() {
        return;
    }
    let dir = unique_tmp("wt-settle-lock");
    init_repo(&dir);
    let repo = dir.to_string_lossy().to_string();

    let held = acquire_repo_ref_lock(&repo).expect("free lock is acquired");
    assert_eq!(
        acquire_repo_ref_lock(&repo)
            .err()
            .map(|refusal| refusal.code),
        Some("repo_lock_busy"),
        "a held lock refuses a second settlement"
    );
    drop(held);

    let status = Command::new(prefrontal_test_support::current_test_exe().unwrap())
        .args(["--exact", NAME, "--nocapture"])
        .env(REPO, &repo)
        .output()
        .unwrap()
        .status;
    assert!(status.success(), "child settlement lock holder: {status:?}");
    let after_crash = acquire_repo_ref_lock(&repo);
    assert!(
        after_crash.is_ok(),
        "a lock whose owner died must be free: {:?}",
        after_crash.err()
    );
    drop(after_crash);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn settlement_lock_is_shared_by_the_main_checkout_and_its_linked_worktrees() {
    if !git_available() {
        return;
    }
    let dir = unique_tmp("wt-settle-lock-shared");
    let main = dir.join("main");
    std::fs::create_dir_all(&main).unwrap();
    init_repo(&main);
    let linked = dir.join("linked");
    fixture_git(
        &main,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "linked",
            &prefrontal_process::git_path_str(linked.to_str().unwrap()),
        ],
    );
    let main = main.to_string_lossy().to_string();
    let linked = linked.to_string_lossy().to_string();

    for (holder, other) in [(&linked, &main), (&main, &linked)] {
        let held = acquire_repo_ref_lock(holder).expect("free lock is acquired");
        assert_eq!(
            acquire_repo_ref_lock(other)
                .err()
                .map(|refusal| refusal.code),
            Some("repo_lock_busy"),
            "a settlement through {other} must wait for the one held through {holder}"
        );
        drop(held);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn repeated_teardown_refusal_logs_once_then_summarises_hourly() {
    let hour = TEARDOWN_REFUSAL_RELOG_AFTER_MS;
    let mut throttle = TeardownRefusalLogThrottle::default();
    let claimed = "worktree teardown is already claimed";
    assert_eq!(
        throttle.record("/wt/a", claimed, 0),
        Some(0),
        "first refusal logs"
    );
    for second in 1..=100 {
        assert_eq!(
            throttle.record("/wt/a", claimed, second * 1000),
            None,
            "an unchanged refusal within the hour stays silent"
        );
    }
    assert_eq!(
        throttle.record("/wt/b", claimed, 5_000),
        Some(0),
        "each worktree is tracked separately"
    );
    assert_eq!(
        throttle.record("/wt/a", claimed, hour),
        Some(100),
        "after an hour the refusal is logged again with the silent repeats counted"
    );
    assert_eq!(throttle.record("/wt/a", claimed, hour + 1), None);
    assert_eq!(
        throttle.record("/wt/a", "cannot inspect teardown marker: denied", hour + 2),
        Some(1),
        "a changed reason logs at once"
    );
    throttle.clear("/wt/a");
    assert_eq!(
        throttle.record("/wt/a", claimed, hour + 3),
        Some(0),
        "after a successful claim the next refusal is new"
    );
}

#[test]
fn teardown_marker_rechecks_pidfile_before_removal() {
    if !git_available() {
        return;
    }
    fn write_pidfile_after_marker(worktree_path: &str) {
        assert!(
            Path::new(&worktree_bridge_teardown_path(worktree_path)).exists(),
            "teardown marker must exist before a bridge can race in"
        );
        std::fs::write(
            worktree_bridge_pidfile_path(worktree_path),
            std::process::id().to_string(),
        )
        .unwrap();
    }

    let repo = unique_tmp("wt-teardown-repo");
    init_repo(&repo);
    let root = unique_tmp("wt-teardown-root");
    let cfg = WorktreesConfig {
        root: Some(root.to_string_lossy().to_string()),
        hydrate_enabled: false,
        ..Default::default()
    };
    let wt = create_task_worktree(&cfg, "bg_td", "teardown", &repo.to_string_lossy())
        .unwrap()
        .unwrap();

    set_teardown_marker_hook_for_test(Some(wt.path.clone()), Some(write_pidfile_after_marker));
    let res = remove_task_worktree(&wt, false);
    set_teardown_marker_hook_for_test(None, None);

    assert!(!res.removed, "live bridge after marker must abort removal");
    assert!(
        res.error
            .as_deref()
            .unwrap_or_default()
            .contains("worktree_bridge_alive"),
        "typed bridge error: {res:?}"
    );
    assert!(Path::new(&wt.path).exists(), "directory must survive");
    assert!(
        !Path::new(&worktree_bridge_teardown_path(&wt.path)).exists(),
        "marker is removed after the refused teardown"
    );

    let _ = std::fs::remove_file(worktree_bridge_pidfile_path(&wt.path));
    let _ = remove_task_worktree(&wt, true);
    let _ = std::fs::remove_dir_all(&repo);
    let _ = std::fs::remove_dir_all(&root);
}

// ── real git integration (needs `git` on PATH) ───────────────────────────

#[test]
fn reclaim_registration_listing_waits_for_sibling_worktree_removal() {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, TryLockError,
    };

    let root = unique_tmp("reclaim-list-remove");
    let repo = root.join("repo");
    std::fs::create_dir(&repo).unwrap();
    init_repo(&repo);
    let cfg = WorktreesConfig {
        root: Some(root.join("worktrees").to_string_lossy().into_owned()),
        hydrate_enabled: false,
        ..Default::default()
    };
    let survivor = create_task_worktree(
        &cfg,
        "bg_listing_survivor",
        "survivor",
        &repo.to_string_lossy(),
    )
    .unwrap()
    .unwrap();
    let sibling = create_task_worktree(
        &cfg,
        "bg_listing_sibling",
        "sibling",
        &repo.to_string_lossy(),
    )
    .unwrap()
    .unwrap();
    let lock = worktree_administration_lock(&repo);
    assert!(Arc::ptr_eq(
        &lock,
        &worktree_administration_lock(Path::new(&survivor.path))
    ));
    assert!(Arc::ptr_eq(
        &lock,
        &worktree_administration_lock(&repo.join(".git"))
    ));

    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let (attempted_tx, attempted_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    let removing = AtomicBool::new(false);
    let sibling_path = sibling.path.clone();
    let target_repo = repo.clone();
    *WORKTREE_ADMINISTRATION_HOOK.lock().unwrap() =
        Some(Arc::new(move |directory, operation, acquired| {
            if !prefrontal_process::paths_equal(directory, &target_repo)
                && !prefrontal_process::paths_equal(directory, &target_repo.join(".git"))
            {
                return;
            }
            if operation == "remove" && acquired {
                removing.store(true, Ordering::Release);
                entered_tx.send(()).unwrap();
                // Pause with the administration lock held, before Git deletes the sibling.
                let _ = release_rx.lock().unwrap().recv();
            } else if operation == "list" && removing.load(Ordering::Acquire) {
                if acquired {
                    assert!(
                        !Path::new(&sibling_path).exists(),
                        "listing must wait for the sibling's removal"
                    );
                } else {
                    let lock = worktree_administration_lock(directory);
                    attempted_tx
                        .send(matches!(lock.try_lock(), Err(TryLockError::WouldBlock)))
                        .unwrap();
                }
            }
        }));
    struct ClearHook;
    impl Drop for ClearHook {
        fn drop(&mut self) {
            *WORKTREE_ADMINISTRATION_HOOK.lock().unwrap() = None;
        }
    }
    let _clear = ClearHook;
    let removal = std::thread::spawn(move || remove_task_worktree(&sibling, false));
    entered_rx.recv().unwrap();
    assert!(
        matches!(lock.try_lock(), Err(TryLockError::WouldBlock)),
        "removal must hold the repository administration lock"
    );
    let listing = std::thread::spawn(move || {
        crate::worktree_reclaim::finalized_reclaim_path_verdict(&survivor)
    });
    assert!(
        attempted_rx.recv().unwrap(),
        "the reclaim listing must contend on the sibling's lock"
    );
    release_tx.send(()).unwrap();
    let removed = removal.join().unwrap();
    assert!(removed.removed, "{removed:?}");
    assert_eq!(
        listing.join().unwrap(),
        crate::worktree_reclaim::FinalizedReclaimPathVerdict::Admit
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn worktree_caller_refs_starting_with_dash_are_refused_by_name() {
    let root = unique_tmp("option-refs");
    std::fs::create_dir_all(&root).unwrap();
    let repo = root.to_string_lossy();
    let revision = "--output=injected-output";
    let error = resolve_task_base_sha(&repo, Some(revision))
        .unwrap_err()
        .to_string();
    assert!(
        error.contains(revision) && error.contains("refused"),
        "{error}"
    );
    for error in [
        resolve_commit_ref(&repo, revision, "merged ref").unwrap_err(),
        resolve_tree_ref(&repo, revision).unwrap_err(),
        optional_commit(&repo, revision).unwrap_err(),
        is_ancestor(&repo, revision, "HEAD").unwrap_err(),
    ] {
        assert!(
            error.message.contains(revision) && error.message.contains("refused"),
            "{error:?}"
        );
    }
    assert!(!root.join("injected-output").exists());
    std::fs::remove_dir_all(root).unwrap();
}

// Hydration copies a payload into EVERY worktree cut from a repository, so a
// file parked under the one entry config cannot exclude is multiplied by every
// launch. The weigher has to name the offender rather than a total: a total
// says the tree is big, a path says which file to move.
#[test]
fn a_hydration_payload_is_weighed_by_its_own_bytes_and_names_its_offenders() {
    let root = unique_tmp("wt-hydration-weight");
    let nested = root.join("audit").join("rehearsal");
    std::fs::create_dir_all(&nested).unwrap();
    std::fs::write(nested.join("store-copy.db"), vec![0u8; 4096]).unwrap();
    std::fs::write(root.join("brief.md"), vec![0u8; 16]).unwrap();

    let (total, offenders) = hydration_payload_weight(&root);
    assert_eq!(total, 4112, "every file under the tree counts");
    assert_eq!(
        offenders
            .first()
            .map(|(bytes, path)| (*bytes, path.clone())),
        Some((4096, nested.join("store-copy.db"))),
        "the largest file is named first so the operator knows what to move"
    );

    // A symlink is measured as the link, never walked into: a link to a
    // sibling checkout is not payload this hydration copies, and counting it
    // would blame a path for bytes that never travel.
    let outside = unique_tmp("wt-hydration-weight-outside");
    std::fs::create_dir_all(&outside).unwrap();
    std::fs::write(outside.join("huge.bin"), vec![0u8; 1_000_000]).unwrap();
    hydration_dir_alias(&outside, root.join("sibling"));
    {
        let (linked_total, _) = hydration_payload_weight(&root);
        assert!(
            linked_total < 10_000,
            "a symlinked sibling must not be counted as payload: {linked_total}"
        );
    }

    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&outside);
}

/// An executable script that records each run by appending a line to `marker`.
fn recording_script(path: &Path, marker: &Path, exit_code: i32) {
    // Git for Windows runs hook scripts through its own sh, which needs an ordinary path.
    let marker = prefrontal_process::git_path(marker);
    let marker = marker
        .to_string_lossy()
        .replace(std::path::MAIN_SEPARATOR, "/");
    let marker = marker.replace('\'', "'\\''");
    std::fs::write(
        path,
        format!("#!/bin/sh\necho ran >> '{marker}'\nexit {exit_code}\n"),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
}

#[test]
fn core_git_runs_no_repository_hook() {
    let repo = unique_tmp("core-git-hooks");
    init_repo(&repo);
    let hooks = repo.join("repository-hooks");
    std::fs::create_dir(&hooks).unwrap();
    let marker = repo.join("hook-ran");
    for hook in ["post-checkout", "reference-transaction"] {
        recording_script(&hooks.join(hook), &marker, 0);
    }
    fixture_git(&repo, &["config", "core.hooksPath", "repository-hooks"]);
    git(
        &repo.to_string_lossy(),
        &["checkout", "-q", "-b", "feature"],
    )
    .unwrap();
    assert!(
        !marker.exists(),
        "core's own checkout must not run the repository's hooks"
    );
    // The same checkout outside core's Git runs them, so the hooks above are live.
    fixture_git(&repo, &["checkout", "-q", "main"]);
    assert!(marker.exists(), "the fixture hooks must be runnable");
}

#[test]
fn core_git_never_starts_the_filesystem_monitor() {
    let repo = unique_tmp("core-git-fsmonitor");
    init_repo(&repo);
    let marker = repo.join("monitor-ran");
    let monitor = repo.join("fsmonitor-hook");
    // A failing monitor makes Git fall back to a full scan, so status still answers.
    recording_script(&monitor, &marker, 1);
    fixture_git(&repo, &["config", "core.fsmonitor", "./fsmonitor-hook"]);
    git(&repo.to_string_lossy(), &["status", "--porcelain"]).unwrap();
    assert!(
        !marker.exists(),
        "core's own status must not start the repository's filesystem monitor"
    );
    fixture_git(&repo, &["status", "--porcelain"]);
    assert!(marker.exists(), "the fixture monitor must be runnable");
}

#[test]
fn core_git_refuses_terminal_credential_prompts() {
    let repo = unique_tmp("core-git-prompt");
    init_repo(&repo);
    // A shell alias prints the environment this Git invocation hands to the programs
    // it starts, showing whether terminal credential prompts are disabled.
    let seen = git(
        &repo.to_string_lossy(),
        &[
            "-c",
            "alias.prompt-policy=!printenv GIT_TERMINAL_PROMPT",
            "prompt-policy",
        ],
    )
    .unwrap();
    assert_eq!(seen, "0");
}

/// A committed repository with a Cargo manifest, `folders` committed source folders and the
/// given `.gitignore`.
fn build_output_repo(label: &str, folders: usize, gitignore: &str) -> PathBuf {
    let root = unique_tmp(label);
    init_repo(&root);
    std::fs::write(
        root.join("Cargo.toml"),
        "[package]\nname = \"fixture\"\nversion = \"0.1.0\"\n",
    )
    .unwrap();
    std::fs::write(root.join(".gitignore"), gitignore).unwrap();
    for index in 0..folders {
        let folder = root.join("src").join(format!("module_{index:03}"));
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join("mod.rs"), "// source\n").unwrap();
    }
    fixture_git(&root, &["add", "-A"]);
    fixture_git(&root, &["commit", "-q", "-m", "source"]);
    root
}

fn write_output(root: &Path, directory: &str) {
    std::fs::create_dir_all(root.join(directory)).unwrap();
    std::fs::write(root.join(directory).join("out.bin"), b"built").unwrap();
}

fn discovered_names(root: &Path) -> Vec<String> {
    terminal_cache_directories_at(&root.to_string_lossy())
        .into_iter()
        .map(|(name, _)| name)
        .collect()
}

#[test]
fn build_output_discovery_costs_one_git_process_for_200_source_folders() {
    let root = build_output_repo("build-output-spawns", 200, "target/\nnode_modules/\n");
    for output in [
        "target/debug",
        "node_modules/pkg",
        "src/module_007/node_modules/dep",
    ] {
        write_output(&root, output);
    }
    let before = git_spawn_count_for_test();
    let names = discovered_names(&root);
    let spawns = git_spawn_count_for_test() - before;
    println!("measurement build_output_discovery source_folders=200 git_spawns={spawns}");
    assert_eq!(
        spawns, 1,
        "discovery must start one git process per checkout, not one per source folder"
    );
    assert_eq!(
        names,
        ["node_modules", "src/module_007/node_modules", "target"],
        "nested build output is found without walking the source tree"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn build_output_purge_accounts_for_ten_thousand_files_with_two_volume_queries() {
    let root = build_output_repo("accounting-bound", 1, "target/\n");
    std::fs::write(root.join("Cargo.toml"), "[package]\nname = 'fixture'\n").unwrap();
    let output = root.join("target/debug/deps");
    std::fs::create_dir_all(&output).unwrap();
    for index in 0..10_000 {
        std::fs::write(output.join(format!("artifact-{index}")), b"generated").unwrap();
    }
    let before = CACHE_ACCOUNTING_VISITS.with(|visits| visits.get());
    let found = terminal_cache_directories_at(root.to_str().unwrap());
    assert_eq!(found.len(), 1, "the large output must actually be selected");
    let result = purge_terminal_worktree_caches(&found);
    assert!(result.errors.is_empty(), "{result:?}");
    assert_eq!(result.deletions.len(), 1);
    assert!(!root.join("target").exists());
    assert_eq!(
        CACHE_ACCOUNTING_VISITS.with(|visits| visits.get()) - before,
        2,
        "accounting must query the volume twice, never stat each artifact"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn build_output_discovery_never_selects_a_directory_holding_tracked_files() {
    let root = build_output_repo("build-output-tracked", 0, "node_modules/\ndist/\n");
    std::fs::create_dir_all(root.join("node_modules/fixture")).unwrap();
    std::fs::write(
        root.join("node_modules/fixture/tracked.js"),
        "tracked on purpose\n",
    )
    .unwrap();
    fixture_git(&root, &["add", "-f", "node_modules/fixture/tracked.js"]);
    fixture_git(&root, &["commit", "-q", "-m", "tracked fixture"]);
    std::fs::write(
        root.join("node_modules/fixture/installed.js"),
        "installed\n",
    )
    .unwrap();
    write_output(&root, "node_modules/pkg/node_modules/dep");
    write_output(&root, "dist");
    let found = terminal_cache_directories_at(&root.to_string_lossy());
    assert_eq!(
        found
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        ["dist"],
        "a node_modules holding a tracked file is never selected, nor anything that would \
             reach the tracked file"
    );
    let purged = purge_terminal_worktree_caches(&found);
    assert!(purged.errors.is_empty(), "{:?}", purged.errors);
    assert!(!root.join("dist").exists());
    assert_eq!(
        std::fs::read_to_string(root.join("node_modules/fixture/tracked.js")).unwrap(),
        "tracked on purpose\n"
    );
    assert!(root
        .join("node_modules/pkg/node_modules/dep/out.bin")
        .is_file());
    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[test]
fn build_output_discovery_keeps_shared_output_and_refuses_linked_ancestors() {
    let root = build_output_repo("build-output-symlink", 0, "target/\ndist/\n");
    let shared = unique_tmp("build-output-symlink-shared");
    write_output(&shared, "target");
    std::os::unix::fs::symlink(shared.join("target"), root.join("target")).unwrap();
    write_output(&root, "web/dist");
    let found = terminal_cache_directories_at(&root.to_string_lossy());
    assert_eq!(
        found
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        ["target", "web/dist"],
        "build-output links are selected without selecting their destinations"
    );
    // Between selection and deletion, a path component is replaced by a symlink to shared
    // storage; the purge must refuse to delete through it and report an error instead.
    write_output(&shared, "web/dist");
    std::fs::remove_dir_all(root.join("web")).unwrap();
    std::os::unix::fs::symlink(shared.join("web"), root.join("web")).unwrap();
    let purged = purge_terminal_worktree_caches(&found);
    // Only the `target` link goes (not its destination); its byte count is volume-wide noise.
    assert!(purged.deletions.iter().map(|d| d.0.as_str()).eq(["target"]));
    assert!(!purged.errors.is_empty());
    assert_eq!(
        root.join("target").symlink_metadata().unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );
    assert!(shared.join("web/dist/out.bin").is_file());
    assert!(shared.join("target/out.bin").is_file());
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&shared);
}

#[test]
fn build_output_discovery_keeps_reports_and_ignored_files_that_are_not_build_output() {
    let root = build_output_repo(
        "build-output-reports",
        0,
        ".cortexkit/\n.env\nlocal/\n*.log\ntarget/\nnode_modules/\n",
    );
    write_output(&root, ".cortexkit/prefrontal/reports");
    write_output(&root, ".cortexkit/node_modules");
    write_output(&root, "local/settings");
    std::fs::write(root.join(".env"), "SECRET=1\n").unwrap();
    std::fs::write(root.join("debug.log"), "log\n").unwrap();
    write_output(&root, "target/debug");
    write_output(&root, "node_modules/pkg");
    let found = terminal_cache_directories_at(&root.to_string_lossy());
    assert_eq!(
        found
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        ["node_modules", "target"]
    );
    let purged = purge_terminal_worktree_caches(&found);
    assert!(purged.errors.is_empty(), "{:?}", purged.errors);
    assert!(!root.join("target").exists() && !root.join("node_modules").exists());
    for kept in [
        ".cortexkit/prefrontal/reports/out.bin",
        ".cortexkit/node_modules/out.bin",
        "local/settings/out.bin",
        ".env",
        "debug.log",
    ] {
        assert!(root.join(kept).is_file(), "{kept} is not build output");
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn build_output_cleanup_config_reads_only_the_off_switch() {
    let defaults = WorktreesConfig::from_json(None).build_output_cleanup;
    assert_eq!(defaults, BuildOutputCleanupConfig::default());
    assert!(defaults.enabled);
    assert_eq!(
        (defaults.max_checkouts_per_pass, defaults.pass_budget_ms),
        (8, 20_000)
    );
    // The pass limits are fixed values now; a stored row that still names
    // them keeps the defaults.
    let cfg = WorktreesConfig::from_json(Some(&serde_json::json!({
        "cleanup": { "build_output": { "enabled": false, "max_checkouts_per_pass": 3, "pass_budget_ms": 5000 } }
    })));
    assert_eq!(
        cfg.build_output_cleanup,
        BuildOutputCleanupConfig {
            enabled: false,
            ..BuildOutputCleanupConfig::default()
        }
    );
}

fn identity_free_worktree_fixture() -> (tempfile::TempDir, TaskWorktree) {
    worktree_fixture(|_| {})
}

fn owner_worktree_fixture() -> (tempfile::TempDir, TaskWorktree) {
    worktree_fixture(configure_fixture_owner)
}

fn worktree_fixture(configure: impl FnOnce(&Path)) -> (tempfile::TempDir, TaskWorktree) {
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    fixture_git(&repo, &["init", "-q", "-b", "main"]);
    fixture_git(&repo, &["config", "--local", "core.autocrlf", "false"]);
    fixture_commit(&repo, "README.md", "base\n");
    // Seed commits use per-command fixture identity, never repository config.
    configure(&repo);
    let config = WorktreesConfig {
        root: Some(
            scratch
                .path()
                .join("worktrees")
                .to_string_lossy()
                .into_owned(),
        ),
        hydrate_enabled: false,
        ..Default::default()
    };
    let worktree =
        create_task_worktree(&config, "bg_identity", "preserve", &repo.to_string_lossy())
            .unwrap()
            .unwrap();
    assert_eq!(
        std::fs::read(Path::new(&worktree.path).join("README.md")).unwrap(),
        b"base\n"
    );
    assert_eq!(git(&worktree.path, &["status", "--porcelain"]).unwrap(), "");
    (scratch, worktree)
}

fn assert_repository_commit_identity(repo: &str, tip: &str) {
    assert_eq!(
            git(repo, &["show", "-s", "--format=%an <%ae>%n%cn <%ce>", tip]).unwrap(),
            "Repository Owner <owner@example.com>\nRepository Owner <owner@example.com>",
            "automatic commits must use the checkout's configured identity for both author and committer",
        );
}

#[test]
fn preservation_commits_copy_worker_coauthors_without_hooks() {
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;

    if !isolated_git_identity_process(
        "worktree::tests::preservation_commits_copy_worker_coauthors_without_hooks",
    ) {
        return;
    }
    let coauthors = "Co-authored-by: alfonso-aft <289616620+alfonso-aft@users.noreply.github.com>\nCo-authored-by: Partner <partner@example.invalid>";
    for mode in ["reclaim", "retry", "cancel", "retry_moved"] {
        let (_scratch, worktree) = identity_free_worktree_fixture();
        configure_fixture_owner(Path::new(&worktree.repo_root));
        let path = Path::new(&worktree.path);
        fixture_git(
            path,
            &[
                "commit",
                "--allow-empty",
                "-m",
                &format!("worker change\n\n{coauthors}"),
            ],
        );
        let worker_trailers = fixture_git(
            path,
            &[
                "show",
                "-s",
                "--format=%(trailers:key=Co-authored-by)",
                "HEAD",
            ],
        );
        assert_eq!(worker_trailers, coauthors);
        if mode == "retry_moved" {
            let worker = fixture_git(path, &["rev-parse", "HEAD"]);
            let tree = fixture_git(path, &["rev-parse", "HEAD^{tree}"]);
            let external = fixture_git(
                path,
                &["commit-tree", &tree, "-p", &worker, "-m", "owner progress"],
            );
            fixture_git(
                Path::new(&worktree.repo_root),
                &[
                    "update-ref",
                    &format!("refs/heads/{}", worktree.branch),
                    &external,
                    &worker,
                ],
            );
        }
        let hooks = Path::new(&worktree.repo_root).join("hooks");
        std::fs::create_dir(&hooks).unwrap();
        let hook = hooks.join("prepare-commit-msg");
        std::fs::write(&hook, "#!/bin/sh\ntouch \"$0.ran\"\nexit 1\n").unwrap();
        #[cfg(unix)] // Git for Windows runs hooks without a Unix executable mode bit.
        std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();
        fixture_git(
            path,
            &[
                "config",
                "core.hooksPath",
                &prefrontal_process::git_path_str(hooks.to_str().unwrap()),
            ],
        );
        std::fs::write(path.join("dirty.txt"), "preserved work\n").unwrap();
        let tip = match mode {
            "reclaim" => match commit_worktree_changes_with_base(
                &worktree.path,
                "bg_identity",
                Some(&worktree.base_sha),
            ) {
                WipCommitOutcome::Committed(tip) => tip,
                outcome => panic!("preservation failed: {outcome:?}"),
            },
            "retry" | "retry_moved" => {
                preserve_retry_tip(
                    &worktree,
                    "bg_identity",
                    &worktree.repo_root,
                    &RetryPreservationControl::new(),
                )
                .unwrap()
                .tip
            }
            "cancel" => {
                preserve_cancelled_worktree(
                    &worktree,
                    "bg_identity",
                    &RetryPreservationControl::new(),
                )
                .unwrap()
                .tip
            }
            _ => unreachable!(),
        };
        assert_eq!(
            fixture_git(
                path,
                &[
                    "show",
                    "-s",
                    "--format=%(trailers:key=Co-authored-by)",
                    &tip
                ],
            ),
            worker_trailers,
            "{mode} must keep the worker's exact coauthor trailers",
        );
        assert!(!hooks.join("prepare-commit-msg.ran").exists());
        assert_eq!(
            fixture_git(
                path,
                &[
                    "show",
                    "-s",
                    "--format=%(trailers:key=Alfonso-Preserved,valueonly)",
                    &tip,
                ],
            ),
            if mode == "retry_moved" { "retry" } else { mode },
        );
    }
}

#[test]
fn worker_coauthors_stop_at_base_and_newest_worker_commit() {
    let (_scratch, worktree) = identity_free_worktree_fixture();
    let path = Path::new(&worktree.path);
    let coauthors = "Co-authored-by: Older <older@example.invalid>";
    fixture_git(
        path,
        &[
            "commit",
            "--allow-empty",
            "-m",
            &format!("worker\n\n{coauthors}"),
        ],
    );
    let worker = fixture_git(path, &["rev-parse", "HEAD"]);
    assert!(worker_commit_coauthors(&worktree.path, Some(&worker), &worker).is_empty());
    assert!(worker_commit_coauthors(&worktree.path, None, &worker).is_empty());
    fixture_git(
        path,
        &[
            "commit",
            "--allow-empty",
            "-m",
            "newest worker has no trailer",
        ],
    );
    let newest = fixture_git(path, &["rev-parse", "HEAD"]);
    assert!(worker_commit_coauthors(&worktree.path, Some(&worktree.base_sha), &newest).is_empty());
    fixture_git(
        path,
        &[
            "commit",
            "--allow-empty",
            "-m",
            &format!(
                "{}\n\nAlfonso-Preserved: retry\n{coauthors}",
                RECLAIM_AUTOCOMMIT_SUBJECT
            ),
        ],
    );
    let preserved = fixture_git(path, &["rev-parse", "HEAD"]);
    assert!(
        worker_commit_coauthors(&worktree.path, Some(&worktree.base_sha), &preserved).is_empty()
    );
    assert_eq!(
        worker_commit_coauthors(&worktree.path, Some(&worktree.base_sha), &worker),
        coauthors,
    );
}

#[test]
fn reclaim_wip_commit_uses_repository_identity() {
    if !isolated_git_identity_process(
        "worktree::tests::reclaim_wip_commit_uses_repository_identity",
    ) {
        return;
    }
    let (_scratch, worktree) = owner_worktree_fixture();
    let config_path = Path::new(&worktree.repo_root).join(".git/config");
    let config_before = std::fs::read(&config_path).unwrap();
    std::fs::write(
        Path::new(&worktree.path).join("dirty.txt"),
        "preserved work\n",
    )
    .unwrap();
    let outcome = commit_worktree_changes(&worktree.path, "bg_identity");
    let WipCommitOutcome::Committed(tip) = outcome else {
        panic!("preservation must use the repository identity: {outcome:?}");
    };
    assert_repository_commit_identity(&worktree.repo_root, &tip);
    let message = git(&worktree.path, &["show", "-s", "--format=%B", &tip]).unwrap();
    assert!(message.starts_with(
        "Preserve uncommitted changes from an interrupted run\n\nTask: bg_identity\n"
    ));
    assert!(message.contains("These changes were saved automatically and have not been reviewed."));
    assert_eq!(
        git(
            &worktree.path,
            &[
                "show",
                "-s",
                "--format=%(trailers:key=Alfonso-Preserved,valueonly)",
                &tip
            ]
        )
        .unwrap(),
        "reclaim"
    );
    assert_eq!(
        git(&worktree.path, &["show", "HEAD:dirty.txt"]).unwrap(),
        "preserved work"
    );
    assert_eq!(
        git(&worktree.path, &["rev-parse", "HEAD^"]).unwrap(),
        worktree.base_sha
    );
    preserve_reclaimed_delivery(&worktree.repo_root, "bg_identity", &tip).unwrap();
    assert_eq!(
        repository_ref_sha(&worktree.repo_root, &reclaimed_delivery_ref("bg_identity")).unwrap(),
        tip
    );
    assert_eq!(
        std::fs::read(config_path).unwrap(),
        config_before,
        "preservation must not write Git config"
    );
}

fn retry_branch_repair_fixture() -> (tempfile::TempDir, TaskWorktree, String, String) {
    let (scratch, previous) = identity_free_worktree_fixture();
    let path = Path::new(&previous.path);
    let base = fixture_git(path, &["rev-parse", "HEAD"]);
    fixture_git(path, &["checkout", "-b", "repair"]);
    let tip = fixture_commit(path, "README.md", "committed recovery\n");
    (scratch, previous, base, tip)
}

fn reattach_fixture_retry_branch(previous: &TaskWorktree) -> Result<Option<String>, String> {
    let control = RetryPreservationControl::new();
    let runner = RetryGit {
        control: &control,
        scratch: None,
        objects: None,
        index_lock: None,
    };
    reattach_retry_branch(&runner, previous, "bg_branch_repair")
}

#[test]
fn retry_branch_repair_fast_forwards_and_preserves_uncommitted_changes() {
    let (_scratch, previous, base, tip) = retry_branch_repair_fixture();
    let path = Path::new(&previous.path);
    let repo = Path::new(&previous.repo_root);
    let config = std::fs::read(repo.join(".git/config")).unwrap();
    std::fs::write(path.join("README.md"), "staged recovery\n").unwrap();
    fixture_git(path, &["add", "README.md"]);
    std::fs::write(path.join("README.md"), "unstaged recovery\n").unwrap();
    std::fs::write(path.join("pending.txt"), "untracked recovery\n").unwrap();
    let status = fixture_git(path, &["status", "--porcelain"]);

    reattach_fixture_retry_branch(&previous).unwrap();

    assert_eq!(fixture_git(path, &["rev-parse", "HEAD"]), tip);
    assert_eq!(fixture_git(path, &["rev-parse", &previous.branch]), tip);
    assert_eq!(
        fixture_git(path, &["symbolic-ref", "HEAD"]),
        format!("refs/heads/{}", previous.branch)
    );
    assert_eq!(fixture_git(path, &["status", "--porcelain"]), status);
    assert_eq!(
        fixture_git(path, &["show", ":README.md"]),
        "staged recovery"
    );
    assert_eq!(
        std::fs::read_to_string(path.join("README.md")).unwrap(),
        "unstaged recovery\n"
    );
    assert_eq!(
        std::fs::read_to_string(path.join("pending.txt")).unwrap(),
        "untracked recovery\n"
    );
    assert_eq!(fixture_git(path, &["rev-parse", "repair"]), tip);
    assert_eq!(fixture_git(repo, &["rev-parse", "HEAD"]), base);
    assert!(fixture_git(repo, &["status", "--porcelain"]).is_empty());
    assert_eq!(std::fs::read(repo.join(".git/config")).unwrap(), config);
}

#[test]
fn retry_branch_repair_refuses_diverged_local_branch() {
    let (_scratch, previous, _, tip) = retry_branch_repair_fixture();
    let path = Path::new(&previous.path);
    fixture_git(path, &["checkout", &previous.branch]);
    let divergent = fixture_commit(path, "README.md", "divergent task work\n");
    fixture_git(path, &["checkout", "repair"]);
    std::fs::write(path.join("README.md"), "unsaved recovery\n").unwrap();

    assert_eq!(
        reattach_fixture_retry_branch(&previous).unwrap_err(),
        format!(
            "previous worktree is on refs/heads/repair, not its recorded task branch refs/heads/{}",
            previous.branch
        )
    );

    assert_eq!(
        fixture_git(path, &["rev-parse", &previous.branch]),
        divergent
    );
    assert_eq!(fixture_git(path, &["rev-parse", "HEAD"]), tip);
    assert_eq!(
        fixture_git(path, &["symbolic-ref", "HEAD"]),
        "refs/heads/repair"
    );
    assert_eq!(
        std::fs::read_to_string(path.join("README.md")).unwrap(),
        "unsaved recovery\n"
    );
}

#[test]
fn retry_branch_repair_refuses_diverged_detached_head() {
    let (_scratch, previous, _, tip) = retry_branch_repair_fixture();
    let path = Path::new(&previous.path);
    fixture_git(path, &["checkout", &previous.branch]);
    let divergent = fixture_commit(path, "README.md", "divergent task work\n");
    fixture_git(path, &["checkout", "--detach", &tip]);
    std::fs::write(path.join("README.md"), "unsaved detached recovery\n").unwrap();

    let error = reattach_fixture_retry_branch(&previous).unwrap_err();
    assert!(
        error.starts_with("retry_detached_head_not_fast_forward:"),
        "{error}"
    );

    assert_eq!(
        fixture_git(path, &["rev-parse", &previous.branch]),
        divergent
    );
    assert_eq!(fixture_git(path, &["rev-parse", "HEAD"]), tip);
    assert_eq!(
        fixture_git(path, &["rev-parse", "--abbrev-ref", "HEAD"]),
        "HEAD"
    );
    assert_eq!(
        std::fs::read_to_string(path.join("README.md")).unwrap(),
        "unsaved detached recovery\n"
    );
    let retained = format!(
        "{}-detached-{tip}",
        reclaimed_delivery_ref("bg_branch_repair")
    );
    assert_eq!(fixture_git(path, &["rev-parse", &retained]), tip);
}

#[test]
fn retry_branch_repair_never_moves_a_branch_in_the_primary_checkout() {
    let (_scratch, mut previous, base, tip) = retry_branch_repair_fixture();
    previous.branch = "main".into();
    let path = Path::new(&previous.path);
    let repo = Path::new(&previous.repo_root);
    let config = std::fs::read(repo.join(".git/config")).unwrap();
    std::fs::write(path.join("README.md"), "unsaved recovery\n").unwrap();

    assert_eq!(
        reattach_fixture_retry_branch(&previous).unwrap_err(),
        "previous worktree is on refs/heads/repair, not its recorded task branch refs/heads/main"
    );

    assert_eq!(fixture_git(repo, &["rev-parse", "HEAD"]), base);
    assert!(fixture_git(repo, &["status", "--porcelain"]).is_empty());
    assert_eq!(fixture_git(path, &["rev-parse", "HEAD"]), tip);
    assert_eq!(
        fixture_git(path, &["symbolic-ref", "HEAD"]),
        "refs/heads/repair"
    );
    assert_eq!(
        std::fs::read_to_string(path.join("README.md")).unwrap(),
        "unsaved recovery\n"
    );
    assert_eq!(std::fs::read(repo.join(".git/config")).unwrap(), config);
}

#[test]
fn retry_branch_repair_failed_checkout_leaves_branch_and_edits_unchanged() {
    let (_scratch, previous, base, tip) = retry_branch_repair_fixture();
    let path = Path::new(&previous.path);
    std::fs::write(path.join("README.md"), "unsaved recovery\n").unwrap();
    let lock = PathBuf::from(fixture_git(
        path,
        &[
            "rev-parse",
            "--path-format=absolute",
            "--git-path",
            "index.lock",
        ],
    ));
    std::fs::write(&lock, "another index writer\n").unwrap();

    assert_eq!(
        reattach_fixture_retry_branch(&previous).unwrap_err(),
        format!(
            "previous worktree is on refs/heads/repair, not its recorded task branch refs/heads/{}",
            previous.branch
        )
    );

    assert_eq!(fixture_git(path, &["rev-parse", &previous.branch]), base);
    assert_eq!(fixture_git(path, &["rev-parse", "HEAD"]), tip);
    assert_eq!(
        fixture_git(path, &["symbolic-ref", "HEAD"]),
        "refs/heads/repair"
    );
    assert_eq!(
        std::fs::read_to_string(path.join("README.md")).unwrap(),
        "unsaved recovery\n"
    );
    assert_eq!(
        std::fs::read_to_string(&lock).unwrap(),
        "another index writer\n"
    );
}

#[test]
fn retry_tip_uses_repository_identity() {
    if !isolated_git_identity_process("worktree::tests::retry_tip_uses_repository_identity") {
        return;
    }
    let (_scratch, worktree) = owner_worktree_fixture();
    std::fs::write(
        Path::new(&worktree.path).join("dirty.txt"),
        "carry this work\n",
    )
    .unwrap();
    let tip = preserve_retry_tip(
        &worktree,
        "bg_identity",
        &worktree.repo_root,
        &RetryPreservationControl::new(),
    )
    .unwrap()
    .tip;
    assert_repository_commit_identity(&worktree.repo_root, &tip);
    assert!(git(&worktree.repo_root, &["show", "-s", "--format=%B", &tip]).unwrap().contains("Task: bg_identity\n\nThese changes were saved automatically and have not been reviewed."));
    assert_eq!(
        git(
            &worktree.repo_root,
            &[
                "show",
                "-s",
                "--format=%(trailers:key=Alfonso-Preserved,valueonly)",
                &tip
            ]
        )
        .unwrap(),
        "retry"
    );
    assert_eq!(
        git(&worktree.repo_root, &["show", &format!("{tip}:dirty.txt")]).unwrap(),
        "carry this work"
    );
    assert_eq!(
        repository_ref_sha(&worktree.repo_root, &reclaimed_delivery_ref("bg_identity")).unwrap(),
        tip
    );
}

#[test]
fn retry_preservation_tip_unchanged_carries_as_today() {
    if !isolated_git_identity_process(
        "worktree::tests::retry_preservation_tip_unchanged_carries_as_today",
    ) {
        return;
    }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    configure_fixture_owner(Path::new(&worktree.repo_root));
    std::fs::write(
        Path::new(&worktree.path).join("dirty.txt"),
        "uncommitted work\n",
    )
    .unwrap();

    let preserved = preserve_retry_tip(
        &worktree,
        "bg_unchanged",
        &worktree.repo_root,
        &RetryPreservationControl::new(),
    )
    .unwrap();

    let branch_head = git(&worktree.repo_root, &["rev-parse", &worktree.branch]).unwrap();
    assert_eq!(preserved.tip, branch_head);
    assert_eq!(
        git(
            &worktree.repo_root,
            &["show", &format!("{}:dirty.txt", preserved.tip)]
        )
        .unwrap(),
        "uncommitted work"
    );
    let reclaimed =
        repository_ref_sha(&worktree.repo_root, &reclaimed_delivery_ref("bg_unchanged")).unwrap();
    assert_eq!(reclaimed, preserved.tip);
}

#[test]
fn retry_preservation_tip_moved_disjoint_change_keeps_both() {
    if !isolated_git_identity_process(
        "worktree::tests::retry_preservation_tip_moved_disjoint_change_keeps_both",
    ) {
        return;
    }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    configure_fixture_owner(Path::new(&worktree.repo_root));
    std::fs::write(
        Path::new(&worktree.path).join("dirty.txt"),
        "uncommitted work from old worktree\n",
    )
    .unwrap();

    // Create a newer commit on task branch from outside (disjoint change)
    let parent = git(&worktree.repo_root, &["rev-parse", &worktree.branch]).unwrap();
    std::fs::write(
        Path::new(&worktree.repo_root).join("disjoint.txt"),
        "newer commit on branch\n",
    )
    .unwrap();
    git(&worktree.repo_root, &["add", "disjoint.txt"]).unwrap();
    let tree = git(&worktree.repo_root, &["write-tree"]).unwrap();
    let new_commit = git(
        &worktree.repo_root,
        &[
            "commit-tree",
            &tree,
            "-p",
            &parent,
            "-m",
            "newer disjoint commit",
        ],
    )
    .unwrap();
    git(
        &worktree.repo_root,
        &[
            "update-ref",
            &format!("refs/heads/{}", worktree.branch),
            &new_commit,
        ],
    )
    .unwrap();

    let preserved = preserve_retry_tip(
        &worktree,
        "bg_disjoint",
        &worktree.repo_root,
        &RetryPreservationControl::new(),
    )
    .unwrap();

    // Both kept: preserved.tip contains both dirty.txt and disjoint.txt
    assert_eq!(
        git(
            &worktree.repo_root,
            &["show", &format!("{}:dirty.txt", preserved.tip)]
        )
        .unwrap(),
        "uncommitted work from old worktree"
    );
    assert_eq!(
        git(
            &worktree.repo_root,
            &["show", &format!("{}:disjoint.txt", preserved.tip)]
        )
        .unwrap(),
        "newer commit on branch"
    );
    let branch_head = git(&worktree.repo_root, &["rev-parse", &worktree.branch]).unwrap();
    assert_eq!(preserved.tip, branch_head);
    let reclaimed =
        repository_ref_sha(&worktree.repo_root, &reclaimed_delivery_ref("bg_disjoint")).unwrap();
    assert_eq!(reclaimed, preserved.tip);
}

#[test]
fn retry_preservation_tip_moved_same_file_newer_tip_wins_preserved_on_ref() {
    if !isolated_git_identity_process(
        "worktree::tests::retry_preservation_tip_moved_same_file_newer_tip_wins_preserved_on_ref",
    ) {
        return;
    }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    configure_fixture_owner(Path::new(&worktree.repo_root));
    // Stale uncommitted edit in old worktree
    std::fs::write(
        Path::new(&worktree.path).join("shared.txt"),
        "stale worker content with bug\n",
    )
    .unwrap();

    // Newer commit on task branch touching the same file (e.g. fix by owner)
    let parent = git(&worktree.repo_root, &["rev-parse", &worktree.branch]).unwrap();
    std::fs::write(
        Path::new(&worktree.repo_root).join("shared.txt"),
        "newer fix by owner\n",
    )
    .unwrap();
    git(&worktree.repo_root, &["add", "shared.txt"]).unwrap();
    let tree = git(&worktree.repo_root, &["write-tree"]).unwrap();
    let new_commit = git(
        &worktree.repo_root,
        &[
            "commit-tree",
            &tree,
            "-p",
            &parent,
            "-m",
            "newer fix by owner",
        ],
    )
    .unwrap();
    git(
        &worktree.repo_root,
        &[
            "update-ref",
            &format!("refs/heads/{}", worktree.branch),
            &new_commit,
        ],
    )
    .unwrap();

    let preserved = preserve_retry_tip(
        &worktree,
        "bg_same_file",
        &worktree.repo_root,
        &RetryPreservationControl::new(),
    )
    .unwrap();

    // The newer tip wins: retry starts from new_commit
    assert_eq!(preserved.tip, new_commit);
    let branch_head = git(&worktree.repo_root, &["rev-parse", &worktree.branch]).unwrap();
    assert_eq!(branch_head, new_commit);
    assert_eq!(
        git(
            &worktree.repo_root,
            &["show", &format!("{}:shared.txt", preserved.tip)]
        )
        .unwrap(),
        "newer fix by owner"
    );

    // The preserved copy sits on the ref:
    let reclaimed =
        repository_ref_sha(&worktree.repo_root, &reclaimed_delivery_ref("bg_same_file")).unwrap();
    assert_ne!(reclaimed, new_commit);
    assert_eq!(
        git(
            &worktree.repo_root,
            &["show", &format!("{reclaimed}:shared.txt")]
        )
        .unwrap(),
        "stale worker content with bug"
    );

    // The notice names the file and the ref:
    assert!(
        preserved.skipped_report.contains("shared.txt"),
        "notice must name the conflicting file: {}",
        preserved.skipped_report
    );
    assert!(
        preserved
            .skipped_report
            .contains(&reclaimed_delivery_ref("bg_same_file")),
        "notice must name the reclaimed ref: {}",
        preserved.skipped_report
    );
}

#[test]
fn retry_preservation_tip_moved_partial_overlap_carries_disjoint_and_holds_back_overlapping() {
    if !isolated_git_identity_process(
            "worktree::tests::retry_preservation_tip_moved_partial_overlap_carries_disjoint_and_holds_back_overlapping",
        ) {
            return;
        }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    configure_fixture_owner(Path::new(&worktree.repo_root));
    // Stale uncommitted edit to shared.txt and good uncommitted edit to disjoint.txt in old worktree
    std::fs::write(
        Path::new(&worktree.path).join("shared.txt"),
        "stale worker content with bug\n",
    )
    .unwrap();
    std::fs::write(
        Path::new(&worktree.path).join("disjoint.txt"),
        "good worker uncommitted work\n",
    )
    .unwrap();

    // Newer commit on task branch touching only shared.txt
    let parent = git(&worktree.repo_root, &["rev-parse", &worktree.branch]).unwrap();
    std::fs::write(
        Path::new(&worktree.repo_root).join("shared.txt"),
        "newer fix by owner\n",
    )
    .unwrap();
    git(&worktree.repo_root, &["add", "shared.txt"]).unwrap();
    let tree = git(&worktree.repo_root, &["write-tree"]).unwrap();
    let new_commit = git(
        &worktree.repo_root,
        &[
            "commit-tree",
            &tree,
            "-p",
            &parent,
            "-m",
            "newer fix by owner",
        ],
    )
    .unwrap();
    git(
        &worktree.repo_root,
        &[
            "update-ref",
            &format!("refs/heads/{}", worktree.branch),
            &new_commit,
        ],
    )
    .unwrap();

    let preserved = preserve_retry_tip(
        &worktree,
        "bg_partial",
        &worktree.repo_root,
        &RetryPreservationControl::new(),
    )
    .unwrap();

    // The disjoint file was carried onto the new tip:
    assert_eq!(
        git(
            &worktree.repo_root,
            &["show", &format!("{}:disjoint.txt", preserved.tip)]
        )
        .unwrap(),
        "good worker uncommitted work"
    );
    // The newer tip won on shared.txt:
    assert_eq!(
        git(
            &worktree.repo_root,
            &["show", &format!("{}:shared.txt", preserved.tip)]
        )
        .unwrap(),
        "newer fix by owner"
    );
    let branch_head = git(&worktree.repo_root, &["rev-parse", &worktree.branch]).unwrap();
    assert_eq!(branch_head, preserved.tip);

    // The full preserved copy sits on the reclaimed ref:
    let reclaimed =
        repository_ref_sha(&worktree.repo_root, &reclaimed_delivery_ref("bg_partial")).unwrap();
    assert_ne!(reclaimed, preserved.tip);
    assert_eq!(
        git(
            &worktree.repo_root,
            &["show", &format!("{reclaimed}:shared.txt")]
        )
        .unwrap(),
        "stale worker content with bug"
    );
    assert_eq!(
        git(
            &worktree.repo_root,
            &["show", &format!("{reclaimed}:disjoint.txt")]
        )
        .unwrap(),
        "good worker uncommitted work"
    );

    // Carried status is HeldBack naming shared.txt:
    match &preserved.carried {
        Carried::HeldBack { files, .. } => {
            assert!(files.contains(&"shared.txt".to_string()));
        }
        Carried::All => panic!("expected Carried::HeldBack for partial overlap"),
    }
    assert!(preserved.skipped_report.contains("shared.txt"));
    assert!(preserved
        .skipped_report
        .contains(&reclaimed_delivery_ref("bg_partial")));
}

#[test]
fn retry_preservation_tip_moved_merge_tree_conflict_notice_reports_held_back() {
    if !isolated_git_identity_process(
            "worktree::tests::retry_preservation_tip_moved_merge_tree_conflict_notice_reports_held_back",
        ) {
            return;
        }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    configure_fixture_owner(Path::new(&worktree.repo_root));
    // Old worktree creates a regular file named "conflict_dir"
    std::fs::write(
        Path::new(&worktree.path).join("conflict_dir"),
        "file in worker\n",
    )
    .unwrap();

    // Newer commit on branch creates a directory "conflict_dir/sub.txt" (file/dir merge-tree conflict with disjoint diff paths)
    let parent = git(&worktree.repo_root, &["rev-parse", &worktree.branch]).unwrap();
    let sub_dir = Path::new(&worktree.repo_root).join("conflict_dir");
    std::fs::create_dir_all(&sub_dir).unwrap();
    std::fs::write(sub_dir.join("sub.txt"), "sub file in branch\n").unwrap();
    git(&worktree.repo_root, &["add", "conflict_dir/sub.txt"]).unwrap();
    let tree = git(&worktree.repo_root, &["write-tree"]).unwrap();
    let new_commit = git(
        &worktree.repo_root,
        &[
            "commit-tree",
            &tree,
            "-p",
            &parent,
            "-m",
            "create directory on branch",
        ],
    )
    .unwrap();
    git(
        &worktree.repo_root,
        &[
            "update-ref",
            &format!("refs/heads/{}", worktree.branch),
            &new_commit,
        ],
    )
    .unwrap();

    let preserved = preserve_retry_tip(
        &worktree,
        "bg_tree_conflict",
        &worktree.repo_root,
        &RetryPreservationControl::new(),
    )
    .unwrap();

    // Preserved tip is the branch tip because merge-tree failed
    assert_eq!(preserved.tip, new_commit);
    let branch_head = git(&worktree.repo_root, &["rev-parse", &worktree.branch]).unwrap();
    assert_eq!(branch_head, new_commit);

    // Carried status is HeldBack:
    match &preserved.carried {
        Carried::HeldBack { reason, .. } => {
            assert!(reason.contains("could not be cleanly merged"));
        }
        Carried::All => panic!("expected Carried::HeldBack on merge-tree conflict"),
    }
    let reclaimed = repository_ref_sha(
        &worktree.repo_root,
        &reclaimed_delivery_ref("bg_tree_conflict"),
    )
    .unwrap();
    assert_ne!(reclaimed, new_commit);
    assert!(preserved
        .skipped_report
        .contains("could not be cleanly merged"));
    assert!(preserved
        .skipped_report
        .contains(&reclaimed_delivery_ref("bg_tree_conflict")));
}

const FALLBACK_AUTHOR: &str =
    "Alfonso worker <worker@alfonso.invalid>\nAlfonso worker <worker@alfonso.invalid>";

fn commit_author(repo: &str, tip: &str) -> String {
    git(repo, &["show", "-s", "--format=%an <%ae>%n%cn <%ce>", tip]).unwrap()
}

/// What the worker runs itself, without any help from the caller's environment.
fn commit_by_hand(worktree: &TaskWorktree) {
    let mut command = Command::new("git");
    clear_git_identity_environment(&mut command);
    let output = command
        .current_dir(&worktree.path)
        .args(["commit", "-q", "--allow-empty", "-m", "by hand"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
}

#[test]
fn a_worker_commits_where_git_has_no_identity() {
    if !isolated_git_identity_process("worktree::tests::a_worker_commits_where_git_has_no_identity")
    {
        return;
    }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    let shared = Path::new(&worktree.repo_root).join(".git/config");
    commit_by_hand(&worktree);
    assert_eq!(commit_author(&worktree.path, "HEAD"), FALLBACK_AUTHOR);
    assert!(!std::fs::read_to_string(&shared)
        .unwrap()
        .contains("Alfonso"));

    // Whoever has told Git a name is named, also in a checkout made afterwards.
    configure_fixture_owner(Path::new(&worktree.repo_root));
    let config = WorktreesConfig {
        root: Some(format!("{}-more", worktree.path)),
        hydrate_enabled: false,
        ..Default::default()
    };
    let named = create_task_worktree(&config, "bg_named", "named", &worktree.repo_root)
        .unwrap()
        .unwrap();
    commit_by_hand(&named);
    assert_repository_commit_identity(&named.path, "HEAD");
    // An older checkout takes the name over when it is prepared again.
    ensure_registered_push_protection(&worktree.repo_root, &worktree.path, None).unwrap();
    commit_by_hand(&worktree);
    assert_repository_commit_identity(&worktree.path, "HEAD");
}

#[test]
fn a_worker_takes_the_whole_name_that_git_has_only_in_the_projects_folder() {
    if !isolated_git_identity_process(
        "worktree::tests::a_worker_takes_the_whole_name_that_git_has_only_in_the_projects_folder",
    ) {
        return;
    }
    let (_scratch, worktree) = worktree_fixture(|repo| {
        configure_fixture_owner(repo);
        // The condition names the project's Git folder, not the ones of its checkouts.
        // Those are left with a name without an address.
        let gitdir = platform::fixture_git_config_path(&repo.join(".git").canonicalize().unwrap());
        std::fs::write(
            PathBuf::from(std::env::var_os("HOME").unwrap()).join(".gitconfig"),
            format!(
                "[user]\nname = Somebody Else\n[includeIf \"gitdir:{gitdir}\"]\npath = owner.conf\n"
            ),
        )
        .unwrap();
    });
    commit_by_hand(&worktree);
    assert_repository_commit_identity(&worktree.path, "HEAD");
    let shared = Path::new(&worktree.repo_root).join(".git/config");
    assert!(!std::fs::read_to_string(shared).unwrap().contains("Owner"));
}

#[test]
fn a_launch_says_what_a_folder_lacks_for_a_worker() {
    let folder = prefrontal_test_support::ScratchDir::new("launch-without-repository");
    let path = folder.path().to_string_lossy().into_owned();
    let config = WorktreesConfig {
        root: Some(format!("{path}/checkouts")),
        ..WorktreesConfig::default()
    };
    let plan = || {
        plan_task_worktree(&config, "bg_new", "new", &path)
            .unwrap_err()
            .to_string()
    };
    assert!(plan().contains("isn't a Git repository"), "{}", plan());
    assert!(plan().contains("`git init`"), "{}", plan());
    fixture_git(folder.path(), &["init", "-q", "-b", "main"]);
    assert!(plan().contains("has no commit yet"), "{}", plan());
    fixture_commit(folder.path(), "README.md", "first\n");
    plan_task_worktree(&config, "bg_new", "new", &path).unwrap();
}

#[test]
fn half_an_identity_is_not_completed() {
    // A person's name with an address that isn't theirs would be wrong.
    for (name, email, expected) in [
        ("", "", "Alfonso worker <worker@alfonso.invalid>"),
        ("Owner", " ", "Alfonso worker <worker@alfonso.invalid>"),
        (
            "",
            "owner@example.com",
            "Alfonso worker <worker@alfonso.invalid>",
        ),
        ("Owner", "owner@example.com", "Owner <owner@example.com>"),
    ] {
        let identity = RepositoryCommitIdentity::resolve(|key| {
            Ok(if key == "user.name" { name } else { email }.to_owned())
        })
        .unwrap();
        assert_eq!(format!("{} <{}>", identity.name, identity.email), expected);
    }
    assert!(RepositoryCommitIdentity::resolve(|_| Err("unreadable".into())).is_err());
}

#[test]
fn reclaim_saves_work_where_git_has_no_identity() {
    if !isolated_git_identity_process(
        "worktree::tests::reclaim_saves_work_where_git_has_no_identity",
    ) {
        return;
    }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    let shared = Path::new(&worktree.repo_root).join(".git/config");
    let shared_before = std::fs::read(&shared).unwrap();
    std::fs::write(
        Path::new(&worktree.path).join("dirty.txt"),
        "uncommitted work\n",
    )
    .unwrap();
    let outcome = commit_worktree_changes(&worktree.path, "bg_identity");
    let WipCommitOutcome::Committed(tip) = outcome else {
        panic!("the work must be saved: {outcome:?}");
    };
    assert_eq!(commit_author(&worktree.path, &tip), FALLBACK_AUTHOR);
    assert_eq!(
        git(&worktree.path, &["show", &format!("{tip}:dirty.txt")]).unwrap(),
        "uncommitted work"
    );
    assert_eq!(std::fs::read(&shared).unwrap(), shared_before);
}

#[test]
fn retry_tip_carries_work_where_git_has_no_identity() {
    if !isolated_git_identity_process(
        "worktree::tests::retry_tip_carries_work_where_git_has_no_identity",
    ) {
        return;
    }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    std::fs::write(
        Path::new(&worktree.path).join("dirty.txt"),
        "carry this work\n",
    )
    .unwrap();
    let tip = preserve_retry_tip(
        &worktree,
        "bg_identity",
        &worktree.repo_root,
        &RetryPreservationControl::new(),
    )
    .unwrap()
    .tip;
    assert_eq!(commit_author(&worktree.repo_root, &tip), FALLBACK_AUTHOR);
    assert_eq!(
        git(&worktree.repo_root, &["show", &format!("{tip}:dirty.txt")]).unwrap(),
        "carry this work"
    );
}

#[test]
fn provenance_receipt_uses_repository_identity() {
    if !isolated_git_identity_process(
        "worktree::tests::provenance_receipt_uses_repository_identity",
    ) {
        return;
    }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    configure_fixture_owner(Path::new(&worktree.repo_root));
    let repo = Path::new(&worktree.repo_root);
    fixture_git(repo, &["checkout", "-qb", "mason"]);
    let superseded = fixture_commit(repo, "README.md", "worker change\n");
    fixture_git(repo, &["checkout", "-q", "main"]);
    let integrated = fixture_commit(repo, "README.md", "worker change\naudited fix\n");
    let tree_before = fixture_git(repo, &["rev-parse", "HEAD^{tree}"]);
    let verified = verify_and_apply_git_effect(VerifyAndApplyGitEffectInput {
        repo_path: &worktree.repo_root,
        merged_ref: &integrated,
        expected_integration_head: &integrated,
        git_effect_policy: GitEffectPolicy::ProvenanceMerge,
        left_out: &[],
        merged_with_changes: &[],
        superseded_branch: Some("mason"),
        idempotency_key: "identity-free-provenance",
        integration_ref: None,
        delivery_tip: None,
        delivery_base: None,
    })
    .unwrap();
    assert!(verified.ancestry_merge_performed);
    let receipt = verified.git_receipt.unwrap();
    assert_repository_commit_identity(&worktree.repo_root, &receipt);
    assert_eq!(
        fixture_git(repo, &["rev-parse", "HEAD^{tree}"]),
        tree_before
    );
    assert!(is_ancestor(&worktree.repo_root, &superseded, &receipt).unwrap());
}

fn reclaim_hydration_dirt_fixture(prefix: &str) -> (PathBuf, PathBuf, PathBuf) {
    let root = unique_tmp(prefix);
    let primary = root.join("primary");
    std::fs::create_dir_all(&primary).unwrap();
    init_repo(&primary);
    std::fs::write(primary.join(".gitignore"), ".cortexkit/\n").unwrap();
    git(&primary.to_string_lossy(), &["add", ".gitignore"]).unwrap();
    fixture_git(&primary, &["commit", "-m", "ignore hydrated state"]);

    for relative in [
        ".cortexkit/prefrontal/audit/x.json",
        ".cortexkit/prefrontal/prompts/p.md",
    ] {
        let path = primary.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, format!("hydrated {relative}\n")).unwrap();
    }

    let worktree = root.join("worktree");
    git(
        &primary.to_string_lossy(),
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "alfonso/task/reclaim-hydration-fixture",
            &prefrontal_process::git_path_str(worktree.to_str().unwrap()),
            "HEAD",
        ],
    )
    .unwrap();
    for relative in [
        ".cortexkit/prefrontal/audit/x.json",
        ".cortexkit/prefrontal/prompts/p.md",
    ] {
        let destination = worktree.join(relative);
        std::fs::create_dir_all(destination.parent().unwrap()).unwrap();
        std::fs::copy(primary.join(relative), destination).unwrap();
    }
    (root, primary, worktree)
}

fn establish_prefrontal_provenance(repo: &Path) {
    let mut roots = BTreeSet::new();
    roots.insert(PARTIALLY_TRACKED_HYDRATE_DIR.to_string());
    write_hydration_manifest(
        &repo.to_string_lossy(),
        &HydrationManifest {
            version: HYDRATION_MANIFEST_VERSION,
            roots,
            files: BTreeMap::new(),
            ..Default::default()
        },
    )
    .unwrap();
}

fn remove_test_repo_with_manifest(repo: &Path) {
    remove_hydration_manifest(&repo.to_string_lossy());
    let _ = std::fs::remove_dir_all(repo);
}

fn hydrated_reclaim_fixture(prefix: &str) -> (PathBuf, PathBuf) {
    let source = unique_tmp(&format!("{prefix}-source"));
    std::fs::create_dir_all(source.join(".cortexkit/prefrontal/drafts")).unwrap();
    std::fs::write(
        source.join(".cortexkit/prefrontal/drafts/hydrated.md"),
        "copied from parent\n",
    )
    .unwrap();

    let repo = unique_tmp(prefix);
    init_repo(&repo);
    std::fs::write(repo.join(".gitignore"), ".cortexkit/prefrontal/*\n").unwrap();
    git(&repo.to_string_lossy(), &["add", ".gitignore"]).unwrap();
    fixture_git(&repo, &["commit", "-m", "ignore Alfonso state"]);
    let config = WorktreesConfig {
        hydrate_copy: vec![".cortexkit/prefrontal/drafts/hydrated.md".to_string()],
        hydrate_strategy: HydrationStrategy::Copy,
        ..Default::default()
    };
    let (hydrated, errors) =
        hydrate_worktree(&source.to_string_lossy(), &repo.to_string_lossy(), &config);
    assert_eq!(hydrated, vec![".cortexkit/prefrontal/drafts/hydrated.md"]);
    assert!(errors.is_empty(), "hydration errors: {errors:?}");
    let manifest = read_hydration_manifest(&repo.to_string_lossy()).unwrap();
    assert!(manifest.roots.contains(PARTIALLY_TRACKED_HYDRATE_DIR));
    assert!(manifest
        .files
        .contains_key(".cortexkit/prefrontal/drafts/hydrated.md"));
    (source, repo)
}

#[test]
fn retry_tip_uses_autopreserve_commit_on_surviving_branch() {
    if !isolated_git_identity_process(
        "worktree::tests::retry_tip_uses_autopreserve_commit_on_surviving_branch",
    ) {
        return;
    }
    let repo = unique_tmp("wt-retry-preserved");
    init_repo(&repo);
    configure_fixture_owner(&repo);
    let repo_path = repo.to_string_lossy().into_owned();
    let config = WorktreesConfig {
        root: Some(unique_tmp("wt-retry-trees").to_string_lossy().into_owned()),
        hydrate_enabled: false,
        ..Default::default()
    };
    let previous = create_task_worktree(&config, "bg_retry_old", "retry", &repo_path)
        .unwrap()
        .unwrap();
    std::fs::write(Path::new(&previous.path).join("dirty.txt"), "saved work\n").unwrap();
    let WipCommitOutcome::Committed(preserved) =
        commit_worktree_changes(&previous.path, "bg_retry_old")
    else {
        panic!("auto-preserve must create a commit");
    };
    git(
        &repo_path,
        &[
            "worktree",
            "remove",
            &prefrontal_process::git_path_str(&previous.path),
        ],
    )
    .unwrap();
    assert_eq!(
        preserve_retry_tip(
            &previous,
            "bg_retry_old",
            &repo_path,
            &RetryPreservationControl::new()
        )
        .unwrap()
        .tip,
        preserved
    );
    assert_eq!(
        repository_ref_sha(&repo_path, &reclaimed_delivery_ref("bg_retry_old")).unwrap(),
        preserved
    );
    let _ = std::fs::remove_dir_all(repo);
}

#[test]
fn retry_untracked_filter_rejects_database_magic_extensions_and_total_budget() {
    let root = unique_tmp("retry-database-filter");
    std::fs::create_dir_all(&root).unwrap();
    for (name, bytes) in [
        ("store.db", &b"tiny"[..]),
        ("store.sqlite3", &b"tiny"[..]),
        ("store.db-wal", &b"tiny"[..]),
        ("unknown.data", &b"SQLite format 3\0"[..]),
        ("unknown.wal-copy", &[0x37, 0x7f, 0x06, 0x82][..]),
        ("unknown.wal-copy2", &[0x37, 0x7f, 0x06, 0x83][..]),
    ] {
        let path = root.join(name);
        std::fs::write(&path, bytes).unwrap();
        assert!(
            retry_untracked_skip(&path, bytes.len() as u64, 20 * 1024 * 1024)
                .unwrap()
                .unwrap()
                .contains("SQLite"),
            "{name}"
        );
    }
    let source = root.join("source.rs");
    std::fs::write(&source, "source").unwrap();
    assert!(retry_untracked_skip(&source, 6, 6).unwrap().is_none());
    assert_eq!(
        retry_untracked_skip(&source, 6, 5).unwrap(),
        Some("over 20 MiB untracked budget")
    );
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn retry_preservation_total_budget_names_every_skipped_file() {
    if !isolated_git_identity_process(
        "worktree::tests::retry_preservation_total_budget_names_every_skipped_file",
    ) {
        return;
    }
    let repo = unique_tmp("wt-retry-total-budget");
    init_repo(&repo);
    configure_fixture_owner(&repo);
    let repo_path = repo.to_string_lossy().into_owned();
    let root = unique_tmp("wt-retry-budget-trees");
    let config = WorktreesConfig {
        root: Some(root.to_string_lossy().into_owned()),
        hydrate_enabled: false,
        ..Default::default()
    };
    let previous = create_task_worktree(&config, "bg_retry_budget", "retry", &repo_path)
        .unwrap()
        .unwrap();
    for number in 0..7 {
        std::fs::File::create(Path::new(&previous.path).join(format!("{number}.fixture")))
            .unwrap()
            .set_len(4 * 1024 * 1024)
            .unwrap();
    }
    let preserved = preserve_retry_tip(
        &previous,
        "bg_retry_budget",
        &repo_path,
        &RetryPreservationControl::new(),
    )
    .unwrap();
    let tree = git(
        &previous.path,
        &["ls-tree", "-r", "--name-only", &preserved.tip],
    )
    .unwrap();
    let message = git(
        &previous.path,
        &["show", "-s", "--format=%B", &preserved.tip],
    )
    .unwrap();
    for number in 0..5 {
        assert!(tree.contains(&format!("{number}.fixture")), "{tree}");
    }
    for number in 5..7 {
        let name = format!("{number}.fixture");
        let expected = format!("\"{name}\" (4194304 bytes; over 20 MiB untracked budget)");
        assert!(
            !tree.contains(&name),
            "budget overflow was committed: {tree}"
        );
        assert!(message.contains(&expected), "{message}");
        assert!(
            preserved.skipped_report.contains(&expected),
            "{}",
            preserved.skipped_report
        );
        assert!(Path::new(&previous.path).join(name).exists());
    }
    let _ = std::fs::remove_dir_all(root);
    let _ = std::fs::remove_dir_all(repo);
}

fn preservation_hydration_fixture(
    ignored: bool,
    count: usize,
) -> (tempfile::TempDir, TaskWorktree) {
    let (scratch, worktree) = identity_free_worktree_fixture();
    if ignored {
        fixture_commit(
            Path::new(&worktree.repo_root),
            ".gitignore",
            ".cortexkit/prefrontal/\n",
        );
        git(&worktree.path, &["merge", "--ff-only", "main"]).unwrap();
    }
    let mut paths: Vec<String> = (0..count)
        .map(|number| format!(".cortexkit/prefrontal/prompts/{number:04}.md"))
        .collect();
    paths.extend([
        ".cortexkit/prefrontal/rust-ts-parity-round3.md".into(),
        ".cortexkit/prefrontal/rust-ts-parity-round4.md".into(),
        ".cortexkit/prefrontal/prompts/frozen.db".into(),
        ".cortexkit/prefrontal/prompts/frozen-magic.data".into(),
    ]);
    for path in &paths {
        let source = Path::new(&worktree.repo_root).join(path);
        std::fs::create_dir_all(source.parent().unwrap()).unwrap();
        let bytes = if path.ends_with(".db") || path.ends_with(".data") {
            b"SQLite format 3\0".to_vec()
        } else if path.contains("rust-ts-parity") {
            vec![b'p'; RETRY_FILE_CAP as usize + 1]
        } else {
            vec![b'p'; 32 * 1024]
        };
        std::fs::write(source, bytes).unwrap();
    }
    let config = WorktreesConfig {
        hydrate_copy: paths.clone(),
        hydrate_strategy: HydrationStrategy::Copy,
        ..Default::default()
    };
    let (hydrated, errors) = hydrate_worktree_with(
        &worktree.repo_root,
        &worktree.path,
        Some(&worktree),
        &config,
        None,
        false,
        ExistingDependencies::MayReplace,
        &mut Default::default(),
    );
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(hydrated.len(), paths.len());
    let manifest = read_hydration_manifest(&worktree.path).unwrap();
    for path in &paths {
        assert!(manifest.files.contains_key(path), "{path}");
        assert!(manifest.content_digests.contains_key(path), "{path}");
    }
    // Expose the ordinary untracked route as well as the ignored route:
    // preservation must not depend on generated Git excludes being intact.
    git(
        &worktree.path,
        &["config", "--worktree", "core.excludesFile", "/dev/null"],
    )
    .unwrap();
    worktree.seal_new_git_metadata().unwrap();
    (scratch, worktree)
}

#[test]
fn preservation_hydration_thousand_unmodified_files_reclaim_without_refusal() {
    if !isolated_git_identity_process(
        "worktree::tests::preservation_hydration_thousand_unmodified_files_reclaim_without_refusal",
    ) {
        return;
    }
    for ignored in [false, true] {
        let (_scratch, worktree) = preservation_hydration_fixture(ignored, 1_000);
        configure_fixture_owner(Path::new(&worktree.repo_root));
        let head = read_worktree_head_sha(&worktree.path).unwrap();
        let outcome = commit_worktree_changes(&worktree.path, "bg_preserve");
        assert!(matches!(outcome, WipCommitOutcome::Clean), "{outcome:?}");
        assert_eq!(read_worktree_head_sha(&worktree.path).unwrap(), head);
        let removal = remove_task_worktree(&worktree, true);
        assert!(removal.removed, "{removal:?}");
        assert!(!Path::new(&worktree.path).exists());
    }
}

// Unix ctime can change when owner permissions change without touching mtime.
#[cfg(unix)]
#[test]
fn preservation_matching_size_mtime_never_hashes() {
    let (_scratch, worktree) = preservation_hydration_fixture(false, 4);
    // Change ctime without changing bytes or mtime. Inode/ctime-only checks
    // would fall back to SHA-256 after a copy or a permission update.
    use std::os::unix::fs::PermissionsExt;
    let leaf = Path::new(&worktree.path).join(".cortexkit/prefrontal/prompts/0000.md");
    std::fs::set_permissions(&leaf, std::fs::Permissions::from_mode(0o600)).unwrap();
    let control = RetryPreservationControl::new();
    let runner = RetryGit {
        control: &control,
        scratch: None,
        objects: None,
        index_lock: None,
    };
    HYDRATION_FINGERPRINT_IO.with(|io| *io.borrow_mut() = HydrationFingerprintIo::default());
    assert!(select_retry_untracked(&runner, &worktree.path)
        .unwrap()
        .is_empty());
    let io = HYDRATION_FINGERPRINT_IO.with(|io| *io.borrow());
    assert_eq!(
        io.content_reads, 0,
        "matching size and mtime must not hash: {io:?}"
    );
    assert_eq!(io.content_bytes, 0);
}

#[test]
fn preservation_enumeration_prunes_unreadable_dependency_and_build_trees() {
    let (_scratch, worktree) = preservation_hydration_fixture(true, 1);
    for root in [
        "node_modules",
        "target",
        ".cortexkit/prefrontal/evidence/node_modules",
    ] {
        let full = Path::new(&worktree.path).join(root);
        std::fs::create_dir_all(&full).unwrap();
        std::fs::write(full.join("must-not-be-read"), "disposable").unwrap();
        PRESERVATION_DENIED_DIRECTORY.with(|denied| denied.borrow_mut().push(full));
    }
    std::fs::write(
        Path::new(&worktree.path).join(".gitignore"),
        "node_modules/\ntarget/\n",
    )
    .unwrap();
    git(&worktree.path, &["add", ".gitignore"]).unwrap();
    let control = RetryPreservationControl::new();
    let runner = RetryGit {
        control: &control,
        scratch: None,
        objects: None,
        index_lock: None,
    };
    assert!(select_retry_untracked(&runner, &worktree.path)
        .unwrap()
        .is_empty());
    PRESERVATION_DENIED_DIRECTORY.with(|denied| denied.borrow_mut().clear());
    assert!(control
        .progress
        .lock()
        .unwrap()
        .skipped
        .iter()
        .any(|entry| entry.contains("not enumerated")));
}

// This fixture uses dangling Unix links; native Windows link handling is tested in hydration_fs.
#[cfg(unix)]
#[test]
fn preservation_hydrated_evidence_node_modules_links_never_follow_targets() {
    if !isolated_git_identity_process(
        "worktree::tests::preservation_hydrated_evidence_node_modules_links_never_follow_targets",
    ) {
        return;
    }
    use std::os::unix::fs::symlink;
    let (_scratch, worktree) = preservation_hydration_fixture(true, 1);
    configure_fixture_owner(Path::new(&worktree.repo_root));
    let root = Path::new(&worktree.path);
    let relative = ".cortexkit/prefrontal/research/evidence/node_modules-alias";
    std::fs::create_dir_all(root.join(".cortexkit/prefrontal/research/evidence")).unwrap();
    let link = root.join(relative);
    symlink("../../../../node_modules/nonexistent-package", &link).unwrap();
    record_hydrated_files(&worktree.path, &[relative.into()]).unwrap();
    let mut aliases = Vec::new();
    for number in 0..11 {
        let alias = format!(".cortexkit/prefrontal/research/evidence/{number}/node_modules");
        std::fs::create_dir_all(root.join(&alias).parent().unwrap()).unwrap();
        symlink("/nonexistent-dependency-tree", root.join(&alias)).unwrap();
        aliases.push(alias);
    }
    record_hydrated_files(&worktree.path, &aliases).unwrap();
    for alias in &aliases {
        std::fs::remove_file(root.join(alias)).unwrap();
        symlink("/nonexistent-dependency-tree", root.join(alias)).unwrap();
    }
    // Recreate the link to invalidate its inode identity without changing
    // its target. The dangling target cannot be read or enumerated.
    std::fs::remove_file(&link).unwrap();
    symlink("../../../../node_modules/nonexistent-package", &link).unwrap();
    let manifest = read_hydration_manifest(&worktree.path).unwrap();
    for alias in &aliases {
        assert!(
            is_unmodified_hydrated_leaf(root, alias, Some(&manifest)),
            "{alias}"
        );
    }
    assert!(is_unmodified_hydrated_leaf(root, relative, Some(&manifest)));
    HYDRATION_FINGERPRINT_IO.with(|io| *io.borrow_mut() = HydrationFingerprintIo::default());
    assert_eq!(
        commit_worktree_changes(&worktree.path, "bg_preserve"),
        WipCommitOutcome::Clean
    );
    assert_eq!(
        HYDRATION_FINGERPRINT_IO.with(|io| io.borrow().content_reads),
        0
    );
    std::fs::remove_file(&link).unwrap();
    symlink("different-target", &link).unwrap();
    assert!(!is_unmodified_hydrated_leaf(
        root,
        relative,
        Some(&manifest)
    ));
    assert_reclaim_keeps_ignored(root, relative);
    assert_eq!(
        std::fs::read_link(link).unwrap(),
        Path::new("different-target")
    );
}

#[test]
fn preservation_hash_budget_spreads_comparisons_across_passes() {
    let (_scratch, worktree) = preservation_hydration_fixture(false, 70);
    let manifest = read_hydration_manifest(&worktree.path).unwrap();
    for relative in manifest.files.keys() {
        let path = Path::new(&worktree.path).join(relative);
        let modified = std::fs::symlink_metadata(&path)
            .unwrap()
            .modified()
            .unwrap();
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(modified + Duration::from_secs(1)))
            .unwrap();
    }
    let control = RetryPreservationControl::new();
    let runner = RetryGit {
        control: &control,
        scratch: None,
        objects: None,
        index_lock: None,
    };
    HYDRATION_FINGERPRINT_IO.with(|io| *io.borrow_mut() = HydrationFingerprintIo::default());
    let error = select_retry_untracked(&runner, &worktree.path).unwrap_err();
    assert!(
        error.starts_with("hydration comparison deferred:"),
        "{error}"
    );
    assert_eq!(
        HYDRATION_FINGERPRINT_IO.with(|io| io.borrow().content_reads),
        HYDRATION_HASH_PASS_FILES as u64
    );
    HYDRATION_FINGERPRINT_IO.with(|io| *io.borrow_mut() = HydrationFingerprintIo::default());
    assert!(select_retry_untracked(&runner, &worktree.path)
        .unwrap()
        .is_empty());
    let reads = HYDRATION_FINGERPRINT_IO.with(|io| io.borrow().content_reads);
    assert!(
        reads > 0 && reads < HYDRATION_HASH_PASS_FILES as u64,
        "{reads}"
    );
}

#[test]
fn preservation_hydration_retry_omits_copies_and_keeps_modified_files() {
    if !isolated_git_identity_process(
        "worktree::tests::preservation_hydration_retry_omits_copies_and_keeps_modified_files",
    ) {
        return;
    }
    for ignored in [false, true] {
        let (_scratch, worktree) = preservation_hydration_fixture(ignored, 1_000);
        configure_fixture_owner(Path::new(&worktree.repo_root));
        let edited = ".cortexkit/prefrontal/prompts/0000.md";
        std::fs::write(Path::new(&worktree.path).join(edited), "worker output").unwrap();
        std::fs::write(Path::new(&worktree.path).join("worker.rs"), "worker output").unwrap();
        let control = RetryPreservationControl::new();
        let preserved =
            preserve_retry_tip(&worktree, "bg_identity", &worktree.repo_root, &control).unwrap();
        let saved = git(
            &worktree.path,
            &["show", &format!("{}:{edited}", preserved.tip)],
        );
        if ignored {
            assert!(preserved.skipped_report.contains(edited));
            assert!(saved.is_err());
            assert_eq!(
                std::fs::read_to_string(Path::new(&worktree.path).join(edited)).unwrap(),
                "worker output"
            );
        } else {
            assert!(preserved.skipped_report.is_empty());
            assert_eq!(saved.unwrap(), "worker output");
        }
        assert_eq!(
            control.progress.lock().unwrap().files,
            if ignored { 1 } else { 2 }
        );
        let tree = git(
            &worktree.path,
            &["ls-tree", "-r", "--name-only", &preserved.tip],
        )
        .unwrap();
        assert!(tree.contains("worker.rs"), "{tree}");
        assert!(!tree.contains("0001.md"), "{tree}");
        assert!(!tree.contains("frozen.db"), "{tree}");
        assert_eq!(
            matches!(
                commit_worktree_changes(&worktree.path, "bg_preserve"),
                WipCommitOutcome::Clean
            ),
            !ignored
        );
    }
}

#[test]
fn preservation_hydration_modified_large_and_unlisted_files_still_refuse() {
    let (_scratch, worktree) = preservation_hydration_fixture(true, 1);
    let edited = ".cortexkit/prefrontal/rust-ts-parity-round3.md";
    let path = Path::new(&worktree.path).join(edited);
    std::fs::write(&path, vec![b'w'; RETRY_FILE_CAP as usize + 1]).unwrap();
    let WipCommitOutcome::Failed(reason) = commit_worktree_changes(&worktree.path, "bg_preserve")
    else {
        panic!("modified large hydration must refuse");
    };
    assert!(is_untracked_preservation_refusal(&reason), "{reason}");
    assert!(reason.contains(edited), "{reason}");
    assert!(reason.contains("over 5 MiB file cap"), "{reason}");
    std::fs::remove_file(path).unwrap();
    let unlisted = Path::new(&worktree.path).join("worker-large.bin");
    std::fs::File::create(&unlisted)
        .unwrap()
        .set_len(RETRY_FILE_CAP + 1)
        .unwrap();
    let WipCommitOutcome::Failed(reason) = commit_worktree_changes(&worktree.path, "bg_preserve")
    else {
        panic!("unlisted large file must refuse");
    };
    assert!(is_untracked_preservation_refusal(&reason), "{reason}");
    assert!(reason.contains("worker-large.bin"), "{reason}");
    assert!(!reason.contains(edited), "{reason}");
}

#[test]
fn preservation_hydration_digest_and_legacy_metadata_both_exempt_copies() {
    if !isolated_git_identity_process(
        "worktree::tests::preservation_hydration_digest_and_legacy_metadata_both_exempt_copies",
    ) {
        return;
    }
    let (_scratch, worktree) = preservation_hydration_fixture(false, 1);
    configure_fixture_owner(Path::new(&worktree.repo_root));
    let relative = ".cortexkit/prefrontal/prompts/0000.md";
    let path = Path::new(&worktree.path).join(relative);
    let before = std::fs::metadata(&path).unwrap().modified().unwrap();
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(before + Duration::from_secs(1)))
        .unwrap();
    let manifest = read_hydration_manifest(&worktree.path).unwrap();
    assert!(!is_unchanged_hydrated_leaf(
        Path::new(&worktree.path),
        relative,
        Some(&manifest)
    ));
    assert!(matches!(
        commit_worktree_changes(&worktree.path, "bg_preserve"),
        WipCommitOutcome::Clean
    ));
    let mut manifest = manifest;
    manifest.content_digests.clear();
    manifest
        .files
        .insert(relative.into(), hydration_leaf_fingerprint(&path).unwrap());
    write_hydration_manifest(&worktree.path, &manifest).unwrap();
    assert!(matches!(
        commit_worktree_changes(&worktree.path, "bg_preserve"),
        WipCommitOutcome::Clean
    ));
    let mut file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    use std::io::Write;
    file.write_all(b"w").unwrap();
    file.set_times(std::fs::FileTimes::new().set_modified(before + Duration::from_secs(2)))
        .unwrap();
    assert!(matches!(
        commit_worktree_changes(&worktree.path, "bg_preserve"),
        WipCommitOutcome::Committed(_)
    ));
    assert!(git(&worktree.path, &["show", &format!("HEAD:{relative}")])
        .unwrap()
        .starts_with('w'));
}

#[test]
fn preservation_hydration_notices_cap_skipped_paths_at_twenty() {
    if !isolated_git_identity_process(
        "worktree::tests::preservation_hydration_notices_cap_skipped_paths_at_twenty",
    ) {
        return;
    }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    configure_fixture_owner(Path::new(&worktree.repo_root));
    for number in 0..1_000 {
        std::fs::write(
            Path::new(&worktree.path).join(format!("{number:04}.db")),
            "worker database",
        )
        .unwrap();
    }
    let WipCommitOutcome::Failed(reason) = commit_worktree_changes(&worktree.path, "bg_preserve")
    else {
        panic!("worker databases must refuse reclaim");
    };
    assert_eq!(
        reason.matches("SQLite/database extension").count(),
        20,
        "{reason}"
    );
    assert!(
        reason.contains("980 more skipped files (1000 total)"),
        "{reason}"
    );
    assert!(reason.contains("0019.db"), "{reason}");
    assert!(!reason.contains("0020.db"), "{reason}");
    // Skipped files alone no longer earn a preservation commit, so give the snapshot a real
    // edit; its commit message must still cap the skipped list.
    std::fs::write(Path::new(&worktree.path).join("README.md"), "worker edit\n").unwrap();
    let preserved = preserve_retry_tip(
        &worktree,
        "bg_identity",
        &worktree.repo_root,
        &RetryPreservationControl::new(),
    )
    .unwrap();
    assert_eq!(
        preserved.skipped_report.lines().count(),
        22,
        "{}",
        preserved.skipped_report
    );
    assert_eq!(
        preserved
            .skipped_report
            .matches("SQLite/database extension")
            .count(),
        20
    );
    assert!(preserved
        .skipped_report
        .contains("980 more skipped files (1000 total)"));
    let message = git(
        &worktree.path,
        &["show", "-s", "--format=%B", &preserved.tip],
    )
    .unwrap();
    assert_eq!(
        message.matches("SQLite/database extension").count(),
        20,
        "{message}"
    );
}

#[test]
fn preservation_hydration_fallback_hidden_output_is_retained_outside_git() {
    if !isolated_git_identity_process(
        "worktree::tests::preservation_hydration_fallback_hidden_output_is_retained_outside_git",
    ) {
        return;
    }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    configure_fixture_owner(Path::new(&worktree.repo_root));
    let root = Path::new(&worktree.path);
    std::fs::create_dir_all(root.join("mixed")).unwrap();
    std::fs::write(root.join("mixed/copied.md"), "hydrated").unwrap();
    record_hydrated_files(&worktree.path, &["mixed/copied.md".into()]).unwrap();
    std::fs::write(root.join("mixed/worker.md"), "worker output").unwrap();
    let mut manifest = read_hydration_manifest(&worktree.path).unwrap();
    manifest.fallback_ignored_directories.insert("mixed".into());
    manifest
        .fallback_hidden_files
        .insert("mixed/worker.md".into());
    manifest.fallback_hidden_files.insert("README.md".into());
    let excludes = root.join("fallback-excludes");
    std::fs::write(&excludes, "/mixed/\n/fallback-excludes\n").unwrap();
    git(
        &worktree.path,
        &[
            "config",
            "--worktree",
            "core.excludesFile",
            excludes.to_str().unwrap(),
        ],
    )
    .unwrap();
    worktree.seal_new_git_metadata().unwrap();
    write_hydration_manifest(&worktree.path, &manifest).unwrap();
    assert_eq!(
        classify_reclaim_dirty_status(&worktree.path, &worktree.repo_root).unwrap(),
        WorktreeDirtyClassification::Authored
    );
    assert_eq!(
        authored_reclaim_leftovers(&worktree.path, &worktree.repo_root)
            .unwrap()
            .iter()
            .map(|entry| entry.path.as_str())
            .collect::<Vec<_>>(),
        vec!["mixed/worker.md"]
    );
    let control = RetryPreservationControl::new();
    let preserved =
        preserve_retry_tip(&worktree, "bg_identity", &worktree.repo_root, &control).unwrap();
    assert!(preserved.skipped_report.contains("mixed/worker.md"));
    assert!(!preserved.skipped_report.contains("README.md"));
    assert_eq!(control.progress.lock().unwrap().files, 0);
    assert_eq!(preserved.tip, worktree.base_sha);
    assert!(git(&worktree.path, &["cat-file", "-e", "HEAD:mixed/copied.md"]).is_err());
    assert_reclaim_keeps_ignored(root, "mixed/worker.md");
    let large = "mixed/large.bin";
    std::fs::File::create(root.join(large))
        .unwrap()
        .set_len(RETRY_FILE_CAP + 1)
        .unwrap();
    manifest.fallback_hidden_files.insert(large.into());
    write_hydration_manifest(&worktree.path, &manifest).unwrap();
    let WipCommitOutcome::Failed(reason) = commit_worktree_changes(&worktree.path, "bg_preserve")
    else {
        panic!("large fallback-hidden output must refuse");
    };
    assert!(is_untracked_preservation_refusal(&reason), "{reason}");
    assert!(reason.contains(large), "{reason}");
}

#[test]
fn preservation_hydration_snapshot_excludes_prompts_and_research_cache() {
    if !isolated_git_identity_process(
        "worktree::tests::preservation_hydration_snapshot_excludes_prompts_and_research_cache",
    ) {
        return;
    }
    let (_scratch, worktree) = preservation_hydration_fixture(false, 1);
    configure_fixture_owner(Path::new(&worktree.repo_root));
    let root = Path::new(&worktree.path);
    std::fs::create_dir_all(root.join("research/.gate-cache")).unwrap();
    std::fs::write(
        root.join("research/.gate-cache/result.bin"),
        "regenerable research",
    )
    .unwrap();
    std::fs::write(root.join("README.md"), "worker source edit").unwrap();
    let preserved = preserve_retry_tip(
        &worktree,
        "bg_identity",
        &worktree.repo_root,
        &RetryPreservationControl::new(),
    )
    .unwrap();
    let changed = git(
        &worktree.path,
        &[
            "diff-tree",
            "--no-commit-id",
            "--name-only",
            "-r",
            &preserved.tip,
        ],
    )
    .unwrap();
    assert_eq!(changed, "README.md");
    assert!(
        preserved.skipped_report.is_empty(),
        "disposable descendants are not enumerated: {}",
        preserved.skipped_report
    );
    let WipCommitOutcome::SkippedUntracked(paths) =
        commit_worktree_changes(&worktree.path, "bg_preserve")
    else {
        panic!("an unignored research cache still prevents destructive reclaim");
    };
    assert_eq!(paths.total, 1);
    assert_eq!(
        paths.sample,
        [PathBuf::from("research/.gate-cache/result.bin")]
    );
}

#[test]
fn preservation_hydration_existing_purge_roots_do_not_block_reclaim() {
    if !isolated_git_identity_process(
        "worktree::tests::preservation_hydration_existing_purge_roots_do_not_block_reclaim",
    ) {
        return;
    }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    configure_fixture_owner(Path::new(&worktree.repo_root));
    let root = Path::new(&worktree.path);
    std::fs::write(root.join(".gitignore"), "dist/\nnode_modules/\n").unwrap();
    git(&worktree.path, &["add", ".gitignore"]).unwrap();
    std::fs::create_dir_all(root.join("node_modules")).unwrap();
    std::fs::File::create(root.join("node_modules/large.bin"))
        .unwrap()
        .set_len(RETRY_FILE_CAP + 1)
        .unwrap();
    std::fs::create_dir_all(root.join("dist")).unwrap();
    std::fs::File::create(root.join("dist/large.bin"))
        .unwrap()
        .set_len(RETRY_FILE_CAP + 1)
        .unwrap();
    std::fs::write(root.join("README.md"), "worker source edit").unwrap();
    let preserved = preserve_retry_tip(
        &worktree,
        "bg_identity",
        &worktree.repo_root,
        &RetryPreservationControl::new(),
    )
    .unwrap();
    assert_eq!(
        preserved.skipped_report,
        format!(
            "Skipped files (left on disk in {}):\nNot carried: 2 cache directories.",
            worktree.path
        )
    );
    assert!(preserved.skipped_paths.is_empty());
    assert!(git(&worktree.path, &["cat-file", "-e", "HEAD:dist/large.bin"]).is_err());
    assert!(matches!(
        commit_worktree_changes(&worktree.path, "bg_preserve"),
        WipCommitOutcome::Clean
    ));
    let roots = terminal_worktree_cache_directories(&worktree);
    assert_eq!(
        roots
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        vec!["dist", "node_modules"]
    );
    let purged = purge_terminal_worktree_caches(&roots);
    assert!(purged.errors.is_empty(), "{purged:?}");
    assert!(!root.join("dist").exists());
    assert!(
        !root.join("node_modules").exists(),
        "terminal purge evicts dependencies after source preservation"
    );
    assert!(remove_task_worktree(&worktree, true).removed);
    assert!(!root.exists());
}

/// A retry of an attempt that failed before changing anything must not get a preservation
/// commit just because an ignored cache directory sits in the checkout: that directory is
/// skipped, nothing is staged, so the task branch stays where it was.
#[test]
fn retry_preservation_with_only_a_skipped_cache_directory_creates_no_commit() {
    if !isolated_git_identity_process(
        "worktree::tests::retry_preservation_with_only_a_skipped_cache_directory_creates_no_commit",
    ) {
        return;
    }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    configure_fixture_owner(Path::new(&worktree.repo_root));
    let root = Path::new(&worktree.path);
    let info = Path::new(&worktree.repo_root).join(".git/info");
    std::fs::create_dir_all(&info).unwrap();
    std::fs::write(info.join("exclude"), "node_modules/\n").unwrap();
    std::fs::create_dir_all(root.join("node_modules/dep")).unwrap();
    std::fs::write(root.join("node_modules/dep/index.js"), "cache\n").unwrap();
    let branch_before = fixture_git(root, &["rev-parse", "HEAD"]);
    assert_eq!(branch_before, worktree.base_sha);

    let preserved = preserve_retry_tip(
        &worktree,
        "bg_identity",
        &worktree.repo_root,
        &RetryPreservationControl::new(),
    )
    .unwrap();

    assert_eq!(
        preserved.skipped_report,
        format!(
            "Skipped files (left on disk in {}):\nNot carried: 1 cache directory.",
            worktree.path
        ),
        "the fixture must exercise the skipped cache directory"
    );
    assert_eq!(preserved.tip, worktree.base_sha, "no preservation commit");
    assert_eq!(
        fixture_git(
            Path::new(&worktree.repo_root),
            &["rev-parse", &format!("refs/heads/{}", worktree.branch)],
        ),
        worktree.base_sha,
        "the task branch must not move"
    );
    assert!(root.join("node_modules/dep/index.js").exists());
}
/// the scratch directory can be deleted even when an assertion fails first.
#[cfg(unix)]
struct DeniedAccess(Vec<(PathBuf, u32)>);

#[cfg(unix)]
impl DeniedAccess {
    fn new() -> Self {
        Self(Vec::new())
    }

    fn deny(&mut self, path: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        let original = std::fs::symlink_metadata(path)
            .unwrap()
            .permissions()
            .mode();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
        self.0.push((path.to_path_buf(), original));
    }

    /// A process with permission-override capability (root) reads everything anyway, so
    /// these tests cannot observe a denial there.
    fn enforced(probe: &Path) -> bool {
        let denied =
            std::fs::symlink_metadata(probe).is_err() || std::fs::File::open(probe).is_err();
        if !denied {
            eprintln!("skipped: permission bits are not enforced for this user");
        }
        denied
    }
}

#[cfg(unix)]
impl Drop for DeniedAccess {
    fn drop(&mut self) {
        use std::os::unix::fs::PermissionsExt;
        for (path, mode) in self.0.iter().rev() {
            let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(*mode));
        }
    }
}

// This fixture denies access by changing Unix owner mode bits.
#[cfg(unix)]
#[test]
fn preservation_skips_and_lists_unreadable_ignored_internal_docs_directory() {
    if !isolated_git_identity_process(
        "worktree::tests::preservation_skips_and_lists_unreadable_ignored_internal_docs_directory",
    ) {
        return;
    }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    configure_fixture_owner(Path::new(&worktree.repo_root));
    let root = Path::new(&worktree.path);
    std::fs::write(root.join(".gitignore"), ".cortexkit/internal-docs/\n").unwrap();
    git(&worktree.path, &["add", ".gitignore"]).unwrap();
    // The shape of an evidence zip unpacked from Windows: a directory with read but no
    // execute bit, so its entries can be listed but not inspected.
    let files = root.join(".cortexkit/internal-docs/investigations/case/evidence/guest/files");
    std::fs::create_dir_all(files.join("build")).unwrap();
    std::fs::write(files.join("build/output.log"), "evidence").unwrap();
    std::fs::write(root.join("README.md"), "worker source edit").unwrap();
    let mut denied = DeniedAccess::new();
    denied.deny(&files, 0o644);
    if !DeniedAccess::enforced(&files.join("build")) {
        return;
    }

    let preserved = preserve_retry_tip(
        &worktree,
        "bg_identity",
        &worktree.repo_root,
        &RetryPreservationControl::new(),
    )
    .expect("an unreadable gitignored directory must not fail preservation");

    let unreadable = preserved.unreadable_ignored_skips();
    assert_eq!(unreadable.len(), 1, "{unreadable:?}");
    let line = &unreadable[0];
    assert!(
        line.contains(".cortexkit/internal-docs/investigations/case/evidence/guest/files/build"),
        "{line}"
    );
    // The fix starts at the directory without the execute bit, which a recursive chmod
    // of the unreadable child itself could not reach.
    assert!(
        line.contains(&format!("fix: chmod -R u+rwX '{}'", files.display())),
        "{line}"
    );
    assert!(
        preserved.skipped_report.contains(line.as_str()),
        "{}",
        preserved.skipped_report
    );
    assert_eq!(
        git(
            &worktree.path,
            &["show", &format!("{}:README.md", preserved.tip)]
        )
        .unwrap(),
        "worker source edit"
    );
}

// This fixture denies access by changing Unix owner mode bits.
#[cfg(unix)]
#[test]
fn preservation_refuses_unreadable_untracked_unignored_paths_and_names_them() {
    if !isolated_git_identity_process(
        "worktree::tests::preservation_refuses_unreadable_untracked_unignored_paths_and_names_them",
    ) {
        return;
    }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    configure_fixture_owner(Path::new(&worktree.repo_root));
    let root = Path::new(&worktree.path);
    let tip_before = git(&worktree.path, &["rev-parse", "HEAD"]).unwrap();
    std::fs::create_dir_all(root.join("notes")).unwrap();
    std::fs::write(root.join("notes/draft.md"), "worker draft").unwrap();
    // Git lists nothing inside an untracked directory it cannot read, so without the
    // check this directory would vanish from the preserved tree without a word.
    std::fs::create_dir_all(root.join("unpacked/files")).unwrap();
    std::fs::write(root.join("unpacked/files/worker.rs"), "fn main() {}").unwrap();
    let mut denied = DeniedAccess::new();
    denied.deny(&root.join("notes/draft.md"), 0o000);
    denied.deny(&root.join("unpacked"), 0o644);
    if !DeniedAccess::enforced(&root.join("notes/draft.md")) {
        return;
    }

    let error = preserve_retry_tip(
        &worktree,
        "bg_identity",
        &worktree.repo_root,
        &RetryPreservationControl::new(),
    )
    .expect_err("an unreadable path that may hold worker edits must refuse preservation");

    assert!(is_untracked_preservation_refusal(&error), "{error}");
    assert!(
            error.contains(&format!(
                "\"notes/draft.md\" (unreadable: Permission denied (os error 13); fix: chmod -R u+rwX '{}')",
                root.join("notes/draft.md").display()
            )),
            "{error}"
        );
    assert!(
            error.contains(&format!(
                "\"unpacked/files\" (unreadable: Permission denied (os error 13); fix: chmod -R u+rwX '{}')",
                root.join("unpacked").display()
            )),
            "{error}"
        );
    assert_eq!(
        git(&worktree.path, &["rev-parse", "HEAD"]).unwrap(),
        tip_before,
        "a refused preservation commits nothing"
    );
}

// This fixture denies access by changing Unix owner mode bits.
#[cfg(unix)]
#[test]
fn preservation_refuses_tracked_file_inside_unreadable_directory() {
    if !isolated_git_identity_process(
        "worktree::tests::preservation_refuses_tracked_file_inside_unreadable_directory",
    ) {
        return;
    }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    configure_fixture_owner(Path::new(&worktree.repo_root));
    let root = Path::new(&worktree.path);
    std::fs::create_dir_all(root.join("src")).unwrap();
    fixture_commit(root, "src/lib.rs", "base");
    // The worker's edit sits in a directory that lost its execute bit: `git add -A`
    // would leave it unstaged with only a warning.
    std::fs::write(root.join("src/lib.rs"), "worker edit").unwrap();
    let mut denied = DeniedAccess::new();
    denied.deny(&root.join("src"), 0o644);
    if !DeniedAccess::enforced(&root.join("src/lib.rs")) {
        return;
    }

    let error = preserve_retry_tip(
        &worktree,
        "bg_identity",
        &worktree.repo_root,
        &RetryPreservationControl::new(),
    )
    .expect_err("a tracked edit Git cannot read must refuse preservation");

    assert!(
            error.contains(&format!(
                "\"src/lib.rs\" (unreadable: Permission denied (os error 13); fix: chmod -R u+rwX '{}')",
                root.join("src").display()
            )),
            "{error}"
        );
}
#[test]
fn preservation_hydration_retains_unknown_hidden_and_staged_ignored_files() {
    if !isolated_git_identity_process(
        "worktree::tests::preservation_hydration_retains_unknown_hidden_and_staged_ignored_files",
    ) {
        return;
    }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    configure_fixture_owner(Path::new(&worktree.repo_root));
    let root = Path::new(&worktree.path);
    std::fs::create_dir_all(root.join("mixed")).unwrap();
    std::fs::write(root.join(".gitignore"), "mixed/\nnode_modules/\n").unwrap();
    git(&worktree.path, &["add", ".gitignore"]).unwrap();
    std::fs::write(root.join("mixed/unknown.md"), "unknown provenance").unwrap();
    let mut manifest = HydrationManifest {
        version: HYDRATION_MANIFEST_VERSION,
        ..Default::default()
    };
    manifest.fallback_ignored_directories.insert("mixed".into());
    write_hydration_manifest(&worktree.path, &manifest).unwrap();
    let WipCommitOutcome::Failed(reason) = commit_worktree_changes(&worktree.path, "bg_preserve")
    else {
        panic!("unknown fallback file must block reclaim");
    };
    assert!(is_untracked_preservation_refusal(&reason), "{reason}");
    assert!(reason.contains("mixed/unknown.md"), "{reason}");
    manifest
        .fallback_hidden_files
        .insert("mixed/unknown.md".into());
    std::fs::create_dir_all(root.join("node_modules")).unwrap();
    std::fs::write(root.join("node_modules/hidden.bin"), "hidden evidence").unwrap();
    std::fs::write(root.join("node_modules/staged.bin"), "staged evidence").unwrap();
    manifest
        .fallback_hidden_files
        .insert("node_modules/hidden.bin".into());
    write_hydration_manifest(&worktree.path, &manifest).unwrap();
    git(&worktree.path, &["add", "-f", "node_modules/staged.bin"]).unwrap();
    let reason = assert_reclaim_keeps_ignored(root, "mixed/unknown.md");
    for name in [
        "mixed/unknown.md",
        "node_modules/hidden.bin",
        "node_modules/staged.bin",
    ] {
        assert!(reason.contains(name), "{reason}");
        assert!(root.join(name).is_file(), "{name}");
        assert!(
            git(&worktree.path, &["cat-file", "-e", &format!("HEAD:{name}")]).is_err(),
            "{name}"
        );
    }
}

#[test]
fn retry_preservation_leaves_authored_ignored_state_and_large_scratch_on_disk() {
    if !isolated_git_identity_process(
            "worktree::tests::retry_preservation_leaves_authored_ignored_state_and_large_scratch_on_disk",
        ) {
            return;
        }
    let (source, repo) = hydrated_reclaim_fixture("retry-ignored-state");
    configure_fixture_owner(&repo);
    let path = repo.join(".cortexkit/prefrontal/drafts/new.md");
    std::fs::write(&path, "authored draft\n").unwrap();
    let large = repo.join(".cortexkit/prefrontal/drafts/scratch.bin");
    std::fs::File::create(&large)
        .unwrap()
        .set_len(6 * 1024 * 1024)
        .unwrap();
    let previous = TaskWorktree {
        path: repo.to_string_lossy().into_owned(),
        repo_root: repo.to_string_lossy().into_owned(),
        branch: git(
            &repo.to_string_lossy(),
            &["symbolic-ref", "--short", "HEAD"],
        )
        .unwrap(),
        base_sha: git(&repo.to_string_lossy(), &["rev-parse", "HEAD"]).unwrap(),
        checkout_sha: None,
        git_admin_id: None,
        hydrated_paths: Vec::new(),
        hydration_errors: Vec::new(),
        launch_hydration_omissions: Vec::new(),
        hydration_pending: false,
        pending_create: false,
        project_id_hint: None,
        execution_binding: None,
        uncommitted_parent_entries: Vec::new(),
        build_output_removed: None,
    };
    let preserved = preserve_retry_tip(
        &previous,
        "bg_retry_ignored",
        &previous.repo_root,
        &RetryPreservationControl::new(),
    )
    .unwrap();
    let tree = git(
        &previous.path,
        &["ls-tree", "-r", "--name-only", &preserved.tip],
    )
    .unwrap();
    assert!(
        !tree.contains(".cortexkit/prefrontal/drafts/new.md"),
        "{tree}"
    );
    assert!(
        !tree.contains("hydrated.md") && !tree.contains("scratch.bin"),
        "{tree}"
    );
    assert!(preserved
        .skipped_report
        .contains("scratch.bin\" (6291456 bytes;"));
    assert!(preserved.skipped_report.contains("drafts/new.md"));
    assert_eq!(std::fs::read_to_string(path).unwrap(), "authored draft\n");
    assert!(large.exists());
    let _ = std::fs::remove_dir_all(source);
    remove_test_repo_with_manifest(&repo);
}

#[test]
fn retry_tip_refuses_a_different_repository_without_committing_dirty_work() {
    let repo = unique_tmp("wt-retry-identity");
    let other = unique_tmp("wt-retry-other");
    init_repo(&repo);
    init_repo(&other);
    let repo_path = repo.to_string_lossy().into_owned();
    let config = WorktreesConfig {
        root: Some(
            unique_tmp("wt-retry-identity-trees")
                .to_string_lossy()
                .into_owned(),
        ),
        hydrate_enabled: false,
        ..Default::default()
    };
    let previous = create_task_worktree(&config, "bg_retry_identity", "retry", &repo_path)
        .unwrap()
        .unwrap();
    std::fs::write(
        Path::new(&previous.path).join("dirty.txt"),
        "do not move this\n",
    )
    .unwrap();
    let head = repository_ref_sha(&previous.path, "HEAD").unwrap();
    assert!(preserve_retry_tip(
        &previous,
        "bg_retry_identity",
        &other.to_string_lossy(),
        &RetryPreservationControl::new()
    )
    .unwrap_err()
    .contains("different Git repository"));
    assert_eq!(repository_ref_sha(&previous.path, "HEAD").unwrap(), head);
    assert!(git(&previous.path, &["status", "--porcelain"])
        .unwrap()
        .contains("dirty.txt"));
    let _ = std::fs::remove_dir_all(
        Path::new(&previous.path)
            .parent()
            .unwrap()
            .parent()
            .unwrap(),
    );
    let _ = std::fs::remove_dir_all(repo);
    let _ = std::fs::remove_dir_all(other);
}

// Name shapes that must not make settle refuse a merged ref: a slash-and-dotted branch, a
// sibling tag and branches with similar names, and a branch created from another linked
// worktree of the same repository. Each resolves to the commit it names.
#[test]
fn settlement_resolves_dotted_branch_names_beside_similar_refs() {
    if !git_available() {
        return;
    }
    let root = unique_tmp("wt-settle-dotted-branch");
    let repo = root.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let base = init_repo(&repo);
    let repo_path = repo.to_string_lossy().to_string();
    fixture_git(&repo, &["checkout", "-qb", "mason"]);
    std::fs::write(repo.join("README.md"), "delivered\n").unwrap();
    fixture_git(&repo, &["add", "README.md"]);
    fixture_git(&repo, &["commit", "-qm", "delivery"]);
    let tip = git(&repo_path, &["rev-parse", "HEAD"]).unwrap();
    fixture_git(&repo, &["checkout", "-qb", "integration/3.0.7"]);
    // Nearby refs with similar names: a lightweight tag, an annotated tag,
    // and a branch whose name extends `integration/3.0.7`.
    fixture_git(&repo, &["tag", "3.0.7", &base]);
    fixture_git(
        &repo,
        &["tag", "-a", "-m", "rc", "integration/3.0.7-rc", &base],
    );
    fixture_git(&repo, &["branch", "integration/3.0.7-candidate", &base]);
    // A branch created from another linked worktree of the same repository.
    let linked = root.join("linked");
    fixture_git(
        &repo,
        &[
            "worktree",
            "add",
            "-q",
            "--detach",
            &prefrontal_process::git_path_str(linked.to_str().unwrap()),
            &base,
        ],
    );
    fixture_git(&linked, &["branch", "integration/3.0.8", &tip]);

    for (reference, expected) in [
        ("integration/3.0.7", &tip),
        ("refs/heads/integration/3.0.7", &tip),
        ("integration/3.0.8", &tip),
        ("integration/3.0.7-candidate", &base),
        ("integration/3.0.7-rc", &base),
        ("3.0.7", &base),
    ] {
        let resolved = resolve_merged_ref(
            &repo_path,
            reference,
            Some(&tip),
            Some(&base),
            None,
            GitEffectGuidance::Settle,
        )
        .unwrap_or_else(|refusal| panic!("{reference:?}: {refusal:?}"));
        assert_eq!(&resolved.commit, expected, "{reference:?}");
    }
    let _ = std::fs::remove_dir_all(root);
}

// A settle can run at the same time as the shell command that creates its branch and read
// the name before the branch is written. `rev-parse --quiet` then prints nothing, so the
// refusal must name the repository it read, the exact command and Git's stderr, and say that
// no ref of that name existed yet. Once the branch is written, the same settle resolves it
// (nothing cached).
#[test]
fn settle_before_its_branch_is_written_names_repository_command_stderr_and_missing_ref() {
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-unresolvable-diagnostic");
    let base = init_repo(&repo);
    let repo_path = repo.to_string_lossy().to_string();
    fixture_git(&repo, &["branch", "integration/3.0.6-candidate", &base]);
    fixture_git(&repo, &["tag", "v3.0.7", &base]);
    let settle = || {
        verify_and_apply_git_effect(VerifyAndApplyGitEffectInput {
            repo_path: &repo_path,
            merged_ref: "integration/3.0.7",
            expected_integration_head: &base,
            git_effect_policy: GitEffectPolicy::VerifyOnly,
            left_out: &[],
            merged_with_changes: &[],
            superseded_branch: None,
            idempotency_key: "settle-before-branch",
            integration_ref: None,
            delivery_tip: Some(&base),
            delivery_base: Some(&base),
        })
    };

    let refusal = settle().unwrap_err();
    assert_eq!(refusal.code, "unresolvable_ref");
    let command = format!(
        "`git -C '{repo_path}' rev-parse --verify --end-of-options 'integration/3.0.7^{{commit}}'`"
    );
    assert!(
            refusal.message.starts_with(&format!(
                "merged ref `integration/3.0.7` does not resolve to one local commit in repository {repo_path}: {command} exited with "
            )),
            "{}",
            refusal.message
        );
    assert!(
        refusal.message.contains("Needed a single revision"),
        "{}",
        refusal.message
    );
    assert!(
            refusal.message.contains(
                "No branch, tag or other ref named `integration/3.0.7` exists in that repository right now"
            ),
            "{}",
            refusal.message
        );

    fixture_git(&repo, &["branch", "integration/3.0.7", &base]);
    assert_eq!(settle().unwrap().resolved_merged_ref, base);
    let _ = std::fs::remove_dir_all(repo);
}

// A ref that exists but names no commit is not reported as missing, and a
// revision expression is not checked as a ref name.
#[test]
fn unresolvable_ref_reports_missing_ref_only_for_absent_plain_names() {
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-unresolvable-present");
    init_repo(&repo);
    let repo_path = repo.to_string_lossy().to_string();
    let tree = git(&repo_path, &["rev-parse", "HEAD^{tree}"]).unwrap();
    fixture_git(&repo, &["tag", "tree-tag", &tree]);
    for reference in ["tree-tag", "main~5"] {
        let refusal = resolve_commit_ref(&repo_path, reference, "merged ref").unwrap_err();
        assert_eq!(refusal.code, "unresolvable_ref", "{reference}");
        assert!(
            refusal
                .message
                .contains(&format!("in repository {repo_path}: ")),
            "{}",
            refusal.message
        );
        assert!(
            !refusal.message.contains("No branch, tag or other ref"),
            "{}",
            refusal.message
        );
    }
    let _ = std::fs::remove_dir_all(repo);
}

#[test]
fn settlement_refusals_leave_head_unchanged() {
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-settlement-refusal");
    init_repo(&repo);
    let repo_path = repo.to_string_lossy().to_string();
    let before = git(&repo_path, &["rev-parse", "HEAD"]).unwrap();

    let fabricated = verify_and_apply_git_effect(VerifyAndApplyGitEffectInput {
        repo_path: &repo_path,
        merged_ref: "deadbeef",
        expected_integration_head: &before,
        git_effect_policy: GitEffectPolicy::VerifyOnly,
        left_out: &[],
        merged_with_changes: &[],
        superseded_branch: None,
        idempotency_key: "settle-refusal",
        integration_ref: None,
        delivery_tip: None,
        delivery_base: None,
    })
    .unwrap_err();
    assert_eq!(fabricated.code, "unresolvable_ref");
    assert_eq!(git(&repo_path, &["rev-parse", "HEAD"]).unwrap(), before);

    let run = |args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .output()
            .unwrap();
        assert!(output.status.success(), "git {args:?} failed");
    };
    run(&["checkout", "-qb", "mason"]);
    std::fs::write(repo.join("README.md"), "unmerged\n").unwrap();
    run(&["add", "README.md"]);
    fixture_git(&repo, &["commit", "-qm", "unmerged"]);
    let branch_tip = git(&repo_path, &["rev-parse", "HEAD"]).unwrap();
    run(&["checkout", "-q", "main"]);

    let unintegrated = verify_and_apply_git_effect(VerifyAndApplyGitEffectInput {
        repo_path: &repo_path,
        merged_ref: &branch_tip,
        expected_integration_head: &before,
        git_effect_policy: GitEffectPolicy::VerifyOnly,
        left_out: &[],
        merged_with_changes: &[],
        superseded_branch: None,
        idempotency_key: "settle-unintegrated",
        integration_ref: None,
        delivery_tip: None,
        delivery_base: None,
    })
    .unwrap_err();
    assert_eq!(unintegrated.code, "not_integrated");
    assert!(unintegrated.message.contains("Merge the delivery"));
    assert!(!unintegrated.message.contains("provenance_merge"));
    assert_eq!(git(&repo_path, &["rev-parse", "HEAD"]).unwrap(), before);

    // A commit only a worker's task branch holds reads as a push this
    // checkout has not fetched, and the refusal says how to see it.
    run(&["checkout", "-qb", "alfonso/task/bg_pushed_by_sha"]);
    std::fs::write(repo.join("README.md"), "pushed by sha\n").unwrap();
    run(&["add", "README.md"]);
    fixture_git(&repo, &["commit", "-qm", "pushed by sha"]);
    let task_tip = git(&repo_path, &["rev-parse", "HEAD"]).unwrap();
    run(&["checkout", "-q", "main"]);
    let unfetched = verify_and_apply_git_effect(VerifyAndApplyGitEffectInput {
        repo_path: &repo_path,
        merged_ref: &task_tip,
        expected_integration_head: &before,
        git_effect_policy: GitEffectPolicy::VerifyOnly,
        left_out: &[],
        merged_with_changes: &[],
        superseded_branch: None,
        idempotency_key: "settle-task-branch-only",
        integration_ref: None,
        delivery_tip: None,
        delivery_base: None,
    })
    .unwrap_err();
    assert_eq!(unfetched.code, "not_integrated");
    assert!(
        unfetched
            .message
            .contains("is on no branch this checkout knows except worker task branches"),
        "{unfetched:?}"
    );
    assert!(
        unfetched.message.contains("git fetch origin <branch>"),
        "{unfetched:?}"
    );
    assert_eq!(git(&repo_path, &["rev-parse", "HEAD"]).unwrap(), before);
    let _ = std::fs::remove_dir_all(&repo);
}

// Accepting without integration records the delivery tip and nothing else:
// any other merged ref is refused, and the integration head never moves.
#[test]
fn accept_unintegrated_records_only_the_delivery_tip() {
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-settlement-accept-unintegrated");
    let base = init_repo(&repo);
    let repo_path = repo.to_string_lossy().to_string();
    let run = |args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .output()
            .unwrap();
        assert!(output.status.success(), "git {args:?} failed");
    };
    run(&["checkout", "-qb", "plan"]);
    std::fs::write(repo.join("plan.md"), "plan\n").unwrap();
    run(&["add", "plan.md"]);
    fixture_git(&repo, &["commit", "-qm", "plan"]);
    let tip = git(&repo_path, &["rev-parse", "HEAD"]).unwrap();
    run(&["checkout", "-q", "main"]);
    let accept = |merged_ref: &str, superseded: Option<&str>| {
        verify_and_apply_git_effect(VerifyAndApplyGitEffectInput {
            repo_path: &repo_path,
            merged_ref,
            expected_integration_head: &base,
            git_effect_policy: GitEffectPolicy::AcceptUnintegrated,
            left_out: &[],
            merged_with_changes: &[],
            superseded_branch: superseded,
            idempotency_key: "settle-accept",
            integration_ref: None,
            delivery_tip: Some(&tip),
            delivery_base: None,
        })
    };

    let accepted = accept(&tip, None).unwrap();
    assert_eq!(accepted.resolved_merged_ref, tip);
    assert!(!accepted.ancestry_merge_performed);
    assert_eq!(accepted.git_receipt, None);
    assert_eq!(accepted.phase, "accepted_unintegrated");
    assert_eq!(
        accept(&base, None).unwrap_err().code,
        "accepted_ref_mismatch"
    );
    assert_eq!(
        accept(&tip, Some("plan")).unwrap_err().code,
        "superseded_branch_not_applicable"
    );
    assert_eq!(git(&repo_path, &["rev-parse", "HEAD"]).unwrap(), base);

    let kept = preserve_accepted_delivery(&repo_path, "bg_accept", "plan").unwrap();
    assert_eq!(kept, "refs/alfonso/accepted/bg_accept");
    run(&["branch", "-D", "plan"]);
    assert!(ref_contains_commit(&repo_path, &tip, &kept));
    assert!(!ref_contains_commit(
        &repo_path,
        &tip,
        "refs/alfonso/accepted/other"
    ));
    let _ = std::fs::remove_dir_all(&repo);
}

#[test]
fn accept_unintegrated_needs_neither_merged_ref_nor_integration_head() {
    let repo = unique_tmp("wt-accept-detached");
    let base = init_repo(&repo);
    let repo_path = repo.to_string_lossy().to_string();
    fixture_git(&repo, &["checkout", "--detach", "-q"]);
    assert!(integration_branch(&repo_path).is_err());
    let accepted = verify_and_apply_git_effect(VerifyAndApplyGitEffectInput {
        repo_path: &repo_path,
        merged_ref: "",
        expected_integration_head: "",
        git_effect_policy: GitEffectPolicy::AcceptUnintegrated,
        left_out: &[],
        merged_with_changes: &[],
        superseded_branch: None,
        idempotency_key: "accept-detached",
        integration_ref: None,
        delivery_tip: Some(&base),
        delivery_base: None,
    })
    .unwrap();
    assert_eq!(accepted.resolved_merged_ref, base);
    assert_eq!(accepted.phase, "accepted_unintegrated");
    assert_eq!(current_repo_head(&repo_path).unwrap(), base);
    let _ = std::fs::remove_dir_all(repo);
}

// Only branches someone integrated into prove a merge: worker branches,
// local or remote-tracking, and accepted-delivery refs do not.
#[test]
fn only_non_worker_branches_prove_a_merged_ref_is_integrated() {
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-non-worker-branch");
    init_repo(&repo);
    let repo_path = repo.to_string_lossy().to_string();
    let run = |args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .output()
            .unwrap();
        assert!(output.status.success(), "git {args:?} failed");
    };
    run(&["checkout", "-qb", "alfonso/task/bg_x-slice"]);
    std::fs::write(repo.join("slice.txt"), "slice\n").unwrap();
    run(&["add", "slice.txt"]);
    fixture_git(&repo, &["commit", "-qm", "slice"]);
    let tip = git(&repo_path, &["rev-parse", "HEAD"]).unwrap();
    run(&["checkout", "-q", "main"]);
    run(&["branch", "alfonso/pool/3", &tip]);
    run(&[
        "update-ref",
        "refs/remotes/origin/alfonso/task/bg_x-slice",
        &tip,
    ]);
    run(&["update-ref", "refs/alfonso/accepted/bg_x", &tip]);
    assert!(!on_non_worker_branch(&repo_path, &tip).unwrap());
    run(&["update-ref", "refs/remotes/origin/feature", &tip]);
    assert!(on_non_worker_branch(&repo_path, &tip).unwrap());
    run(&["update-ref", "-d", "refs/remotes/origin/feature"]);
    run(&["branch", "feature", &tip]);
    assert!(on_non_worker_branch(&repo_path, &tip).unwrap());
    let _ = std::fs::remove_dir_all(&repo);
}

fn fixture_receipt(repo: &Path, key: &str) -> String {
    fixture_git(
        repo,
        &[
            "commit",
            "--allow-empty",
            "-qm",
            &format!("receipt\n\nSettle-Idempotency-Key: {key}"),
        ],
    );
    fixture_git(repo, &["rev-parse", "HEAD"])
}

fn traced_git_commands(trace: &Path) -> Vec<Vec<String>> {
    std::fs::read_to_string(trace)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .filter(|event| event["event"] == "start")
        .map(|event| {
            event["argv"]
                .as_array()
                .unwrap()
                .iter()
                .map(|arg| arg.as_str().unwrap().to_string())
                .collect()
        })
        .collect()
}

#[test]
fn settlement_containment_shares_the_frozen_delivery_base() {
    if !isolated_git_identity_process(
        "worktree::tests::settlement_containment_shares_the_frozen_delivery_base",
    ) {
        return;
    }
    let repo = unique_tmp("wt-settlement-frozen-base");
    let base = init_repo(&repo);
    fixture_git(&repo, &["branch", "dispatch-base"]);
    let tip = fixture_commit(&repo, "delivery.txt", "delivered\n");
    let trace = repo.join("git-trace.json");
    fixture_git(
        &repo,
        &[
            "config",
            "--global",
            "trace2.eventTarget",
            prefrontal_process::git_path(&trace).to_str().unwrap(),
        ],
    );
    verify_only_from_base(
        &repo.to_string_lossy(),
        &tip,
        &tip,
        &tip,
        Some("dispatch-base"),
    )
    .unwrap();
    let commands = traced_git_commands(&trace);
    for reference in [
        "dispatch-base^{commit}".to_string(),
        format!("{base}^{{commit}}"),
    ] {
        assert_eq!(
            commands
                .iter()
                .filter(|args| args.contains(&reference))
                .count(),
            1,
            "dispatch base {reference} was resolved more than once: {commands:?}"
        );
    }
    fixture_git(
        &repo,
        &["config", "--global", "--unset", "trace2.eventTarget"],
    );
    let _ = std::fs::remove_dir_all(&repo);
}

#[test]
fn settlement_receipt_lookup_scans_only_new_history() {
    if !isolated_git_identity_process(
        "worktree::tests::settlement_receipt_lookup_scans_only_new_history",
    ) {
        return;
    }
    let repo = unique_tmp("wt-receipt-incremental");
    init_repo(&repo);
    let first = fixture_receipt(&repo, "settle-old");
    let repo_path = repo.to_string_lossy();
    let trace = repo.join("git-trace.json");
    fixture_git(
        &repo,
        &[
            "config",
            "--global",
            "trace2.eventTarget",
            prefrontal_process::git_path(&trace).to_str().unwrap(),
        ],
    );
    let before = git_command_count_for_test(&repo_path, "log");
    assert_eq!(
        receipt_for_key(&repo_path, "refs/heads/main", &first, "settle-old").unwrap(),
        Some(first.clone())
    );
    assert_eq!(
        receipt_for_key(&repo_path, "refs/heads/main", &first, "missing").unwrap(),
        None
    );
    let second = fixture_receipt(&repo, "settle-new");
    assert_eq!(
        receipt_for_key(&repo_path, "refs/heads/main", &second, "settle-old").unwrap(),
        Some(first.clone())
    );
    assert_eq!(
        receipt_for_key(&repo_path, "refs/heads/main", &second, "settle-new").unwrap(),
        Some(second.clone())
    );
    assert_eq!(git_command_count_for_test(&repo_path, "log") - before, 2);
    let logs: Vec<Vec<String>> = traced_git_commands(&trace)
        .into_iter()
        .filter(|args| args.iter().any(|arg| arg == "log"))
        .collect();
    assert_eq!(logs.len(), 2);
    assert!(logs[0].contains(&first));
    assert!(
        logs[1].contains(&format!("{first}..{second}")),
        "incremental log argv: {:?}",
        logs[1]
    );
    fixture_git(
        &repo,
        &["config", "--global", "--unset", "trace2.eventTarget"],
    );
    let duplicate = fixture_receipt(&repo, "settle-old");
    assert_eq!(
        receipt_for_key(&repo_path, "refs/heads/main", &duplicate, "settle-old").unwrap(),
        Some(duplicate.clone())
    );
    let _ = std::fs::remove_dir_all(&repo);
}

#[test]
fn settlement_receipt_lookup_discards_rewritten_history() {
    let repo = unique_tmp("wt-receipt-rewritten");
    let base = init_repo(&repo);
    let old = fixture_receipt(&repo, "settle-abandoned");
    let repo_path = repo.to_string_lossy();
    assert_eq!(
        receipt_for_key(&repo_path, "refs/heads/main", &old, "settle-abandoned").unwrap(),
        Some(old.clone())
    );
    fixture_git(&repo, &["reset", "--hard", &base]);
    let new = fixture_receipt(&repo, "settle-rewritten");
    assert_eq!(
        receipt_for_key(&repo_path, "refs/heads/main", &new, "settle-abandoned").unwrap(),
        None
    );
    assert_eq!(
        receipt_for_key(&repo_path, "refs/heads/main", &new, "settle-rewritten").unwrap(),
        Some(new)
    );
    let _ = std::fs::remove_dir_all(&repo);
}

#[test]
fn settlement_receipt_cold_lookup_has_no_history_window() {
    let repo = unique_tmp("wt-receipt-cold");
    init_repo(&repo);
    let receipt = fixture_receipt(&repo, "settle-ancient");
    for number in 0..256 {
        fixture_git(
            &repo,
            &[
                "commit",
                "--allow-empty",
                "-qm",
                &format!("later commit {number}"),
            ],
        );
    }
    fixture_receipt(&repo, "settle-ancient-extra");
    let tip = fixture_git(&repo, &["rev-parse", "HEAD"]);
    let repo_path = repo.to_string_lossy();
    assert_eq!(
        receipt_for_key(&repo_path, "refs/heads/main", &tip, "settle-ancient").unwrap(),
        Some(receipt)
    );
    let _ = std::fs::remove_dir_all(&repo);
}

#[test]
fn provenance_settlement_resolves_a_short_integration_branch() {
    if !isolated_git_identity_process(
        "worktree::tests::provenance_settlement_resolves_a_short_integration_branch",
    ) {
        return;
    }
    let repo = unique_tmp("wt-settlement-short-integration-ref");
    let base = init_repo(&repo);
    configure_fixture_owner(&repo);
    fixture_git(&repo, &["checkout", "-qb", "superseded"]);
    let tip = fixture_commit(&repo, "delivery.txt", "superseded delivery\n");
    fixture_git(&repo, &["checkout", "-q", "main"]);
    fixture_git(&repo, &["branch", "integration"]);
    let repo_path = repo.to_string_lossy();
    let verified = verify_and_apply_git_effect(VerifyAndApplyGitEffectInput {
        repo_path: &repo_path,
        merged_ref: &base,
        expected_integration_head: &base,
        git_effect_policy: GitEffectPolicy::ProvenanceMerge,
        left_out: &[],
        merged_with_changes: &[],
        superseded_branch: Some("superseded"),
        idempotency_key: "settle-short-integration-ref",
        integration_ref: Some("integration"),
        delivery_tip: None,
        delivery_base: None,
    })
    .unwrap();
    let receipt = verified.git_receipt.unwrap();
    assert_ne!(receipt, base);
    assert_eq!(
        fixture_git(&repo, &["rev-parse", "refs/heads/integration"]),
        receipt
    );
    assert_eq!(fixture_git(&repo, &["rev-parse", "HEAD"]), base);
    assert_eq!(
        fixture_git(&repo, &["show", "-s", "--format=%P", &receipt]),
        format!("{base} {tip}")
    );
    let _ = std::fs::remove_dir_all(&repo);
}

#[cfg(unix)]
#[test]
fn settlement_receipt_never_checks_out_the_integration_tree() {
    if !isolated_git_identity_process(
        "worktree::tests::settlement_receipt_never_checks_out_the_integration_tree",
    ) {
        return;
    }
    let repo = unique_tmp("wt-settlement-no-checkout");
    init_repo(&repo);
    configure_fixture_owner(&repo);
    fixture_git(&repo, &["checkout", "-qb", "superseded"]);
    let superseded = fixture_commit(&repo, "delivery.txt", "old delivery\n");
    fixture_git(&repo, &["checkout", "-q", "main"]);
    let integrated = fixture_commit(&repo, ".gitattributes", "README.md filter=settlement\n");
    let marker = repo.join("smudge-ran");
    let filter = repo.join("fail-smudge");
    recording_script(&filter, &marker, 1);
    fixture_git(
        &repo,
        &[
            "config",
            "filter.settlement.smudge",
            filter.to_str().unwrap(),
        ],
    );
    fixture_git(&repo, &["config", "filter.settlement.required", "true"]);
    let before_tree = fixture_git(&repo, &["rev-parse", "HEAD^{tree}"]);
    let before_worktrees = fixture_git(&repo, &["worktree", "list", "--porcelain"]);
    let verified = verify_and_apply_git_effect(VerifyAndApplyGitEffectInput {
        repo_path: &repo.to_string_lossy(),
        merged_ref: &integrated,
        expected_integration_head: &integrated,
        git_effect_policy: GitEffectPolicy::ProvenanceMerge,
        left_out: &[],
        merged_with_changes: &[],
        superseded_branch: Some("superseded"),
        idempotency_key: "settle-no-checkout",
        integration_ref: None,
        delivery_tip: None,
        delivery_base: None,
    })
    .expect("an ancestry-only receipt must not depend on checkout filters");
    let receipt = verified.git_receipt.unwrap();
    assert!(!marker.exists(), "settlement ran a checkout filter");
    assert_eq!(
        fixture_git(&repo, &["rev-parse", "HEAD^{tree}"]),
        before_tree
    );
    assert_eq!(
        fixture_git(&repo, &["show", "-s", "--format=%P", &receipt]),
        format!("{integrated} {superseded}")
    );
    assert_eq!(
        fixture_git(&repo, &["worktree", "list", "--porcelain"])
            .lines()
            .filter(|line| line.starts_with("worktree "))
            .count(),
        before_worktrees
            .lines()
            .filter(|line| line.starts_with("worktree "))
            .count()
    );
    assert_repository_commit_identity(&repo.to_string_lossy(), &receipt);
    let _ = std::fs::remove_dir_all(&repo);
}

#[test]
fn settlement_superset_records_ancestry_without_changing_tree() {
    if !isolated_git_identity_process(
        "worktree::tests::settlement_superset_records_ancestry_without_changing_tree",
    ) {
        return;
    }
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-settlement-superset");
    init_repo(&repo);
    configure_fixture_owner(&repo);
    let repo_path = repo.to_string_lossy().to_string();
    let run = |args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .output()
            .unwrap();
        assert!(output.status.success(), "git {args:?} failed");
    };
    run(&["checkout", "-qb", "mason"]);
    std::fs::write(repo.join("README.md"), "mason change\n").unwrap();
    run(&["add", "README.md"]);
    fixture_git(&repo, &["commit", "-qm", "mason"]);
    let mason_tip = git(&repo_path, &["rev-parse", "HEAD"]).unwrap();
    run(&["checkout", "-q", "main"]);
    std::fs::write(repo.join("README.md"), "mason change\naudited fix\n").unwrap();
    run(&["add", "README.md"]);
    fixture_git(&repo, &["commit", "-qm", "audited superset"]);
    let integrated = git(&repo_path, &["rev-parse", "HEAD"]).unwrap();
    let before_tree = git(&repo_path, &["rev-parse", "HEAD^{tree}"]).unwrap();

    let verified = verify_and_apply_git_effect(VerifyAndApplyGitEffectInput {
        repo_path: &repo_path,
        merged_ref: &integrated,
        expected_integration_head: &integrated,
        git_effect_policy: GitEffectPolicy::ProvenanceMerge,
        left_out: &[],
        merged_with_changes: &[],
        superseded_branch: Some("mason"),
        idempotency_key: "settle-superset",
        integration_ref: None,
        delivery_tip: None,
        delivery_base: None,
    })
    .unwrap();
    assert_eq!(verified.resolved_merged_ref, integrated);
    assert_eq!(verified.provenance_ref.as_deref(), Some("mason"));
    assert!(verified.ancestry_merge_performed);
    let receipt = verified.git_receipt.clone().expect("merge receipt");
    assert!(git(&repo_path, &["show", "-s", "--format=%B", &receipt])
        .unwrap()
        .lines()
        .any(|line| line == "Settle-Idempotency-Key: settle-superset"));
    assert_eq!(
        git(&repo_path, &["rev-parse", "HEAD^{tree}"]).unwrap(),
        before_tree
    );
    assert!(is_ancestor(&repo_path, &mason_tip, "HEAD").unwrap());
    let resumed = verify_and_apply_git_effect(VerifyAndApplyGitEffectInput {
        repo_path: &repo_path,
        merged_ref: &integrated,
        expected_integration_head: &integrated,
        git_effect_policy: GitEffectPolicy::ProvenanceMerge,
        left_out: &[],
        merged_with_changes: &[],
        superseded_branch: Some("mason"),
        idempotency_key: "settle-superset",
        integration_ref: None,
        delivery_tip: None,
        delivery_base: None,
    })
    .unwrap();
    assert_eq!(resumed.git_receipt.as_deref(), Some(receipt.as_str()));
    let _ = std::fs::remove_dir_all(&repo);
}

#[test]
fn settlement_with_existing_ancestry_records_a_receipt_without_changing_tree() {
    if !isolated_git_identity_process(
            "worktree::tests::settlement_with_existing_ancestry_records_a_receipt_without_changing_tree",
        ) {
            return;
        }
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-settlement-existing-ancestry");
    init_repo(&repo);
    configure_fixture_owner(&repo);
    fixture_git(&repo, &["checkout", "-qb", "mason"]);
    let tip = fixture_commit(&repo, "delivery.txt", "delivered\n");
    fixture_git(&repo, &["checkout", "-q", "main"]);
    fixture_git(&repo, &["merge", "--ff-only", "mason"]);
    let repo_path = repo.to_string_lossy();
    let before_tree = fixture_git(&repo, &["rev-parse", "HEAD^{tree}"]);
    let settle = |expected: &str| {
        verify_and_apply_git_effect(VerifyAndApplyGitEffectInput {
            repo_path: &repo_path,
            merged_ref: &tip,
            expected_integration_head: expected,
            git_effect_policy: GitEffectPolicy::ProvenanceMerge,
            left_out: &[],
            merged_with_changes: &[],
            superseded_branch: Some("mason"),
            idempotency_key: "settle-existing-ancestry",
            integration_ref: None,
            delivery_tip: None,
            delivery_base: None,
        })
        .unwrap()
    };

    let first = settle(&tip);
    assert!(!first.ancestry_merge_performed);
    assert_eq!(first.phase, "git_effect_recorded");
    let receipt = first
        .git_receipt
        .expect("already integrated ancestry still needs a receipt");
    assert_ne!(receipt, tip);
    assert_eq!(fixture_git(&repo, &["rev-parse", "HEAD"]), receipt);
    assert_eq!(
        fixture_git(&repo, &["show", "-s", "--format=%P", &receipt]),
        tip
    );
    assert_eq!(
        fixture_git(&repo, &["rev-parse", "HEAD^{tree}"]),
        before_tree
    );
    assert!(fixture_git(&repo, &["show", "-s", "--format=%B", &receipt])
        .lines()
        .any(|line| line == "Settle-Idempotency-Key: settle-existing-ancestry"));

    // A retry can carry either the original head or a freshly read head.
    // Both must reuse the receipt without advancing the integration branch.
    assert_eq!(settle(&tip).git_receipt.as_deref(), Some(receipt.as_str()));
    let refreshed = settle(&receipt);
    assert_eq!(refreshed.git_receipt.as_deref(), Some(receipt.as_str()));
    assert_eq!(refreshed.phase, "ancestry_already_recorded");
    assert!(!refreshed.ancestry_merge_performed);
    assert_eq!(fixture_git(&repo, &["rev-parse", "HEAD"]), receipt);
    let _ = std::fs::remove_dir_all(&repo);
}

#[test]
fn pi_style_settlement_key_is_safe_and_replays_the_same_receipt() {
    if !isolated_git_identity_process(
        "worktree::tests::pi_style_settlement_key_is_safe_and_replays_the_same_receipt",
    ) {
        return;
    }
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-settlement-pi-call-id");
    init_repo(&repo);
    configure_fixture_owner(&repo);
    let repo_path = repo.to_string_lossy().to_string();
    let run = |args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .output()
            .unwrap();
        assert!(output.status.success(), "git {args:?} failed");
    };
    run(&["checkout", "-qb", "mason"]);
    std::fs::write(repo.join("README.md"), "mason change\n").unwrap();
    run(&["add", "README.md"]);
    fixture_git(&repo, &["commit", "-qm", "mason"]);
    run(&["checkout", "-q", "main"]);
    std::fs::write(repo.join("README.md"), "mason change\naudited fix\n").unwrap();
    run(&["add", "README.md"]);
    fixture_git(&repo, &["commit", "-qm", "audited superset"]);
    let integrated = git(&repo_path, &["rev-parse", "HEAD"]).unwrap();
    let raw_key = "work-settle-ses_pi-head-call_openai|fc_11111111111111111111111111111111";
    let expected_key = "sha256-3777b10846c335f0b296d91fc84e260a5fb65bd834bd83acd125825888b23c72";

    let settle = || {
        verify_and_apply_git_effect(VerifyAndApplyGitEffectInput {
            repo_path: &repo_path,
            merged_ref: &integrated,
            expected_integration_head: &integrated,
            git_effect_policy: GitEffectPolicy::ProvenanceMerge,
            left_out: &[],
            merged_with_changes: &[],
            superseded_branch: Some("mason"),
            idempotency_key: raw_key,
            integration_ref: None,
            delivery_tip: None,
            delivery_base: None,
        })
    };
    let first = settle().expect("Pi-style call ID must settle");
    let receipt = first.git_receipt.expect("provenance receipt");
    assert!(git(&repo_path, &["show", "-s", "--format=%B", &receipt])
        .unwrap()
        .lines()
        .any(|line| line == format!("Settle-Idempotency-Key: {expected_key}")));

    let replay = settle().expect("the same raw call ID must replay its receipt");
    assert_eq!(replay.git_receipt.as_deref(), Some(receipt.as_str()));
    assert_eq!(replay.phase, "git_effect_recorded");
    let _ = std::fs::remove_dir_all(&repo);
}

// A settlement receipt dates a settlement; it does not name the refs that
// settlement recorded. The replay arms returned Verified on a receipt's mere
// existence, so a second caller could present an unintegrated delivery and be
// told it was integrated -- and the lookup matched across keys, because a key
// may legally contain `.` and the trailer was searched as a regular
// expression.
#[test]
fn a_settlement_receipt_does_not_certify_another_settlement_refs() {
    if !isolated_git_identity_process(
        "worktree::tests::a_settlement_receipt_does_not_certify_another_settlement_refs",
    ) {
        return;
    }
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-settlement-receipt-binding");
    let base = init_repo(&repo);
    configure_fixture_owner(&repo);
    let repo_path = repo.to_string_lossy().to_string();
    let run = |args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .output()
            .unwrap();
        assert!(output.status.success(), "git {args:?} failed");
    };

    // A real superseded branch, and a delivery that is NEVER integrated.
    run(&["checkout", "-qb", "superseded-a"]);
    fixture_git(
        &repo,
        &["commit", "-q", "--allow-empty", "-m", "old delivery A"],
    );
    run(&["checkout", "-qb", "delivery-b", &base]);
    std::fs::write(repo.join("delivery-b.txt"), "not integrated\n").unwrap();
    run(&["add", "delivery-b.txt"]);
    fixture_git(&repo, &["commit", "-qm", "delivery B"]);
    let delivery_b = git(&repo_path, &["rev-parse", "HEAD"]).unwrap();
    run(&["checkout", "-q", "main"]);

    let settle = |merged: &str, superseded: &str, key: &str| {
        verify_and_apply_git_effect(VerifyAndApplyGitEffectInput {
            repo_path: &repo_path,
            merged_ref: merged,
            expected_integration_head: &base,
            git_effect_policy: GitEffectPolicy::ProvenanceMerge,
            left_out: &[],
            merged_with_changes: &[],
            superseded_branch: Some(superseded),
            idempotency_key: key,
            integration_ref: Some("refs/heads/main"),
            delivery_tip: None,
            delivery_base: None,
        })
    };

    // A records provenance for its own branch and advances the integration head.
    let first = settle(&base, "superseded-a", "settle-A").unwrap();
    assert!(first.ancestry_merge_performed);
    assert!(
        git(&repo_path, &["rev-parse", "HEAD"]).unwrap() != base,
        "the provenance merge must advance the integration head"
    );

    // A's own retry still resumes on its receipt after the head moved.
    let replay = settle(&base, "superseded-a", "settle-A").unwrap();
    assert_eq!(replay.git_receipt, first.git_receipt);

    // B is genuinely absent from the integration branch.
    assert!(!is_ancestor(&repo_path, &delivery_b, "refs/heads/main").unwrap());

    // A different legal key must not match A's trailer through a regex `.`,
    // and B's own refs must not ride A's receipt under any key.
    let borrowed = settle(&delivery_b, "delivery-b", "settle.A");
    assert!(
        borrowed.is_err(),
        "an unintegrated delivery was certified by another settlement's receipt: {borrowed:?}"
    );
    let same_key_other_refs = settle(&delivery_b, "delivery-b", "settle-A");
    assert!(
        same_key_other_refs.is_err(),
        "a receipt certified refs its own settlement never recorded: {same_key_other_refs:?}"
    );
    // The merged ref carries its own claim: here the superseded branch IS
    // recorded (A's merge put it there), so only the unintegrated merged_ref
    // can refuse this.
    let unintegrated_merged = settle(&delivery_b, "superseded-a", "settle-A");
    assert!(
            unintegrated_merged.is_err(),
            "an unintegrated merged_ref was certified beside a recorded superseded branch: {unintegrated_merged:?}"
        );
    let _ = std::fs::remove_dir_all(&repo);
}

// A campaign on an integration branch settles a slice that is on that branch
// and not on main; the checked-out branch is not the authority for those items.
#[test]
fn settlement_verifies_against_the_campaign_integration_ref_not_the_checkout() {
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-settlement-integration-ref");
    init_repo(&repo);
    let repo_path = repo.to_string_lossy().to_string();
    let run = |args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .output()
            .unwrap();
        assert!(output.status.success(), "git {args:?} failed");
    };
    run(&["branch", "campaign/thinning"]);
    run(&["checkout", "-q", "campaign/thinning"]);
    std::fs::write(repo.join("slice.txt"), "slice one\n").unwrap();
    run(&["add", "slice.txt"]);
    fixture_git(&repo, &["commit", "-qm", "slice one"]);
    let slice_tip = git(&repo_path, &["rev-parse", "HEAD"]).unwrap();
    run(&["checkout", "-q", "main"]);
    assert!(!is_ancestor(&repo_path, &slice_tip, "main").unwrap());

    let verified = verify_and_apply_git_effect(VerifyAndApplyGitEffectInput {
        repo_path: &repo_path,
        merged_ref: &slice_tip,
        expected_integration_head: &slice_tip,
        git_effect_policy: GitEffectPolicy::VerifyOnly,
        left_out: &[],
        merged_with_changes: &[],
        superseded_branch: None,
        idempotency_key: "settle-on-branch",
        integration_ref: Some("campaign/thinning"),
        delivery_tip: None,
        delivery_base: None,
    })
    .unwrap();
    assert_eq!(verified.resolved_merged_ref, slice_tip);

    let refused = verify_and_apply_git_effect(VerifyAndApplyGitEffectInput {
        repo_path: &repo_path,
        merged_ref: &slice_tip,
        expected_integration_head: &git(&repo_path, &["rev-parse", "main"]).unwrap(),
        git_effect_policy: GitEffectPolicy::VerifyOnly,
        left_out: &[],
        merged_with_changes: &[],
        superseded_branch: None,
        idempotency_key: "settle-on-main",
        integration_ref: None,
        delivery_tip: None,
        delivery_base: None,
    })
    .unwrap_err();
    assert_eq!(refused.code, "not_integrated");
    let _ = std::fs::remove_dir_all(&repo);
}

fn campaign_upstream_fixture() -> (PathBuf, PathBuf, String, String) {
    let root = unique_tmp("campaign-upstream");
    let remote = root.join("remote");
    std::fs::create_dir_all(&remote).unwrap();
    let old = init_repo(&remote);
    let local = root.join("local");
    fixture_git(
        &root,
        &[
            "clone",
            &prefrontal_process::git_path_str(remote.to_str().unwrap()),
            &prefrontal_process::git_path_str(local.to_str().unwrap()),
        ],
    );
    let new = fixture_commit(&remote, "README.md", "upstream\n");
    (local, remote, old, new)
}

fn task_base_plan(local: &Path, base: Option<String>) -> (TaskWorktree, Option<String>) {
    let config = WorktreesConfig {
        root: Some(
            local
                .parent()
                .unwrap()
                .join("workers")
                .to_string_lossy()
                .into_owned(),
        ),
        hydrate_enabled: false,
        ..WorktreesConfig::default()
    };
    plan_task_worktree_with_base_notice(
        &config,
        "bg_upstream_base",
        "upstream base",
        local.to_str().unwrap(),
        base,
    )
    .unwrap()
}

#[test]
fn task_worktree_base_behind_uses_existing_upstream_tip_without_fetching() {
    let (local, remote, old, new) = campaign_upstream_fixture();
    fixture_git(&local, &["fetch", "origin"]);
    let unseen = fixture_commit(&remote, "unseen.txt", "not fetched\n");
    let (planned, notice) = task_base_plan(&local, None);
    assert_eq!(planned.base_sha, new);
    assert_ne!(planned.base_sha, unseen);
    let notice = notice.expect("a behind local branch needs a launch notice");
    assert!(notice.starts_with("Base: "));
    assert!(notice.contains("refs/remotes/origin/main"));
    assert!(notice.contains(&new));
    assert!(notice.contains("local branch is behind"));
    assert_eq!(fixture_git(&local, &["rev-parse", "HEAD"]), old);
    assert_eq!(fixture_git(&local, &["rev-parse", "origin/main"]), new);
    let persisted: TaskWorktree =
        serde_json::from_str(&serde_json::to_string(&planned).unwrap()).unwrap();
    assert_eq!(
        persisted.base_sha, new,
        "the upstream tip is the dispatch base"
    );
    let _ = std::fs::remove_dir_all(local.parent().unwrap());
}

#[test]
fn task_worktree_base_ahead_keeps_head() {
    let (local, _, _, _) = campaign_upstream_fixture();
    let head = fixture_commit(&local, "local.txt", "local\n");
    let (planned, notice) = task_base_plan(&local, None);
    assert_eq!(planned.base_sha, head);
    assert!(notice.is_none());
    let _ = std::fs::remove_dir_all(local.parent().unwrap());
}

#[test]
fn task_worktree_base_diverged_keeps_head() {
    let (local, _, _, _) = campaign_upstream_fixture();
    fixture_git(&local, &["fetch", "origin"]);
    let head = fixture_commit(&local, "local.txt", "local\n");
    let (planned, notice) = task_base_plan(&local, None);
    assert_eq!(planned.base_sha, head);
    assert!(notice.is_none());
    let _ = std::fs::remove_dir_all(local.parent().unwrap());
}

#[test]
fn task_worktree_base_equal_keeps_head() {
    let (local, _, head, _) = campaign_upstream_fixture();
    let (planned, notice) = task_base_plan(&local, None);
    assert_eq!(planned.base_sha, head);
    assert!(notice.is_none());
    let _ = std::fs::remove_dir_all(local.parent().unwrap());
}

#[test]
fn task_worktree_base_without_upstream_keeps_head() {
    let root = unique_tmp("task-base-no-upstream");
    let head = init_repo(&root);
    let (planned, notice) = task_base_plan(&root, None);
    assert_eq!(planned.base_sha, head);
    assert!(notice.is_none());
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn task_worktree_base_explicit_ref_is_not_replaced_by_upstream() {
    let (local, _, old, _) = campaign_upstream_fixture();
    fixture_git(&local, &["fetch", "origin"]);
    fixture_git(&local, &["tag", "requested-base", &old]);
    let (planned, notice) = task_base_plan(&local, Some("requested-base".to_string()));
    assert_eq!(planned.base_sha, old);
    assert!(notice.is_none());
    let _ = std::fs::remove_dir_all(local.parent().unwrap());
}

#[test]
fn campaign_fire_fetches_and_fast_forwards_the_branch_checkout() {
    let (local, remote, old, new) = campaign_upstream_fixture();
    let caller = local.parent().unwrap().join("caller");
    fixture_git(
        &local,
        &[
            "worktree",
            "add",
            "--detach",
            &prefrontal_process::git_path_str(caller.to_str().unwrap()),
        ],
    );
    std::fs::write(local.join("untracked.txt"), "leave alone").unwrap();
    assert_eq!(fixture_git(&local, &["rev-parse", "origin/main"]), old);
    let (resolved, notice) =
        prepare_campaign_integration_branch(caller.to_str().unwrap(), "main").unwrap();
    assert_eq!(resolved.sha, new);
    assert!(notice.unwrap().contains(&format!("from {old} to {new}")));
    assert_eq!(
        std::fs::read_to_string(local.join("README.md")).unwrap(),
        "upstream\n"
    );
    assert_eq!(
        fixture_git(&local, &["status", "--porcelain", "--untracked-files=no"]),
        ""
    );
    assert_eq!(fixture_git(&caller, &["rev-parse", "HEAD"]), old);
    assert_eq!(fixture_git(&remote, &["rev-parse", "HEAD"]), new);
    assert_eq!(
        std::fs::read_to_string(local.join("untracked.txt")).unwrap(),
        "leave alone"
    );
    let next = fixture_commit(&remote, "next.txt", "another upstream landing\n");
    let (resolved, notice) =
        prepare_campaign_integration_branch(caller.to_str().unwrap(), "main").unwrap();
    assert_eq!(resolved.sha, next);
    assert!(notice.unwrap().contains(&format!("from {new} to {next}")));
    assert!(local.join("next.txt").exists());
}

#[test]
fn campaign_fire_fast_forwards_a_branch_without_a_checkout() {
    let (local, _, old, new) = campaign_upstream_fixture();
    fixture_git(&local, &["checkout", "--detach"]);
    let tree = fixture_git(&local, &["write-tree"]);
    let (resolved, notice) =
        prepare_campaign_integration_branch(local.to_str().unwrap(), "main").unwrap();
    assert_eq!(resolved.sha, new);
    assert!(notice.unwrap().contains(&format!("from {old} to {new}")));
    assert_eq!(fixture_git(&local, &["rev-parse", "HEAD"]), old);
    assert_eq!(fixture_git(&local, &["write-tree"]), tree);
    assert_eq!(
        std::fs::read_to_string(local.join("README.md")).unwrap(),
        "hello\n"
    );
}

#[test]
fn campaign_fire_refuses_multiple_branch_checkouts_without_changes() {
    let (local, _, old, _) = campaign_upstream_fixture();
    let other = local.parent().unwrap().join("other checkout");
    fixture_git(
        &local,
        &[
            "worktree",
            "add",
            "--force",
            &prefrontal_process::git_path_str(other.to_str().unwrap()),
            "main",
        ],
    );
    let error = prepare_campaign_integration_branch(local.to_str().unwrap(), "main").unwrap_err();
    assert_eq!(error.code, "integration_ref_multiple_checkouts");
    assert_eq!(fixture_git(&local, &["rev-parse", "main"]), old);
    for checkout in [&local, &other] {
        assert_eq!(
            std::fs::read_to_string(checkout.join("README.md")).unwrap(),
            "hello\n"
        );
        assert_eq!(fixture_git(checkout, &["status", "--porcelain"]), "");
    }
}

#[test]
fn campaign_fire_refuses_merge_in_progress_without_checkout_changes() {
    for linked in [false, true] {
        let (local, _, old, new) = campaign_upstream_fixture();
        let holder = if linked {
            fixture_git(&local, &["checkout", "--detach"]);
            let holder = local.parent().unwrap().join("integration checkout");
            fixture_git(
                &local,
                &[
                    "worktree",
                    "add",
                    &prefrontal_process::git_path_str(holder.to_str().unwrap()),
                    "main",
                ],
            );
            holder
        } else {
            local.clone()
        };
        let tree = fixture_git(&holder, &["write-tree"]);
        let merge_head = holder.join(fixture_git(
            &holder,
            &["rev-parse", "--git-path", "MERGE_HEAD"],
        ));
        std::fs::write(&merge_head, format!("{new}\n")).unwrap();
        let error =
            prepare_campaign_integration_branch(local.to_str().unwrap(), "main").unwrap_err();
        assert_eq!(error.code, "integration_ref_operation_in_progress");
        assert!(error.message.contains("merge"), "{error}");
        assert!(error.message.contains("merge --abort"), "{error}");
        assert_eq!(fixture_git(&local, &["rev-parse", "main"]), old);
        assert_eq!(fixture_git(&holder, &["write-tree"]), tree);
        assert_eq!(
            std::fs::read_to_string(holder.join("README.md")).unwrap(),
            "hello\n"
        );
        assert_eq!(
            std::fs::read_to_string(merge_head).unwrap(),
            format!("{new}\n")
        );
    }
}

#[test]
fn campaign_fire_refuses_other_checkout_operation_markers() {
    for (marker, directory, operation) in [
        ("rebase-merge", true, "rebase"),
        ("rebase-apply", true, "rebase"),
        ("rebase-apply/applying", false, "am"),
        ("CHERRY_PICK_HEAD", false, "cherry-pick"),
        ("REVERT_HEAD", false, "revert"),
        ("sequencer", true, "cherry-pick/revert sequence"),
    ] {
        let (local, _, old, new) = campaign_upstream_fixture();
        let tree = fixture_git(&local, &["write-tree"]);
        let path = local.join(fixture_git(&local, &["rev-parse", "--git-path", marker]));
        if directory {
            std::fs::create_dir_all(&path).unwrap();
        } else {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, format!("{new}\n")).unwrap();
        }
        let error =
            prepare_campaign_integration_branch(local.to_str().unwrap(), "main").unwrap_err();
        assert_eq!(
            error.code, "integration_ref_operation_in_progress",
            "{marker}: {error}"
        );
        assert!(error.message.contains(operation), "{marker}: {error}");
        assert_eq!(fixture_git(&local, &["rev-parse", "main"]), old);
        assert_eq!(fixture_git(&local, &["write-tree"]), tree);
        assert_eq!(
            std::fs::read_to_string(local.join("README.md")).unwrap(),
            "hello\n"
        );
        assert!(path.exists());
    }
}

#[test]
fn campaign_fire_refuses_a_branch_reserved_by_a_detached_rebase() {
    for marker in ["rebase-merge", "rebase-apply"] {
        let (local, _, old, _) = campaign_upstream_fixture();
        fixture_git(&local, &["checkout", "--detach"]);
        let tree = fixture_git(&local, &["write-tree"]);
        let path = local.join(fixture_git(&local, &["rev-parse", "--git-path", marker]));
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(path.join("head-name"), "refs/heads/main\n").unwrap();
        let error =
            prepare_campaign_integration_branch(local.to_str().unwrap(), "main").unwrap_err();
        assert_eq!(error.code, "integration_ref_operation_in_progress");
        assert!(error.message.contains("rebase"), "{error}");
        assert_eq!(fixture_git(&local, &["rev-parse", "main"]), old);
        assert_eq!(fixture_git(&local, &["write-tree"]), tree);
        assert_eq!(
            std::fs::read_to_string(local.join("README.md")).unwrap(),
            "hello\n"
        );
        assert_eq!(
            std::fs::read_to_string(path.join("head-name")).unwrap(),
            "refs/heads/main\n"
        );
    }
}

#[test]
fn campaign_fire_refuses_untracked_overwrite_without_checkout_changes() {
    for ignored in [false, true] {
        let (local, remote, old, _) = campaign_upstream_fixture();
        fixture_commit(&remote, "incoming.txt", "upstream addition\n");
        if ignored {
            let exclude = local.join(".git/info/exclude");
            std::fs::create_dir_all(exclude.parent().unwrap()).unwrap();
            std::fs::write(&exclude, "incoming.txt\n").unwrap();
        }
        std::fs::write(local.join("incoming.txt"), "owner's own file\n").unwrap();
        let tree = fixture_git(&local, &["write-tree"]);
        let status = fixture_git(&local, &["status", "--porcelain"]);
        let error =
            prepare_campaign_integration_branch(local.to_str().unwrap(), "main").unwrap_err();
        assert_eq!(error.code, "integration_ref_checkout_update_failed");
        assert!(error.message.contains("incoming.txt"), "{error}");
        assert_eq!(fixture_git(&local, &["rev-parse", "main"]), old);
        assert_eq!(fixture_git(&local, &["write-tree"]), tree);
        assert_eq!(fixture_git(&local, &["status", "--porcelain"]), status);
        assert_eq!(
            std::fs::read_to_string(local.join("README.md")).unwrap(),
            "hello\n"
        );
        assert_eq!(
            std::fs::read_to_string(local.join("incoming.txt")).unwrap(),
            "owner's own file\n",
            "ignored: {ignored}"
        );
    }
}

#[test]
fn campaign_fire_never_fetches_over_a_local_branch_mapping() {
    let (local, _, old, _) = campaign_upstream_fixture();
    fixture_git(
        &local,
        &[
            "config",
            "--local",
            "remote.origin.fetch",
            "+refs/heads/*:refs/heads/*",
        ],
    );
    let error = prepare_campaign_integration_branch(local.to_str().unwrap(), "main").unwrap_err();
    assert_eq!(error.code, "integration_ref_unsafe_upstream");
    assert_eq!(fixture_git(&local, &["rev-parse", "main"]), old);
}

#[test]
fn campaign_fire_refuses_diverged_upstream_without_moving_branch() {
    let (local, _, _, new) = campaign_upstream_fixture();
    let tip = fixture_commit(&local, "local.txt", "local\n");
    let error = prepare_campaign_integration_branch(local.to_str().unwrap(), "main").unwrap_err();
    assert_eq!(error.code, "integration_ref_diverged_from_upstream");
    assert!(
        error.message.contains("log --left-right --oneline"),
        "{error}"
    );
    assert!(
        error.message.contains(&tip) && error.message.contains(&new),
        "{error}"
    );
    assert_eq!(fixture_git(&local, &["rev-parse", "main"]), tip);
}

#[test]
fn campaign_fire_refuses_tracked_dirt_in_any_branch_checkout() {
    for staged in [false, true] {
        let (local, _, old, _) = campaign_upstream_fixture();
        let other = local.parent().unwrap().join("dirty checkout");
        fixture_git(
            &local,
            &[
                "worktree",
                "add",
                "--force",
                &prefrontal_process::git_path_str(other.to_str().unwrap()),
                "main",
            ],
        );
        std::fs::write(other.join("README.md"), "owner changes\n").unwrap();
        if staged {
            fixture_git(&other, &["add", "README.md"]);
        }
        let error =
            prepare_campaign_integration_branch(local.to_str().unwrap(), "main").unwrap_err();
        assert_eq!(error.code, "integration_ref_dirty_checkout");
        let other_checkout = fixture_git(&other, &["rev-parse", "--show-toplevel"]);
        assert!(error.message.contains(&other_checkout), "{error}");
        assert!(
            error
                .message
                .contains("status --short --untracked-files=no"),
            "{error}"
        );
        assert_eq!(fixture_git(&local, &["rev-parse", "main"]), old);
        assert_eq!(
            std::fs::read_to_string(local.join("README.md")).unwrap(),
            "hello\n"
        );
        assert_eq!(
            std::fs::read_to_string(other.join("README.md")).unwrap(),
            "owner changes\n"
        );
    }
}

fn fixture_commit(dir: &Path, file: &str, text: &str) -> String {
    std::fs::write(dir.join(file), text).unwrap();
    fixture_git(dir, &["add", file]);
    fixture_git(dir, &["commit", "-qm", file]);
    fixture_git(dir, &["rev-parse", "HEAD"])
}

fn verify_only<'a>(
    repo_path: &'a str,
    merged_ref: &'a str,
    head: &'a str,
    delivery_tip: &'a str,
) -> Result<Verified, Refusal> {
    verify_only_from_base(repo_path, merged_ref, head, delivery_tip, None)
}

#[test]
fn settle_tree_containment_handles_later_edits_and_deletions() {
    let root = unique_tmp("wt-tree-later-edits");
    std::fs::create_dir_all(&root).unwrap();
    init_repo(&root);
    let base = fixture_commit(&root, "shared.txt", "first\nmiddle\nlast\n");
    fixture_git(&root, &["checkout", "-qb", "delivery"]);
    let tip = fixture_commit(&root, "shared.txt", "delivery\nmiddle\nlast\n");
    fixture_git(&root, &["checkout", "-q", "main"]);
    let path = root.to_string_lossy();
    let missing = fixture_commit(&root, "shared.txt", "first\nmiddle\nlater\n");
    assert!(
        !delivery_tree_containment(&path, &tip, &missing, Some(&base))
            .unwrap()
            .0
    );
    fixture_git(&root, &["cherry-pick", &tip]);
    let combined = fixture_git(&root, &["rev-parse", "HEAD"]);
    assert!(
        delivery_tree_containment(&path, &tip, &combined, Some(&base))
            .unwrap()
            .0
    );
    let modified = fixture_commit(&root, "shared.txt", "modified again\nmiddle\nlater\n");
    assert!(
        !delivery_tree_containment(&path, &tip, &modified, Some(&base))
            .unwrap()
            .0
    );
    fixture_git(&root, &["rm", "shared.txt"]);
    fixture_git(&root, &["commit", "-qm", "delete on main"]);
    let deleted = fixture_git(&root, &["rev-parse", "HEAD"]);
    let (contained, remaining) =
        delivery_tree_containment(&path, &tip, &deleted, Some(&base)).unwrap();
    assert!(!contained);
    assert!(remaining.contains("shared.txt"), "{remaining}");
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn settle_tree_containment_ignores_inherited_paths_from_unmerged_base() {
    let root = unique_tmp("wt-tree-unmerged-base");
    std::fs::create_dir_all(&root).unwrap();
    init_repo(&root);
    fixture_git(&root, &["checkout", "-qb", "delivery"]);
    let base = fixture_commit(&root, "starting.txt", "unmerged starting content\n");
    let tip = fixture_commit(&root, "delivery.txt", "delivery\n");
    fixture_git(&root, &["checkout", "-q", "main"]);
    fixture_git(&root, &["cherry-pick", &tip]);
    let head = fixture_git(&root, &["rev-parse", "HEAD"]);
    let (contained, remaining) =
        delivery_tree_containment(&root.to_string_lossy(), &tip, &head, Some(&base)).unwrap();
    assert!(contained, "{remaining}");
    assert!(remaining.is_empty(), "{remaining}");
    assert!(
        delivery_integrated_in(&root.to_string_lossy(), &tip, &head, Some(&base)).unwrap(),
        "only the worker's own commits require integration"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn settle_refusals_do_not_recommend_synthetic_merges() {
    let root = unique_tmp("wt-settle-refusal-remedy");
    std::fs::create_dir_all(&root).unwrap();
    let base = init_repo(&root);
    fixture_git(&root, &["checkout", "-qb", "alfonso/task/delivery"]);
    let tip = fixture_commit(&root, "delivery.txt", "delivery\n");
    fixture_git(&root, &["checkout", "-q", "main"]);
    let path = root.to_string_lossy();
    let refusal = verify_only(&path, &base, &base, &tip).unwrap_err();
    assert_eq!(refusal.code, "not_integrated");
    assert!(!refusal.message.contains("provenance_merge"), "{refusal:?}");
    assert!(refusal
        .message
        .contains("merge's commit or the branch that holds it"));
    assert!(refusal.message.contains("unintegrated=true with notes"));
    let refusal = verify_only(&path, &tip, &base, &tip).unwrap_err();
    assert_eq!(refusal.code, "not_integrated");
    assert!(!refusal.message.contains("provenance_merge"), "{refusal:?}");
    assert!(refusal.message.contains("unintegrated=true with notes"));
    std::fs::remove_dir_all(root).unwrap();
}

fn verify_only_from_base<'a>(
    repo_path: &'a str,
    merged_ref: &'a str,
    head: &'a str,
    delivery_tip: &'a str,
    delivery_base: Option<&'a str>,
) -> Result<Verified, Refusal> {
    verify_and_apply_git_effect(VerifyAndApplyGitEffectInput {
        repo_path,
        merged_ref,
        expected_integration_head: head,
        git_effect_policy: GitEffectPolicy::VerifyOnly,
        left_out: &[],
        merged_with_changes: &[],
        superseded_branch: None,
        idempotency_key: "settle-fixture",
        integration_ref: None,
        delivery_tip: Some(delivery_tip),
        delivery_base,
    })
}

fn cortexkit_added_delivery_fixture(
    prefix: &str,
    gitignore: &str,
    delivery_path: &str,
    force_add: bool,
) -> (PathBuf, String, String, String) {
    let repo = unique_tmp(prefix);
    std::fs::create_dir_all(&repo).unwrap();
    init_repo(&repo);
    fixture_git(&repo, &["config", "core.excludesFile", "/dev/null"]);
    let base = fixture_commit(&repo, ".gitignore", gitignore);
    fixture_git(&repo, &["checkout", "-qb", "delivery"]);
    let file = repo.join(delivery_path);
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, "delivered\n").unwrap();
    if force_add {
        fixture_git(&repo, &["add", "-f", delivery_path]);
    } else {
        fixture_git(&repo, &["add", delivery_path]);
    }
    fixture_git(&repo, &["commit", "-qm", "deliver cortexkit file"]);
    let tip = git(&repo.to_string_lossy(), &["rev-parse", "HEAD"]).unwrap();
    fixture_git(&repo, &["checkout", "-q", "main"]);
    fixture_git(&repo, &["cherry-pick", &tip]);
    let merged = git(&repo.to_string_lossy(), &["rev-parse", "HEAD"]).unwrap();
    (repo, base, tip, merged)
}

#[test]
fn settle_refuses_force_added_ignored_cortexkit_delivery_path() {
    let (repo, base, tip, merged) = cortexkit_added_delivery_fixture(
        "wt-settle-force-added-cortexkit",
        "/.cortexkit/*\n",
        ".cortexkit/prefrontal/reports/x.md",
        true,
    );
    let refusal =
        verify_only_from_base(&repo.to_string_lossy(), &merged, &merged, &tip, Some(&base))
            .unwrap_err();
    assert_eq!(refusal.code, "ignored_cortexkit_path");
    assert!(refusal
        .message
        .contains(".cortexkit/prefrontal/reports/x.md"));
    assert!(refusal.message.contains(".cortexkit/internal-docs/"));
    assert!(refusal.message.contains("! exception"));
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn settle_accepts_delivery_under_an_unignored_cortexkit_skills_directory() {
    let (repo, base, tip, merged) = cortexkit_added_delivery_fixture(
        "wt-settle-cortexkit-skills",
        "/.cortexkit/*\n!/.cortexkit/skills/\n",
        ".cortexkit/skills/a.md",
        false,
    );
    verify_only_from_base(&repo.to_string_lossy(), &merged, &merged, &tip, Some(&base)).unwrap();
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn settle_accepts_deletion_of_a_previously_tracked_ignored_cortexkit_file() {
    let repo = unique_tmp("wt-settle-deleted-ignored-cortexkit");
    std::fs::create_dir_all(&repo).unwrap();
    init_repo(&repo);
    fixture_git(&repo, &["config", "core.excludesFile", "/dev/null"]);
    fixture_commit(&repo, ".gitignore", "/.cortexkit/*\n");
    let ignored_file = ".cortexkit/prefrontal/reports/old.md";
    let file = repo.join(ignored_file);
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, "previously tracked\n").unwrap();
    fixture_git(&repo, &["add", "-f", ignored_file]);
    fixture_git(&repo, &["commit", "-qm", "force-add ignored file"]);
    let base = git(&repo.to_string_lossy(), &["rev-parse", "HEAD"]).unwrap();
    fixture_git(&repo, &["checkout", "-qb", "delivery"]);
    fixture_git(&repo, &["rm", ignored_file]);
    fixture_git(&repo, &["commit", "-qm", "delete ignored file"]);
    let tip = git(&repo.to_string_lossy(), &["rev-parse", "HEAD"]).unwrap();
    fixture_git(&repo, &["checkout", "-q", "main"]);
    fixture_git(&repo, &["cherry-pick", &tip]);
    let merged = git(&repo.to_string_lossy(), &["rev-parse", "HEAD"]).unwrap();

    verify_only_from_base(&repo.to_string_lossy(), &merged, &merged, &tip, Some(&base)).unwrap();
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn settle_accepts_repo_specific_worker_guide_exception() {
    let (repo, base, tip, merged) = cortexkit_added_delivery_fixture(
        "wt-settle-cortexkit-worker-guide",
        "/.cortexkit/*\n!/.cortexkit/WORKER.md\n",
        ".cortexkit/WORKER.md",
        false,
    );
    verify_only_from_base(&repo.to_string_lossy(), &merged, &merged, &tip, Some(&base)).unwrap();
    std::fs::remove_dir_all(repo).unwrap();
}

fn cortexkit_rules_at_merged_ref_fixture(
    primary_rules: &str,
    merged_rules: &str,
    delivery_path: &str,
    nested_rules: Option<(&str, &str)>,
) -> (tempfile::TempDir, String, String, String) {
    let repo = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    init_repo(repo.path());
    fixture_commit(repo.path(), ".gitignore", primary_rules);
    let file = repo.path().join(delivery_path);
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, "original\n").unwrap();
    fixture_git(repo.path(), &["add", "-f", delivery_path]);
    fixture_git(repo.path(), &["commit", "-qm", "track cortexkit file"]);
    let base = fixture_git(repo.path(), &["rev-parse", "HEAD"]);

    fixture_git(repo.path(), &["checkout", "-qb", "delivery"]);
    std::fs::write(&file, "delivered\n").unwrap();
    fixture_git(repo.path(), &["add", "-f", delivery_path]);
    fixture_git(repo.path(), &["commit", "-qm", "modify cortexkit file"]);
    let tip = fixture_git(repo.path(), &["rev-parse", "HEAD"]);
    fixture_git(
        repo.path(),
        &["checkout", "-qb", "integration/ignore-rules", "main"],
    );
    fixture_git(repo.path(), &["cherry-pick", &tip]);
    if merged_rules != primary_rules {
        fixture_commit(repo.path(), ".gitignore", merged_rules);
    }
    if let Some((path, rules)) = nested_rules {
        std::fs::create_dir_all(repo.path().join(path).parent().unwrap()).unwrap();
        std::fs::write(repo.path().join(path), rules).unwrap();
        fixture_git(repo.path(), &["add", "-f", path]);
        fixture_git(repo.path(), &["commit", "-qm", "nested ignore rules"]);
    }
    let merged = fixture_git(repo.path(), &["rev-parse", "HEAD"]);
    fixture_git(repo.path(), &["checkout", "-q", "main"]);
    (repo, base, tip, merged)
}

#[test]
fn settle_uses_worker_guide_exception_at_merged_ref_not_primary_checkout() {
    let (repo, base, tip, merged) = cortexkit_rules_at_merged_ref_fixture(
        "/.cortexkit/\n",
        "/.cortexkit/*\n!/.cortexkit/WORKER.md\n",
        ".cortexkit/WORKER.md",
        None,
    );
    let verified = verify_only_from_base(
        &repo.path().to_string_lossy(),
        "integration/ignore-rules",
        &base,
        &tip,
        Some(&base),
    )
    .unwrap();
    assert_eq!(verified.resolved_merged_ref, merged);
    assert_eq!(
        std::fs::read_to_string(repo.path().join(".gitignore")).unwrap(),
        "/.cortexkit/\n"
    );
    assert_eq!(fixture_git(repo.path(), &["status", "--porcelain"]), "");
}

#[test]
fn settle_refuses_cortexkit_path_ignored_at_merged_ref_not_primary_checkout() {
    let (repo, base, tip, merged) =
        cortexkit_rules_at_merged_ref_fixture("", "/.cortexkit/\n", ".cortexkit/WORKER.md", None);
    let refusal = verify_only_from_base(
        &repo.path().to_string_lossy(),
        "integration/ignore-rules",
        &base,
        &tip,
        Some(&base),
    )
    .unwrap_err();
    assert_eq!(refusal.code, "ignored_cortexkit_path");
    assert!(refusal.message.contains(".cortexkit/WORKER.md"));
    assert!(refusal.message.contains("integration/ignore-rules"));
    assert!(refusal.message.contains(&merged));
    assert_eq!(fixture_git(repo.path(), &["status", "--porcelain"]), "");
}

#[test]
fn settle_honors_nested_gitignore_at_merged_ref_not_primary_checkout() {
    let (repo, base, tip, merged) = cortexkit_rules_at_merged_ref_fixture(
        "/.cortexkit/*\n!/.cortexkit/skills/\n",
        "/.cortexkit/*\n!/.cortexkit/skills/\n",
        ".cortexkit/skills/private/secret.md",
        Some((".cortexkit/skills/.gitignore", "/private/\n")),
    );
    let refusal = verify_only_from_base(
        &repo.path().to_string_lossy(),
        "integration/ignore-rules",
        &base,
        &tip,
        Some(&base),
    )
    .unwrap_err();
    assert_eq!(refusal.code, "ignored_cortexkit_path");
    assert!(refusal
        .message
        .contains(".cortexkit/skills/private/secret.md"));
    assert!(refusal.message.contains(&merged));
    assert!(!repo.path().join(".cortexkit/skills/.gitignore").exists());
    assert_eq!(fixture_git(repo.path(), &["status", "--porcelain"]), "");
}

#[test]
fn settle_uses_info_exclude_but_not_personal_excludes() {
    let test_name = "worktree::tests::settle_uses_info_exclude_but_not_personal_excludes";
    if !in_fake_tools_child(test_name) {
        let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let excludes = scratch.path().join("personal-excludes");
        std::fs::write(&excludes, "/.cortexkit/WORKER.md\n").unwrap();
        let config = scratch.path().join(".gitconfig");
        std::fs::write(
            &config,
            format!(
                "[core]\n\texcludesFile = {:?}\n",
                excludes.to_string_lossy()
            ),
        )
        .unwrap();
        run_with_fake_tools(
            test_name,
            scratch.path(),
            &[("HOME", scratch.path().to_string_lossy().into_owned())],
        );
        return;
    }

    let (repo, base, tip, merged) =
        cortexkit_rules_at_merged_ref_fixture("", "", ".cortexkit/WORKER.md", None);
    let config_before = std::fs::read(repo.path().join(".git/config")).unwrap();
    let verified = verify_only_from_base(
        &repo.path().to_string_lossy(),
        "integration/ignore-rules",
        &base,
        &tip,
        Some(&base),
    )
    .unwrap();
    assert_eq!(verified.resolved_merged_ref, merged);
    std::fs::write(
        repo.path().join(".git/info/exclude"),
        "/.cortexkit/WORKER.md\n",
    )
    .unwrap();
    let refusal = verify_only_from_base(
        &repo.path().to_string_lossy(),
        "integration/ignore-rules",
        &base,
        &tip,
        Some(&base),
    )
    .unwrap_err();
    assert_eq!(refusal.code, "ignored_cortexkit_path");
    assert_eq!(
        std::fs::read(repo.path().join(".git/config")).unwrap(),
        config_before
    );
}

#[test]
fn partial_settle_refuses_ignored_cortexkit_delivery_path() {
    let (repo, base, tip, merged) = cortexkit_added_delivery_fixture(
        "wt-partial-settle-ignored-cortexkit",
        "/.cortexkit/*\n",
        ".cortexkit/prefrontal/reports/x.md",
        true,
    );
    let path = repo.to_string_lossy();
    let refusal = verify_and_apply_git_effect(VerifyAndApplyGitEffectInput {
        repo_path: &path,
        merged_ref: &merged,
        expected_integration_head: &merged,
        git_effect_policy: GitEffectPolicy::Partial,
        left_out: &[],
        merged_with_changes: &[],
        superseded_branch: None,
        idempotency_key: "partial-ignored-cortexkit",
        integration_ref: None,
        delivery_tip: Some(&tip),
        delivery_base: Some(&base),
    })
    .unwrap_err();
    assert_eq!(refusal.code, "ignored_cortexkit_path");
    assert!(refusal
        .message
        .contains(".cortexkit/prefrontal/reports/x.md"));
    std::fs::remove_dir_all(repo).unwrap();
}

fn divergent_delivery_fixture(root: &Path, file_count: usize) -> (String, String, String) {
    init_repo(root);
    for index in 0..file_count {
        std::fs::write(
            root.join(format!("differing-{index:03}.txt")),
            "first\nmiddle\nlast\n",
        )
        .unwrap();
    }
    std::fs::write(root.join("matching.txt"), "original matching content\n").unwrap();
    fixture_git(root, &["add", "-A"]);
    fixture_git(root, &["commit", "-qm", "delivery base"]);
    let base = fixture_git(root, &["rev-parse", "HEAD"]);

    fixture_git(root, &["checkout", "-qb", "delivery"]);
    for index in 0..file_count {
        std::fs::write(
            root.join(format!("differing-{index:03}.txt")),
            "delivery\nmiddle\nlast\n",
        )
        .unwrap();
    }
    std::fs::write(root.join("matching.txt"), "same content on integration\n").unwrap();
    std::fs::write(root.join("missing-from-merged.txt"), "delivery-only path\n").unwrap();
    fixture_git(root, &["add", "-A"]);
    fixture_git(root, &["commit", "-qm", "delivery"]);
    let tip = fixture_git(root, &["rev-parse", "HEAD"]);

    fixture_git(root, &["checkout", "-q", "main"]);
    for index in 0..file_count {
        std::fs::write(
            root.join(format!("differing-{index:03}.txt")),
            "first\nmiddle\nintegration\n",
        )
        .unwrap();
    }
    std::fs::write(root.join("matching.txt"), "same content on integration\n").unwrap();
    fixture_git(root, &["add", "-A"]);
    fixture_git(root, &["commit", "-qm", "independent integration"]);
    let merged = fixture_git(root, &["rev-parse", "HEAD"]);
    (base, tip, merged)
}

fn comparison_report_path(message: &str) -> PathBuf {
    let (_, remainder) = message
        .split_once("Full per-path comparison: ")
        .expect("refusal names its full comparison report");
    let (path, _) = remainder
        .split_once(". For a conflict-resolved merge")
        .expect("comparison path ends before the remedy");
    PathBuf::from(path)
}

#[test]
fn settle_not_integrated_comparison_report_is_bounded_and_complete() {
    if !git_available() {
        return;
    }
    let root = unique_tmp("wt-bounded-integration-report");
    let (base, tip, merged) = divergent_delivery_fixture(&root, 500);
    let repo_path = root.to_string_lossy();
    let refusal =
        verify_only_from_base(&repo_path, &merged, &merged, &tip, Some(&base)).unwrap_err();
    assert_eq!(refusal.code, "not_integrated", "{refusal:?}");
    assert!(
        refusal.message.len() < 4 * 1024,
        "{} bytes",
        refusal.message.len()
    );
    assert!(refusal.message.contains(&tip), "{}", refusal.message);
    assert!(refusal.message.contains(&merged), "{}", refusal.message);
    assert!(
        refusal.message.contains("1 paths matching"),
        "{}",
        refusal.message
    );
    assert!(
        refusal.message.contains("500 paths differing"),
        "{}",
        refusal.message
    );
    assert!(
        refusal.message.contains("1 paths missing"),
        "{}",
        refusal.message
    );
    assert!(
        refusal.message.contains("differing-000.txt"),
        "{}",
        refusal.message
    );
    assert!(
        refusal.message.contains("differing-003.txt"),
        "{}",
        refusal.message
    );
    assert!(
        !refusal.message.contains("differing-010.txt"),
        "{}",
        refusal.message
    );
    assert!(
        refusal.message.contains("merged_with_changes"),
        "{}",
        refusal.message
    );
    assert!(refusal.message.contains("left_out"), "{}", refusal.message);
    assert!(
        refusal
            .message
            .contains("unintegrated: true with notes only"),
        "{}",
        refusal.message
    );

    let report_path = comparison_report_path(&refusal.message);
    assert!(report_path.is_file(), "{}", report_path.display());
    let report: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&report_path).unwrap()).unwrap();
    assert_eq!(report["delivery_tip"], tip);
    assert_eq!(report["merged_ref"], merged);
    assert_eq!(report["differing_paths"].as_array().unwrap().len(), 500);
    assert_eq!(report["matching_paths"].as_array().unwrap().len(), 1);
    assert_eq!(report["matching_paths"][0]["path"], "matching.txt");
    assert_eq!(report["missing_paths"].as_array().unwrap().len(), 1);
    assert_eq!(
        report["missing_paths"][0]["path"],
        "missing-from-merged.txt"
    );
    std::fs::remove_file(report_path).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn settle_not_integrated_comparison_lists_a_single_differing_path() {
    if !git_available() {
        return;
    }
    let root = unique_tmp("wt-single-integration-difference");
    let (base, tip, merged) = divergent_delivery_fixture(&root, 1);
    let repo_path = root.to_string_lossy();
    let refusal =
        verify_only_from_base(&repo_path, &merged, &merged, &tip, Some(&base)).unwrap_err();
    assert_eq!(refusal.code, "not_integrated", "{refusal:?}");
    assert!(
        refusal.message.contains("differing-000.txt"),
        "{}",
        refusal.message
    );
    assert!(
        refusal.message.contains("1 paths differing"),
        "{}",
        refusal.message
    );
    std::fs::remove_file(comparison_report_path(&refusal.message)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn settle_not_integrated_names_only_uncontained_delivery_paths() {
    if !git_available() {
        return;
    }
    let root = unique_tmp("wt-astro-settlement-shape");
    std::fs::create_dir_all(&root).unwrap();
    init_repo(&root);
    for name in ["A", "B", "C", "D", "E"] {
        std::fs::write(root.join(name), "base\nmiddle\nlast\n").unwrap();
    }
    fixture_git(&root, &["add", "-A"]);
    fixture_git(&root, &["commit", "-qm", "delivery base"]);
    let base = fixture_git(&root, &["rev-parse", "HEAD"]);

    fixture_git(&root, &["checkout", "-qb", "delivery"]);
    for name in ["A", "B", "C", "D", "E"] {
        std::fs::write(root.join(name), "delivery\nmiddle\nlast\n").unwrap();
    }
    fixture_git(&root, &["add", "-A"]);
    fixture_git(&root, &["commit", "-qm", "delivery changes all paths"]);
    let tip = fixture_git(&root, &["rev-parse", "HEAD"]);

    fixture_git(&root, &["checkout", "-q", "main"]);
    std::fs::write(root.join("A"), "target\nmiddle\nlast\n").unwrap();
    for name in ["B", "C", "D", "E"] {
        std::fs::write(root.join(name), "base\nmiddle\ntarget\n").unwrap();
    }
    fixture_git(&root, &["add", "-A"]);
    fixture_git(&root, &["commit", "-qm", "unrelated target edits"]);

    let mut cherry_pick = Command::git();
    clear_git_identity_environment(&mut cherry_pick);
    let conflict = cherry_pick
        .args(["-c", "user.email=t@t.t", "-c", "user.name=t"])
        .args(["cherry-pick", &tip])
        .current_dir(&root)
        .output()
        .unwrap();
    assert!(
        !conflict.status.success(),
        "A must require a hand resolution",
    );
    assert_eq!(
        fixture_git(&root, &["diff", "--name-only", "--diff-filter=U"]),
        "A",
        "expected a conflict in A only: {}",
        String::from_utf8_lossy(&conflict.stderr)
    );
    for name in ["B", "C", "D", "E"] {
        assert_eq!(
            std::fs::read(root.join(name)).unwrap(),
            b"delivery\nmiddle\ntarget\n",
            "{name} must have merged cleanly"
        );
    }
    std::fs::write(root.join("A"), "target\nmiddle\nlast\n").unwrap();
    fixture_git(&root, &["add", "-A"]);
    fixture_git(&root, &["commit", "-qm", "resolve delivery conflict"]);
    let partial = fixture_git(&root, &["rev-parse", "HEAD"]);

    let repo_path = root.to_string_lossy();
    let refusal =
        verify_only_from_base(&repo_path, &partial, &partial, &tip, Some(&base)).unwrap_err();
    assert_eq!(refusal.code, "not_integrated", "{refusal:?}");
    let named_paths = refusal
        .message
        .split_once("Comparison still differs on: ")
        .unwrap()
        .1
        .split_once("\nFull per-path comparison: ")
        .unwrap()
        .0;
    assert_eq!(named_paths, "1 file\n- A", "{}", refusal.message);
    let report_path = comparison_report_path(&refusal.message);
    let report: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&report_path).unwrap()).unwrap();
    assert_eq!(report["differing_paths"].as_array().unwrap().len(), 1);
    assert_eq!(report["differing_paths"][0]["path"], "A");
    assert_eq!(report["missing_paths"].as_array().unwrap().len(), 0);
    let matching = report["matching_paths"].as_array().unwrap();
    assert_eq!(matching.len(), 4);
    for (record, name) in matching.iter().zip(["B", "C", "D", "E"]) {
        assert_eq!(record["path"], name);
        // Integration kept the delivery's change and an independent edit,
        // so containment does not require identical whole-file blobs.
        assert_ne!(record["delivery"]["object"], record["merged"]["object"]);
    }
    for (changed, left_out) in [(vec!["A".into()], vec![]), (vec![], vec!["A".into()])] {
        verify_partial_containment(
            &repo_path,
            &tip,
            &partial,
            Some(&base),
            PartialIntegrationPaths {
                declared_delivery_paths: None,
                merged_with_changes: &changed,
                left_out: &left_out,
            },
        )
        .unwrap();
    }
    // Listing a contained path as changed is harmless, but calling it left out is wrong.
    verify_partial_containment(
        &repo_path,
        &tip,
        &partial,
        Some(&base),
        PartialIntegrationPaths {
            declared_delivery_paths: None,
            merged_with_changes: &["A".into(), "B".into()],
            left_out: &[],
        },
    )
    .unwrap();
    let refusal = verify_partial_containment(
        &repo_path,
        &tip,
        &partial,
        Some(&base),
        PartialIntegrationPaths {
            declared_delivery_paths: None,
            merged_with_changes: &["A".into()],
            left_out: &["B".into()],
        },
    )
    .unwrap_err();
    assert_eq!(refusal.code, "partial_left_out_mismatch");
    assert!(refusal
        .message
        .contains("Listed paths whose delivered change merged_ref already contains: B"));

    partial_verify(&root, &tip, &partial, &["A".into()], &[]).unwrap();

    fixture_git(&root, &["checkout", "-qb", "fully-contained", &base]);
    fixture_git(&root, &["cherry-pick", &tip]);
    let fully_contained = fixture_git(&root, &["rev-parse", "HEAD"]);
    verify_only_from_base(
        &repo_path,
        &fully_contained,
        &fully_contained,
        &tip,
        Some(&base),
    )
    .unwrap();

    std::fs::remove_file(report_path).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn settle_accepts_contained_delivery_from_old_base_after_cherry_pick_or_squash() {
    assert!(
        git_available(),
        "Git is required for settlement containment"
    );
    for squash in [false, true] {
        let root = unique_tmp("wt-old-base-contained-delivery");
        init_repo(&root);
        for name in ["delivered.txt", "branch-only.txt"] {
            std::fs::write(root.join(name), "base\n").unwrap();
        }
        fixture_git(&root, &["add", "-A"]);
        fixture_git(&root, &["commit", "-qm", "old dispatch base"]);
        let base = fixture_git(&root, &["rev-parse", "HEAD"]);

        fixture_git(&root, &["checkout", "-qb", "delivery"]);
        // The worker inherited a newer baseline than its recorded dispatch
        // base; that baseline is not part of the declared delivery.
        std::fs::write(root.join("branch-only.txt"), "worker baseline\n").unwrap();
        fixture_git(&root, &["add", "-A"]);
        fixture_git(&root, &["commit", "-qm", "inherited baseline"]);
        std::fs::write(root.join("delivered.txt"), "delivered change\n").unwrap();
        fixture_git(&root, &["add", "-A"]);
        fixture_git(&root, &["commit", "-qm", "delivery"]);
        let tip = fixture_git(&root, &["rev-parse", "HEAD"]);

        fixture_git(&root, &["checkout", "-q", "main"]);
        std::fs::write(root.join("branch-only.txt"), "main moved on\n").unwrap();
        fixture_git(&root, &["add", "-A"]);
        fixture_git(&root, &["commit", "-qm", "main replaces inherited content"]);
        let before = fixture_git(&root, &["rev-parse", "HEAD"]);
        let repo_path = root.to_string_lossy();
        let declared = ["delivered.txt".to_string()];
        let settle = |merged_ref: &str| {
            verify_and_apply_git_effect_with_delivery_paths(
                VerifyAndApplyGitEffectInput {
                    repo_path: &repo_path,
                    merged_ref,
                    expected_integration_head: merged_ref,
                    git_effect_policy: GitEffectPolicy::VerifyOnly,
                    left_out: &[],
                    merged_with_changes: &[],
                    superseded_branch: None,
                    idempotency_key: "old-base-contained-delivery",
                    integration_ref: None,
                    delivery_tip: Some(&tip),
                    delivery_base: Some(&base),
                },
                Some(&declared),
            )
        };

        let refusal = settle(&before).unwrap_err();
        assert_eq!(refusal.code, "not_integrated", "{refusal:?}");
        let preview = refusal
            .message
            .split_once("Comparison still differs on: ")
            .unwrap()
            .1;
        assert!(
            preview.starts_with("1 file\n- delivered.txt\n"),
            "{}",
            refusal.message
        );
        assert!(!refusal.message.contains("none determined"), "{refusal:?}");
        std::fs::remove_file(comparison_report_path(&refusal.message)).unwrap();

        if squash {
            std::fs::write(root.join("delivered.txt"), "delivered change\n").unwrap();
            fixture_git(&root, &["add", "-A"]);
            fixture_git(&root, &["commit", "-qm", "squashed delivery"]);
        } else {
            fixture_git(&root, &["cherry-pick", &tip]);
        }
        let merged = fixture_git(&root, &["rev-parse", "HEAD"]);
        assert!(!is_ancestor(&repo_path, &tip, &merged).unwrap());
        assert!(integration_evidence(&repo_path, &tip, &merged, Some(&base))
            .unwrap()
            .is_none());
        assert_eq!(
            changed_paths(&repo_path, &tip, &merged).unwrap(),
            ["branch-only.txt"]
        );
        let verified = settle(&merged).unwrap();
        assert_eq!(verified.resolved_merged_ref, merged);
        assert_eq!(
            verified.integration_note.as_deref(),
            Some("content-equivalent (squash/rewrite)")
        );
        assert!(!verified.ancestry_merge_performed);
        assert_eq!(fixture_git(&root, &["rev-parse", "HEAD"]), merged);
        assert!(fixture_git(&root, &["status", "--porcelain"]).is_empty());
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[test]
fn settle_not_integrated_comparison_bounds_missing_paths() {
    if !git_available() {
        return;
    }
    let root = unique_tmp("wt-bounded-missing-report");
    let (base, _, merged) = divergent_delivery_fixture(&root, 0);
    fixture_git(&root, &["checkout", "-q", "delivery"]);
    for index in 0..500 {
        std::fs::write(root.join(format!("missing-{index:03}.txt")), "delivery\n").unwrap();
    }
    fixture_git(&root, &["add", "-A"]);
    fixture_git(&root, &["commit", "-qm", "more missing files"]);
    let tip = fixture_git(&root, &["rev-parse", "HEAD"]);
    fixture_git(&root, &["checkout", "-q", "main"]);
    let repo_path = root.to_string_lossy();
    let refusal =
        verify_only_from_base(&repo_path, &merged, &merged, &tip, Some(&base)).unwrap_err();
    assert_eq!(refusal.code, "not_integrated", "{refusal:?}");
    assert!(refusal.message.len() < 4 * 1024, "{}", refusal.message);
    assert!(
        refusal.message.contains("501 paths missing"),
        "{}",
        refusal.message
    );
    assert!(
        refusal.message.contains("0 paths differing"),
        "{}",
        refusal.message
    );
    assert!(
        refusal.message.contains("missing-000.txt"),
        "{}",
        refusal.message
    );
    assert!(
        refusal.message.contains("missing-004.txt"),
        "{}",
        refusal.message
    );
    assert!(
        !refusal.message.contains("missing-010.txt"),
        "{}",
        refusal.message
    );
    let report_path = comparison_report_path(&refusal.message);
    let report: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&report_path).unwrap()).unwrap();
    assert_eq!(report["missing_paths"].as_array().unwrap().len(), 501);
    assert!(report["missing_paths"]
        .as_array()
        .unwrap()
        .iter()
        .any(|record| { record["path"] == "missing-499.txt" && record["merged"].is_null() }));
    std::fs::remove_file(report_path).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn settle_campaign_and_ordinary_refusals_share_bounded_comparison_shape() {
    if !git_available() {
        return;
    }
    let root = unique_tmp("wt-campaign-comparison-shape");
    let (base, tip, merged) = divergent_delivery_fixture(&root, 15);
    let repo_path = root.to_string_lossy();
    let ordinary =
        verify_only_from_base(&repo_path, &merged, &merged, &tip, Some(&base)).unwrap_err();
    assert_eq!(ordinary.code, "not_integrated", "{ordinary:?}");
    let CampaignLanding::NotFound(campaign) =
        locate_campaign_landing(&repo_path, &tip, &base, &merged, "main", &merged, None).unwrap()
    else {
        panic!("unmerged delivery must not have a campaign landing");
    };
    // An ordinary refusal goes on to say what its comparison id would accept.
    let remedy = campaign.split_once("Merge the delivery").unwrap().1;
    let ordinary = ordinary.message.split_once("Merge the delivery").unwrap().1;
    let accepted = ordinary.strip_prefix(remedy).expect(ordinary);
    assert!(
        accepted.starts_with("\n16 delivered files differ at merged_ref: 15 are changed"),
        "{accepted}"
    );
    assert!(campaign.contains("15 paths differing"), "{campaign}");
    assert!(campaign.contains("1 paths missing"), "{campaign}");
    assert!(!campaign.contains("differing-010.txt"), "{campaign}");
    std::fs::remove_file(comparison_report_path(&campaign)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

fn fixture_preservation_commit(repo: &Path, file: &str, reason: &str) -> String {
    std::fs::write(repo.join(file), "recovery artifact\n").unwrap();
    fixture_git(repo, &["add", file]);
    let output = core_commit_git_raw(
        &repo.to_string_lossy(),
        &[
            "commit",
            "-qm",
            &preservation_commit_message("bg_settle", reason, None),
        ],
    )
    .unwrap();
    assert!(output.status.success(), "{}", git_failure(&output));
    fixture_git(repo, &["rev-parse", "HEAD"])
}

#[test]
fn settle_excludes_trailer_preservation_tip_with_repository_identity() {
    if !isolated_git_identity_process(
        "worktree::tests::settle_excludes_trailer_preservation_tip_with_repository_identity",
    ) {
        return;
    }
    let root = unique_tmp("wt-settle-preserved-merged");
    let base = init_repo(&root);
    configure_fixture_owner(&root);
    fixture_git(&root, &["checkout", "-qb", "delivery"]);
    let work = fixture_commit(&root, "work.txt", "reviewed work\n");
    let first_save = fixture_preservation_commit(&root, "recovery.txt", "reclaim");
    let tip = fixture_preservation_commit(&root, "second-recovery.txt", "retry");
    assert_repository_commit_identity(&root.to_string_lossy(), &tip);
    fixture_git(&root, &["checkout", "-q", "main"]);
    fixture_git(&root, &["merge", "--ff-only", &work]);
    // A stale origin ref must not make an authoritative local merge ambiguous.
    fixture_git(&root, &["update-ref", "refs/remotes/origin/main", &base]);
    let verified =
        verify_only_from_base(&root.to_string_lossy(), "main", &work, &tip, Some(&base)).unwrap();
    assert_eq!(verified.resolved_merged_ref, work);
    let note = verified.integration_note.unwrap();
    assert!(
        note.contains("excluded core-authored preservation commits"),
        "{note}"
    );
    assert!(
        note.contains(&tip) && note.contains(&first_save) && note.contains(&work),
        "{note}"
    );
    assert_eq!(fixture_git(&root, &["rev-parse", "HEAD"]), work);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn settle_preservation_tip_cannot_hide_unmerged_parent() {
    if !isolated_git_identity_process(
        "worktree::tests::settle_preservation_tip_cannot_hide_unmerged_parent",
    ) {
        return;
    }
    let root = unique_tmp("wt-settle-preserved-unmerged");
    let base = init_repo(&root);
    configure_fixture_owner(&root);
    fixture_git(&root, &["checkout", "-qb", "delivery"]);
    let work = fixture_commit(&root, "work.txt", "unmerged work\n");
    let tip = fixture_preservation_commit(&root, "recovery.txt", "reclaim");
    fixture_git(&root, &["checkout", "-q", "main"]);
    let refusal = verify_only_from_base(&root.to_string_lossy(), "main", &base, &tip, Some(&base))
        .unwrap_err();
    assert_eq!(refusal.code, "not_integrated");
    assert!(refusal.message.contains(&work), "{refusal}");
    assert!(refusal.message.contains("work.txt"), "{refusal}");
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn settle_preservation_recognition_requires_trailer_or_exact_legacy_author_and_subject() {
    let root = unique_tmp("wt-settle-preserved-identity");
    let base = init_repo(&root);
    fixture_git(&root, &["checkout", "-qb", "delivery"]);
    let work = fixture_commit(&root, "work.txt", "reviewed work\n");
    fixture_git(&root, &["checkout", "-q", "main"]);
    fixture_git(&root, &["merge", "--ff-only", &work]);
    for (author, subject, body) in [
        (
            "Worker <worker@example.com>",
            RECLAIM_AUTOCOMMIT_SUBJECT,
            "No preservation trailer",
        ),
        (
            "Alfonso Campaign <campaign@cortexkit.local>",
            RECLAIM_AUTOCOMMIT_SUBJECT,
            "",
        ),
        (
            "Worker <campaign@cortexkit.local>",
            PREVIOUS_RECLAIM_AUTOCOMMIT_SUBJECT,
            "",
        ),
        (
            "Alfonso Campaign <worker@example.com>",
            PREVIOUS_RECLAIM_AUTOCOMMIT_SUBJECT,
            "",
        ),
        (
            "Alfonso Campaign <campaign@cortexkit.local>",
            "reviewed work product",
            "Alfonso-Preserved: reclaim",
        ),
        (
            "Worker <worker@example.com>",
            RECLAIM_AUTOCOMMIT_SUBJECT,
            "Alfonso-Preserved: unknown",
        ),
        (
            "Worker <worker@example.com>",
            RECLAIM_AUTOCOMMIT_SUBJECT,
            "Alfonso-Preserved: reclaim\n\nThis is body text, not a trailer.",
        ),
    ] {
        fixture_git(&root, &["checkout", "-qB", "delivery", &work]);
        std::fs::create_dir_all(root.join(".cortexkit")).unwrap();
        std::fs::write(root.join(".cortexkit/recovery.txt"), "must be reviewed\n").unwrap();
        fixture_git(&root, &["add", ".cortexkit/recovery.txt"]);
        fixture_git(
            &root,
            &["commit", "-qm", subject, "-m", body, "--author", author],
        );
        let tip = fixture_git(&root, &["rev-parse", "HEAD"]);
        fixture_git(&root, &["checkout", "-q", "main"]);
        let refusal =
            verify_only_from_base(&root.to_string_lossy(), "main", &work, &tip, Some(&base))
                .unwrap_err();
        assert_eq!(
            refusal.code, "not_integrated",
            "author={author}, subject={subject}"
        );
        assert!(
            refusal.message.contains(".cortexkit/recovery.txt"),
            "{refusal}"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn settle_excludes_legacy_author_preservation_tip() {
    let root = unique_tmp("wt-settle-preserved-legacy");
    let base = init_repo(&root);
    fixture_git(&root, &["checkout", "-qb", "delivery"]);
    let work = fixture_commit(&root, "work.txt", "reviewed work\n");
    std::fs::write(root.join("recovery.txt"), "legacy save\n").unwrap();
    fixture_git(&root, &["add", "recovery.txt"]);
    fixture_git(
        &root,
        &[
            "commit",
            "-qm",
            PREVIOUS_RECLAIM_AUTOCOMMIT_SUBJECT,
            "--author",
            "Alfonso Campaign <campaign@cortexkit.local>",
        ],
    );
    let tip = fixture_git(&root, &["rev-parse", "HEAD"]);
    fixture_git(&root, &["checkout", "-q", "main"]);
    fixture_git(&root, &["merge", "--ff-only", &work]);
    let verified =
        verify_only_from_base(&root.to_string_lossy(), "main", &work, &tip, Some(&base)).unwrap();
    assert!(verified.integration_note.unwrap().contains(&tip));
    assert_eq!(
        delivery_containment_tip(&root.to_string_lossy(), &tip).unwrap(),
        (work, vec![tip])
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn settle_containment_counts_only_net_delivery_paths_after_later_changes() {
    let root = unique_tmp("wt-settle-net-paths");
    init_repo(&root);
    fixture_commit(&root, "shared.txt", "first\nmiddle\nlast\n");
    fixture_commit(&root, "unrelated.txt", "original public content\n");
    fixture_git(&root, &["checkout", "-qb", "delivery"]);
    let base = fixture_commit(&root, "inherited.txt", "unmerged starting content\n");
    let tip = fixture_commit(&root, "shared.txt", "delivery\nmiddle\nlast\n");
    fixture_git(&root, &["checkout", "-q", "main"]);
    fixture_commit(&root, "shared.txt", "delivery\nmiddle\nlater\n");
    let target = fixture_commit(&root, "unrelated.txt", "later unrelated work\n");
    let path = root.to_string_lossy();
    let (contained, remaining) =
        delivery_tree_remaining(&path, &tip, &target, Some(&base)).unwrap();
    assert!(contained, "{remaining:?}");
    assert!(remaining.is_empty(), "{remaining:?}");
    verify_only_from_base(&path, "main", &target, &tip, Some(&base)).unwrap();
    let missing = fixture_commit(&root, "shared.txt", "first\nmiddle\nlater\n");
    let (contained, remaining) =
        delivery_tree_remaining(&path, &tip, &missing, Some(&base)).unwrap();
    assert!(!contained);
    assert_eq!(remaining, vec!["shared.txt"]);
    let refusal = verify_only_from_base(&path, "main", &missing, &tip, Some(&base)).unwrap_err();
    assert_eq!(refusal.code, "not_integrated");
    assert!(!refusal.message.contains("inherited.txt"), "{refusal}");
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn rewritten_delivery_blob_check_covers_renames_deletions_binary_and_modes() {
    fn per_path_oracle(repo: &str, base: &str, tip: &str, merged: &str) -> Vec<String> {
        changed_paths(repo, base, tip)
            .unwrap()
            .into_iter()
            .filter(|path| {
                let output = git_raw(
                    repo,
                    &[
                        "--literal-pathspecs",
                        "diff",
                        "--quiet",
                        "--no-ext-diff",
                        "--no-textconv",
                        tip,
                        merged,
                        "--",
                        path,
                    ],
                )
                .unwrap();
                match output.status.code() {
                    Some(0) => false,
                    Some(1) => true,
                    _ => panic!("{}", git_failure(&output)),
                }
            })
            .collect()
    }
    let repo = unique_tmp("wt-rewritten-blob-paths");
    std::fs::create_dir_all(&repo).unwrap();
    fixture_git(&repo, &["init", "-q", "-b", "main"]);
    fixture_commit(&repo, "old.txt", "renamed content\n");
    fixture_commit(&repo, "deleted.txt", "removed content\n");
    fixture_commit(&repo, "replaced", "file before delivery\n");
    let base = fixture_commit(&repo, "script.sh", "echo hello\n");
    fixture_git(&repo, &["checkout", "-qb", "alfonso/task/rename"]);
    fixture_git(&repo, &["mv", "old.txt", "new.txt"]);
    fixture_git(&repo, &["rm", "deleted.txt", "replaced"]);
    let unusual = [
        "space name.txt",
        "apostrophe's name.txt",
        "türkçe-日本語.txt",
        // These names contain control characters, a colon, or an asterisk, which Windows forbids.
        #[cfg(unix)]
        "line\n\tname.txt",
        #[cfg(unix)]
        ":(glob)*.txt",
    ];
    for name in unusual {
        std::fs::write(repo.join(name), "added content\n").unwrap();
    }
    std::fs::write(repo.join("binary.dat"), [0, 255, 1, 0]).unwrap();
    fixture_git(&repo, &["add", "-A"]);
    fixture_git(&repo, &["update-index", "--chmod=+x", "script.sh"]);
    fixture_git(&repo, &["commit", "-qm", "delivery"]);
    let tip = fixture_git(&repo, &["rev-parse", "HEAD"]);
    // Copy exactly the delivery tree to a parentless public commit.
    let tree = fixture_git(&repo, &["rev-parse", "HEAD^{tree}"]);
    let merged = fixture_git(&repo, &["commit-tree", &tree, "-m", "squash on new root"]);
    let path = repo.to_string_lossy();
    let mut expected_paths: Vec<_> = unusual.into_iter().map(str::to_string).collect();
    expected_paths.extend(
        [
            "binary.dat",
            "deleted.txt",
            "new.txt",
            "old.txt",
            "replaced",
            "script.sh",
        ]
        .map(str::to_string),
    );
    expected_paths.sort();
    assert_eq!(changed_paths(&path, &base, &tip).unwrap(), expected_paths);
    assert!(common_ancestor(&path, &tip, &merged).unwrap().is_none());
    assert_eq!(
        delivery_blob_remaining(&path, &base, &tip, &merged).unwrap(),
        per_path_oracle(&path, &base, &tip, &merged)
    );
    assert!(delivery_blob_remaining(&path, &base, &tip, &merged)
        .unwrap()
        .is_empty());
    fixture_git(&repo, &["checkout", "-qb", "rewritten", &merged]);
    fixture_commit(&repo, "old.txt", "renamed content\n");
    fixture_commit(&repo, "deleted.txt", "removed content\n");
    std::fs::write(repo.join("binary.dat"), [0, 254, 1, 0]).unwrap();
    fixture_git(&repo, &["add", "binary.dat"]);
    fixture_git(&repo, &["update-index", "--chmod=-x", "script.sh"]);
    fixture_git(&repo, &["commit", "-qm", "partially incorrect copy"]);
    let partial = fixture_git(&repo, &["rev-parse", "HEAD"]);
    assert_eq!(
        delivery_blob_remaining(&path, &base, &tip, &partial).unwrap(),
        per_path_oracle(&path, &base, &tip, &partial)
    );
    assert_eq!(
        delivery_blob_remaining(&path, &base, &tip, &partial).unwrap(),
        ["binary.dat", "deleted.txt", "old.txt", "script.sh"]
    );
    fixture_git(&repo, &["rm", "new.txt"]);
    std::fs::create_dir(repo.join("replaced")).unwrap();
    std::fs::write(
        repo.join("replaced/child.txt"),
        "directory after deletion\n",
    )
    .unwrap();
    for name in unusual {
        std::fs::write(repo.join(name), "wrong content\n").unwrap();
    }
    std::fs::write(repo.join("binary.dat"), [0, 254, 1, 0]).unwrap();
    fixture_git(&repo, &["add", "-A"]);
    // Stage raw path bytes without asking the filesystem to accept them.
    let blob = fixture_git(&repo, &["rev-parse", ":binary.dat"]);
    let mut entry = format!("100644 {blob}\t").into_bytes();
    entry.extend_from_slice(b"unrelated-\xff.txt\0");
    let mut cmd = core_git_command(&repo);
    cmd.args(["update-index", "-z", "--index-info"]);
    let out = run_core_git(cmd, Some(&entry), Instant::now() + CORE_GIT_TIMEOUT).unwrap();
    assert!(out.status.success(), "{}", git_failure(&out));
    fixture_git(&repo, &["update-index", "--chmod=-x", "script.sh"]);
    fixture_git(&repo, &["commit", "-qm", "incorrect copy"]);
    let wrong = fixture_git(&repo, &["rev-parse", "HEAD"]);
    assert_eq!(
        delivery_blob_remaining(&path, &base, &tip, &wrong).unwrap(),
        per_path_oracle(&path, &base, &tip, &wrong)
    );
    assert_eq!(
        delivery_blob_remaining(&path, &base, &tip, &wrong).unwrap(),
        expected_paths
    );
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn settle_300_changed_files_uses_bounded_git_invocations() {
    let repo = unique_tmp("wt-settle-bounded-git");
    let base = init_repo(&repo);
    fixture_git(&repo, &["checkout", "-qb", "delivery"]);
    for index in 0..300 {
        std::fs::write(repo.join(format!("file-{index:03}.txt")), "delivery\n").unwrap();
    }
    fixture_git(&repo, &["add", "-A"]);
    fixture_git(&repo, &["commit", "-qm", "delivery"]);
    let tip = fixture_git(&repo, &["rev-parse", "HEAD"]);
    let tree = fixture_git(&repo, &["rev-parse", "HEAD^{tree}"]);
    let merged = fixture_git(
        &repo,
        &["commit-tree", &tree, "-p", &base, "-m", "squashed delivery"],
    );
    fixture_git(&repo, &["checkout", "-q", "main"]);
    fixture_git(&repo, &["reset", "--hard", &merged]);
    let path = repo.to_string_lossy();
    let before = git_spawn_count_at_for_test(&path);
    let verified = verify_only_from_base(&path, &merged, &merged, &tip, Some(&base)).unwrap();
    let calls = git_spawn_count_at_for_test(&path) - before;
    assert_eq!(verified.resolved_merged_ref, merged);
    assert!(
        calls > 0 && calls <= 40,
        "300-file settlement used {calls} git invocations (limit 40)"
    );
    let later = fixture_commit(&repo, "file-000.txt", "later integration edit\n");
    let before = git_spawn_count_at_for_test(&path);
    let landing =
        locate_campaign_landing(&path, &tip, &base, &later, "main", &later, None).unwrap();
    let calls = git_spawn_count_at_for_test(&path) - before;
    assert!(
        matches!(landing, CampaignLanding::Earlier(ref commit) if *commit == merged),
        "{landing:?}"
    );
    assert!(
        calls > 0 && calls <= 60,
        "300-file campaign landing used {calls} git invocations (limit 60)"
    );
    std::fs::remove_dir_all(repo).unwrap();
}

/// Git before 2.40 can't be told the merge base, so it gets one from two
/// throwaway commits. The tests run with a newer Git, so both ways are compared.
#[test]
fn a_virtual_merge_is_the_same_when_git_cannot_be_told_the_base() {
    use super::virtual_merge::MergeWay;

    let repo = unique_tmp("wt-virtual-merge-base");
    let base = init_repo(&repo);
    fixture_git(&repo, &["checkout", "-qb", "delivery"]);
    let tip = fixture_commit(&repo, "delivered.txt", "delivery\n");
    fixture_git(&repo, &["checkout", "-q", "main"]);
    let other = fixture_commit(&repo, "other.txt", "main\n");
    // The delivery is in the history, but its file isn't in the tree.
    let tree = format!("{other}^{{tree}}");
    let dropped = fixture_git(
        &repo,
        &[
            "commit-tree",
            &tree,
            "-p",
            &other,
            "-p",
            &tip,
            "-m",
            "dropped",
        ],
    );
    let conflicting = fixture_commit(&repo, "delivered.txt", "main\n");
    let path = repo.to_string_lossy();
    let objects = git_commands::MergeObjects::for_raw(&path).unwrap();
    for (merged, clean) in [(&other, true), (&dropped, true), (&conflicting, false)] {
        let read = |way| {
            let merge = super::virtual_merge::virtual_merge_by(
                way,
                &mut |step| objects.step(&path, step),
                Some(&base),
                [merged, &tip],
            )
            .unwrap();
            assert_eq!(merge.clean, clean, "{merge:?}");
            let conflicts = merge
                .conflicts
                .map(|paths| paths.into_keys().collect::<Vec<_>>());
            (merge.tree.unwrap(), conflicts)
        };
        let without = read(if prefrontal_process::git_at_least(2, 38) {
            MergeWay::MergeTreeFindsBase
        } else {
            MergeWay::Index
        });
        assert!(clean || without.1.as_deref() == Some(&["delivered.txt".to_owned()][..]));
        if prefrontal_process::git_at_least(2, 40) {
            assert_eq!(read(MergeWay::MergeTree).1, without.1);
            // The markers inside a conflicting file name the two commits.
            if clean {
                assert_eq!(read(MergeWay::MergeTree).0, without.0);
            }
        }
    }
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn manifest_blob_batches_preserve_sizes_missing_paths_and_lossy_text() {
    let repo = unique_tmp("wt-manifest-batches");
    init_repo(&repo);
    let names: Vec<_> = (0..501)
        .map(|index| format!("manifest-{index:03}.txt"))
        .chain([
            "space name.txt".to_string(),
            "apostrophe's name.txt".to_string(),
            "日本語.txt".to_string(),
        ])
        .collect();
    for (index, name) in names.iter().enumerate() {
        let content: &[u8] = match index % 3 {
            0 => b"",
            1 => b"no final newline",
            _ => b"lossy\xff\n",
        };
        std::fs::write(repo.join(name), content).unwrap();
    }
    fixture_git(&repo, &["add", "-A"]);
    fixture_git(&repo, &["commit", "-qm", "manifest blobs"]);
    let tip = fixture_git(&repo, &["rev-parse", "HEAD"]);
    let mut requested: Vec<_> = names.iter().map(String::as_str).collect();
    requested.push("absent.txt");
    let path = repo.to_string_lossy();
    let actual = show_files_at_revision(&path, &tip, &requested).unwrap();
    assert_eq!(actual.len(), names.len());
    for name in &names {
        assert_eq!(
            actual[name],
            String::from_utf8_lossy(&std::fs::read(repo.join(name)).unwrap())
        );
    }
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn campaign_candidate_batches_preserve_first_parent_search() {
    let repo = unique_tmp("wt-campaign-path-batches");
    let base = init_repo(&repo);
    fixture_git(&repo, &["checkout", "-qb", "delivery"]);
    for index in 0..501 {
        std::fs::write(repo.join(format!("file-{index:03}.txt")), "delivery\n").unwrap();
    }
    fixture_git(&repo, &["add", "-A"]);
    fixture_git(&repo, &["commit", "-qm", "delivery"]);
    let tip = fixture_git(&repo, &["rev-parse", "HEAD"]);
    let tree = fixture_git(&repo, &["rev-parse", "HEAD^{tree}"]);
    let merged = fixture_git(
        &repo,
        &["commit-tree", &tree, "-p", &base, "-m", "squashed"],
    );
    fixture_git(&repo, &["checkout", "-q", "main"]);
    fixture_git(&repo, &["reset", "--hard", &merged]);
    fixture_commit(&repo, "file-000.txt", "later first batch\n");
    let restored = fixture_commit(&repo, "file-000.txt", "delivery\n");
    let later = fixture_commit(&repo, "file-500.txt", "later second batch\n");
    let path = repo.to_string_lossy();
    let landing =
        locate_campaign_landing(&path, &tip, &base, &later, "main", &later, None).unwrap();
    assert!(
        matches!(landing, CampaignLanding::Earlier(ref commit) if *commit == restored),
        "{landing:?}"
    );
    std::fs::remove_dir_all(repo).unwrap();
}

// A worker can start from a commit that exists only on its own task branch.
// When that starting commit's content reaches main as a different commit
// (a different patch ID) and the worker's own commit is cherry-picked
// cleanly, the delivery is on main. Measuring it from the merge base instead
// of the recorded base counted the starting commit as delivery and refused
// the settlement.
#[test]
fn a_delivery_based_on_an_unmerged_commit_settles_on_its_own_commits() {
    if !git_available() {
        return;
    }
    let fixture = unmerged_base_fixture("wt-settle-unmerged-base");
    let repo_path = fixture.repo.to_string_lossy().to_string();
    let verified = verify_only_from_base(
        &repo_path,
        &fixture.picked,
        &fixture.picked,
        &fixture.delivery,
        Some(&fixture.base),
    )
    .unwrap();
    assert_eq!(verified.resolved_merged_ref, fixture.picked);
    // Without the recorded base, patch matching still includes the starting
    // commit and cannot prove equivalence. The virtual merge independently
    // proves that its content and the delivery are already present.
    assert!(
        patch_integration_evidence(&repo_path, &fixture.delivery, &fixture.picked, None)
            .unwrap()
            .is_none()
    );
    verify_only_from_base(
        &repo_path,
        &fixture.picked,
        &fixture.picked,
        &fixture.delivery,
        None,
    )
    .unwrap();
    let _ = std::fs::remove_dir_all(&fixture.repo);
}

// The recorded base only excuses the starting commit. The worker's own
// commits still have to be on main: a later commit on the same branch that
// was never picked is refused.
#[test]
fn a_delivery_based_on_an_unmerged_commit_still_needs_its_own_commits_merged() {
    if !git_available() {
        return;
    }
    let fixture = unmerged_base_fixture("wt-settle-unmerged-base-unpicked");
    let repo_path = fixture.repo.to_string_lossy().to_string();
    let refused = verify_only_from_base(
        &repo_path,
        &fixture.picked,
        &fixture.picked,
        &fixture.unpicked,
        Some(&fixture.base),
    )
    .unwrap_err();
    assert_eq!(refused.code, "not_integrated", "{refused:?}");
    assert!(refused.message.contains(&fixture.unpicked), "{refused:?}");
    let _ = std::fs::remove_dir_all(&fixture.repo);
}

struct UnmergedBaseFixture {
    repo: PathBuf,
    /// The worker's starting commit, only on the task branch.
    base: String,
    /// The worker's commit that main received by cherry-pick.
    delivery: String,
    /// A later worker commit main never received.
    unpicked: String,
    /// Main after the cherry-pick.
    picked: String,
}

fn unmerged_base_fixture(name: &str) -> UnmergedBaseFixture {
    let repo = unique_tmp(name);
    std::fs::create_dir_all(&repo).unwrap();
    fixture_git(&repo, &["init", "-q", "-b", "main"]);
    let root = fixture_commit(&repo, "README.md", "hello\n");
    fixture_git(&repo, &["checkout", "-qb", "alfonso/task/unmerged-base"]);
    let base = fixture_commit(&repo, "feature.txt", "feature\n");
    let delivery = fixture_commit(&repo, "delivery.txt", "delivery\n");
    let unpicked = fixture_commit(&repo, "unpicked.txt", "never picked\n");
    fixture_git(&repo, &["checkout", "-q", "main"]);
    // The starting commit's change lands on main bundled with another
    // file, so no patch on main matches it.
    std::fs::write(repo.join("feature.txt"), "feature\n").unwrap();
    std::fs::write(repo.join("other.txt"), "other\n").unwrap();
    fixture_git(&repo, &["add", "feature.txt", "other.txt"]);
    fixture_git(&repo, &["commit", "-qm", "feature with other"]);
    fixture_git(&repo, &["cherry-pick", &delivery]);
    let picked = fixture_git(&repo, &["rev-parse", "HEAD"]);
    assert_eq!(
        fixture_git(&repo, &["merge-base", &delivery, &picked]),
        root
    );
    // No commit on main is patch-identical to the starting commit; the
    // picked delivery commit is.
    let cherry = fixture_git(&repo, &["cherry", &picked, &delivery]);
    assert!(cherry.contains(&format!("+ {base}")), "{cherry}");
    assert!(cherry.contains(&format!("- {delivery}")), "{cherry}");
    UnmergedBaseFixture {
        repo,
        base,
        delivery,
        unpicked,
        picked,
    }
}

#[test]
fn settlement_resolves_a_branch_again_immediately_after_a_commit() {
    if !git_available() {
        return;
    }
    let root = unique_tmp("wt-settle-branch-after-commit");
    let base = init_repo(&root);
    fixture_git(&root, &["checkout", "-qb", "mason"]);
    let delivery = fixture_commit(&root, "slice.txt", "delivery\n");
    fixture_git(
        &root,
        &["update-ref", "refs/remotes/origin/main", &delivery],
    );
    fixture_git(&root, &["checkout", "-q", "main"]);
    let repo = root.to_string_lossy();

    let refused = verify_only_from_base(&repo, "main", &base, &delivery, Some(&base)).unwrap_err();
    assert_eq!(refused.code, "merged_ref_local_remote_differ");
    assert!(
        refused.message.contains(&format!(
            "ambiguous in repository {repo}: local main {} (does not contain the delivery)",
            &base[..12]
        )),
        "{refused:?}"
    );

    fixture_git(
        &root,
        &["merge", "--no-ff", "-qm", "integrate delivery", "mason"],
    );
    let merged = fixture_git(&root, &["rev-parse", "HEAD"]);
    for name in ["main", "refs/heads/main"] {
        let verified = verify_only_from_base(&repo, name, &merged, &delivery, Some(&base))
            .unwrap_or_else(|refusal| panic!("{name}: {refusal:?}"));
        assert_eq!(verified.resolved_merged_ref, merged);
    }
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn settlement_resolves_a_new_loose_branch_over_its_old_packed_ref() {
    if !git_available() {
        return;
    }
    let root = unique_tmp("wt-settle-loose-over-packed");
    let base = init_repo(&root);
    fixture_git(&root, &["checkout", "-qb", "mason"]);
    let delivery = fixture_commit(&root, "slice.txt", "delivery\n");
    fixture_git(
        &root,
        &["update-ref", "refs/remotes/origin/main", &delivery],
    );
    fixture_git(&root, &["checkout", "-q", "main"]);
    fixture_git(&root, &["pack-refs", "--all", "--prune"]);
    let packed_path = root.join(".git/packed-refs");
    let packed = std::fs::read_to_string(&packed_path).unwrap();
    assert!(packed
        .lines()
        .any(|line| line == format!("{base} refs/heads/main")));
    assert!(!root.join(".git/refs/heads/main").exists());
    let repo = root.to_string_lossy();
    assert_eq!(
        optional_commit(&repo, "refs/heads/main").unwrap(),
        Some(base.clone())
    );

    fixture_git(
        &root,
        &["merge", "--no-ff", "-qm", "integrate delivery", "mason"],
    );
    let merged = fixture_git(&root, &["rev-parse", "HEAD"]);
    assert_eq!(std::fs::read_to_string(&packed_path).unwrap(), packed);
    assert_eq!(
        std::fs::read_to_string(root.join(".git/refs/heads/main"))
            .unwrap()
            .trim(),
        merged
    );
    for name in ["main", "refs/heads/main"] {
        let verified = verify_only_from_base(&repo, name, &merged, &delivery, Some(&base))
            .unwrap_or_else(|refusal| panic!("{name}: {refusal:?}"));
        assert_eq!(verified.resolved_merged_ref, merged);
    }

    fixture_git(&root, &["reset", "--hard", &base]);
    let refused = verify_only_from_base(&repo, "main", &base, &delivery, Some(&base)).unwrap_err();
    assert_eq!(refused.code, "merged_ref_local_remote_differ");
    fixture_git(&root, &["update-ref", "-d", "refs/remotes/origin/main"]);
    let refused = verify_only_from_base(&repo, "main", &base, &delivery, Some(&base)).unwrap_err();
    assert_eq!(refused.code, "not_integrated");
    let _ = std::fs::remove_dir_all(root);
}

// A seat's local branch can sit where it was created while the pushed branch
// carries the slice. Resolving the name to the stale local ref recorded the
// wrong provenance without a word; the name has to be refused, with both
// commits and which one holds the delivery, until the caller says which.
#[test]
fn a_branch_name_whose_local_ref_lags_origin_is_refused_naming_both_shas() {
    if !git_available() {
        return;
    }
    let root = unique_tmp("wt-settle-stale-local-branch");
    let upstream = root.join("upstream");
    let seat = root.join("seat");
    std::fs::create_dir_all(&upstream).unwrap();
    fixture_git(&upstream, &["init", "-q", "-b", "main"]);
    fixture_commit(&upstream, "README.md", "hello\n");
    fixture_git(&upstream, &["branch", "registry"]);
    fixture_git(
        &root,
        &[
            "clone",
            "-q",
            &prefrontal_process::git_path_str(&upstream.to_string_lossy()),
            &prefrontal_process::git_path_str(&seat.to_string_lossy()),
        ],
    );
    fixture_git(&seat, &["branch", "registry", "origin/registry"]);
    let stale_local = fixture_git(&seat, &["rev-parse", "registry"]);
    // The slice lands on the upstream registry branch and is fetched, so
    // origin/registry moves while the local registry stays put.
    fixture_git(&upstream, &["checkout", "-q", "registry"]);
    let slice = fixture_commit(&upstream, "slice.txt", "registry slice\n");
    fixture_git(&seat, &["fetch", "-q", "origin"]);
    assert_eq!(fixture_git(&seat, &["rev-parse", "origin/registry"]), slice);
    let seat_path = seat.to_string_lossy().to_string();
    let head = fixture_git(&seat, &["rev-parse", "HEAD"]);

    for name in ["registry", "refs/heads/registry"] {
        let refused = verify_only(&seat_path, name, &head, &slice).unwrap_err();
        assert_eq!(
            refused.code, "merged_ref_local_remote_differ",
            "{refused:?}"
        );
        assert!(
            refused.message.contains(&format!(
                "local registry {} (does not contain the delivery)",
                &stale_local[..12],
            )),
            "{refused:?}"
        );
        assert!(
            refused.message.contains(&format!(
                "origin/registry {} (contains the delivery)",
                &slice[..12]
            )),
            "{refused:?}"
        );
    }

    // The full SHA the caller means resolves as it always did.
    let verified = verify_only(&seat_path, &slice, &head, &slice).unwrap();
    assert_eq!(verified.resolved_merged_ref, slice);

    // Once the local branch is level with origin the name resolves again.
    fixture_git(&seat, &["branch", "-f", "registry", "origin/registry"]);
    let verified = verify_only(&seat_path, "registry", &head, &slice).unwrap();
    assert_eq!(verified.resolved_merged_ref, slice);
    let _ = std::fs::remove_dir_all(&root);
}

fn local_remote_mismatch_fixture(
    root: &Path,
    file_count: usize,
    target_commits: usize,
) -> (String, String, String, String) {
    // The fixture adds one missing path alongside the differing paths.
    let (base, tip, _) = divergent_delivery_fixture(root, file_count - 1);
    // Change only the last line on the target, so the first-line delivery
    // edit stays uncontained without a merge conflict blocking the search.
    let target_contents = |last: &str| format!("first\nmiddle\n{last}\n");
    for index in 0..target_commits {
        fixture_commit(
            root,
            "differing-000.txt",
            &target_contents(&format!("unmerged target {index}")),
        );
    }
    let local = fixture_git(root, &["rev-parse", "HEAD"]);
    let remote = fixture_commit(
        root,
        "differing-000.txt",
        &target_contents("newer remote content"),
    );
    fixture_git(root, &["update-ref", "refs/remotes/origin/main", &remote]);
    fixture_git(root, &["reset", "--hard", &local]);
    (base, tip, local, remote)
}

#[test]
fn campaign_settle_local_remote_mismatch_remedies_require_branch() {
    let root = unique_tmp("wt-campaign-settle-ref-remedies");
    let base = init_repo(&root);
    let branch = "campaign/sidekick-lanes";
    fixture_git(&root, &["branch", branch]);
    let delivery = fixture_commit(&root, "slice.txt", "delivery\n");
    let remote_ref = format!("refs/remotes/origin/{branch}");
    fixture_git(&root, &["update-ref", &remote_ref, &delivery]);
    let repo_path = root.to_string_lossy();

    for reference in [branch.to_string(), format!("refs/heads/{branch}")] {
        let refusal = locate_campaign_landing(
            &repo_path, &delivery, &base, &reference, branch, &base, None,
        )
        .unwrap_err();
        assert_eq!(refusal.code, "merged_ref_local_remote_differ");
        assert_eq!(
                refusal.message.lines().last().unwrap(),
                format!(
                    "Bring the local branch level with origin/campaign/sidekick-lanes with `git -C '{}' branch -f 'campaign/sidekick-lanes' 'origin/campaign/sidekick-lanes'`, then settle again with merged_ref=\"campaign/sidekick-lanes\".",
                    prefrontal_process::git_path(&root).display(),
                ),
            );
        assert!(!refusal.message.contains("Pass the full SHA"));
    }

    let standalone = verify_only(&repo_path, branch, &delivery, &delivery).unwrap_err();
    assert_eq!(standalone.code, "merged_ref_local_remote_differ");
    assert_eq!(
            standalone.message.lines().last().unwrap(),
            "Pass the full SHA of the commit that carries the delivery, or bring the local branch level with origin/campaign/sidekick-lanes, then settle again.",
        );

    fixture_git(
        &root,
        &["branch", "-f", branch, &format!("origin/{branch}")],
    );
    require_campaign_merge(&repo_path, "slice", branch, branch, &delivery).unwrap();
    assert!(matches!(
        locate_campaign_landing(&repo_path, &delivery, &base, branch, branch, &delivery, None,)
            .unwrap(),
        CampaignLanding::AtMergedRef,
    ));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn campaign_settle_local_remote_mismatch_requires_fetch_merge_when_not_safe_to_force() {
    let root = unique_tmp("wt-campaign-settle-ref-fetch-merge");
    let base = init_repo(&root);
    let delivery = fixture_commit(&root, "slice.txt", "delivery\n");
    let branch = "campaign/sidekick-lanes";
    let remote_ref = format!("refs/remotes/origin/{branch}");
    fixture_git(&root, &["checkout", "-qb", branch, &base]);
    let local = fixture_commit(&root, "local.txt", "local\n");
    let remote_missing_delivery = fixture_commit(&root, "remote.txt", "remote\n");
    fixture_git(&root, &["reset", "--hard", &local]);
    let repo_path = root.to_string_lossy();

    for remote in [&delivery, &remote_missing_delivery] {
        fixture_git(&root, &["update-ref", &remote_ref, remote]);
        let refusal =
            locate_campaign_landing(&repo_path, &delivery, &base, branch, branch, &local, None)
                .unwrap_err();
        assert_eq!(refusal.code, "merged_ref_local_remote_differ");
        assert_eq!(
                refusal.message.lines().last().unwrap(),
                format!(
                    "Bring the local branch level with origin/campaign/sidekick-lanes by fetching origin/campaign/sidekick-lanes (`git -C '{}' fetch origin 'campaign/sidekick-lanes'`) and merging it into campaign/sidekick-lanes, ensuring the branch contains the delivery, then settle again with merged_ref=\"campaign/sidekick-lanes\".",
                    prefrontal_process::git_path(&root).display(),
                ),
            );
        assert!(!refusal.message.contains("branch -f"));
        assert!(!refusal.message.contains("Pass the full SHA"));
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn campaign_settle_bare_sha_mismatch_remedy_requires_branch() {
    let root = unique_tmp("wt-campaign-settle-sha-remedy");
    let base = init_repo(&root);
    let branch = "campaign/sidekick-lanes";
    fixture_git(&root, &["branch", branch]);
    let delivery = fixture_commit(&root, "slice.txt", "delivery\n");
    let repo_path = root.to_string_lossy();

    for sha in [
        delivery.as_str(),
        &delivery[..12],
        &delivery[..7],
        &delivery[..4],
    ] {
        let refusal = require_campaign_merge(&repo_path, "slice", sha, branch, &base).unwrap_err();
        assert_eq!(refusal.code, "campaign_integration_mismatch");
        assert_eq!(
                refusal.message,
                format!("slice slice is merged to {sha} while the campaign integrates on campaign/sidekick-lanes. Settle with the integration branch `campaign/sidekick-lanes` once it contains {sha}, or move the campaign with work(action=\"integrate\", id=\"<campaign>\", integration_ref=\"<a branch that contains it>\")."),
            );
        assert!(!refusal
            .message
            .contains(&format!("integration_ref=\"{sha}\"")));
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn settle_local_remote_mismatch_caps_57_differing_paths() {
    let root = unique_tmp("wt-stale-ref-57-paths");
    let (base, tip, local, remote) = local_remote_mismatch_fixture(&root, 57, 70);
    let repo_path = root.to_string_lossy();
    let refusal = verify_only_from_base(&repo_path, "main", &local, &tip, Some(&base)).unwrap_err();
    assert_eq!(refusal.code, "merged_ref_local_remote_differ");
    let message = &refusal.message;
    assert_eq!(message.matches(&local[..12]).count(), 1, "{message}");
    assert_eq!(message.matches(&remote[..12]).count(), 1, "{message}");
    assert!(!message.contains(&local), "{message}");
    assert!(!message.contains(&remote), "{message}");
    assert!(message.contains("local main"), "{message}");
    assert!(message.contains("origin/main"), "{message}");
    assert_eq!(
        message.matches("line_equivalence_search_cut_off").count(),
        2,
        "{message}"
    );
    assert!(message.contains("57 files"), "{message}");
    assert!(
        message.lines().any(|line| line == "and 47 more"),
        "{message}"
    );
    let expected: Vec<_> = (0..10)
        .map(|index| format!("differing-{index:03}.txt"))
        .collect();
    let shown: Vec<_> = message
        .lines()
        .filter_map(|line| line.strip_prefix("- "))
        .collect();
    assert_eq!(shown, expected, "{message}");
    for path in (0..56)
        .map(|index| format!("differing-{index:03}.txt"))
        .chain(std::iter::once("missing-from-merged.txt".to_string()))
    {
        assert!(message.matches(&path).count() <= 1, "{path}: {message}");
    }
    assert_eq!(
        message
            .matches("Pass the full SHA of the commit that carries the delivery")
            .count(),
        1,
        "{message}"
    );
    assert!(
        message.contains("bring the local branch level with origin/main, then settle again"),
        "{message}"
    );
    assert!(
        !message.contains("Files that would still change"),
        "{message}"
    );

    // A full SHA bypasses ref ambiguity but must retain a single bounded cutoff preview.
    let cutoff = verify_only_from_base(&repo_path, &local, &local, &tip, Some(&base)).unwrap_err();
    assert_eq!(cutoff.code, "line_equivalence_search_cut_off");
    assert!(cutoff.message.contains("57 files"), "{cutoff:?}");
    assert!(
        cutoff
            .message
            .lines()
            .any(|line| line == "and 47 more (10 of 57 delivered paths listed)"),
        "{cutoff:?}"
    );
    let shown: Vec<_> = cutoff
        .message
        .lines()
        .filter_map(|line| line.strip_prefix("- "))
        .collect();
    assert_eq!(shown, expected, "{cutoff:?}");
    assert!(
        cutoff.message.contains("merged_with_changes or left_out"),
        "{cutoff:?}"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn settle_local_remote_mismatch_lists_all_3_differing_paths() {
    let root = unique_tmp("wt-stale-ref-3-paths");
    let (base, tip, local, _) = local_remote_mismatch_fixture(&root, 3, 0);
    let refusal = verify_only_from_base(&root.to_string_lossy(), "main", &local, &tip, Some(&base))
        .unwrap_err();
    assert_eq!(refusal.code, "merged_ref_local_remote_differ");
    let message = &refusal.message;
    assert!(message.contains("3 files"), "{message}");
    let expected = [
        "differing-000.txt",
        "differing-001.txt",
        "missing-from-merged.txt",
    ];
    let shown: Vec<_> = message
        .lines()
        .filter_map(|line| line.strip_prefix("- "))
        .collect();
    assert_eq!(shown, expected, "{message}");
    for path in expected {
        assert_eq!(message.matches(path).count(), 1, "{path}: {message}");
    }
    assert!(!message.contains(" more"), "{message}");
    assert!(message.contains("Pass the full SHA"), "{message}");
    std::fs::remove_dir_all(root).unwrap();
}

// Integration is a fact about the merged ref, not about the checked-out
// branch: a slice merged to a feature branch is integrated there, including
// as a cherry-picked copy, and a ref that lacks it is still refused.
#[test]
fn a_delivery_is_integrated_when_the_merged_ref_itself_carries_it() {
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-settle-integration-branch");
    std::fs::create_dir_all(&repo).unwrap();
    fixture_git(&repo, &["init", "-q", "-b", "main"]);
    let base = fixture_commit(&repo, "README.md", "hello\n");
    let repo_path = repo.to_string_lossy().to_string();
    fixture_git(&repo, &["checkout", "-qb", "mason"]);
    let delivery = fixture_commit(&repo, "slice.txt", "registry slice\n");
    fixture_git(&repo, &["checkout", "-qb", "registry", &base]);
    fixture_git(
        &repo,
        &["merge", "-q", "--no-ff", "-m", "merge slice", "mason"],
    );
    let registry = fixture_git(&repo, &["rev-parse", "HEAD"]);
    fixture_git(&repo, &["checkout", "-qb", "picked", &base]);
    fixture_commit(&repo, "other.txt", "unrelated\n");
    fixture_git(&repo, &["cherry-pick", &delivery]);
    let picked = fixture_git(&repo, &["rev-parse", "HEAD"]);
    fixture_git(&repo, &["checkout", "-q", "main"]);
    assert!(!is_ancestor(&repo_path, &delivery, "HEAD").unwrap());

    let verified = verify_only(&repo_path, "registry", &base, &delivery).unwrap();
    assert_eq!(verified.resolved_merged_ref, registry);
    let verified = verify_only(&repo_path, "picked", &base, &delivery).unwrap();
    assert_eq!(verified.resolved_merged_ref, picked);

    let refused = verify_only(&repo_path, "main", &base, &delivery).unwrap_err();
    assert_eq!(refused.code, "not_integrated");
    assert!(refused.message.contains(&delivery), "{refused:?}");
    let _ = std::fs::remove_dir_all(&repo);
}

fn absorbed_version_fixture(dependency: bool, wrong_code: bool) -> (PathBuf, String, String) {
    let repo = unique_tmp(&format!("wt-absorbed-version-{dependency}-{wrong_code}"));
    std::fs::create_dir_all(&repo).unwrap();
    fixture_git(&repo, &["init", "-q", "-b", "main"]);
    let section = if dependency {
        "[dependencies]"
    } else {
        "[package]"
    };
    let manifest = |version: &str| format!("{section}\nversion = \"{version}\"\n");
    fixture_commit(&repo, "Cargo.toml", &manifest("0.1.0"));
    fixture_commit(&repo, "package.json", "{\n  \"version\": \"0.1.0\"\n}\n");
    fixture_commit(&repo, "Cargo.lock", "version = \"0.1.0\"\n");
    fixture_commit(&repo, "code.rs", "old\n");
    fixture_git(&repo, &["checkout", "-qb", "delivery"]);
    std::fs::write(repo.join("Cargo.toml"), manifest("0.1.1")).unwrap();
    std::fs::write(
        repo.join("package.json"),
        "{\n  \"version\": \"0.1.1\"\n}\n",
    )
    .unwrap();
    std::fs::write(repo.join("Cargo.lock"), "version = \"0.1.1\"\n").unwrap();
    std::fs::write(repo.join("code.rs"), "new\n").unwrap();
    fixture_git(&repo, &["add", "-A"]);
    fixture_git(&repo, &["commit", "-qm", "delivery"]);
    let delivery = fixture_git(&repo, &["rev-parse", "HEAD"]);
    fixture_git(&repo, &["checkout", "-q", "main"]);
    std::fs::write(repo.join("Cargo.toml"), manifest("0.1.1")).unwrap();
    std::fs::write(
        repo.join("package.json"),
        "{\n  \"version\": \"0.1.1\"\n}\n",
    )
    .unwrap();
    std::fs::write(repo.join("Cargo.lock"), "version = \"0.1.1\"\n").unwrap();
    fixture_git(&repo, &["add", "-A"]);
    fixture_git(&repo, &["commit", "-qm", "parallel version bumps"]);
    fixture_git(&repo, &["cherry-pick", &delivery]);
    if wrong_code {
        fixture_commit(&repo, "code.rs", "wrong\n");
    }
    // The later bump changes 0.1.1 to 0.1.2, not the worker's 0.1.0 to 0.1.1 edit.
    fixture_commit(&repo, "Cargo.toml", &manifest("0.1.2"));
    let target = fixture_git(&repo, &["rev-parse", "HEAD"]);
    (repo, delivery, target)
}

#[test]
fn settle_accepts_absorbed_manifest_noise_and_reports_lines() {
    let (repo, delivery, target) = absorbed_version_fixture(false, false);
    let verified = verify_only(&repo.to_string_lossy(), &target, &target, &delivery).unwrap();
    assert_eq!(verified.absent_manifest_noise.len(), 3);
    for file in ["Cargo.toml", "package.json", "Cargo.lock"] {
        assert!(
            verified
                .absent_manifest_noise
                .iter()
                .any(|s| s.starts_with(&format!("{file}:"))
                    && s.contains("0.1.0")
                    && s.contains("0.1.1")),
            "{verified:?}"
        );
    }
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn cached_line_equivalence_diffs_are_shared() {
    let repo = unique_tmp("shared-line-diff");
    std::fs::create_dir_all(&repo).unwrap();
    fixture_git(&repo, &["init", "-q", "-b", "main"]);
    let base = fixture_commit(&repo, "large.txt", &format!("{}\n", "a".repeat(128 * 1024)));
    let tip = fixture_commit(&repo, "large.txt", &format!("{}\n", "b".repeat(128 * 1024)));
    let first = changed_lines(&repo.to_string_lossy(), &base, &tip).unwrap();
    assert_ne!(first.exact.lines, 0);
    let readers = (0..7)
        .map(|_| changed_lines(&repo.to_string_lossy(), &base, &tip).unwrap())
        .collect::<Vec<_>>();
    assert!(readers.iter().all(|reader| Arc::ptr_eq(&first, reader)));
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn digests_of_normalized_diffs_differ_where_the_lines_differ() {
    let digest =
        |diff: &str| normalized_digest(&diff.split('\n').map(str::as_bytes).collect::<Vec<_>>());
    let text = |index: &str, hunk: &str, lines: &str| {
        format!("diff --git a/f b/f\nindex {index}\n--- a/f\n+++ b/f\n@@ {hunk} @@\n{lines}\n")
    };
    let first = digest(&text("1111..2222 100644", "-1 +1", "-ab\n+c"));
    assert_eq!(first.lines, 6);
    // Blob IDs, positions and empty lines are left out.
    let moved = digest(&text("3333..4444 100644", "-9 +9", "-ab\n\n+c"));
    assert_eq!(first, moved);
    for other in [
        text("1111..2222 100755", "-1 +1", "-ab\n+c"),
        text("1111..2222 100644", "-1 +1", "-a\nb+c"),
        text("1111..2222 100644", "-1 +1", "+c\n-ab"),
        text("1111..2222 100644", "-1 +1", "-ab"),
    ] {
        assert_ne!(first, digest(&other), "{other}");
    }
    let binary = "diff --git a/f b/f\nindex 1111..2222 100644\nBinary files a/f and b/f differ\n";
    assert_ne!(digest(binary), digest(&binary.replace("2222", "3333")));
    assert_eq!(digest("\n@@ -1 +1 @@\n"), LinesDigest::default());
}

#[test]
fn repeated_line_equivalence_search_reuses_commit_keyed_diffs_and_shows() {
    let (repo, delivery, target) = absorbed_version_fixture(false, false);
    let repo_path = repo.to_string_lossy().to_string();
    LINE_EQUIVALENCE_GIT_READS.with(|reads| reads.set(0));
    let first = patch_integration_evidence(&repo_path, &delivery, &target, None).unwrap();
    let cold = LINE_EQUIVALENCE_GIT_READS.with(std::cell::Cell::get);
    assert!(
        cold > 0,
        "the first search must diff the ranges and show the manifests"
    );
    LINE_EQUIVALENCE_GIT_READS.with(|reads| reads.set(0));
    let second = patch_integration_evidence(&repo_path, &delivery, &target, None).unwrap();
    assert_eq!(first, second);
    assert_eq!(
        LINE_EQUIVALENCE_GIT_READS.with(std::cell::Cell::get),
        0,
        "a repeated search over the same commits must not start git diff or git show again"
    );
    // A cold search shows the same manifest at the same commit for several
    // ranges; the second show must come from the cache.
    let shown = show_file_at_revision(&repo_path, &delivery, "Cargo.toml").unwrap();
    LINE_EQUIVALENCE_GIT_READS.with(|reads| reads.set(0));
    assert_eq!(
        show_file_at_revision(&repo_path, &delivery, "Cargo.toml").unwrap(),
        shown
    );
    assert!(shown.is_some_and(|text| text.contains("0.1.1")));
    assert_eq!(
        LINE_EQUIVALENCE_GIT_READS.with(std::cell::Cell::get),
        0,
        "showing a manifest at a commit already shown must not start git show"
    );
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn negative_containment_and_cutoff_verdicts_are_cached_by_frozen_tips() {
    for count in [4, 70] {
        let (repo, delivery, target) = unmerged_line_equivalence_history(true, count);
        let repo_path = repo.to_string_lossy();
        let before = git_spawn_count_for_test();
        let first = patch_integration_evidence(&repo_path, &delivery, &target, None);
        assert!(git_spawn_count_for_test() > before);
        if count == 70 {
            assert_eq!(
                first.as_ref().unwrap_err().code,
                "line_equivalence_search_cut_off"
            );
        } else {
            assert_eq!(first, Ok(None));
        }
        LINE_EQUIVALENCE_DIFF_CALLS.with(|calls| calls.set(0));
        let before = git_spawn_count_for_test();
        assert_eq!(
            patch_integration_evidence(&repo_path, &delivery, &target, None),
            first
        );
        assert_eq!(
            git_spawn_count_for_test(),
            before,
            "a cached verdict must not repeat cherry, merge-base or diff"
        );
        LINE_EQUIVALENCE_DIFF_CALLS.with(|calls| assert_eq!(calls.get(), 0));
        // HEAD must resolve before cache lookup rather than making the diff
        // cache miss because it was given a moving ref name.
        let before = git_spawn_count_for_test();
        assert_eq!(
            patch_integration_evidence(&repo_path, &delivery, "HEAD", None),
            first
        );
        assert_eq!(git_spawn_count_for_test() - before, 1);
        fixture_git(
            &repo,
            &["update-ref", "refs/heads/main", &delivery, &target],
        );
        assert_ne!(delivery, target);
        assert!(
            patch_integration_evidence(&repo_path, &delivery, "HEAD", None)
                .unwrap()
                .is_some()
        );
        std::fs::remove_dir_all(repo).unwrap();
    }
}

#[test]
fn reclaim_preservation_commits_once_for_an_unchanged_checkout() {
    let repo = unique_tmp("wt-reclaim-once");
    std::fs::create_dir_all(&repo).unwrap();
    init_repo(&repo);
    fixture_git(&repo, &["config", "user.name", "Reclaim Test"]);
    fixture_git(&repo, &["config", "user.email", "reclaim@test"]);
    std::fs::write(repo.join("authored.txt"), "preserve this\n").unwrap();
    let WipCommitOutcome::Committed(tip) =
        commit_worktree_changes(&repo.to_string_lossy(), "bg_once")
    else {
        panic!("first pass must preserve authored work")
    };
    let reflog = fixture_git(&repo, &["reflog", "--format=%H"]);
    for _ in 0..5 {
        assert!(matches!(
            commit_worktree_changes(&repo.to_string_lossy(), "bg_once"),
            WipCommitOutcome::Clean
        ));
    }
    assert_eq!(fixture_git(&repo, &["rev-parse", "HEAD"]), tip);
    assert_eq!(fixture_git(&repo, &["reflog", "--format=%H"]), reflog);
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn settle_refuses_real_code_mismatch_with_manifest_noise() {
    let (repo, delivery, _) = absorbed_version_fixture(false, true);
    // Replace the picked code commit and its follow-ups with one wrong commit.
    // Otherwise the earlier correct pick would still prove integration.
    fixture_git(&repo, &["reset", "--soft", "HEAD~3"]);
    fixture_git(&repo, &["commit", "-qm", "wrong pick"]);
    let target = fixture_git(&repo, &["rev-parse", "HEAD"]);
    let refused = verify_only(&repo.to_string_lossy(), &target, &target, &delivery).unwrap_err();
    assert_eq!(refused.code, "not_integrated");
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn settle_refuses_absorbed_dependency_version_change() {
    let (repo, delivery, target) = absorbed_version_fixture(true, false);
    let refused = verify_only(&repo.to_string_lossy(), &target, &target, &delivery).unwrap_err();
    assert_eq!(refused.code, "not_integrated");
    std::fs::remove_dir_all(repo).unwrap();
}

fn shifted_context_fixture() -> (PathBuf, String, String) {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let repo = unique_tmp(&format!(
        "wt-line-equivalence-{}",
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&repo).unwrap();
    fixture_git(&repo, &["init", "-q", "-b", "main"]);
    fixture_commit(
        &repo,
        "edit.txt",
        "one\ntwo\nthree\nfour\nfive\nsix\nseven\n",
    );
    fixture_git(&repo, &["checkout", "-qb", "delivery"]);
    std::fs::write(repo.join("companion.txt"), "companion\n").unwrap();
    fixture_git(&repo, &["add", "companion.txt"]);
    let delivery = fixture_commit(
        &repo,
        "edit.txt",
        "one\ntwo\nthree\nFOUR\nNEW\nfive\nsix\nseven\n",
    );
    fixture_git(&repo, &["checkout", "-q", "main"]);
    fixture_commit(
        &repo,
        "edit.txt",
        "ONE\ntwo\nthree\nfour\nfive\nsix\nseven\n",
    );
    fixture_git(&repo, &["cherry-pick", &delivery]);
    let target = fixture_git(&repo, &["rev-parse", "HEAD"]);
    assert!(fixture_git(&repo, &["cherry", &target, &delivery]).starts_with('+'));
    (repo, delivery, target)
}

#[test]
fn line_equivalence_accepts_shifted_context() {
    let (repo, delivery, target) = shifted_context_fixture();
    verify_only(&repo.to_string_lossy(), &target, &target, &delivery).unwrap();
    std::fs::remove_dir_all(repo).unwrap();
}

/// Two functions far apart hold the same line, and two workers change it, one each. Both also add
/// the same note, so the second worker's delivery is partly there.
#[test]
fn settle_refuses_the_same_edit_landed_at_another_place_in_the_file() {
    let repo = unique_tmp("wt-settle-same-edit-elsewhere");
    init_repo(&repo);
    let contents = |first: &str, second: &str| {
        let filler = "unchanged\n".repeat(12);
        format!("fn first\ntimeout = {first}\n{filler}fn second\ntimeout = {second}\n")
    };
    let work = |first: &str, second: &str| {
        std::fs::write(repo.join("note.txt"), "timeouts are 10\n").unwrap();
        fixture_git(&repo, &["add", "note.txt"]);
        fixture_commit(&repo, "limits.txt", &contents(first, second))
    };
    let base = fixture_commit(&repo, "limits.txt", &contents("5", "5"));
    fixture_git(&repo, &["checkout", "-qb", "second-worker"]);
    let delivery = work("5", "10");
    fixture_git(&repo, &["checkout", "-q", "main"]);
    let first_only = work("10", "5");
    let repo_path = repo.to_string_lossy();
    // The search in the history can't tell the two places apart.
    assert!(
        patch_integration_evidence(&repo_path, &delivery, &first_only, Some(&base))
            .unwrap()
            .is_some()
    );

    let refusal =
        verify_only_from_base(&repo_path, &first_only, &first_only, &delivery, Some(&base))
            .unwrap_err();
    assert_eq!(refusal.code, "not_integrated");
    assert!(refusal.message.contains("limits.txt"), "{refusal:?}");
    assert!(
        refusal.comparison.is_some(),
        "the head can accept the difference by its comparison: {refusal:?}"
    );

    fixture_git(&repo, &["cherry-pick", &delivery]);
    let both = fixture_git(&repo, &["rev-parse", "HEAD"]);
    verify_only_from_base(&repo_path, &both, &both, &delivery, Some(&base)).unwrap();

    // Taken and then reverted, the edit is only in the history.
    fixture_git(&repo, &["revert", "--no-edit", "HEAD"]);
    let reverted = fixture_git(&repo, &["rev-parse", "HEAD"]);
    let refusal = verify_only_from_base(&repo_path, &reverted, &reverted, &delivery, Some(&base))
        .unwrap_err();
    assert_eq!(refusal.code, "not_integrated");
    std::fs::remove_dir_all(repo).unwrap();
}

fn assert_line_equivalence_refuses(change: &str) {
    let (repo, delivery, _) = shifted_context_fixture();
    match change {
        "added" => {
            std::fs::write(
                repo.join("edit.txt"),
                "ONE\ntwo\nthree\nWRONG\nNEW\nfive\nsix\nseven\n",
            )
            .unwrap();
        }
        "removed" => {
            std::fs::write(
                repo.join("edit.txt"),
                "ONE\ntwo\nthree\nfour\nFOUR\nNEW\nsix\nseven\n",
            )
            .unwrap();
        }
        "order" => {
            std::fs::write(
                repo.join("edit.txt"),
                "ONE\ntwo\nthree\nNEW\nFOUR\nfive\nsix\nseven\n",
            )
            .unwrap();
        }
        "missing" => {
            std::fs::remove_file(repo.join("companion.txt")).unwrap();
        }
        "extra" => {
            std::fs::write(repo.join("extra.txt"), "extra\n").unwrap();
        }
        _ => unreachable!(),
    }
    fixture_git(&repo, &["add", "-A"]);
    fixture_git(&repo, &["commit", "--amend", "--no-edit", "-q"]);
    let target = fixture_git(&repo, &["rev-parse", "HEAD"]);
    assert!(
        patch_integration_evidence(&repo.to_string_lossy(), &delivery, &target, None)
            .unwrap()
            .is_none()
    );
    if change == "extra" {
        // An unrelated target file defeats exact range equivalence but does
        // not make a delivery missing when merging it changes nothing.
        verify_only(&repo.to_string_lossy(), &target, &target, &delivery).unwrap();
    } else {
        let refusal =
            verify_only(&repo.to_string_lossy(), &target, &target, &delivery).unwrap_err();
        assert_eq!(refusal.code, "not_integrated");
    }
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn line_equivalence_refuses_changed_added_line() {
    assert_line_equivalence_refuses("added");
}
#[test]
fn line_equivalence_refuses_same_added_lines_different_removed_line() {
    assert_line_equivalence_refuses("removed");
}
#[test]
fn line_equivalence_refuses_reordered_lines() {
    assert_line_equivalence_refuses("order");
}
#[test]
fn line_equivalence_refuses_missing_file() {
    assert_line_equivalence_refuses("missing");
}
#[test]
fn line_equivalence_refuses_extra_file() {
    assert_line_equivalence_refuses("extra");
}

fn unmerged_line_equivalence_history(related: bool, count: usize) -> (PathBuf, String, String) {
    let repo = unique_tmp(&format!("wt-line-budget-{related}-{count}"));
    std::fs::create_dir_all(&repo).unwrap();
    fixture_git(&repo, &["init", "-q", "-b", "main"]);
    // Keep the worker's edit separate from main's edits so the virtual
    // merge is clean but cannot prove containment. That exercises the patch search.
    let contents =
        |first: &str, last: &str| format!("{first}\n{}{last}\n", "unchanged\n".repeat(12));
    fixture_commit(&repo, "delivery.txt", &contents("base first", "base last"));
    fixture_git(&repo, &["checkout", "-qb", "delivery"]);
    let delivery = fixture_commit(&repo, "delivery.txt", &contents("delivered", "base last"));
    fixture_git(&repo, &["checkout", "-q", "main"]);
    for index in 0..count {
        fixture_commit(
            &repo,
            if related {
                "delivery.txt"
            } else {
                "unrelated.txt"
            },
            &contents("base first", &format!("unmerged target {index}")),
        );
    }
    let target = fixture_git(&repo, &["rev-parse", "HEAD"]);
    (repo, delivery, target)
}

fn partial_verify(
    repo: &Path,
    delivery: &str,
    target: &str,
    changed: &[String],
    left_out: &[String],
) -> Result<Verified, Refusal> {
    verify_and_apply_git_effect(VerifyAndApplyGitEffectInput {
        repo_path: &repo.to_string_lossy(),
        merged_ref: target,
        expected_integration_head: target,
        git_effect_policy: GitEffectPolicy::Partial,
        left_out,
        merged_with_changes: changed,
        superseded_branch: None,
        idempotency_key: "partial-fixture",
        integration_ref: None,
        delivery_tip: Some(delivery),
        delivery_base: None,
    })
}

#[test]
fn settle_partial_hand_merged_only() {
    let (repo, delivery, target) = unmerged_line_equivalence_history(true, 1);
    partial_verify(&repo, &delivery, &target, &["delivery.txt".into()], &[]).unwrap();
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn settle_partial_mixed_hand_merged_and_dropped() {
    let (repo, _, _) = unmerged_line_equivalence_history(true, 1);
    fixture_git(&repo, &["checkout", "-q", "delivery"]);
    let delivery = fixture_commit(&repo, "scratch.txt", "private notes\n");
    fixture_git(&repo, &["checkout", "-q", "main"]);
    let target = fixture_git(&repo, &["rev-parse", "HEAD"]);
    partial_verify(
        &repo,
        &delivery,
        &target,
        &["delivery.txt".into()],
        &["scratch.txt".into()],
    )
    .unwrap();
    let refusal =
        partial_verify(&repo, &delivery, &target, &["delivery.txt".into()], &[]).unwrap_err();
    assert!(refusal.message.contains("Unlisted files: scratch.txt"));
    std::fs::remove_dir_all(repo).unwrap();
}

/// Every listing problem is reported in one refusal: the valid names, the
/// unlisted differing path, the hand edit and the
/// merged_with_changes path that integration never touched.
#[test]
fn settle_partial_refusal_reports_every_listing_problem_at_once() {
    let root = unique_tmp("wt-settle-partial-all-groups");
    init_repo(&root);
    fixture_git(&root, &["checkout", "-qb", "delivery"]);
    for file in [
        "contained.txt",
        "hand-merged.txt",
        "dropped.txt",
        "unlisted.txt",
    ] {
        fixture_commit(&root, file, "delivery version\n");
    }
    let tip = fixture_git(&root, &["rev-parse", "HEAD"]);
    fixture_git(&root, &["checkout", "-q", "main"]);
    // merged_ref takes contained.txt verbatim, hand-merges two files, never
    // takes dropped.txt and adds a head-only edit.
    std::fs::write(root.join("contained.txt"), "delivery version\n").unwrap();
    std::fs::write(root.join("hand-merged.txt"), "hand merged\n").unwrap();
    std::fs::write(root.join("unlisted.txt"), "hand merged\n").unwrap();
    std::fs::write(root.join("head-only.txt"), "head edit\n").unwrap();
    fixture_git(&root, &["add", "-A"]);
    fixture_git(&root, &["commit", "-qm", "partial integration"]);
    let target = fixture_git(&root, &["rev-parse", "HEAD"]);
    let refusal = partial_verify(
        &root,
        &tip,
        &target,
        &[
            "contained.txt".into(),
            "dropped.txt".into(),
            "head-only.txt".into(),
        ],
        &["hand-merged.txt".into()],
    )
    .unwrap_err();
    assert_eq!(refusal.code, "partial_left_out_mismatch");
    // hand-merged.txt is listed correctly, so only the complete retry lists name it.
    let (message, lists) = refusal.message.split_once("\nComplete lists for").unwrap();
    assert!(!message.contains("hand-merged.txt"), "{message}");
    assert!(!message.contains("contained.txt"), "{message}");
    assert!(
        lists.lines().next().unwrap().ends_with(
            r#"{"left_out":["dropped.txt"],"merged_with_changes":["hand-merged.txt","unlisted.txt"]}"#
        ),
        "{lists}"
    );
    for expected in [
            "Unlisted files: unlisted.txt (they differ at merged_ref; add each to merged_with_changes or left_out).",
            "delivery tip): head-only.txt; hand edits need no listing, so drop them.",
            "(merged_ref still has the dispatch-base version): dropped.txt; use left_out for them.",
        ] {
            assert!(message.contains(expected), "{expected:?} missing from {message}");
        }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn settlement_delivery_paths_expands_declared_directories() {
    let diff = vec![
        "vectors/a.json".into(),
        "vectors/nested/b.json".into(),
        "vectors-extra.json".into(),
        "file.txt".into(),
    ];
    for directory in ["vectors/", "vectors", " ./vectors/ "] {
        let paths = settlement_delivery_paths(
            Some(&[directory.into(), "vectors/a.json".into(), "file.txt".into()]),
            &diff,
        );
        assert_eq!(
            paths.delivery,
            BTreeSet::from([
                "file.txt".into(),
                "vectors/a.json".into(),
                "vectors/nested/b.json".into(),
            ])
        );
        assert_eq!(
            paths.diff_only,
            BTreeSet::from(["vectors-extra.json".into()])
        );
        assert_eq!(paths.accepted, diff.iter().cloned().collect());
    }
}

#[test]
fn settlement_delivery_paths_omits_declared_directory_without_diff_paths() {
    let paths = settlement_delivery_paths(
        Some(&["unchanged/".into()]),
        &["unchanged-sibling/file.txt".into()],
    );
    assert!(paths.delivery.is_empty());
    assert_eq!(
        paths.diff_only,
        BTreeSet::from(["unchanged-sibling/file.txt".into()])
    );
    assert_eq!(paths.accepted, paths.diff_only);
}

#[test]
fn settle_partial_declared_directory_accounts_for_unmerged_files() {
    let root = unique_tmp("wt-settle-declared-directory");
    init_repo(&root);
    fixture_git(&root, &["checkout", "-qb", "delivery"]);
    fixture_commit(&root, "work.txt", "delivered work\n");
    std::fs::create_dir_all(root.join("fixtures/vectors/nested")).unwrap();
    fixture_commit(&root, "fixtures/vectors/a.json", "first vector\n");
    let tip = fixture_commit(&root, "fixtures/vectors/nested/b.json", "second vector\n");
    fixture_git(&root, &["checkout", "-q", "main"]);
    let target = fixture_commit(&root, "work.txt", "hand merged work\n");
    for directory in ["fixtures/vectors/", "fixtures/vectors"] {
        let declared = ["work.txt".into(), directory.into()];
        let verify = |left_out: &[String]| {
            verify_and_apply_git_effect_with_delivery_paths(
                VerifyAndApplyGitEffectInput {
                    repo_path: &root.to_string_lossy(),
                    merged_ref: &target,
                    expected_integration_head: &target,
                    git_effect_policy: GitEffectPolicy::Partial,
                    left_out,
                    merged_with_changes: &["work.txt".into()],
                    superseded_branch: None,
                    idempotency_key: "partial-declared-directory",
                    integration_ref: None,
                    delivery_tip: Some(&tip),
                    delivery_base: None,
                },
                Some(&declared),
            )
        };
        verify(&["fixtures/vectors/".into()]).unwrap();
        let refusal = verify(&[]).unwrap_err();
        assert_eq!(refusal.code, "partial_left_out_mismatch");
        assert!(
            refusal.message.contains(
                "Unlisted files: fixtures/vectors/a.json, fixtures/vectors/nested/b.json"
            ),
            "{refusal}"
        );
    }

    std::fs::create_dir_all(root.join("fixtures/vectors/nested")).unwrap();
    fixture_commit(&root, "fixtures/vectors/a.json", "first vector\n");
    let target = fixture_commit(&root, "fixtures/vectors/nested/b.json", "second vector\n");
    let refusal = verify_and_apply_git_effect_with_delivery_paths(
        VerifyAndApplyGitEffectInput {
            repo_path: &root.to_string_lossy(),
            merged_ref: &target,
            expected_integration_head: &target,
            git_effect_policy: GitEffectPolicy::Partial,
            left_out: &["fixtures/vectors/".into()],
            merged_with_changes: &["work.txt".into()],
            superseded_branch: None,
            idempotency_key: "partial-contained-directory",
            integration_ref: None,
            delivery_tip: Some(&tip),
            delivery_base: None,
        },
        Some(&["work.txt".into(), "fixtures/vectors/".into()]),
    )
    .unwrap_err();
    assert_eq!(refusal.code, "partial_left_out_mismatch");
    assert!(refusal.message.contains(
            "Listed paths whose delivered change merged_ref already contains: fixtures/vectors/a.json, fixtures/vectors/nested/b.json; drop them. A later edit can leave the delivered change intact. List only changes that the comparison still marks as missing or different."
        ), "{refusal}");
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn settle_partial_left_out_directory_prefix_covers_delivery_files() {
    let root = unique_tmp("wt-settle-left-out-prefix");
    init_repo(&root);
    fixture_git(&root, &["checkout", "-qb", "delivery"]);
    let work = fixture_commit(&root, "work.txt", "reviewed work\n");
    std::fs::create_dir_all(root.join(".cortexkit/drafts/nested")).unwrap();
    fixture_commit(&root, ".cortexkit/drafts/a.txt", "private notes\n");
    let tip = fixture_commit(&root, ".cortexkit/drafts/nested/b.txt", "more notes\n");
    fixture_git(&root, &["checkout", "-q", "main"]);
    fixture_git(&root, &["cherry-pick", "--no-commit", &work]);
    fixture_git(&root, &["commit", "-qm", "reviewed squash"]);
    let target = fixture_git(&root, &["rev-parse", "HEAD"]);
    partial_verify(&root, &tip, &target, &[], &[".cortexkit/".into()]).unwrap();
    for prefix in [".cortexkit", ".cortexkit/draft/", ".cortexkit/*/"] {
        let refusal = partial_verify(&root, &tip, &target, &[], &[prefix.into()]).unwrap_err();
        assert_eq!(refusal.code, "partial_left_out_mismatch");
    }
    let refusal = partial_verify(
        &root,
        &tip,
        &target,
        &[".cortexkit/drafts/a.txt".into()],
        &[".cortexkit/".into()],
    )
    .unwrap_err();
    assert_eq!(refusal.code, "partial_requires_left_out");
    fixture_git(&root, &["checkout", "-q", "delivery"]);
    let tip = fixture_commit(&root, ".cortexkit-extra.txt", "not under the prefix\n");
    fixture_git(&root, &["checkout", "-q", "main"]);
    let refusal = partial_verify(&root, &tip, &target, &[], &[".cortexkit/".into()]).unwrap_err();
    assert_eq!(refusal.code, "partial_left_out_mismatch");
    assert!(
        refusal
            .message
            .contains("Unlisted files: .cortexkit-extra.txt"),
        "{refusal}"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn settle_partial_never_touched_requires_left_out() {
    let (repo, delivery, target) = unmerged_line_equivalence_history(false, 1);
    let refusal =
        partial_verify(&repo, &delivery, &target, &["delivery.txt".into()], &[]).unwrap_err();
    assert_eq!(refusal.code, "partial_path_untouched");
    assert!(refusal.message.contains("delivery.txt"));
    assert!(refusal.message.contains("use left_out"));
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn settle_partial_overlap_refuses() {
    let (repo, delivery, target) = unmerged_line_equivalence_history(true, 1);
    let refusal = partial_verify(
        &repo,
        &delivery,
        &target,
        &["delivery.txt".into()],
        &["delivery.txt".into()],
    )
    .unwrap_err();
    assert!(refusal.message.contains("disjoint"));
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn settle_partial_94_commit_train_bypasses_patch_search() {
    let (repo, delivery, target) = unmerged_line_equivalence_history(true, 94);
    LINE_EQUIVALENCE_DIFF_CALLS.with(|calls| calls.set(0));
    partial_verify(&repo, &delivery, &target, &["delivery.txt".into()], &[]).unwrap();
    LINE_EQUIVALENCE_DIFF_CALLS.with(|calls| assert_eq!(calls.get(), 0));
    let refusal = verify_only(&repo.to_string_lossy(), &target, &target, &delivery).unwrap_err();
    assert_eq!(refusal.code, "line_equivalence_search_cut_off");
    assert!(refusal
        .message
        .contains("files that still differ: 1 file\n- delivery.txt"));
    assert_eq!(
        refusal.message.matches("delivery.txt").count(),
        1,
        "{refusal:?}"
    );
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn line_equivalence_skips_unrelated_history_within_diff_budget() {
    let (repo, delivery, target) = unmerged_line_equivalence_history(false, 150);
    LINE_EQUIVALENCE_DIFF_CALLS.with(|calls| calls.set(0));
    let refusal = verify_only(&repo.to_string_lossy(), &target, &target, &delivery).unwrap_err();
    assert_eq!(refusal.code, "not_integrated");
    LINE_EQUIVALENCE_DIFF_CALLS.with(|calls| {
        assert!(calls.get() <= LINE_EQUIVALENCE_DIFF_LIMIT);
        assert_eq!(
            calls.get(),
            1,
            "unrelated history must not launch candidate diffs"
        );
    });
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn line_equivalence_limits_candidate_ranges_to_delivery_commit_count() {
    let (repo, delivery, target) = unmerged_line_equivalence_history(true, 5);
    LINE_EQUIVALENCE_DIFF_CALLS.with(|calls| calls.set(0));
    let refusal = verify_only(&repo.to_string_lossy(), &target, &target, &delivery).unwrap_err();
    assert_eq!(refusal.code, "not_integrated");
    LINE_EQUIVALENCE_DIFF_CALLS.with(|calls| assert_eq!(calls.get(), 6));
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn line_equivalence_reports_cutoff_instead_of_nonintegration() {
    let (repo, delivery, target) = unmerged_line_equivalence_history(true, 70);
    LINE_EQUIVALENCE_DIFF_CALLS.with(|calls| calls.set(0));
    let refusal = verify_only(&repo.to_string_lossy(), &target, &target, &delivery).unwrap_err();
    assert_eq!(refusal.code, "line_equivalence_search_cut_off");
    assert!(refusal.message.contains("cut off"));
    assert!(refusal
        .message
        .contains("files that still differ: 1 file\n- delivery.txt"));
    assert_eq!(
        refusal.message.matches("delivery.txt").count(),
        1,
        "{refusal:?}"
    );
    assert!(refusal.message.contains("merged_with_changes or left_out"));
    assert!(!refusal.message.contains("provenance_merge"));
    assert!(refusal.message.contains("unintegrated=true"));
    LINE_EQUIVALENCE_DIFF_CALLS.with(|calls| assert_eq!(calls.get(), LINE_EQUIVALENCE_DIFF_LIMIT));
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn line_equivalence_compares_combined_delivery_range() {
    let (repo, _, _) = shifted_context_fixture();
    fixture_git(&repo, &["checkout", "-q", "delivery"]);
    let delivery = fixture_commit(&repo, "companion.txt", "revised companion\n");
    fixture_git(&repo, &["checkout", "-q", "main"]);
    fixture_commit(&repo, "companion.txt", "revised companion\n");
    fixture_git(&repo, &["reset", "--soft", "HEAD~2"]);
    fixture_git(&repo, &["commit", "-qm", "squashed delivery"]);
    let target = fixture_git(&repo, &["rev-parse", "HEAD"]);
    verify_only(&repo.to_string_lossy(), &target, &target, &delivery).unwrap();
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn create_then_remove_worktree_end_to_end() {
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-repo");
    let _base = init_repo(&repo);
    let root = unique_tmp("wt-root");
    let cfg = WorktreesConfig {
        root: Some(root.to_string_lossy().to_string()),
        hydrate_enabled: false, // keep the test fast: skip the COW clone
        ..Default::default()
    };

    let wt = create_task_worktree(&cfg, "bg_xyz", "Fix the thing", &repo.to_string_lossy())
        .expect("create ok")
        .expect("worktree created");
    assert!(Path::new(&wt.path).exists(), "worktree dir exists");
    assert!(wt.branch.starts_with("alfonso/task/bg_xyz-fix-the-thing"));
    // A commit on the branch is NOT yet integrated into the parent HEAD.
    std::fs::write(Path::new(&wt.path).join("new.txt"), "x\n").unwrap();
    git(&wt.path, &["add", "-A"]).unwrap();
    fixture_git(Path::new(&wt.path), &["commit", "-q", "-m", "work"]);
    let head = read_worktree_head_sha(&wt.path).unwrap();
    assert!(
        !is_worktree_commit_integrated(&wt, &head),
        "not yet integrated"
    );

    // Remove (keep branch): directory gone, branch retained.
    let res = remove_task_worktree(&wt, false);
    assert!(res.removed, "removed: {res:?}");
    assert!(!res.branch_deleted);
    assert!(!Path::new(&wt.path).exists(), "dir gone");
    // Branch ref still resolves (work preserved).
    assert!(git(&wt.repo_root, &["rev-parse", &wt.branch]).is_ok());
    // The reclaim marker survives the removal so directory-holders (AFT language
    // servers) can learn the root is gone from a durable fact rather than an ENOENT.
    // Mutation check: deleting the marker write in remove_task_worktree_after_teardown
    // fails this assertion.
    let marker = std::path::PathBuf::from(worktree_reclaimed_marker_path(&wt.path));
    assert!(marker.exists(), "reclaim marker written beside removed dir");
    let fact = std::fs::read_to_string(&marker).unwrap();
    assert!(
        fact.contains("reclaimedAtMs") && fact.contains(&wt.branch),
        "marker carries the reclaim fact: {fact}"
    );

    // Recreate from the surviving branch restores the directory + head.
    let re = recreate_task_worktree_from_branch(&wt, &cfg).expect("recreate");
    assert!(Path::new(&re.path).exists(), "recreated dir");
    assert!(re.hydration_pending == cfg.hydrate_enabled);
    assert_eq!(
        read_worktree_head_sha(&re.path).as_deref(),
        Some(head.as_str())
    );

    let _ = remove_task_worktree(&re, true);
    let _ = std::fs::remove_dir_all(&repo);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn metadata_less_reclaim_writes_marker_before_directory_removal() {
    let path = unique_tmp("wt-metadata-less-reclaim");
    std::fs::write(path.join("residue.txt"), "orphaned work\n").unwrap();
    let marker = PathBuf::from(worktree_reclaimed_marker_path(&path.to_string_lossy()));
    let marker_observed_before_remove = std::cell::Cell::new(false);

    let result =
        remove_directory_after_teardown_with(&path.to_string_lossy(), None, None, |candidate| {
            let fact: serde_json::Value = serde_json::from_str(
                &std::fs::read_to_string(&marker)
                    .expect("reclaim marker must exist before directory removal"),
            )
            .unwrap();
            assert!(fact["reclaimedAtMs"].is_u64());
            assert!(fact["branch"].is_null());
            assert!(fact["repoRoot"].is_null());
            assert_eq!(fact["reason"], "disk_truth_reclaim_metadata_unavailable");
            marker_observed_before_remove.set(true);
            std::fs::remove_dir_all(candidate)
        });

    assert!(result.removed, "metadata-less reclaim succeeds: {result:?}");
    assert!(marker_observed_before_remove.get());
    assert!(!path.exists());
    let _ = std::fs::remove_file(marker);
}

#[test]
fn materialize_recovers_existing_branch_at_an_absent_path() {
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-materialize-repo");
    let base_sha = init_repo(&repo);
    let root = unique_tmp("wt-materialize-root");
    let cfg = WorktreesConfig {
        root: Some(root.to_string_lossy().to_string()),
        hydrate_enabled: false,
        ..Default::default()
    };
    let mut planned = plan_task_worktree(&cfg, "bg_retry", "retry", &repo.to_string_lossy())
        .unwrap()
        .unwrap();
    git(&planned.repo_root, &["branch", &planned.branch, &base_sha]).unwrap();

    planned = materialize_task_worktree(&cfg, planned).expect("retry reuses branch");

    assert!(!planned.pending_create);
    assert_eq!(
        git(&planned.path, &["symbolic-ref", "--short", "HEAD"]).unwrap(),
        planned.branch
    );
    let _ = remove_task_worktree(&planned, true);
    let _ = std::fs::remove_dir_all(&repo);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn materialize_preserves_collision_with_corrupt_git_metadata() {
    let scratch = prefrontal_test_support::ScratchDir::new("wt-corrupt-collision");
    let repo = scratch.join("repo");
    std::fs::create_dir(&repo).unwrap();
    init_repo(&repo);
    let config = WorktreesConfig {
        root: Some(scratch.join("worktrees").to_string_lossy().into_owned()),
        hydrate_enabled: false,
        ..Default::default()
    };
    let planned = plan_task_worktree(&config, "bg_corrupt", "collision", &repo.to_string_lossy())
        .unwrap()
        .unwrap();
    let path = Path::new(&planned.path);
    std::fs::create_dir_all(path.join(".git")).unwrap();
    std::fs::write(path.join("operator.txt"), "unowned pinned bytes").unwrap();
    let registration = git(&planned.repo_root, &["worktree", "list", "--porcelain"]).unwrap();
    assert!(materialize_task_worktree(&config, planned.clone()).is_err());
    assert_eq!(
        std::fs::read(path.join("operator.txt")).unwrap(),
        b"unowned pinned bytes"
    );
    assert!(path.join(".git").is_dir());
    assert_eq!(
        git(&planned.repo_root, &["worktree", "list", "--porcelain"]).unwrap(),
        registration
    );
}

#[test]
fn materialize_and_teardown_preserve_registered_branch_ownership_mismatch() {
    let scratch = prefrontal_test_support::ScratchDir::new("wt-ownership-collision");
    let repo = scratch.join("repo");
    std::fs::create_dir(&repo).unwrap();
    init_repo(&repo);
    let config = WorktreesConfig {
        root: Some(scratch.join("worktrees").to_string_lossy().into_owned()),
        hydrate_enabled: false,
        ..Default::default()
    };
    let planned = plan_task_worktree(&config, "bg_owner", "collision", &repo.to_string_lossy())
        .unwrap()
        .unwrap();
    std::fs::create_dir_all(Path::new(&planned.path).parent().unwrap()).unwrap();
    git(
        &planned.repo_root,
        &[
            "worktree",
            "add",
            "-b",
            "operator-owned",
            &prefrontal_process::git_path_str(&planned.path),
        ],
    )
    .unwrap();
    let pinned = Path::new(&planned.path).join("operator.txt");
    std::fs::write(&pinned, "other branch work").unwrap();
    assert!(materialize_task_worktree(&config, planned.clone()).is_err());
    assert!(!remove_task_worktree(&planned, false).removed);
    assert!(
        !remove_directory_after_teardown(
            &planned.path,
            Some(&planned.repo_root),
            Some(&planned.branch)
        )
        .removed
    );
    assert_eq!(std::fs::read(pinned).unwrap(), b"other branch work");
    assert_eq!(
        git(&planned.path, &["symbolic-ref", "--short", "HEAD"]).unwrap(),
        "operator-owned"
    );
}

#[test]
fn git_remove_error_preserves_registered_worktree_without_filesystem_fallback() {
    let scratch = prefrontal_test_support::ScratchDir::new("wt-remove-error");
    let repo = scratch.join("repo");
    std::fs::create_dir(&repo).unwrap();
    init_repo(&repo);
    let path = scratch.join("worker");
    git(
        &repo.to_string_lossy(),
        &[
            "worktree",
            "add",
            "-b",
            "worker",
            &prefrontal_process::git_path_str(&path.to_string_lossy()),
        ],
    )
    .unwrap();
    std::fs::write(path.join("operator.txt"), "retained").unwrap();
    // Git refuses a locked worktree with a single --force. Metadata and exact
    // registration still validate, so this exercises removal failure itself.
    git(
        &repo.to_string_lossy(),
        &["worktree", "lock", &path.to_string_lossy()],
    )
    .unwrap();
    let fallback_called = std::cell::Cell::new(false);
    let result = remove_directory_after_teardown_with(
        &path.to_string_lossy(),
        Some(&repo.to_string_lossy()),
        Some("worker"),
        |candidate| {
            fallback_called.set(true);
            std::fs::remove_dir_all(candidate)
        },
    );
    assert!(
        !result.removed,
        "Git denial must preserve the checkout: {result:?}"
    );
    assert!(result.error.unwrap().contains("locked"));
    assert!(!fallback_called.get());
    assert_eq!(
        std::fs::read(path.join("operator.txt")).unwrap(),
        b"retained"
    );
}

#[test]
fn evidence_reclaim_never_discovers_or_prunes_an_ancestor_repository() {
    let scratch = prefrontal_test_support::ScratchDir::new("wt-ancestor-discovery");
    let repo = scratch.join("repo");
    std::fs::create_dir(&repo).unwrap();
    init_repo(&repo);
    let stale = scratch.join("stale");
    git(
        &repo.to_string_lossy(),
        &[
            "worktree",
            "add",
            "-b",
            "stale",
            &prefrontal_process::git_path_str(&stale.to_string_lossy()),
        ],
    )
    .unwrap();
    std::fs::remove_dir_all(&stale).unwrap();
    let before = git(
        &repo.to_string_lossy(),
        &["worktree", "list", "--porcelain"],
    )
    .unwrap();
    let candidate = repo.join("container/evidence-ct-orphan");
    std::fs::create_dir_all(&candidate).unwrap();
    std::fs::write(candidate.join("pinned"), "filesystem only").unwrap();
    assert!(discover_git_common_directory(&candidate).is_err());
    let result = remove_evidence_worktree_after_teardown(&candidate);
    assert!(
        result.removed,
        "admitted filesystem-only evidence is still reclaimable: {result:?}"
    );
    assert_eq!(
        git(
            &repo.to_string_lossy(),
            &["worktree", "list", "--porcelain"]
        )
        .unwrap(),
        before
    );
    std::fs::create_dir_all(candidate.join(".git")).unwrap();
    std::fs::write(
        candidate.join("pinned"),
        "corrupt metadata is not ownership",
    )
    .unwrap();
    assert!(discover_git_common_directory(&candidate).is_err());
    assert!(!remove_evidence_worktree_after_teardown(&candidate).removed);
    assert!(!remove_directory_after_teardown(&candidate.to_string_lossy(), None, None).removed);
    assert_eq!(
        std::fs::read(candidate.join("pinned")).unwrap(),
        b"corrupt metadata is not ownership"
    );
    assert_eq!(
        git(
            &repo.to_string_lossy(),
            &["worktree", "list", "--porcelain"]
        )
        .unwrap(),
        before
    );
}

#[test]
fn evidence_reclaim_accepts_an_exact_detached_registration() {
    let scratch = prefrontal_test_support::ScratchDir::new("wt-exact-evidence");
    let repo = scratch.join("repo");
    std::fs::create_dir(&repo).unwrap();
    init_repo(&repo);
    let path = scratch.join("evidence");
    git(
        &repo.to_string_lossy(),
        &[
            "worktree",
            "add",
            "--detach",
            &prefrontal_process::git_path_str(&path.to_string_lossy()),
        ],
    )
    .unwrap();
    assert!(discover_git_common_directory(&path).is_ok());
    let result = remove_evidence_worktree_after_teardown(&path);
    assert!(
        result.removed,
        "exact evidence registration is removable: {result:?}"
    );
    assert!(!path.exists());
}

/// The pool's removal as its upkeep runs it, with a store in which no task owns the folder.
fn remove_slot(repo_root: &str, path: &str, branch: &str) -> Result<(), WorktreeError> {
    let scratch = prefrontal_test_support::ScratchDir::new("pool-removal-store");
    let store =
        prefrontal_core_store::AlfonsoCoreStore::open(&prefrontal_core_store::dev_descriptor(
            prefrontal_core::MODULE_ID,
            scratch.join("store.db").display().to_string(),
        ))
        .unwrap();
    remove_pool_worktree(&store, repo_root, path, branch, 0)
}

#[test]
fn pool_materialization_checks_out_and_registers_the_pool_branch() {
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-pool-repo");
    let base_sha = init_repo(&repo);
    let pool_path = unique_tmp("wt-pool-root").join("pool-0");
    let repo_root = repo.to_string_lossy().into_owned();
    let path = pool_path.to_string_lossy().into_owned();
    materialize_pool_worktree(&repo_root, &path, "alfonso/pool/0", &base_sha).unwrap();
    assert_eq!(
        read_worktree_head_sha(&path).as_deref(),
        Some(base_sha.as_str())
    );
    assert!(registered_worktree_on_branch_at(
        &repo_root,
        &path,
        "alfonso/pool/0",
        &base_sha
    ));
    remove_slot(&repo_root, &path, "alfonso/pool/0").unwrap();
    let _ = std::fs::remove_dir_all(&repo);
    let _ = std::fs::remove_dir_all(pool_path.parent().unwrap());
}

#[test]
fn recycling_a_pool_slot_removes_its_hydration_sidecar() {
    let scratch = prefrontal_test_support::ScratchDir::new("wt-pool-sidecar");
    let repo = scratch.join("repo");
    std::fs::create_dir(&repo).unwrap();
    let sha = init_repo(&repo);
    let slot = scratch.join("pool-0");
    let path = slot.to_str().unwrap();
    let repo_root = repo.to_str().unwrap();
    let branch = "alfonso/pool/0";
    materialize_pool_worktree(repo_root, path, branch, &sha).unwrap();
    std::fs::write(repo.join(".git/info/exclude"), "hydrated.txt\n").unwrap();
    std::fs::write(slot.join("hydrated.txt"), b"hydrated input").unwrap();
    record_hydrated_files(path, &["hydrated.txt".into()]).unwrap();
    let sidecar = hydration_manifest_path(path);
    assert!(sidecar.is_file());
    remove_slot(repo_root, path, branch).unwrap();
    assert!(!slot.exists());
    assert!(
        !sidecar.exists(),
        "a manifest must not outlive its recycled slot"
    );
}

#[test]
fn remove_pool_worktree_on_absent_path_and_branch_launches_no_git() {
    let missing_root = unique_tmp("wt-pool-absent-repo");
    let repo_root = missing_root.to_string_lossy();
    reset_pool_cleanup_counters_for_test(&repo_root);
    let missing_path = missing_root.join("pool-0");
    let sidecar = hydration_manifest_path(&missing_path.to_string_lossy());
    std::fs::write(&sidecar, b"leftover manifest").unwrap();
    remove_slot(
        &missing_root.to_string_lossy(),
        &missing_path.to_string_lossy(),
        "alfonso/pool/0",
    )
    .unwrap();
    assert!(!sidecar.exists());
    let (calls, git_launches) = pool_cleanup_counters_for_test(&repo_root);
    assert_eq!(calls, 1, "the cleanup entry must still run");
    assert_eq!(
        git_launches, 0,
        "an already-absent path and branch must not launch git"
    );
    let _ = std::fs::remove_dir_all(&missing_root);
    reset_pool_cleanup_counters_for_test(&repo_root);
}

#[test]
fn pool_materialization_cleans_existing_registered_dirty_directory() {
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-pool-dirty-repo");
    let base_sha = init_repo(&repo);
    let pool_path = unique_tmp("wt-pool-dirty-root").join("pool-0");
    let repo_root = repo.to_string_lossy().into_owned();
    let path = pool_path.to_string_lossy().into_owned();
    let branch = "alfonso/pool/0";

    materialize_pool_worktree(&repo_root, &path, branch, &base_sha).unwrap();
    std::fs::write(pool_path.join("README.md"), "dirty\n").unwrap();
    std::fs::write(pool_path.join("cancelled-partial.txt"), "residue\n").unwrap();
    assert!(read_worktree_dirty_status(&path)
        .as_deref()
        .is_some_and(|status| !status.is_empty()));

    materialize_pool_worktree(&repo_root, &path, branch, &base_sha).unwrap();

    assert_eq!(
        read_worktree_head_sha(&path).as_deref(),
        Some(base_sha.as_str())
    );
    assert_eq!(
        std::fs::read_to_string(pool_path.join("README.md")).unwrap(),
        "hello\n"
    );
    assert!(!pool_path.join("cancelled-partial.txt").exists());
    assert_eq!(read_worktree_dirty_status(&path).as_deref(), Some(""));

    remove_slot(&repo_root, &path, branch).unwrap();
    let _ = std::fs::remove_dir_all(&repo);
    let _ = std::fs::remove_dir_all(pool_path.parent().unwrap());
}

#[test]
fn pool_prepare_removes_ignored_residue_before_task_checkout() {
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-pool-ignored-repo");
    init_repo(&repo);
    std::fs::write(repo.join(".gitignore"), "ignored-dir/\nignored.txt\n").unwrap();
    git(&repo.to_string_lossy(), &["add", ".gitignore"]).unwrap();
    fixture_git(&repo, &["commit", "-q", "-m", "ignore pool residue"]);
    let base_sha = git(&repo.to_string_lossy(), &["rev-parse", "HEAD"]).unwrap();
    let pool_path = unique_tmp("wt-pool-ignored-root").join("pool-0");
    let repo_root = repo.to_string_lossy().into_owned();
    let path = pool_path.to_string_lossy().into_owned();
    let pool_branch = "alfonso/pool/0";
    let target_branch = "alfonso/task/bg_ignored";

    materialize_pool_worktree(&repo_root, &path, pool_branch, &base_sha).unwrap();
    std::fs::create_dir_all(pool_path.join("ignored-dir")).unwrap();
    std::fs::write(pool_path.join("ignored-dir/residue.txt"), "residue\n").unwrap();
    std::fs::write(pool_path.join("ignored.txt"), "residue\n").unwrap();
    assert_eq!(read_worktree_dirty_status(&path).as_deref(), Some(""));

    prepare_pool_worktree_for_task(
        &repo_root,
        &path,
        pool_branch,
        target_branch,
        &base_sha,
        &base_sha,
    )
    .unwrap();

    assert!(!pool_path.join("ignored-dir").exists());
    assert!(!pool_path.join("ignored.txt").exists());
    assert_eq!(
        read_worktree_head_sha(&path).as_deref(),
        Some(base_sha.as_str())
    );
    assert_eq!(read_worktree_dirty_status(&path).as_deref(), Some(""));

    remove_slot(&repo_root, &path, pool_branch).unwrap();
    let _ = git(&repo.to_string_lossy(), &["branch", "-D", target_branch]);
    let _ = std::fs::remove_dir_all(&repo);
    let _ = std::fs::remove_dir_all(pool_path.parent().unwrap());
}

fn assert_reclaim_keeps_ignored(repo: &Path, relative: &str) -> String {
    let root = repo.to_str().unwrap();
    let WipCommitOutcome::Failed(reason) = commit_worktree_changes(root, "bg_preserve") else {
        panic!("ignored worker output must hold the checkout: {relative}");
    };
    assert!(is_untracked_preservation_refusal(&reason), "{reason}");
    assert!(reason.contains(relative), "{reason}");
    assert!(git(root, &["cat-file", "-e", &format!("HEAD:{relative}")]).is_err());
    assert!(std::fs::symlink_metadata(repo.join(relative)).is_ok());
    reason
}

#[test]
fn reclaim_keeps_meaningful_ignored_alfonso_state_on_disk() {
    if !isolated_git_identity_process(
        "worktree::tests::reclaim_keeps_meaningful_ignored_alfonso_state_on_disk",
    ) {
        return;
    }
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-wip-ignored");
    init_repo(&repo);
    configure_fixture_owner(&repo);
    std::fs::write(
        repo.join(".gitignore"),
        ".cortexkit/prefrontal/*\n!.cortexkit/prefrontal/rules/\n",
    )
    .unwrap();
    git(&repo.to_string_lossy(), &["add", ".gitignore"]).unwrap();
    fixture_git(&repo, &["commit", "-m", "ignore Alfonso state"]);
    establish_prefrontal_provenance(&repo);
    std::fs::create_dir_all(repo.join(".cortexkit/prefrontal/drafts")).unwrap();
    std::fs::create_dir_all(repo.join(".cortexkit/prefrontal/context")).unwrap();
    std::fs::write(
        repo.join(".cortexkit/prefrontal/drafts/recovery.md"),
        "task work\n",
    )
    .unwrap();
    std::fs::write(
        repo.join(".cortexkit/prefrontal/context/cache.bin"),
        "cache",
    )
    .unwrap();

    assert_reclaim_keeps_ignored(&repo, ".cortexkit/prefrontal/drafts/recovery.md");
    assert!(
        git(
            &repo.to_string_lossy(),
            &[
                "cat-file",
                "-e",
                "HEAD:.cortexkit/prefrontal/context/cache.bin"
            ]
        )
        .is_err(),
        "regenerable context cache must stay ignored"
    );
    remove_test_repo_with_manifest(&repo);
}

/// Ignored generated output stays out of Git and does not hold a checkout for recovery.
#[test]
fn reclaim_wip_commit_excludes_generated_subtrees_not_on_any_list() {
    if !isolated_git_identity_process(
        "worktree::tests::reclaim_wip_commit_excludes_generated_subtrees_not_on_any_list",
    ) {
        return;
    }
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-wip-allowlist");
    init_repo(&repo);
    configure_fixture_owner(&repo);
    std::fs::write(repo.join(".gitignore"), ".cortexkit/prefrontal/*\n").unwrap();
    git(&repo.to_string_lossy(), &["add", ".gitignore"]).unwrap();
    fixture_git(&repo, &["commit", "-m", "ignore Alfonso state"]);
    establish_prefrontal_provenance(&repo);
    for dir in ["prompts", "athena", "task-outputs"] {
        std::fs::create_dir_all(repo.join(format!(".cortexkit/prefrontal/{dir}"))).unwrap();
    }
    std::fs::write(
        repo.join(".cortexkit/prefrontal/prompts/mason-brief.md"),
        "authored\n",
    )
    .unwrap();
    std::fs::write(
        repo.join(".cortexkit/prefrontal/athena/council-member-bg-1.md"),
        "generated transcript\n",
    )
    .unwrap();
    std::fs::write(
        repo.join(".cortexkit/prefrontal/task-outputs/consult-1.md"),
        "generated output\n",
    )
    .unwrap();

    let prompt = ".cortexkit/prefrontal/prompts/mason-brief.md";
    let reason = assert_reclaim_keeps_ignored(&repo, prompt);
    assert!(!reason.contains("council-member-bg-1.md") && !reason.contains("consult-1.md"));
    std::fs::write(repo.join("worker.txt"), "nonignored work").unwrap();
    let repo_s = repo.to_string_lossy();
    assert!(matches!(
        commit_reclaim_changes(&repo_s, "bg_preserve", None, ReclaimPreservation::Settled),
        WipCommitOutcome::Committed(_)
    ));
    assert_eq!(
        git(&repo_s, &["show", &format!("HEAD:{prompt}")]).unwrap(),
        "authored"
    );
    assert!(
        git(
            &repo_s,
            &[
                "cat-file",
                "-e",
                "HEAD:.cortexkit/prefrontal/athena/council-member-bg-1.md"
            ]
        )
        .is_err(),
        "generated council transcript must not be baked into the WIP commit"
    );
    assert!(
        git(
            &repo_s,
            &[
                "cat-file",
                "-e",
                "HEAD:.cortexkit/prefrontal/task-outputs/consult-1.md"
            ]
        )
        .is_err(),
        "generated task output must not be baked into the WIP commit"
    );
    remove_test_repo_with_manifest(&repo);
}

#[test]
fn reclaim_provenance_exclusion_mutation_proof_omits_unchanged_hydrated_files() {
    if !isolated_git_identity_process(
            "worktree::tests::reclaim_provenance_exclusion_mutation_proof_omits_unchanged_hydrated_files",
        ) {
            return;
        }
    if !git_available() {
        return;
    }
    let (source, repo) = hydrated_reclaim_fixture("wt-wip-provenance");
    configure_fixture_owner(&repo);
    std::fs::write(repo.join("worker.txt"), "real worker change\n").unwrap();

    let outcome = commit_worktree_changes(&repo.to_string_lossy(), "bg_preserve");
    assert!(
        matches!(outcome, WipCommitOutcome::Committed(_)),
        "{outcome:?}"
    );
    assert!(
        git(
            &repo.to_string_lossy(),
            &["cat-file", "-e", "HEAD:worker.txt"]
        )
        .is_ok(),
        "ordinary worker files must still be committed"
    );
    assert!(
        git(
            &repo.to_string_lossy(),
            &[
                "cat-file",
                "-e",
                "HEAD:.cortexkit/prefrontal/drafts/hydrated.md"
            ]
        )
        .is_err(),
        "an unchanged hydrated file must be absent from the reclaim commit"
    );
    assert_eq!(
        git(&repo.to_string_lossy(), &["log", "-1", "--format=%s"]).unwrap(),
        RECLAIM_AUTOCOMMIT_SUBJECT,
        "the preservation commit must announce that it is an unreviewed artifact"
    );

    remove_test_repo_with_manifest(&repo);
    let _ = std::fs::remove_dir_all(source);
}

#[test]
fn reclaim_retains_an_edited_ignored_hydrated_file() {
    if !isolated_git_identity_process(
        "worktree::tests::reclaim_retains_an_edited_ignored_hydrated_file",
    ) {
        return;
    }
    if !git_available() {
        return;
    }
    let (source, repo) = hydrated_reclaim_fixture("wt-wip-edited-hydration");
    configure_fixture_owner(&repo);
    std::fs::write(
        repo.join(".cortexkit/prefrontal/drafts/hydrated.md"),
        "copied from parent\nworker edit\n",
    )
    .unwrap();

    assert_reclaim_keeps_ignored(&repo, ".cortexkit/prefrontal/drafts/hydrated.md");

    remove_test_repo_with_manifest(&repo);
    let _ = std::fs::remove_dir_all(source);
}

#[test]
fn reclaim_manifest_retains_a_new_ignored_authored_draft() {
    if !isolated_git_identity_process(
        "worktree::tests::reclaim_manifest_retains_a_new_ignored_authored_draft",
    ) {
        return;
    }
    if !git_available() {
        return;
    }
    let (source, repo) = hydrated_reclaim_fixture("wt-wip-new-draft");
    configure_fixture_owner(&repo);
    std::fs::write(
        repo.join(".cortexkit/prefrontal/drafts/new-deliverable.md"),
        "new worker deliverable\n",
    )
    .unwrap();

    let reason =
        assert_reclaim_keeps_ignored(&repo, ".cortexkit/prefrontal/drafts/new-deliverable.md");
    assert!(!reason.contains("drafts/hydrated.md"), "{reason}");
    assert!(
        git(
            &repo.to_string_lossy(),
            &[
                "cat-file",
                "-e",
                "HEAD:.cortexkit/prefrontal/drafts/hydrated.md"
            ]
        )
        .is_err(),
        "the neighboring unchanged hydrated draft remains excluded"
    );

    remove_test_repo_with_manifest(&repo);
    let _ = std::fs::remove_dir_all(source);
}

#[test]
fn reclaim_without_manifest_conservatively_excludes_alfonso_material() {
    if !isolated_git_identity_process(
        "worktree::tests::reclaim_without_manifest_conservatively_excludes_alfonso_material",
    ) {
        return;
    }
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-wip-unmanifested");
    init_repo(&repo);
    configure_fixture_owner(&repo);
    std::fs::write(repo.join(".gitignore"), ".cortexkit/prefrontal/*\n").unwrap();
    git(&repo.to_string_lossy(), &["add", ".gitignore"]).unwrap();
    fixture_git(&repo, &["commit", "-m", "ignore internals"]);
    std::fs::create_dir_all(repo.join(".cortexkit/prefrontal/drafts")).unwrap();
    std::fs::write(
        repo.join(".cortexkit/prefrontal/drafts/legacy-copy.md"),
        "unknown provenance\n",
    )
    .unwrap();
    std::fs::write(repo.join("worker.txt"), "real worker change\n").unwrap();

    let outcome = commit_worktree_changes(&repo.to_string_lossy(), "bg_preserve");
    assert!(
        matches!(outcome, WipCommitOutcome::Committed(_)),
        "{outcome:?}"
    );
    assert!(git(
        &repo.to_string_lossy(),
        &["cat-file", "-e", "HEAD:worker.txt"]
    )
    .is_ok());
    assert!(
        git(
            &repo.to_string_lossy(),
            &[
                "cat-file",
                "-e",
                "HEAD:.cortexkit/prefrontal/drafts/legacy-copy.md"
            ]
        )
        .is_err(),
        "pre-fix worktrees must not publish internal material of unknown provenance"
    );
    let _ = std::fs::remove_dir_all(repo);
}

#[test]
fn reclaim_ignores_regenerable_alfonso_cache_only() {
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-wip-cache-only");
    init_repo(&repo);
    std::fs::write(repo.join(".gitignore"), ".cortexkit/prefrontal/*\n").unwrap();
    git(&repo.to_string_lossy(), &["add", ".gitignore"]).unwrap();
    fixture_git(&repo, &["commit", "-m", "ignore caches"]);
    std::fs::create_dir_all(repo.join(".cortexkit/prefrontal/context")).unwrap();
    std::fs::write(
        repo.join(".cortexkit/prefrontal/context/cache.bin"),
        "cache",
    )
    .unwrap();
    assert_eq!(
        commit_worktree_changes(&repo.to_string_lossy(), "bg_preserve"),
        WipCommitOutcome::Clean
    );
    let _ = std::fs::remove_dir_all(&repo);
}

#[test]
fn reclaim_post_commit_status_keeps_tracked_edits_and_new_source_as_failures() {
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-wip-post-commit-status");
    init_repo(&repo);
    let root = repo.to_str().unwrap();
    std::fs::create_dir(repo.join("target")).unwrap();
    // Windows filenames cannot contain a newline; keep the non-ASCII status witness.
    #[cfg(unix)]
    let witness = PathBuf::from("target/scratch-λ\n");
    #[cfg(not(unix))]
    let witness = PathBuf::from("target/scratch-λ");
    std::fs::write(repo.join(&witness), "excluded scratch").unwrap();
    assert!(matches!(
        verify_reclaimable_status(root, &[]),
        Err(WipCommitOutcome::SkippedUntracked(paths)) if paths.witness == witness
    ));

    std::fs::write(repo.join("README.md"), "tracked edit after commit").unwrap();
    assert!(matches!(
        verify_reclaimable_status(root, &[]),
        Err(WipCommitOutcome::Failed(error)) if error.contains("README.md")
    ));
    fixture_git(&repo, &["restore", "README.md"]);
    std::fs::write(repo.join("new-source.rs"), "new source after commit").unwrap();
    assert!(matches!(
        verify_reclaimable_status(root, &[]),
        Err(WipCommitOutcome::Failed(error)) if error.contains("new-source.rs")
    ));
    let _ = std::fs::remove_dir_all(repo);
}

#[test]
fn reclaim_refuses_dirty_submodule_after_superproject_commit() {
    if !git_available() {
        return;
    }
    let child = unique_tmp("wt-wip-submodule-child");
    init_repo(&child);
    let repo = unique_tmp("wt-wip-submodule-parent");
    init_repo(&repo);
    fixture_git(&repo, &["config", "user.name", "Fixture Owner"]);
    fixture_git(&repo, &["config", "user.email", "fixture@example.invalid"]);
    git(
        &repo.to_string_lossy(),
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            prefrontal_process::git_path_str(child.to_str().unwrap()).as_ref(),
            "dependency",
        ],
    )
    .unwrap();
    fixture_git(&repo, &["commit", "-am", "add submodule"]);
    std::fs::write(repo.join("dependency/README.md"), "inner edits\n").unwrap();
    std::fs::write(repo.join("outer.txt"), "outer edits\n").unwrap();
    std::fs::create_dir(repo.join("target")).unwrap();
    std::fs::write(repo.join("target/scratch.txt"), "excluded scratch\n").unwrap();

    let outcome = commit_worktree_changes(&repo.to_string_lossy(), "bg_preserve");
    assert!(
        matches!(outcome, WipCommitOutcome::Failed(ref e) if e.contains("dependency") && e.contains("target/scratch.txt")),
        "inner edits must refuse reclaim: {outcome:?}"
    );
    assert!(repo.join("dependency/README.md").exists());
    fixture_git(&repo, &["config", "diff.ignoreSubmodules", "all"]);
    let base = git(&repo.to_string_lossy(), &["rev-parse", "HEAD"]).unwrap();
    let released =
        commit_released_worktree_changes(&repo.to_string_lossy(), "bg_released", base.trim());
    assert!(
        matches!(released, WipCommitOutcome::Failed(_)),
        "closing an item must not hide tracked submodule edits: {released:?}"
    );
    let _ = std::fs::remove_dir_all(&repo);
    let _ = std::fs::remove_dir_all(&child);
}

#[test]
fn create_on_dirty_parent_cuts_from_head_without_the_uncommitted_file() {
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-dirty");
    init_repo(&repo);
    std::fs::write(repo.join("dirty.txt"), "uncommitted\n").unwrap();
    let root = unique_tmp("wt-dirty-root");
    let cfg = WorktreesConfig {
        root: Some(root.to_string_lossy().to_string()),
        hydrate_enabled: false,
        ..Default::default()
    };
    let wt = create_task_worktree(&cfg, "bg_d", "x", &repo.to_string_lossy())
        .unwrap()
        .expect("worktrees enabled");
    assert_eq!(wt.uncommitted_parent_entries, vec!["dirty.txt".to_string()]);
    assert!(
        !Path::new(&wt.path).join("dirty.txt").exists(),
        "an uncommitted parent file must not reach the worker's worktree"
    );
    let _ = std::fs::remove_dir_all(&repo);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn recreate_refuses_existing_non_worktree_directory() {
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-recreate-parent");
    let base_sha = init_repo(&repo);
    git(
        &repo.to_string_lossy(),
        &["branch", "alfonso/task/bg_existing"],
    )
    .expect("branch exists");
    let existing = unique_tmp("wt-recreate-existing");
    let wt = TaskWorktree {
        path: existing.to_string_lossy().to_string(),
        branch: "alfonso/task/bg_existing".to_string(),
        base_sha,
        repo_root: repo.to_string_lossy().to_string(),
        hydrated_paths: vec![],
        hydration_errors: vec![],
        launch_hydration_omissions: Vec::new(),
        hydration_pending: false,
        pending_create: false,
        project_id_hint: None,
        execution_binding: None,
        uncommitted_parent_entries: Vec::new(),
        build_output_removed: None,
        checkout_sha: None,
        git_admin_id: None,
    };
    let err = recreate_task_worktree_from_branch(&wt, &WorktreesConfig::default()).unwrap_err();
    assert!(
        matches!(err, WorktreeError::InvalidExistingPath(ref message) if message.contains("not a git repository") || message.contains("not registered")),
        "unexpected error: {err}"
    );
    assert!(existing.exists(), "refusal must not quarantine or delete");
    let _ = std::fs::remove_dir_all(&repo);
    let _ = std::fs::remove_dir_all(&existing);
}

#[test]
fn delivery_facts_count_unmerged_commits_against_the_integration_ref() {
    if !git_available() {
        return;
    }
    let repo = unique_tmp("delivery-facts");
    let base_sha = init_repo(&repo);
    git(
        &repo.to_string_lossy(),
        &["checkout", "-q", "-b", "task-delivery"],
    )
    .unwrap();
    std::fs::write(repo.join("delivery.txt"), "stranded\n").unwrap();
    git(&repo.to_string_lossy(), &["add", "delivery.txt"]).unwrap();
    fixture_git(&repo, &["commit", "-q", "-m", "delivery"]);
    git(&repo.to_string_lossy(), &["checkout", "-q", "main"]).unwrap();
    let worktree = TaskWorktree {
        path: repo.join("removed-worktree").to_string_lossy().into_owned(),
        branch: "task-delivery".into(),
        base_sha,
        repo_root: repo.to_string_lossy().into_owned(),
        hydrated_paths: Vec::new(),
        hydration_errors: Vec::new(),
        launch_hydration_omissions: Vec::new(),
        hydration_pending: false,
        pending_create: false,
        project_id_hint: None,
        execution_binding: None,
        uncommitted_parent_entries: Vec::new(),
        build_output_removed: None,
        checkout_sha: None,
        git_admin_id: None,
    };

    let stranded = worktree_delivery_facts(&worktree).unwrap();
    assert_eq!(stranded.integration_ref, "main");
    assert_eq!(stranded.commits_ahead, 1);
    assert!(stranded.has_task_commits);
    assert!(!stranded.merged);

    git(
        &repo.to_string_lossy(),
        &["merge", "--ff-only", "task-delivery"],
    )
    .unwrap();
    let merged = worktree_delivery_facts(&worktree).unwrap();
    assert!(merged.merged);
    assert_eq!(merged.commits_ahead, 0);
    let _ = std::fs::remove_dir_all(repo);
}

#[test]
fn integrated_after_merge_into_parent() {
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-merge");
    init_repo(&repo);
    let root = unique_tmp("wt-merge-root");
    let cfg = WorktreesConfig {
        root: Some(root.to_string_lossy().to_string()),
        hydrate_enabled: false,
        ..Default::default()
    };
    let wt = create_task_worktree(&cfg, "bg_m", "feature", &repo.to_string_lossy())
        .unwrap()
        .unwrap();
    std::fs::write(Path::new(&wt.path).join("f.txt"), "feat\n").unwrap();
    git(&wt.path, &["add", "-A"]).unwrap();
    fixture_git(Path::new(&wt.path), &["commit", "-q", "-m", "feat"]);
    let head = read_worktree_head_sha(&wt.path).unwrap();
    // Merge the branch into the parent's main → now integrated by ancestry.
    fixture_git(&repo, &["merge", "--no-ff", "-m", "merge", &wt.branch]);
    assert!(
        is_worktree_commit_integrated(&wt, &head),
        "integrated after merge"
    );
    let _ = remove_task_worktree(&wt, true);
    let _ = std::fs::remove_dir_all(&repo);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn reverted_cherry_pick_is_not_integrated() {
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-reverted");
    init_repo(&repo);
    let root = unique_tmp("wt-reverted-root");
    let cfg = WorktreesConfig {
        root: Some(root.to_string_lossy().to_string()),
        hydrate_enabled: false,
        ..Default::default()
    };
    let wt = create_task_worktree(&cfg, "bg_rv", "reverted", &repo.to_string_lossy())
        .unwrap()
        .unwrap();
    std::fs::write(Path::new(&wt.path).join("feature.txt"), "feat\n").unwrap();
    git(&wt.path, &["add", "-A"]).unwrap();
    fixture_git(Path::new(&wt.path), &["commit", "-q", "-m", "feat"]);
    let head = read_worktree_head_sha(&wt.path).unwrap();
    std::fs::write(repo.join("parent.txt"), "parent\n").unwrap();
    git(&repo.to_string_lossy(), &["add", "-A"]).unwrap();
    fixture_git(&repo, &["commit", "-q", "-m", "parent"]);

    fixture_git(&repo, &["cherry-pick", &head]);
    fixture_git(&repo, &["revert", "--no-edit", "HEAD"]);

    assert!(
        !is_worktree_commit_integrated(&wt, &head),
        "a patch that was applied and then reverted is absent from the parent tree"
    );
    let _ = remove_task_worktree(&wt, true);
    let _ = std::fs::remove_dir_all(&repo);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn janitor_autocommit_on_top_of_merged_work_is_integrated() {
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-reclaim-ac");
    init_repo(&repo);
    let root = unique_tmp("wt-reclaim-ac-root");
    let cfg = WorktreesConfig {
        root: Some(root.to_string_lossy().to_string()),
        hydrate_enabled: false,
        ..Default::default()
    };
    let wt = create_task_worktree(&cfg, "bg_ac", "reclaim-ac", &repo.to_string_lossy())
        .unwrap()
        .unwrap();
    std::fs::write(Path::new(&wt.path).join("feature.txt"), "work\n").unwrap();
    git(&wt.path, &["add", "-A"]).unwrap();
    fixture_git(Path::new(&wt.path), &["commit", "-q", "-m", "real work"]);

    // Parent merges the real work before finalization and reclaim.
    fixture_git(&repo, &["merge", "--squash", &wt.branch]);
    fixture_git(&repo, &["commit", "-q", "-m", "merge work"]);

    // Janitor then WIP-commits leftover run artifacts and reclaims the dir.
    std::fs::write(Path::new(&wt.path).join("artifact.log"), "noise\n").unwrap();
    git(&wt.path, &["add", "-A"]).unwrap();
    fixture_git(
        Path::new(&wt.path),
        &["commit", "-q", "-m", RECLAIM_AUTOCOMMIT_SUBJECT],
    );
    let tip = read_worktree_head_sha(&wt.path).unwrap();

    // Red-proof: the tip itself is neither ancestor nor tree-identical...
    assert!(
        !is_commit_integrated_in_repo(&wt.repo_root, &tip),
        "autocommit tip must NOT be directly integrated (else this test is vacuous)"
    );
    // ...but finalize's walk accepts it because the underlying work is merged.
    assert!(
        is_worktree_commit_integrated(&wt, &tip),
        "integration walk skips janitor autocommits above merged work"
    );

    // Recognize the previous auto-preservation subject so older reclaimed branches remain recoverable.
    std::fs::write(Path::new(&wt.path).join("legacy.log"), "old noise\n").unwrap();
    git(&wt.path, &["add", "-A"]).unwrap();
    fixture_git(
        Path::new(&wt.path),
        &["commit", "-q", "-m", LEGACY_RECLAIM_AUTOCOMMIT_SUBJECT],
    );
    let legacy_tip = read_worktree_head_sha(&wt.path).unwrap();
    assert!(
        is_worktree_commit_integrated(&wt, &legacy_tip),
        "integration walk recognizes auto-preservation commits made before the subject changed"
    );

    std::fs::write(Path::new(&wt.path).join("previous.log"), "previous noise\n").unwrap();
    fixture_git(Path::new(&wt.path), &["add", "-A"]);
    fixture_git(
        Path::new(&wt.path),
        &["commit", "-q", "-m", PREVIOUS_RECLAIM_AUTOCOMMIT_SUBJECT],
    );
    assert!(is_worktree_commit_integrated(
        &wt,
        &read_worktree_head_sha(&wt.path).unwrap()
    ));

    // A NON-janitor commit on top must still refuse.
    std::fs::write(Path::new(&wt.path).join("more.txt"), "unmerged\n").unwrap();
    git(&wt.path, &["add", "-A"]).unwrap();
    fixture_git(
        Path::new(&wt.path),
        &["commit", "-q", "-m", "real unmerged work"],
    );
    let tip2 = read_worktree_head_sha(&wt.path).unwrap();
    assert!(
        !is_worktree_commit_integrated(&wt, &tip2),
        "real unmerged work above the autocommit must not be swallowed"
    );
    let _ = remove_task_worktree(&wt, true);
    let _ = std::fs::remove_dir_all(&repo);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn squash_merge_final_tree_is_integrated() {
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-squash");
    init_repo(&repo);
    let root = unique_tmp("wt-squash-root");
    let cfg = WorktreesConfig {
        root: Some(root.to_string_lossy().to_string()),
        hydrate_enabled: false,
        ..Default::default()
    };
    let wt = create_task_worktree(&cfg, "bg_sq", "squash", &repo.to_string_lossy())
        .unwrap()
        .unwrap();
    std::fs::write(Path::new(&wt.path).join("feature.txt"), "one\n").unwrap();
    git(&wt.path, &["add", "-A"]).unwrap();
    fixture_git(Path::new(&wt.path), &["commit", "-q", "-m", "feat one"]);
    std::fs::write(Path::new(&wt.path).join("feature.txt"), "two\n").unwrap();
    fixture_git(Path::new(&wt.path), &["commit", "-am", "feat two"]);
    let head = read_worktree_head_sha(&wt.path).unwrap();

    fixture_git(&repo, &["merge", "--squash", &wt.branch]);
    fixture_git(&repo, &["commit", "-q", "-m", "squash feature"]);

    assert!(
        is_worktree_commit_integrated(&wt, &head),
        "a squash merge with the same final tree is integrated"
    );
    let orphan = branch_orphan_info(&wt.repo_root, &wt.branch, &wt.base_sha).unwrap();
    assert!(!orphan.merged_into_head, "squash tip is not an ancestor");
    assert!(
        orphan.content_integrated,
        "discard warning distinguishes integrated squash content"
    );
    let _ = remove_task_worktree(&wt, true);
    let _ = std::fs::remove_dir_all(&repo);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn zero_change_branch_reports_no_orphaned_commit() {
    // A worker that changed nothing leaves the branch tip AT its base. The
    // orphan report must render absence as absence: naming the base commit
    // asserts salvaged work where none existed, and the base is the
    // CALLER'S OWN history (a reader chasing that sha finds their own
    // commit and concludes the worker touched the tree).
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-zero-change");
    init_repo(&repo);
    let root = unique_tmp("wt-zero-change-root");
    let cfg = WorktreesConfig {
        root: Some(root.to_string_lossy().to_string()),
        hydrate_enabled: false,
        ..Default::default()
    };
    let wt = create_task_worktree(&cfg, "bg_zc", "zero-change", &repo.to_string_lossy())
        .unwrap()
        .unwrap();
    assert!(
        branch_orphan_info(&wt.repo_root, &wt.branch, &wt.base_sha).is_none(),
        "a tip-equals-base branch must produce no orphan report"
    );
    // Control: one real commit on the branch and the report returns, naming
    // the worker's sha rather than the base.
    std::fs::write(Path::new(&wt.path).join("w.txt"), "work\n").unwrap();
    git(&wt.path, &["add", "-A"]).unwrap();
    fixture_git(
        Path::new(&wt.path),
        &["commit", "-q", "-m", "worker change"],
    );
    let orphan = branch_orphan_info(&wt.repo_root, &wt.branch, &wt.base_sha).unwrap();
    assert_ne!(
        orphan.sha, wt.base_sha,
        "the report names the worker commit"
    );
    let _ = remove_task_worktree(&wt, true);
    let _ = std::fs::remove_dir_all(&repo);
    let _ = std::fs::remove_dir_all(&root);
}

// ── hydration: copy selected context while preserving worker files ─────────

fn selective_hydration_fixture(prefix: &str) -> (PathBuf, TaskWorktree, WorktreesConfig) {
    let root = unique_tmp(prefix);
    let repo = root.join("primary");
    std::fs::create_dir_all(&repo).unwrap();
    init_repo(&repo);
    let config = WorktreesConfig {
        root: Some(root.join("workers").to_string_lossy().into_owned()),
        hydrate_copy: vec![PARTIALLY_TRACKED_HYDRATE_DIR.into(), "cache".into()],
        hydrate_strategy: HydrationStrategy::Copy,
        prepare: Some(Vec::new()),
        ..Default::default()
    };
    let worktree =
        create_task_worktree(&config, "bg_selective", "hydrate", &repo.to_string_lossy())
            .unwrap()
            .unwrap();
    (root, worktree, config)
}

fn write_hydration_input(root: &str, relative: &str, contents: &str) {
    let path = Path::new(root).join(relative);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, contents).unwrap();
}

fn hydration_exclude_text(worktree: &TaskWorktree) -> String {
    let admin = git(&worktree.path, &["rev-parse", "--absolute-git-dir"]).unwrap();
    std::fs::read_to_string(Path::new(&admin).join("alfonso-hydration-exclude")).unwrap()
}

#[test]
fn hydrate_skips_bulk_working_state_and_nested_worktrees() {
    let (root, mut wt, mut config) = selective_hydration_fixture("hydrate-selective-state");
    config.hydrate_strategy = HydrationStrategy::CopyOnWrite;
    for index in 0..10_000 {
        write_hydration_input(
            &wt.repo_root,
            &format!(".cortexkit/prefrontal/probes/{index}.log"),
            "probe",
        );
    }
    for path in [
        ".cortexkit/prefrontal/implementation-worktrees/task/.git",
        ".cortexkit/prefrontal/implementation-worktrees/task/source.txt",
        ".cortexkit/prefrontal/reports/old.md",
        "cache/embedded/.git/HEAD",
        "cache/embedded/source.txt",
        "cache/implementation-worktrees/task/source.txt",
    ] {
        write_hydration_input(&wt.repo_root, path, "other session");
    }
    write_hydration_input(
        &wt.repo_root,
        ".cortexkit/prefrontal.jsonc",
        "{\"agent_name\":\"test\"}",
    );
    write_hydration_input(
        &wt.repo_root,
        ".cortexkit/prefrontal/rules/active.md",
        "policy",
    );
    write_hydration_input(&wt.repo_root, "cache/package/index.js", "dependency");
    hydrate_task_worktree(&mut wt, &config);
    assert!(wt.hydration_errors.is_empty(), "{:?}", wt.hydration_errors);
    for relative in [
        ".cortexkit/prefrontal/probes",
        ".cortexkit/prefrontal/reports",
        ".cortexkit/prefrontal/implementation-worktrees",
        "cache/embedded",
        "cache/implementation-worktrees",
    ] {
        assert!(
            !Path::new(&wt.path).join(relative).exists(),
            "copied {relative}"
        );
    }
    assert!(Path::new(&wt.path)
        .join(".cortexkit/prefrontal.jsonc")
        .is_file());
    assert!(Path::new(&wt.path)
        .join(".cortexkit/prefrontal/rules/active.md")
        .is_file());
    let manifest = read_hydration_manifest(&wt.path).unwrap();
    assert_eq!(
        manifest.files.len(),
        3,
        "config, active rule, rule sentinel only"
    );
    assert!(hydration_exclude_text(&wt).len() < 512);
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_never_copies_partial_node_stores_or_package_manager_cache_roots() {
    let (root, mut wt, mut config) = selective_hydration_fixture("hydrate-partial-node-roots");
    config.hydrate_copy = vec![
        "node_modules/.bun".into(),
        "node_modules/.old_modules-stale".into(),
        "node_modules/.cache".into(),
    ];
    for path in &config.hydrate_copy {
        write_hydration_input(
            &wt.repo_root,
            &format!("{path}/package.js"),
            "unselected state",
        );
    }
    hydrate_task_worktree(&mut wt, &config);
    assert!(wt.hydration_errors.is_empty(), "{:?}", wt.hydration_errors);
    assert!(wt.hydrated_paths.is_empty());
    assert!(!Path::new(&wt.path).join("node_modules").exists());
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_reports_missing_node_inputs_once_without_inventing_completeness() {
    let (root, mut wt, mut config) = selective_hydration_fixture("hydrate-missing-node-inputs");
    config.hydrate_copy = vec!["node_modules".into()];
    write_hydration_input(
        &wt.repo_root,
        "node_modules/pkg/index.js",
        "unproven package",
    );
    let expected = format!(
        "node_modules not hydrated: no package.json/lockfile in {}",
        wt.path
    );
    hydrate_task_worktree(&mut wt, &config);
    assert_eq!(wt.hydration_errors, vec![expected.clone()]);
    assert_eq!(
        serde_json::to_value(&wt).unwrap()["hydrationErrors"],
        serde_json::json!([expected.clone()])
    );
    assert!(
        !hydration_has_failures(&wt),
        "named absence is a visible nonfatal skip"
    );
    assert!(!Path::new(&wt.path).join("node_modules").exists());
    // Both absent manifests and manifests without a lockfile are reported.
    write_hydration_input(&wt.path, "package.json", r#"{"private":true}"#);
    hydrate_task_dependencies(&mut wt, &config, None, ExistingDependencies::MayReplace).unwrap();
    hydrate_task_dependencies(&mut wt, &config, None, ExistingDependencies::MayReplace).unwrap();
    assert_eq!(wt.hydration_errors, vec![expected]);
    assert!(wt.hydrated_paths.is_empty());
    assert!(!Path::new(&wt.path).join("node_modules").exists());
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn brief_paths_recognizes_native_absolute_files_but_not_globs() {
    let root = prefrontal_test_support::test_absolute_path!("/project");
    #[cfg(windows)]
    let inputs = [r"C:\other", r"\\?\C:\other", r"\\?\UNC\server\share\other"];
    #[cfg(not(windows))]
    let inputs = ["/other"];
    for folder in inputs {
        let file = Path::new(folder).join("notes.md");
        let file = file.to_str().unwrap();
        let text = format!(
            "Read {file}:24, {}, {}",
            file.replace("notes", "n?tes"),
            file.replace("notes", "*")
        );
        let brief = hydration_context::brief_paths(root, Some(&text), None, true);
        assert_eq!(
            brief
                .mentions
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            [file]
        );
        assert!(brief.named.is_empty());
    }
}

#[test]
fn hydrate_notice_distinguishes_allowed_and_ungranted_external_files() {
    let (root, mut wt, _) = selective_hydration_fixture("hydrate-external-grants");
    let external = root.join("external");
    std::fs::create_dir_all(&external).unwrap();
    let allowed_file = external.join("allowed.md");
    let allowed_child = external.join("folder/child.md");
    let ungranted = external.join("ungranted.md");
    let prefix_sibling = external.join("folder-other/sibling.md");
    let missing = external.join("missing.md");
    std::fs::create_dir_all(allowed_child.parent().unwrap()).unwrap();
    std::fs::create_dir_all(prefix_sibling.parent().unwrap()).unwrap();
    for path in [&allowed_file, &allowed_child, &ungranted, &prefix_sibling] {
        std::fs::write(path, "external content").unwrap();
    }
    let brief = format!(
        "Read {}, {}, {}, {}, {} and skills/<folder>/SKILL.md",
        allowed_file.display(),
        allowed_child.display(),
        ungranted.display(),
        prefix_sibling.display(),
        missing.display()
    );
    let grants = serde_json::json!([
        {"path": allowed_file, "mode": "read"},
        {"path": external.join("folder"), "mode": "write"},
        {"path": missing, "mode": "read"}
    ]);
    let notice = launch_hydration_notice_with_skips(
        &wt.repo_root,
        "HEAD",
        Some(&brief),
        None,
        &[],
        Vec::new(),
        &Default::default(),
        &grants,
    )
    .unwrap();
    assert!(
        !notice.contains(&allowed_file.to_string_lossy().to_string()),
        "{notice}"
    );
    assert!(
        !notice.contains(&allowed_child.to_string_lossy().to_string()),
        "{notice}"
    );
    assert!(
        notice.contains("not in allow_paths, so the worker can't read them:"),
        "{notice}"
    );
    assert!(!notice.contains("skills/<folder>/SKILL.md"), "{notice}");
    assert!(
        notice.contains(&format!("- {}", ungranted.display())),
        "{notice}"
    );
    assert!(
        notice.contains(&format!("- {}", prefix_sibling.display())),
        "{notice}"
    );
    assert!(
        notice.contains(&format!(
            "Named in the brief but not found, so not copied:\n- {}",
            missing.display()
        )),
        "{notice}"
    );
    let skips = hydrate_task_context(&mut wt, Some(&brief), None).unwrap();
    assert!(skips.is_empty(), "{skips:?}");
    assert!(wt.hydrated_paths.is_empty(), "{:?}", wt.hydrated_paths);
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn launch_notice_finds_named_files_in_the_home_folder() {
    if !isolated_git_identity_process(
        "worktree::tests::launch_notice_finds_named_files_in_the_home_folder",
    ) {
        return;
    }
    let (_scratch, wt) = identity_free_worktree_fixture();
    let home = crate::user_home().unwrap();
    for folder in ["allowed", "closed"] {
        std::fs::create_dir(home.join(folder)).unwrap();
        std::fs::write(home.join(folder).join("notes.md"), "outside").unwrap();
    }
    let notice = launch_hydration_notice_with_skips(
        &wt.repo_root,
        "HEAD",
        Some("Read `~/allowed/notes.md`, `~/closed/notes.md` and `~/allowed/gone.md`."),
        None,
        &[],
        Vec::new(),
        &Default::default(),
        &serde_json::json!([{"path": home.join("allowed"), "mode": "read"}]),
    )
    .unwrap();
    assert_eq!(
        notice,
        "Named in the brief but not found, so not copied:\n- ~/allowed/gone.md\nNamed in the brief but outside the repository and not in allow_paths, so the worker can't read them:\n- ~/closed/notes.md"
    );
}

#[test]
fn hydrate_brief_skips_frozen_paths_without_reporting_them_missing() {
    let (root, mut wt, _) = selective_hydration_fixture("hydrate-frozen-brief");
    let anchor = ".cortexkit/internal-docs/designs/guide-review-1.md";
    let frozen_sibling = ".cortexkit/internal-docs/designs/guide-review-2.md";
    let ordinary_sibling = ".cortexkit/internal-docs/designs/guide-review-3.md";
    let frozen_child = ".cortexkit/internal-docs/assets/layout.json";
    let frozen_without_live_source = ".cortexkit/internal-docs/designs/retired.md";
    let manifest = ".cortexkit/prefrontal/evidence/slice/manifest.json";
    let missing = ".cortexkit/internal-docs/designs/missing.md";
    for path in [anchor, frozen_sibling, ordinary_sibling, frozen_child] {
        write_hydration_input(&wt.repo_root, path, "live bytes");
    }
    let mut body = serde_json::json!({"parts": [{"type": "text", "text": format!(
        "Read {anchor}, -review-2.md and -review-3.md, .cortexkit/internal-docs/assets/, {frozen_without_live_source}, {manifest} and {missing}"
    )}]});
    body[HYDRATION_FROZEN_INPUTS] = serde_json::json!([
        frozen_sibling,
        frozen_child,
        frozen_without_live_source,
        manifest
    ]);
    let body = body.to_string();
    let notice = launch_hydration_notice(&wt.repo_root, Some(&body), None, &[]).unwrap();
    assert!(
        notice.contains("Copied into the worker's checkout: 2 files"),
        "{notice}"
    );
    assert!(
        notice.ends_with(&format!(
            "Named in the brief but not found, so not copied:\n- {missing}"
        )),
        "{notice}"
    );

    let recorded = record_hydration_inputs(&wt.repo_root, &body, None);
    let skips = hydrate_task_context(&mut wt, Some(&recorded), None).unwrap();
    assert!(skips.is_empty(), "{skips:?}");
    for path in [
        frozen_sibling,
        frozen_child,
        frozen_without_live_source,
        manifest,
    ] {
        assert!(!Path::new(&wt.path).join(path).exists(), "copied {path}");
    }
    assert!(Path::new(&wt.path).join(ordinary_sibling).is_file());
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_brief_named_report_copies_only_that_file_and_preserves_siblings() {
    let (root, mut wt, config) = selective_hydration_fixture("hydrate-report-reference");
    for path in [
        ".cortexkit/prefrontal/reports/named.md",
        ".cortexkit/prefrontal/reports/other.md",
        ".cortexkit/prefrontal/probes/named.log",
    ] {
        write_hydration_input(&wt.repo_root, path, "evidence");
    }
    let hydrated_rule = ".cortexkit/prefrontal/rules/active.md";
    let existing_worker_file = ".cortexkit/prefrontal/rules/preexisting.md";
    write_hydration_input(&wt.repo_root, hydrated_rule, "owner policy");
    let exclude = Path::new(&wt.repo_root).join(".git/info/exclude");
    let mut excludes = std::fs::read_to_string(&exclude).unwrap_or_default();
    excludes.push_str(
        "\n.cortexkit/prefrontal/rules/preexisting.md\n.cortexkit/prefrontal/rules/active.md\n",
    );
    std::fs::write(exclude, excludes).unwrap();
    write_hydration_input(&wt.path, existing_worker_file, "worker output");
    hydrate_task_worktree(&mut wt, &config);
    let prompt = serde_json::json!({"parts": [{"type": "text", "text": format!(
            "Read `{}/.cortexkit/prefrontal/reports/named.md:4`. The .cortexkit/prefrontal/probes/ directory is not an input.", wt.repo_root
        )}]}).to_string();
    hydrate_task_context(&mut wt, Some(&prompt), None).unwrap();
    assert_eq!(
        std::fs::read_to_string(Path::new(&wt.path).join(".cortexkit/prefrontal/reports/named.md"))
            .unwrap(),
        "evidence"
    );
    assert!(!Path::new(&wt.path)
        .join(".cortexkit/prefrontal/reports/other.md")
        .exists());
    assert!(!Path::new(&wt.path)
        .join(".cortexkit/prefrontal/probes")
        .exists());
    assert!(is_git_ignored(&wt.path, hydrated_rule).unwrap());
    assert!(is_git_ignored(&wt.path, existing_worker_file).unwrap());
    let captured = crate::internal_docs::capture_uncarried_ignored(&wt.path).unwrap();
    assert!(
        !captured.iter().any(|doc| doc.path == hydrated_rule),
        "an unchanged context file copied by the core is not worker output: {captured:?}"
    );
    assert!(
        captured.iter().any(|doc| doc.path == existing_worker_file),
        "a pre-existing ignored worker file remains visible: {captured:?}"
    );
    write_hydration_input(&wt.path, hydrated_rule, "worker edited policy");
    let after_edit = crate::internal_docs::capture_uncarried_ignored(&wt.path).unwrap();
    assert!(
        after_edit.iter().any(|doc| doc.path == hydrated_rule),
        "a context file edited after hydration is worker output: {after_edit:?}"
    );
    write_hydration_input(
        &wt.path,
        ".cortexkit/prefrontal/reports/worker-authored.md",
        "new report",
    );
    hydrate_task_context(&mut wt, Some(&prompt), None).unwrap();
    assert!(read_worktree_dirty_status(&wt.path)
        .unwrap()
        .contains("?? .cortexkit/prefrontal/reports/worker-authored.md"));
    let forbidden = ".cortexkit/prefrontal/reports/embedded/input.md";
    write_hydration_input(&wt.repo_root, forbidden, "other worktree");
    write_hydration_input(
        &wt.repo_root,
        ".cortexkit/prefrontal/reports/embedded/.git",
        "gitdir: elsewhere",
    );
    let error = hydrate_task_context(&mut wt, Some(forbidden), None).unwrap_err();
    assert!(
        error.contains("worktree_hydration_nested_worktree"),
        "{error}"
    );
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_follow_up_refreshes_launch_copy_but_preserves_edits_during_copy() {
    let (root, mut wt, _) = selective_hydration_fixture("hydrate-follow-up");
    let doc = ".cortexkit/internal-docs/research/input.md";
    write_hydration_input(&wt.repo_root, doc, "launch input");
    hydrate_task_context(&mut wt, Some(doc), None).unwrap();
    write_hydration_input(&wt.repo_root, doc, "parent revision");
    let notice = hydrate_follow_up_context(&wt, doc).unwrap().unwrap();
    assert!(
        notice.starts_with("Copied into the worker's checkout: 1 file (15 B)."),
        "{notice}"
    );
    assert_eq!(
        std::fs::read_to_string(Path::new(&wt.path).join(doc)).unwrap(),
        "parent revision"
    );

    write_hydration_input(&wt.repo_root, doc, "newer parent revision");
    let destination = Path::new(&wt.path).join(doc);
    hydration_fs::BEFORE_COPY.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            std::fs::write(destination, "worker revision").unwrap();
        }));
    });
    let notice = hydrate_follow_up_context(&wt, doc).unwrap().unwrap();
    assert!(
        notice.contains(doc) && notice.contains(FOLLOW_UP_INPUT_CHANGED),
        "{notice}"
    );
    assert!(
        !notice.contains("Copied into the worker's checkout:"),
        "{notice}"
    );
    assert_eq!(
        std::fs::read_to_string(Path::new(&wt.path).join(doc)).unwrap(),
        "worker revision"
    );
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn follow_up_hydration_cancel_keeps_first_copy_without_copying_later_files() {
    let (root, wt, _) = selective_hydration_fixture("cancel-follow-up");
    let first = ".cortexkit/internal-docs/research/a.md";
    let later = ".cortexkit/internal-docs/research/b.md";
    for path in [first, later] {
        write_hydration_input(&wt.repo_root, path, "parent input");
    }
    let first_copy = Path::new(&wt.path).join(first);
    let answer = hydrate_follow_up_context_checked(&wt, &format!("{first} {later}"), || {
        !first_copy.exists()
    });
    assert!(
        matches!(answer, Err(FollowUpHydrationError::Cancelled)),
        "{answer:?}"
    );
    assert_eq!(std::fs::read_to_string(first_copy).unwrap(), "parent input");
    assert!(!Path::new(&wt.path).join(later).exists());
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_brief_named_internal_docs_copies_only_named_files() {
    let (root, mut wt, config) = selective_hydration_fixture("hydrate-internal-docs-reference");
    let named_paths = [
        ".cortexkit/internal-docs/audits/audit-2026-10-06/wont-fix-decisions.md",
        ".cortexkit/internal-docs/reports/audit-2026-10-06/area-05-06.md",
        ".cortexkit/internal-docs/reports/audit-2026-10-06/revalidation/wave-plan.md",
    ];
    for path in named_paths {
        write_hydration_input(&wt.repo_root, path, "private context\n");
    }
    let unnamed = ".cortexkit/internal-docs/research/unnamed.md";
    let unnamed_sibling = ".cortexkit/internal-docs/audits/audit-2026-10-06/not-requested.md";
    write_hydration_input(&wt.repo_root, unnamed, "not requested\n");
    write_hydration_input(&wt.repo_root, unnamed_sibling, "not requested\n");
    let script_path = ".cortexkit/scripts/audit-helper.sh";
    let unnamed_script = ".cortexkit/scripts/not-requested.sh";
    write_hydration_input(&wt.repo_root, script_path, "#!/bin/sh\nexit 0\n");
    write_hydration_input(&wt.repo_root, unnamed_script, "not requested\n");
    hydrate_task_worktree(&mut wt, &config);

    // A report may be created after checkout materialization but before the
    // worker starts, so hydration must inspect the source tree at launch time.
    let fresh_path =
        ".cortexkit/internal-docs/reports/audit-2026-10-06/revalidation/areas-05-06.md";
    write_hydration_input(&wt.repo_root, fresh_path, "fresh context\n");
    let prompt = serde_json::json!({
        "parts": [
            {"type": "text", "text": format!("Read `{}/{}:4`", wt.repo_root, named_paths[0])},
            {"type": "text", "text": format!("Read `{}` and `{}`", named_paths[1], named_paths[2])},
            {"type": "text", "text": format!("Read `{script_path}`")}
        ]
    })
    .to_string();
    hydrate_task_context(
        &mut wt,
        Some(&prompt),
        Some(&format!("Retry addendum: also read `{fresh_path}`")),
    )
    .unwrap();
    let notice = launch_hydration_notice(
        &wt.repo_root,
        Some(&prompt),
        Some(&format!("Retry addendum: also read `{fresh_path}`")),
        &[],
    )
    .unwrap();
    assert!(notice.starts_with("Copied into the worker's checkout: 5 files (79 B)."));
    assert!(
        notice.contains("1 other file in that folder wasn't copied."),
        "{notice}"
    );
    assert!(!notice.contains(unnamed_sibling), "{notice}");
    assert!(!notice.contains(unnamed), "{notice}");

    for path in named_paths {
        assert_eq!(
            std::fs::read_to_string(Path::new(&wt.path).join(path)).unwrap(),
            "private context\n"
        );
        assert!(
            is_git_ignored(&wt.path, path).unwrap(),
            "{path} must be ignored"
        );
    }
    assert_eq!(
        std::fs::read_to_string(Path::new(&wt.path).join(fresh_path)).unwrap(),
        "fresh context\n"
    );
    assert_eq!(
        std::fs::read_to_string(Path::new(&wt.path).join(script_path)).unwrap(),
        "#!/bin/sh\nexit 0\n"
    );
    assert!(
        !Path::new(&wt.path).join(unnamed).exists(),
        "an internal document not named by the launch must not be copied"
    );
    assert!(
        !Path::new(&wt.path).join(unnamed_sibling).exists(),
        "naming one file must not carry its unmentioned sibling"
    );
    assert!(
        !Path::new(&wt.path).join(unnamed_script).exists(),
        "a script not named by the launch must not be copied"
    );
    let status = read_worktree_dirty_status(&wt.path).unwrap();
    assert!(
        !status.contains(".cortexkit/internal-docs/"),
        "hydrated internal documents must not be delivery dirt: {status}"
    );
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydration_attachment_destinations_resolve_aliases_and_are_durable() {
    let (root, wt, _) = selective_hydration_fixture("hydrate-attachment-alias");
    let relative = ".cortexkit/internal-docs/investigations/attached.md";
    write_hydration_input(&wt.repo_root, relative, "input");
    let alias = root.join("source-alias");
    hydration_dir_alias(&wt.repo_root, &alias);
    let body =
        serde_json::json!({"parts": [], "workAttachments": [alias.join(relative)]}).to_string();
    let recorded = record_hydration_inputs(&wt.repo_root, &body, None);
    let expected = std::collections::BTreeSet::from([relative.to_string()]);
    assert_eq!(
        hydration_attached_inputs(&wt.repo_root, Some(&body)),
        expected
    );
    assert_eq!(
        hydration_attached_inputs(&alias.to_string_lossy(), Some(&body)),
        expected
    );
    std::fs::remove_file(Path::new(&wt.repo_root).join(relative)).unwrap();
    assert_eq!(
        hydration_attached_inputs(&wt.repo_root, Some(&recorded)),
        expected
    );
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_brief_backticked_path_with_spaces() {
    let (root, mut wt, _) = selective_hydration_fixture("hydrate-backtick-spaces");
    let path = ".cortexkit/internal-docs/designs/model-billing/Model labels.png";
    write_hydration_input(&wt.repo_root, path, "image bytes");
    let brief = format!("Read `{path}`.");
    let notice = launch_hydration_notice(&wt.repo_root, Some(&brief), None, &[]).unwrap();
    assert_eq!(notice, "Copied into the worker's checkout: 1 file (11 B).");
    let body = record_hydration_inputs(
        &wt.repo_root,
        &serde_json::json!({"parts": [{"type": "text", "text": brief}]}).to_string(),
        None,
    );
    hydrate_task_context(&mut wt, Some(&body), None).unwrap();
    assert_eq!(
        std::fs::read(Path::new(&wt.path).join(path)).unwrap(),
        b"image bytes"
    );
    assert!(is_git_ignored(&wt.path, path).unwrap());
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_brief_plain_paths_copy_exact_spaced_and_unspaced_names() {
    let (root, mut wt, _) = selective_hydration_fixture("hydrate-plain-spaces");
    let settings = ".cortexkit/internal-docs/designs/example/stops/Settings.png";
    let details = ".cortexkit/internal-docs/designs/example/stops/Fonso details.png";
    write_hydration_input(&wt.repo_root, settings, "settings bytes");
    write_hydration_input(&wt.repo_root, details, "details bytes");
    let brief = format!("Use {settings} (796×526) and {details} (600×677).");
    assert_eq!(
        launch_hydration_notice(&wt.repo_root, Some(&brief), None, &[]).as_deref(),
        Some("Copied into the worker's checkout: 2 files (27 B)."),
    );
    let body = record_hydration_inputs(
        &wt.repo_root,
        &serde_json::json!({"parts": [{"type": "text", "text": brief}]}).to_string(),
        None,
    );
    hydrate_task_context(&mut wt, Some(&body), None).unwrap();
    assert_eq!(
        std::fs::read(Path::new(&wt.path).join(settings)).unwrap(),
        b"settings bytes"
    );
    assert_eq!(
        std::fs::read(Path::new(&wt.path).join(details)).unwrap(),
        b"details bytes"
    );
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_brief_short_file_does_not_consume_the_next_citation() {
    let (root, mut wt, _) = selective_hydration_fixture("hydrate-after-short-file");
    let first = ".cortexkit/internal-docs/designs/Report.png";
    let next = ".cortexkit/internal-docs/designs/Next.png";
    let longer = format!("{first} .cortexkit notes.png");
    write_hydration_input(&wt.repo_root, first, "first citation");
    write_hydration_input(&wt.repo_root, next, "second citation");
    write_hydration_input(&wt.repo_root, &longer, "unrelated sibling");
    let brief = format!("Read {first} {next}.");
    hydrate_task_context(&mut wt, Some(&brief), None).unwrap();
    let checkout = Path::new(&wt.path);
    assert_eq!(
        std::fs::read(checkout.join(first)).unwrap(),
        b"first citation"
    );
    assert_eq!(
        std::fs::read(checkout.join(next)).unwrap(),
        b"second citation"
    );
    assert!(!checkout.join(longer).exists());
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_brief_truncated_path_with_spaces_reports_prefix() {
    let (root, mut wt, _) = selective_hydration_fixture("hydrate-plain-spaces");
    let path = ".cortexkit/internal-docs/designs/model-billing/Model labels.png";
    let prefix = ".cortexkit/internal-docs/designs/model-billing/Model";
    write_hydration_input(&wt.repo_root, path, "image bytes");
    for brief in [format!("Read {prefix} labels"), format!("Read {prefix}.")] {
        let notice = launch_hydration_notice(&wt.repo_root, Some(&brief), None, &[]).unwrap();
        assert!(
            notice.contains("Named in the brief but not found, so not copied:"),
            "{notice}"
        );
        assert!(notice.contains(prefix), "{notice}");
        assert!(notice.contains("backticks"), "{notice}");
        hydrate_task_context(&mut wt, Some(&brief), None).unwrap();
        assert!(!Path::new(&wt.path).join(path).exists());
    }
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_brief_copies_a_document_named_in_bold_text() {
    let (root, mut wt, _) = selective_hydration_fixture("hydrate-bold");
    let design = ".cortexkit/internal-docs/designs/2026-12-23-alerts.md";
    write_hydration_input(&wt.repo_root, design, "design");
    let brief = format!(
        "## Read first\n\n1. `AGENTS.md`\n2. **`{design}`: the design.** You build its app.\n3. **`.cortexkit/internal-docs/designs/gone.md`: the old one.**"
    );
    let notice = launch_hydration_notice(&wt.repo_root, Some(&brief), None, &[]).unwrap();
    assert_eq!(
        notice,
        "Copied into the worker's checkout: 1 file (6 B).\nNamed in the brief but not found, so not copied:\n- .cortexkit/internal-docs/designs/gone.md"
    );
    hydrate_task_context(&mut wt, Some(&brief), None).unwrap();
    assert_eq!(
        std::fs::read(Path::new(&wt.path).join(design)).unwrap(),
        b"design"
    );
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn launch_notice_lists_a_named_folder_that_does_not_exist() {
    let (root, wt, _) = selective_hydration_fixture("hydrate-missing-folder");
    let present = ".cortexkit/internal-docs/samples";
    write_hydration_input(&wt.repo_root, &format!("{present}/one.md"), "sample");
    let brief = format!(
        "The copies are in `.cortexkit/internal-docs/gone-1223/`, the samples in `{present}/`. Write to `target/out/`."
    );
    let notice = launch_hydration_notice(&wt.repo_root, Some(&brief), None, &[]).unwrap();
    assert_eq!(
        notice,
        "Copied into the worker's checkout: 1 file (6 B).\nNamed in the brief but not found, so not copied:\n- .cortexkit/internal-docs/gone-1223/"
    );
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_brief_ambiguous_spaced_name_does_not_copy_a_directory_or_bare_suffix() {
    let (root, mut wt, _) = selective_hydration_fixture("hydrate-ambiguous-spaces");
    let folder = ".cortexkit/internal-docs/designs";
    let prefix = format!("{folder}/Fonso");
    let anchor = format!("{folder}/Settings.png");
    let ambiguous = format!("{prefix} details.png and notes.md");
    let not_named = [
        format!("{prefix} details.png"),
        ambiguous.clone(),
        format!("{prefix}/inside.md"),
        format!("{folder}/details.png"),
        format!("{folder}/notes.md"),
    ];
    write_hydration_input(&wt.repo_root, &anchor, "settings");
    for path in &not_named {
        write_hydration_input(&wt.repo_root, path, "not selected");
    }
    let brief = format!("Use {anchor}. Then read {ambiguous}.");
    let notice = launch_hydration_notice(&wt.repo_root, Some(&brief), None, &[]).unwrap();
    assert!(
        notice.contains("Named in the brief but not found, so not copied:"),
        "{notice}"
    );
    assert!(notice.contains(&prefix), "{notice}");
    hydrate_task_context(&mut wt, Some(&brief), None).unwrap();
    assert!(Path::new(&wt.path).join(anchor).is_file());
    for path in not_named {
        assert!(
            !Path::new(&wt.path).join(&path).exists(),
            "unexpected copy: {path}"
        );
    }
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_brief_review_shorthand_copies_siblings_and_names_unmatched_tokens() {
    let (root, mut wt, _) = selective_hydration_fixture("hydrate-review-shorthand");
    let design = ".cortexkit/internal-docs/designs/host-lane-draft3.md";
    let first = ".cortexkit/internal-docs/audits/host-lane-always-review-1.md";
    let second = ".cortexkit/internal-docs/audits/host-lane-always-review-2.md";
    let third = ".cortexkit/internal-docs/audits/host-lane-always-review-3.md";
    let brief = format!("Read `{design}` and `{first}`, then `-review-2.md` and `-review-3.md`.");
    for path in [design, first, second] {
        write_hydration_input(&wt.repo_root, path, "input");
    }
    let notice = launch_hydration_notice(&wt.repo_root, Some(&brief), None, &[]).unwrap();
    assert_eq!(
        notice,
        "Copied into the worker's checkout: 3 files (15 B).\nNamed in the brief but not found, so not copied:\n- -review-3.md"
    );

    write_hydration_input(&wt.repo_root, third, "input");
    let notice = launch_hydration_notice(&wt.repo_root, Some(&brief), None, &[]).unwrap();
    assert_eq!(notice, "Copied into the worker's checkout: 4 files (20 B).");
    let body = record_hydration_inputs(
        &wt.repo_root,
        &serde_json::json!({"parts": [{"type": "text", "text": brief}]}).to_string(),
        None,
    );
    hydrate_task_context(&mut wt, Some(&body), None).unwrap();
    for path in [design, first, second, third] {
        assert_eq!(
            std::fs::read_to_string(Path::new(&wt.path).join(path)).unwrap(),
            "input"
        );
    }
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_brief_notice_names_unresolved_tokens_but_not_tracked_paths() {
    let (root, wt, _) = selective_hydration_fixture("hydrate-unresolved-filenames");
    let first = ".cortexkit/scripts/verify/run-smoke-1.sh";
    for path in [
        first,
        ".cortexkit/scripts/verify/run-smoke-2.sh",
        ".cortexkit/scripts/verify/other-smoke-3.sh",
        ".cortexkit/scripts/verify/run-smoke-4.sh",
        "src/staged.json",
    ] {
        write_hydration_input(&wt.repo_root, path, "input");
    }
    git(&wt.repo_root, &["add", "--", "src/staged.json"]).unwrap();
    let brief = format!(
        "Read `{first}`, `-smoke-2.sh`, `-smoke-3.sh`, `./README.md:4`, `-smoke-4.sh`, \
         and `src/staged.json`. See https://example.test/guide.md, `git@example.test:org/repo.git`, \
         and `@scope/pkg@3.0.88`. Update `main.rs`. Run `cat ./README.md` and \
         `python3 src/gone.py`."
    );
    let notice = launch_hydration_notice(&wt.repo_root, Some(&brief), None, &[]).unwrap();
    assert_eq!(
        notice,
        "Copied into the worker's checkout: 2 files (10 B).\nNamed in the brief but not found, so not copied:\n- -smoke-3.sh\n- -smoke-4.sh\n- python3 src/gone.py\n- src/staged.json"
    );
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_brief_range_notice_counts_uncopied_internal_doc_siblings() {
    let (root, mut wt, config) = selective_hydration_fixture("hydrate-range-siblings");
    let folder = ".cortexkit/internal-docs/investigations/journal";
    let parts = (1..=4)
        .map(|part| format!("{folder}/journal-part-{part}.txt.gz"))
        .collect::<Vec<_>>();
    for path in &parts {
        write_hydration_input(&wt.repo_root, path, "compressed input");
    }
    hydrate_task_worktree(&mut wt, &config);
    let brief = format!(
        "Read `{}` through `{}` (read all four).",
        parts[0], parts[3]
    );
    let notice = launch_hydration_notice(&wt.repo_root, Some(&brief), None, &[]).unwrap();
    assert!(
        notice.starts_with("Copied into the worker's checkout: 2 files (32 B)."),
        "{notice}"
    );
    assert!(
        notice.contains("2 other files in that folder weren't copied."),
        "{notice}"
    );
    assert!(parts.iter().all(|path| !notice.contains(path)), "{notice}");
    hydrate_task_context(&mut wt, Some(&brief), None).unwrap();
    for (index, path) in parts.iter().enumerate() {
        assert_eq!(
            Path::new(&wt.path).join(path).is_file(),
            index == 0 || index == 3
        );
    }
    let folder_brief = format!("Read `{folder}/`.");
    let notice = launch_hydration_notice(&wt.repo_root, Some(&folder_brief), None, &[]).unwrap();
    assert_eq!(notice, "Copied into the worker's checkout: 4 files (64 B).");
    hydrate_task_context(&mut wt, Some(&folder_brief), None).unwrap();
    for path in &parts {
        assert!(Path::new(&wt.path).join(path).is_file(), "{path}");
    }
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_brief_sibling_count_excludes_attachments() {
    let (root, wt, _) = selective_hydration_fixture("hydrate-siblings-bound");
    let folder = ".cortexkit/internal-docs/investigations/many";
    let named = format!("{folder}/named.md");
    let attached = format!("{folder}/attached.md");
    for path in [&named, &attached] {
        write_hydration_input(&wt.repo_root, path, "input");
    }
    for index in 0..25 {
        write_hydration_input(&wt.repo_root, &format!("{folder}/{index:02}.md"), "other");
    }
    let notice =
        launch_hydration_notice(&wt.repo_root, Some(&named), None, &[(attached.clone(), 5)])
            .unwrap();
    assert!(
        notice.starts_with("Copied into the worker's checkout: 2 files (10 B)."),
        "{notice}"
    );
    assert!(
        notice.contains("25 other files in that folder weren't copied."),
        "{notice}"
    );
    assert!(!notice.contains(&attached), "{notice}");
    assert!(!notice.contains(&named), "{notice}");
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydration_omission_summaries_bound_both_count_and_path_bytes() {
    let entries = (0..100)
        .map(|i| {
            HydrationOmission::new(
                format!("{i:03}-{}", "路".repeat(1000)),
                Some(i * 1048576),
                "internal_doc_total_cap",
            )
        })
        .collect::<Vec<_>>();
    let rendered = render_hydration_omissions(&entries);
    assert_eq!(
        rendered
            .lines()
            .filter(|line| line.starts_with("- "))
            .count(),
        20
    );
    assert!(
        rendered.starts_with("- 099-"),
        "largest files must come first"
    );
    assert!(rendered.contains("+80 more (3160.00 MiB)"));
    assert!(rendered.contains("Total: 100 entries (4950.00 MiB)"));
    assert!(rendered.len() < 11 * 1024, "{} bytes", rendered.len());
}

#[test]
fn hydrate_brief_internal_doc_omission_list_is_bounded_and_largest_first() {
    let (root, wt, _) = selective_hydration_fixture("hydrate-omission-list-bound");
    let directory = ".cortexkit/internal-docs/investigations/refused";
    std::fs::create_dir_all(Path::new(&wt.repo_root).join(directory)).unwrap();
    let mut names = Vec::new();
    for i in 0..2 {
        let relative = format!("{directory}/{i:03}-budget.md");
        std::fs::File::create(Path::new(&wt.repo_root).join(&relative))
            .unwrap()
            .set_len(LAUNCH_INPUT_FILE_CAP)
            .unwrap();
        names.push(relative);
    }
    for i in 0..100 {
        let relative = format!("{directory}/file-{i:03}.md");
        std::fs::File::create(Path::new(&wt.repo_root).join(&relative))
            .unwrap()
            .set_len((i + 1) * 1000)
            .unwrap();
        names.push(relative);
    }
    let selected = hydration_context::launch_paths(
        &wt.repo_root,
        Some(&names.join(" ")),
        None,
        &BTreeSet::new(),
        Some(LAUNCH_INPUT_TOTAL_CAP),
    )
    .unwrap();
    assert_eq!(selected.named_files.len(), 2);
    let error = render_hydration_omissions(&selected.skipped);
    assert_eq!(
        error.lines().filter(|line| line.starts_with("- ")).count(),
        20
    );
    assert!(error.lines().next().unwrap().contains("099.md"));
    assert!(error.contains("+80 more (3.09 MiB)"), "{error}");
    assert!(error.contains("Total: 100 entries (4.82 MiB)"));
    assert!(error.contains(LAUNCH_INPUT_TOTAL_LIMIT));
    assert!(error.len() < 11 * 1024);
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_brief_skips_an_oversized_named_internal_doc_by_name() {
    let (root, mut wt, config) = selective_hydration_fixture("hydrate-internal-docs-oversize");
    let path = ".cortexkit/internal-docs/investigations/large.md";
    let source = Path::new(&wt.repo_root).join(path);
    std::fs::create_dir_all(source.parent().unwrap()).unwrap();
    std::fs::File::create(&source)
        .unwrap()
        .set_len(LAUNCH_INPUT_FILE_CAP + 1)
        .unwrap();
    hydrate_task_worktree(&mut wt, &config);

    let addendum = format!("Retry addendum: read {path}");
    let skipped = hydrate_task_context(&mut wt, None, Some(&addendum)).unwrap();
    assert_eq!(skipped.len(), 1);
    assert_eq!(skipped[0].path, path);
    assert_eq!(skipped[0].reason, LAUNCH_INPUT_FILE_LIMIT);
    let notice = launch_hydration_notice(&wt.repo_root, None, Some(&addendum), &[]).unwrap();
    assert!(
        notice.contains(path) && notice.contains(LAUNCH_INPUT_FILE_LIMIT),
        "{notice}"
    );
    assert!(!Path::new(&wt.path).join(path).exists());
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

/// A brief names an internal-docs directory with or without a trailing
/// slash, a nested file of another directory and a scripts directory. Every
/// named directory is copied recursively, while the nested file is copied
/// alone; the notice names the directory that nobody has.
#[test]
fn hydrate_brief_named_internal_docs_directories_copy_recursively() {
    let (root, mut wt, config) = selective_hydration_fixture("hydrate-internal-docs-directory");
    let slashed = [
        ".cortexkit/internal-docs/reports/audit-2026-10-06/ledger.md",
        ".cortexkit/internal-docs/reports/audit-2026-10-06/revalidation/wave-plan.md",
    ];
    let unslashed = ".cortexkit/internal-docs/spike-leg2/round1/notes/r1.md";
    let nested_file = ".cortexkit/internal-docs/designs/chosen/plan.md";
    let sibling = ".cortexkit/internal-docs/designs/chosen/other.md";
    let script = ".cortexkit/scripts/audit/run.sh";
    let unnamed = ".cortexkit/internal-docs/research/unnamed.md";
    for path in slashed
        .iter()
        .chain([unslashed, nested_file, sibling, script, unnamed].iter())
    {
        write_hydration_input(&wt.repo_root, path, "context\n");
    }
    // A directory's build output and nested repositories stay behind by name.
    write_hydration_input(
        &wt.repo_root,
        ".cortexkit/internal-docs/reports/audit-2026-10-06/node_modules/pkg/index.js",
        "scratch\n",
    );
    hydrate_task_worktree(&mut wt, &config);
    let missing = ".cortexkit/internal-docs/reports/absent-2026-10-07/";
    let brief = format!(
        "Read `.cortexkit/internal-docs/reports/audit-2026-10-06/` then ./revalidation/wave-plan.md \
             and ledger.md. Also .cortexkit/internal-docs/spike-leg2/round1, {nested_file}, \
             .cortexkit/scripts/audit/ and {missing}."
    );
    let notice = launch_hydration_notice(&wt.repo_root, Some(&brief), None, &[])
        .expect("named directories and skipped entries are summarized");
    assert!(
        notice.contains(&format!(
            "Named in the brief but not found, so not copied:\n- {missing}"
        )),
        "{notice}"
    );
    assert!(
            notice.contains(
                ".cortexkit/internal-docs/reports/audit-2026-10-06/node_modules/ (build or scratch directory)"
            ),
            "{notice}"
        );
    assert!(
        !notice.contains("build or scratch directory, not copied"),
        "{notice}"
    );
    assert!(!notice.contains("ledger.md"), "{notice}");
    let skipped = hydrate_task_context(&mut wt, Some(&brief), None).unwrap();
    assert_eq!(skipped.len(), 1, "{skipped:?}");
    assert_eq!(skipped[0].reason, "build or scratch directory");
    for path in slashed
        .iter()
        .chain([unslashed, nested_file, script].iter())
    {
        assert_eq!(
            std::fs::read_to_string(Path::new(&wt.path).join(path)).unwrap(),
            "context\n",
            "{path} must be copied"
        );
        assert!(
            is_git_ignored(&wt.path, path).unwrap(),
            "{path} must be ignored"
        );
    }
    for path in [sibling, unnamed] {
        assert!(
            !Path::new(&wt.path).join(path).exists(),
            "{path} was not named and must not be copied"
        );
    }
    assert!(!Path::new(&wt.path)
        .join(".cortexkit/internal-docs/reports/audit-2026-10-06/node_modules")
        .exists());
    let status = read_worktree_dirty_status(&wt.path).unwrap();
    assert!(
        !status.contains(".cortexkit/"),
        "hydrated directories must not be delivery dirt: {status}"
    );
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_brief_output_path_under_existing_docs_directory_is_listed_not_copied() {
    let (root, mut wt, config) = selective_hydration_fixture("hydrate-internal-docs-output");
    let directory = ".cortexkit/internal-docs/investigations";
    let output = format!("{directory}/new-report.md");
    let sibling = format!("{directory}/existing-context.md");
    write_hydration_input(&wt.repo_root, &sibling, "not requested\n");
    hydrate_task_worktree(&mut wt, &config);

    let brief = format!("Write your report to `{output}`.");
    assert_eq!(
        launch_hydration_notice(&wt.repo_root, Some(&brief), None, &[]),
        Some(format!(
            "Named in the brief but not found, so not copied:\n- {output}"
        )),
        "report the unresolved token without turning it into a copy request"
    );
    let skipped = hydrate_task_context(&mut wt, Some(&brief), None).unwrap();
    assert!(skipped.is_empty(), "{skipped:?}");
    assert!(!Path::new(&wt.path).join(&output).exists());
    assert!(!Path::new(&wt.path).join(&sibling).exists());

    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

/// Files found in a named directory can exceed the 1 MiB cap on documents
/// carried from the worker back to the parent at settlement.
#[test]
fn hydrate_brief_named_directory_copies_files_over_the_settle_cap() {
    let (root, mut wt, config) = selective_hydration_fixture("hydrate-internal-docs-dir-caps");
    let directory = ".cortexkit/internal-docs/investigations/big";
    let small = format!("{directory}/small.md");
    let large = format!("{directory}/large.bin");
    write_hydration_input(&wt.repo_root, &small, "small\n");
    std::fs::File::create(Path::new(&wt.repo_root).join(&large))
        .unwrap()
        .set_len(2 * 1024 * 1024)
        .unwrap();
    hydrate_task_worktree(&mut wt, &config);
    let skipped = hydrate_task_context(&mut wt, Some(&format!("Read {directory}/")), None).unwrap();
    assert!(skipped.is_empty(), "{skipped:?}");
    assert!(Path::new(&wt.path).join(&small).is_file());
    assert_eq!(
        std::fs::metadata(Path::new(&wt.path).join(&large))
            .unwrap()
            .len(),
        2097152
    );
    let notice = launch_hydration_notice(
        &wt.repo_root,
        Some(&format!("Read {directory}/")),
        None,
        &[],
    )
    .unwrap();
    assert!(
        notice.starts_with("Copied into the worker's checkout: 2 files"),
        "{notice}"
    );
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_brief_with_only_omissions_shows_three_paths_and_the_rest_count() {
    let (root, mut wt, config) =
        selective_hydration_fixture("hydrate-internal-docs-only-omissions");
    let directory = ".cortexkit/internal-docs/investigations/only-omitted";
    let paths = (0..4)
        .map(|index| format!("{directory}/large-{index}.bin"))
        .collect::<Vec<_>>();
    std::fs::create_dir_all(Path::new(&wt.repo_root).join(directory)).unwrap();
    for path in &paths {
        std::fs::File::create(Path::new(&wt.repo_root).join(path))
            .unwrap()
            .set_len(LAUNCH_INPUT_FILE_CAP + 1)
            .unwrap();
    }
    hydrate_task_worktree(&mut wt, &config);

    let notice = launch_hydration_notice(&wt.repo_root, Some(&paths.join(" ")), None, &[])
        .expect("the four named files exceed the per-file cap");
    assert!(notice.starts_with("Named inputs not copied:"), "{notice}");
    assert!(
        paths[..3].iter().all(|path| notice.contains(path)),
        "{notice}"
    );
    let remedy = "split them below the limits, or leave them out of the brief.";
    let ends = notice.contains("and 1 more.") && notice.ends_with(remedy);
    assert!(!notice.contains(&paths[3]) && ends, "{notice}");

    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

/// The launch brief names one internal document, refers to its neighbours by
/// bare name (`README.md` "in the same folder") and by a path relative to
/// that folder, and names a folder of reports. All of them are carried; an
/// unmentioned neighbour is not.
#[test]
fn hydrate_brief_carries_named_file_bare_siblings_and_named_folder() {
    let (root, mut wt, config) = selective_hydration_fixture("hydrate-brief-siblings");
    let folder = ".cortexkit/internal-docs/audits/audit-2026-10-22";
    let brief_file = format!("{folder}/wave3-brief.md");
    let readme = format!("{folder}/README.md");
    let relative = format!("{folder}/notes/decisions.md");
    let unmentioned = format!("{folder}/other.md");
    let reports = ".cortexkit/internal-docs/reports/audit-2026-10-22";
    let report_files = [
        format!("{reports}/area-01.md"),
        format!("{reports}/area-02.md"),
    ];
    write_hydration_input(&wt.repo_root, &brief_file, "brief\n");
    write_hydration_input(&wt.repo_root, &readme, "readme\n");
    write_hydration_input(&wt.repo_root, &relative, "notes\n");
    write_hydration_input(&wt.repo_root, &unmentioned, "not requested\n");
    for path in &report_files {
        write_hydration_input(&wt.repo_root, path, "area\n");
    }
    hydrate_task_worktree(&mut wt, &config);

    let brief = format!(
        "Read '{brief_file}' first, then 'README.md' section 4 in the same folder, \
             notes/decisions.md, and the report files in {reports}/."
    );
    let notice = launch_hydration_notice(&wt.repo_root, Some(&brief), None, &[]).unwrap();
    assert!(
        notice.starts_with("Copied into the worker's checkout: 5 files (29 B)."),
        "{notice}"
    );
    assert!(
        notice.contains("1 other file in that folder wasn't copied."),
        "{notice}"
    );
    assert!(!notice.contains(&unmentioned), "{notice}");
    // Launch records the resolved inputs in the prompt body; hydration reads
    // that record, so the bare names must already be resolved there.
    let body = record_hydration_inputs(
        &wt.repo_root,
        &serde_json::json!({"parts": [{"type": "text", "text": brief}]}).to_string(),
        None,
    );
    let skipped = hydrate_task_context(&mut wt, Some(&body), None).unwrap();
    assert!(skipped.is_empty(), "{skipped:?}");
    for path in [&brief_file, &readme, &relative]
        .into_iter()
        .chain(report_files.iter())
    {
        assert!(
            Path::new(&wt.path).join(path).is_file(),
            "{path} must be copied"
        );
    }
    assert!(
        !Path::new(&wt.path).join(&unmentioned).exists(),
        "a neighbour the brief does not mention must not be copied"
    );
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

/// A named folder over 512 files or 8 MiB is carried not at all and listed
/// as one entry with the remedy; a folder of exactly 512 files is carried.
#[test]
fn hydrate_brief_refuses_an_over_cap_named_folder_by_name() {
    let (root, mut wt, config) = selective_hydration_fixture("hydrate-folder-cap");
    let too_many = ".cortexkit/internal-docs/reports/many";
    let at_cap = ".cortexkit/internal-docs/reports/five-twelve";
    let too_large = ".cortexkit/scripts/heavy";
    for index in 0..513 {
        write_hydration_input(&wt.repo_root, &format!("{too_many}/{index:02}.md"), "x\n");
    }
    for index in 0..512 {
        write_hydration_input(&wt.repo_root, &format!("{at_cap}/{index:02}.md"), "y\n");
    }
    std::fs::create_dir_all(Path::new(&wt.repo_root).join(too_large)).unwrap();
    for name in ["a.bin", "b.bin"] {
        std::fs::File::create(Path::new(&wt.repo_root).join(too_large).join(name))
            .unwrap()
            .set_len(5 * 1024 * 1024)
            .unwrap();
    }
    hydrate_task_worktree(&mut wt, &config);

    let brief = format!("Read {too_many}/ and {at_cap}/ and {too_large}.");
    let reason = "folder over 512 files or 8 MiB; name the files you need (named files: up to 64 MiB each, 128 MiB per launch)";
    assert_eq!(
            launch_hydration_notice(&wt.repo_root, Some(&brief), None, &[]),
            Some(format!(
                "Copied into the worker's checkout: 512 files (1.0 KB). \
                 Folders too large to copy whole (files the brief names inside them were copied one by one): {too_many}/ ({reason}), {too_large}/ ({reason})."
            ))
        );
    let skipped = hydrate_task_context(&mut wt, Some(&brief), None).unwrap();
    let skipped = skipped
        .iter()
        .map(|entry| (entry.path.as_str(), entry.size, entry.reason.as_str()))
        .collect::<Vec<_>>();
    assert_eq!(
        skipped,
        vec![
            (format!("{too_many}/").as_str(), Some(1026), reason),
            (
                format!("{too_large}/").as_str(),
                Some(10 * 1024 * 1024),
                reason
            ),
        ]
    );
    assert!(!Path::new(&wt.path).join(too_many).exists());
    assert!(!Path::new(&wt.path).join(too_large).exists());
    for index in [0, 511] {
        assert!(Path::new(&wt.path)
            .join(format!("{at_cap}/{index:02}.md"))
            .is_file());
    }
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

/// A brief that names a folder too large to copy whole, then lists the files
/// it means relative to that folder, gets those files: the folder is the
/// scope its relative names resolve in. The rest of the folder stays out.
#[test]
fn hydrate_brief_resolves_relative_names_in_an_over_cap_named_folder() {
    let (root, mut wt, config) = selective_hydration_fixture("hydrate-folder-scope");
    let designs = ".cortexkit/internal-docs/designs";
    let plan = format!("{designs}/mode3-clean-plan.md");
    let spec = format!("{designs}/mode3-spec/01-contract.md");
    write_hydration_input(&wt.repo_root, &plan, "plan\n");
    write_hydration_input(&wt.repo_root, &spec, "spec\n");
    for index in 0..511 {
        write_hydration_input(
            &wt.repo_root,
            &format!("{designs}/old/{index:02}.md"),
            "x\n",
        );
    }
    hydrate_task_worktree(&mut wt, &config);

    let brief = format!(
            "The plan and specs, all in `{designs}/`:\n  - `mode3-clean-plan.md`\n  - `mode3-spec/01-contract.md`"
        );
    let notice = launch_hydration_notice(&wt.repo_root, Some(&brief), None, &[]).unwrap();
    assert!(
        notice.starts_with("Copied into the worker's checkout: 2 files (10 B)."),
        "{notice}"
    );
    hydrate_task_context(&mut wt, Some(&brief), None).unwrap();
    assert!(Path::new(&wt.path).join(&plan).is_file());
    assert!(Path::new(&wt.path).join(&spec).is_file());
    assert!(!Path::new(&wt.path)
        .join(format!("{designs}/old/00.md"))
        .exists());
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

/// A bare name is looked up only in the folders of the named documents. A
/// name found in none of them (even if it exists elsewhere in the internal
/// documents or the repository) or in more than one of them is not carried.
#[test]
fn hydrate_brief_bare_name_outside_named_folders_is_not_carried() {
    let (root, mut wt, config) = selective_hydration_fixture("hydrate-bare-outside");
    let alpha = ".cortexkit/internal-docs/investigations/alpha/brief.md";
    let beta = ".cortexkit/internal-docs/investigations/beta/brief.md";
    let elsewhere = [
        ".cortexkit/internal-docs/investigations/README.md",
        ".cortexkit/internal-docs/research/README.md",
    ];
    let ambiguous = [
        ".cortexkit/internal-docs/investigations/alpha/shared.md",
        ".cortexkit/internal-docs/investigations/beta/shared.md",
    ];
    for path in [alpha, beta].iter().chain(&elsewhere).chain(&ambiguous) {
        write_hydration_input(&wt.repo_root, path, "context\n");
    }
    hydrate_task_worktree(&mut wt, &config);

    let brief = format!("Read {alpha} and {beta}, then README.md, ../README.md and shared.md.");
    assert_eq!(
        hydration_context::named_paths(&wt.repo_root, Some(&brief), None),
        vec![alpha.to_string(), beta.to_string()]
    );
    let notice = launch_hydration_notice(&wt.repo_root, Some(&brief), None, &[]).unwrap();
    assert!(
        notice.starts_with("Copied into the worker's checkout: 2 files (16 B)."),
        "{notice}"
    );
    assert!(
        notice.contains("2 other files in those folders weren't copied."),
        "{notice}"
    );
    for path in ambiguous.iter().chain(&elsewhere) {
        assert!(!notice.contains(path), "{notice}");
    }
    hydrate_task_context(&mut wt, Some(&brief), None).unwrap();
    assert!(Path::new(&wt.path).join(alpha).is_file());
    assert!(Path::new(&wt.path).join(beta).is_file());
    for path in elsewhere.iter().chain(&ambiguous) {
        assert!(
            !Path::new(&wt.path).join(path).exists(),
            "{path} must not be copied"
        );
    }
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_exclude_size_stays_tiny_for_ten_thousand_dependency_files() {
    // Use a build-cache fixture for the generic pattern-size guard. Actual
    // node_modules now has package-manager-owned tree-level provenance.
    let (root, mut wt, config) = selective_hydration_fixture("hydrate-compact-size");
    for index in 0..10_000 {
        write_hydration_input(
            &wt.repo_root,
            &format!("cache/package/{index:05}-{}.js", "dependency".repeat(12)),
            "module",
        );
    }
    hydrate_task_worktree(&mut wt, &config);
    assert!(wt.hydration_errors.is_empty(), "{:?}", wt.hydration_errors);
    let excludes = hydration_exclude_text(&wt);
    assert!(excludes.contains("\n/cache/*\n"), "{excludes}");
    assert!(excludes.len() < 128, "{} bytes", excludes.len());
    assert!(read_worktree_dirty_status(&wt.path).unwrap().is_empty());
    // A mixed known cache cannot hide an existing authored sibling. Its
    // wholly hydrated package still collapses to the next shallowest root.
    write_hydration_input(&wt.path, "cache/authored.txt", "worker output");
    ensure_hydration_excludes(&wt.path).unwrap();
    assert!(hydration_exclude_text(&wt).contains("\n/cache/package/*\n"));
    assert!(read_worktree_dirty_status(&wt.path)
        .unwrap()
        .contains("?? cache/authored.txt"));
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_directory_excludes_allow_repository_cortexkit_negations() {
    let root = unique_tmp("hydrate-cortexkit-negations");
    let repo = root.join("primary");
    std::fs::create_dir_all(&repo).unwrap();
    std::fs::write(
        repo.join(".gitignore"),
        "/.cortexkit/*\n!/.cortexkit/WORKER.md\n!/.cortexkit/release-notes/\n",
    )
    .unwrap();
    init_repo(&repo);
    // These ignored project inputs are copied into the worker during hydration.
    write_hydration_input(
        &repo.to_string_lossy(),
        ".cortexkit/prefrontal.jsonc",
        "{\"agent_name\":\"test\"}",
    );
    write_hydration_input(
        &repo.to_string_lossy(),
        ".cortexkit/prefrontal/rules/active.md",
        "worker policy",
    );

    let config = WorktreesConfig {
        root: Some(root.join("workers").to_string_lossy().into_owned()),
        hydrate_copy: vec![PARTIALLY_TRACKED_HYDRATE_DIR.into()],
        hydrate_strategy: HydrationStrategy::Copy,
        prepare: Some(Vec::new()),
        ..Default::default()
    };
    let mut wt = create_task_worktree(
        &config,
        "bg_hydrate_cortexkit_negations",
        "hydrate cortexkit exclusions",
        &repo.to_string_lossy(),
    )
    .unwrap()
    .unwrap();
    hydrate_task_worktree(&mut wt, &config);
    assert!(wt.hydration_errors.is_empty(), "{:?}", wt.hydration_errors);

    let excludes = hydration_exclude_text(&wt);
    assert!(
        !excludes.contains("\n/.cortexkit/*\n"),
        "do not collapse the repository metadata directory: {excludes}"
    );
    assert!(
        excludes.contains("\n/.cortexkit/prefrontal/*\n"),
        "{excludes}"
    );
    assert!(
        excludes.contains("\n/.cortexkit/prefrontal.jsonc\n"),
        "{excludes}"
    );
    assert!(
        git(
            &wt.path,
            &["check-ignore", "-q", "--", ".cortexkit/prefrontal.jsonc"]
        )
        .is_ok(),
        "hydrated config remains ignored"
    );
    assert!(
        git(
            &wt.path,
            &[
                "check-ignore",
                "-q",
                "--",
                ".cortexkit/prefrontal/rules/active.md",
            ],
        )
        .is_ok(),
        "hydrated rules remain ignored"
    );

    write_hydration_input(&wt.path, ".cortexkit/WORKER.md", "worker guide");
    write_hydration_input(&wt.path, ".cortexkit/release-notes/x.md", "release note");
    let status = read_worktree_dirty_status(&wt.path).unwrap();
    assert!(
        status.lines().any(|line| line == "?? .cortexkit/WORKER.md"),
        "{status}"
    );
    assert!(
        status
            .lines()
            .any(|line| line == "?? .cortexkit/release-notes/x.md"),
        "{status}"
    );
    assert!(!status.contains(".cortexkit/prefrontal.jsonc"), "{status}");
    assert!(
        !status.contains(".cortexkit/prefrontal/rules/active.md"),
        "{status}"
    );

    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_resume_many_legacy_copies_keeps_authored_files_visible() {
    let (root, mut wt, mut config) = selective_hydration_fixture("hydrate-many-legacy");
    config.hydrate_copy = vec![PARTIALLY_TRACKED_HYDRATE_DIR.into()];
    let mut manifest = HydrationManifest {
        version: HYDRATION_MANIFEST_VERSION,
        roots: BTreeSet::from([PARTIALLY_TRACKED_HYDRATE_DIR.into()]),
        ..Default::default()
    };
    // Reproduce old full-copy provenance without asking the new selective
    // hydrator to copy working state which it intentionally no longer seeds.
    let fingerprint = format!("file:{}", hex_digest(&sha256(b"hydrated context")));
    // One exclude line per file would come to 1.5 times the size limit. More
    // files only make this test slow where creating a file is, as on Windows.
    let mut one_line_per_file = 0;
    for index in 0..20_000 {
        let relative = format!(
            ".cortexkit/prefrontal/probes/group-{:04}/{index:05}-context-material-file-copy.txt",
            index / 100
        );
        write_hydration_input(&wt.path, &relative, "hydrated context");
        one_line_per_file += relative.len() + "\n/".len();
        manifest.files.insert(relative, fingerprint.clone());
    }
    assert!(one_line_per_file > push_protection::HYDRATION_EXCLUDE_MAX_BYTES);
    let authored = [
        ".cortexkit/prefrontal/probes/group-0000/worker-authored.md",
        ".cortexkit/prefrontal/drafts/worker-plan.md",
    ];
    for path in authored {
        write_hydration_input(&wt.path, path, "worker work");
    }
    write_hydration_manifest(&wt.path, &manifest).unwrap();
    hydrate_task_worktree(&mut wt, &config);
    assert!(wt.hydration_errors.is_empty(), "{:?}", wt.hydration_errors);
    let excludes = hydration_exclude_text(&wt);
    assert!(
        excludes.len() < 64 * 1024,
        "{} bytes; cap {}",
        excludes.len(),
        push_protection::HYDRATION_EXCLUDE_MAX_BYTES
    );
    let resumed = read_hydration_manifest(&wt.path).unwrap();
    // A small exclude alone is insufficient: the size fallback could hide
    // the authored sibling instead of collapsing pristine groups.
    assert!(
        resumed.fallback_ignored_directories.is_empty(),
        "uncollapsed copies exceed the 1048576-byte cap and force fallback hiding authored files"
    );
    assert!(
        excludes.contains("\n/.cortexkit/prefrontal/probes/group-0001/*\n"),
        "the pristine group's directory rule must be present; fallback is not a substitute"
    );
    assert!(!excludes.contains("\n/.cortexkit/prefrontal/probes/group-0000/*\n"));
    assert!(resumed.fallback_hidden_files.is_empty());
    assert_eq!(
        resumed.files, manifest.files,
        "legacy hashes must not gain metadata authority"
    );
    let status = read_worktree_dirty_status(&wt.path).unwrap();
    for path in authored {
        assert!(status.contains(&format!("?? {path}")), "{status}");
    }
    ensure_hydration_excludes(&wt.path).unwrap();
    assert_eq!(
        hydration_exclude_text(&wt),
        excludes,
        "revival is idempotent"
    );
    assert_eq!(
        hydration_leaf_paths(
            Path::new(&wt.path),
            &Path::new(&wt.path).join(PARTIALLY_TRACKED_HYDRATE_DIR)
        )
        .unwrap()
        .len(),
        manifest.files.len() + authored.len()
    );
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_resume_collapses_1050_legacy_prompt_files_without_primary_inputs() {
    let (root, mut wt, mut config) = selective_hydration_fixture("hydrate-1050-prompts");
    config.hydrate_copy = vec![PARTIALLY_TRACKED_HYDRATE_DIR.into()];
    let mut manifest = HydrationManifest {
        version: HYDRATION_MANIFEST_VERSION,
        roots: BTreeSet::from([PARTIALLY_TRACKED_HYDRATE_DIR.into()]),
        ..Default::default()
    };
    let fingerprint = format!("file:{}", hex_digest(&sha256(b"launch brief")));
    for index in 0..1050 {
        let path = format!(
            ".cortexkit/prefrontal/prompts/{index:04}-{}.md",
            "brief".repeat(20)
        );
        write_hydration_input(&wt.path, &path, "launch brief");
        manifest.files.insert(path, fingerprint.clone());
    }
    assert!(!Path::new(&wt.repo_root)
        .join(".cortexkit/prefrontal/prompts")
        .exists());
    write_hydration_manifest(&wt.path, &manifest).unwrap();
    hydrate_task_worktree(&mut wt, &config);
    assert!(wt.hydration_errors.is_empty(), "{:?}", wt.hydration_errors);
    let excludes = hydration_exclude_text(&wt);
    assert!(
        excludes.contains("\n/.cortexkit/prefrontal/*\n"),
        "{excludes}"
    );
    assert!(excludes.len() < 128, "{} bytes", excludes.len());
    assert_eq!(
        hydration_leaf_paths(
            Path::new(&wt.path),
            &Path::new(&wt.path).join(".cortexkit/prefrontal/prompts")
        )
        .unwrap()
        .len(),
        1050
    );
    assert!(read_worktree_dirty_status(&wt.path).unwrap().is_empty());
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_mixed_context_keeps_literal_rules_and_modified_files_visible() {
    let (root, mut wt, config) = selective_hydration_fixture("hydrate-mixed-context");
    for name in ["pristine.md", "modified.md"] {
        write_hydration_input(
            &wt.repo_root,
            &format!(".cortexkit/prefrontal/rules/{name}"),
            "policy",
        );
    }
    hydrate_task_worktree(&mut wt, &config);
    write_hydration_input(
        &wt.path,
        ".cortexkit/prefrontal/rules/modified.md",
        "worker revision",
    );
    write_hydration_input(
        &wt.path,
        ".cortexkit/prefrontal/rules/authored.md",
        "worker policy",
    );
    ensure_hydration_excludes(&wt.path).unwrap();
    let excludes = hydration_exclude_text(&wt);
    assert!(
        excludes.contains("\n/.cortexkit/prefrontal/rules/pristine.md\n"),
        "{excludes}"
    );
    assert!(
        !excludes.contains("\n/.cortexkit/prefrontal/rules/*\n"),
        "{excludes}"
    );
    let status = read_worktree_dirty_status(&wt.path).unwrap();
    assert!(
        status.contains("?? .cortexkit/prefrontal/rules/authored.md"),
        "{status}"
    );
    assert!(
        status.contains("?? .cortexkit/prefrontal/rules/modified.md"),
        "{status}"
    );
    assert!(!status.contains("pristine.md"), "{status}");
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_exclude_preserves_over_budget_user_rules_without_failing_resume() {
    let (root, mut wt, config) = selective_hydration_fixture("hydrate-user-prefix-limit");
    write_hydration_input(&wt.repo_root, "cache/package/input.js", "module");
    hydrate_task_worktree(&mut wt, &config);
    let admin = git(&wt.path, &["rev-parse", "--absolute-git-dir"]).unwrap();
    let exclude = Path::new(&admin).join("alfonso-hydration-exclude");
    let prefix = "# user comment, not a generated hydration rule\n".repeat(25_000);
    assert!(prefix.len() > push_protection::HYDRATION_EXCLUDE_MAX_BYTES);
    std::fs::write(
        &exclude,
        format!("{prefix}{}", push_protection::HYDRATION_EXCLUDE_MARKER),
    )
    .unwrap();
    ensure_hydration_excludes(&wt.path).unwrap();
    assert!(hydration_exclude_text(&wt).starts_with(&prefix));
    assert!(read_worktree_dirty_status(&wt.path).unwrap().is_empty());
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_prepare_rewrites_an_oversized_legacy_exclude() {
    let (root, mut wt, config) = selective_hydration_fixture("hydrate-legacy-exclude");
    write_hydration_input(&wt.repo_root, "cache/package/input.js", "module");
    hydrate_task_worktree(&mut wt, &config);
    let admin = git(&wt.path, &["rev-parse", "--absolute-git-dir"]).unwrap();
    let exclude = Path::new(&admin).join("alfonso-hydration-exclude");
    // Sparse legacy file reproduces Git's size rejection without spending
    // 106 MB of scratch disk. Its generated section must never be read.
    std::fs::write(
        &exclude,
        "operator-rule.tmp\n# Core-hydrated leaves (worktree only)\n/old-leaf\n",
    )
    .unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&exclude)
        .unwrap()
        .set_len(106 * 1024 * 1024)
        .unwrap();
    assert!(exclude.metadata().unwrap().len() > 100 * 1024 * 1024);
    assert!(prepare::run(&wt, &config).unwrap().contains("skipped"));
    let compact = hydration_exclude_text(&wt);
    assert!(compact.len() < 128);
    assert!(compact.starts_with("operator-rule.tmp\n"));
    assert!(compact.contains("\n/cache/*\n"));
    prepare::run(&wt, &config).unwrap();
    assert_eq!(
        hydration_exclude_text(&wt),
        compact,
        "retry must replace, not append"
    );
    assert!(read_worktree_dirty_status(&wt.path).unwrap().is_empty());
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_exclude_over_cap_falls_back_and_records_hidden_authored_files() {
    let (root, mut wt, config) = selective_hydration_fixture("hydrate-exclude-limit");
    write_hydration_input(&wt.repo_root, "cache/package/input.js", "module");
    hydrate_task_worktree(&mut wt, &config);
    let admin = git(&wt.path, &["rev-parse", "--absolute-git-dir"]).unwrap();
    let exclude = Path::new(&admin).join("alfonso-hydration-exclude");
    let mut manifest = read_hydration_manifest(&wt.path).unwrap();
    let reports = ".cortexkit/prefrontal/reports";
    manifest.roots.insert(reports.into());
    for index in 0..10_000 {
        let relative = format!("{reports}/{index:05}-{}.md", "report".repeat(20));
        write_hydration_input(&wt.path, &relative, "hydrated report");
        manifest.files.insert(
            relative.clone(),
            hydration_leaf_fingerprint(&Path::new(&wt.path).join(&relative)).unwrap(),
        );
    }
    let modified = format!("{reports}/00000-{}.md", "report".repeat(20));
    write_hydration_input(&wt.path, &modified, "worker revision");
    let authored = format!("{reports}/worker-authored.md");
    write_hydration_input(&wt.path, &authored, "worker report");
    // A tracked policy is not hidden by Git even under a fallback rule.
    let tracked = format!("{reports}/tracked.md");
    write_hydration_input(&wt.path, &tracked, "tracked policy");
    git(&wt.path, &["add", "--", &tracked]).unwrap();
    write_hydration_manifest(&wt.path, &manifest).unwrap();
    let exact_bytes: usize = manifest
        .files
        .keys()
        .map(|path| {
            push_protection::hydration_exclude_rule(path, false)
                .unwrap()
                .len()
        })
        .sum();
    assert!(exact_bytes > push_protection::HYDRATION_EXCLUDE_MAX_BYTES);
    prepare::run(&wt, &config).unwrap();
    assert!(hydration_exclude_text(&wt).len() < 512);
    let fallback = read_hydration_manifest(&wt.path).unwrap();
    assert_eq!(
        fallback.fallback_ignored_directories,
        BTreeSet::from([PARTIALLY_TRACKED_HYDRATE_DIR.into()])
    );
    assert_eq!(
        fallback.fallback_hidden_files,
        BTreeSet::from([authored.clone(), modified.clone()])
    );
    assert_eq!(fallback.files, manifest.files, "fallback is not provenance");
    let status = read_worktree_dirty_status(&wt.path).unwrap();
    assert!(!status.contains(&authored), "{status}");
    assert!(!status.contains(&modified), "{status}");
    assert!(status.contains(&tracked), "{status}");
    ensure_hydration_excludes(&wt.path).unwrap();
    assert_eq!(
        read_hydration_manifest(&wt.path)
            .unwrap()
            .fallback_hidden_files,
        fallback.fallback_hidden_files
    );
    // Without the bulk file provenance, the next refresh stops ignoring
    // these reports and clears the manifest's hidden-file inventory.
    manifest
        .files
        .retain(|path, _| !path.starts_with(&format!("{reports}/")));
    write_hydration_manifest(&wt.path, &manifest).unwrap();
    ensure_hydration_excludes(&wt.path).unwrap();
    let refreshed = read_hydration_manifest(&wt.path).unwrap();
    assert!(refreshed.fallback_ignored_directories.is_empty());
    assert!(refreshed.fallback_hidden_files.is_empty());
    assert!(read_worktree_dirty_status(&wt.path)
        .unwrap()
        .contains(&authored));
    assert!(!exclude.with_extension("tmp").exists());
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_replaces_an_inherited_oversized_generated_excludes_file() {
    let (root, mut wt, config) = selective_hydration_fixture("hydrate-inherited-exclude");
    let inherited = root.join("inherited/alfonso-hydration-exclude");
    std::fs::create_dir_all(inherited.parent().unwrap()).unwrap();
    std::fs::write(
        &inherited,
        "operator-rule.tmp\n# Core-hydrated leaves (worktree only)\n/old-leaf\n",
    )
    .unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&inherited)
        .unwrap()
        .set_len(106 * 1024 * 1024)
        .unwrap();
    git(
        &wt.path,
        &[
            "config",
            "--worktree",
            "core.excludesFile",
            &inherited.to_string_lossy(),
        ],
    )
    .unwrap();
    wt.seal_new_git_metadata().unwrap();
    write_hydration_input(&wt.repo_root, "cache/package/input.js", "cache");
    hydrate_task_worktree(&mut wt, &config);
    assert!(wt.hydration_errors.is_empty(), "{:?}", wt.hydration_errors);
    let compact = hydration_exclude_text(&wt);
    assert!(compact.len() < 128);
    assert!(compact.starts_with("operator-rule.tmp\n"));
    assert!(compact.contains("\n/cache/*\n"));
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

// The fixture makes a leaf unreadable with Unix owner mode bits.
#[cfg(unix)]
#[test]
fn hydrate_revival_does_not_read_unchanged_leaf_contents() {
    use std::os::unix::fs::PermissionsExt;
    let (root, mut wt, config) = selective_hydration_fixture("hydrate-readless-revival");
    let report = ".cortexkit/prefrontal/reports/named.md";
    write_hydration_input(&wt.repo_root, report, "unchanged evidence");
    hydrate_task_worktree(&mut wt, &config);
    hydrate_task_context(&mut wt, Some(report), None).unwrap();
    let destination = Path::new(&wt.path).join(report);
    // Deny actual content access rather than relying only on a read counter:
    // a content-hashing regression must fail even without instrumentation.
    std::fs::set_permissions(&destination, std::fs::Permissions::from_mode(0o0)).unwrap();
    assert!(
        std::fs::read(&destination).is_err(),
        "this proof requires an unprivileged test process"
    );
    let unchanged =
        hydration_metadata_fingerprint(&std::fs::symlink_metadata(&destination).unwrap())
            .expect("metadata is readable without content access");
    let mut manifest = read_hydration_manifest(&wt.path).unwrap();
    manifest.files.insert(report.to_string(), unchanged.clone());
    write_hydration_manifest(&wt.path, &manifest).unwrap();
    HYDRATION_FINGERPRINT_IO.with(|io| *io.borrow_mut() = HydrationFingerprintIo::default());
    hydrate_task_context(&mut wt, Some(report), None).unwrap();
    assert_eq!(
        hydration_leaf_fingerprint(&destination),
        Some(unchanged.clone())
    );
    assert_eq!(
        read_hydration_manifest(&wt.path).unwrap().files[report],
        unchanged
    );
    HYDRATION_FINGERPRINT_IO.with(|io| assert_eq!(io.borrow().content_bytes, 0));
    HYDRATION_FINGERPRINT_IO.with(|io| assert_eq!(io.borrow().content_reads, 0));
    std::fs::set_permissions(destination, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_selected_directory_snapshots_each_destination_directory_once() {
    let (root, wt, mut config) = selective_hydration_fixture("hydrate-one-destination-walk");
    let selected = ".cortexkit/prefrontal/rules";
    config.hydrate_copy = vec![selected.into()];
    for (relative, contents) in [
        ("existing.md", "primary version"),
        ("nested/new.md", "new context"),
        ("newdir/deep.md", "new directory"),
        ("checkout/.git/config", "nested repository"),
    ] {
        write_hydration_input(&wt.repo_root, &format!("{selected}/{relative}"), contents);
    }
    #[cfg(unix)]
    std::os::unix::fs::symlink(
        "nested/new.md",
        Path::new(&wt.repo_root).join(selected).join("link"),
    )
    .unwrap();
    for relative in ["existing.md", "nested/authored.md", "worker-only/draft.md"] {
        write_hydration_input(
            &wt.path,
            &format!("{selected}/{relative}"),
            "worker version",
        );
    }
    let mut manifest = HydrationManifest {
        version: HYDRATION_MANIFEST_VERSION,
        ..Default::default()
    };
    manifest.roots.insert(PARTIALLY_TRACKED_HYDRATE_DIR.into());
    write_hydration_manifest(&wt.path, &manifest).unwrap();
    let destination = Path::new(&wt.path).join(selected);
    let before = hydration_leaf_fingerprints(Path::new(&wt.path), &destination).unwrap();
    HYDRATION_FINGERPRINT_WALKS.with(|walks| walks.borrow_mut().clear());

    let (hydrated, errors) = hydrate_worktree(&wt.repo_root, &wt.path, &config);

    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(hydrated, vec![selected]);
    HYDRATION_FINGERPRINT_WALKS.with(|walks| {
        let expected = [
            destination.clone(),
            destination.join("nested"),
            destination.join("worker-only"),
        ]
        .into_iter()
        .map(|path| (path, 1))
        .collect::<BTreeMap<_, _>>();
        assert_eq!(*walks.borrow(), expected);
    });
    // A full post-copy snapshot is the independent oracle for the recorded new leaves.
    let after = hydration_leaf_fingerprints(Path::new(&wt.path), &destination).unwrap();
    let expected = after
        .into_iter()
        .filter(|(path, _)| !before.contains_key(path))
        .collect::<BTreeMap<_, _>>();
    let manifest = read_hydration_manifest(&wt.path).unwrap();
    assert_eq!(manifest.files, expected);
    assert!(manifest.roots.contains(selected));
    for relative in ["existing.md", "nested/authored.md", "worker-only/draft.md"] {
        assert_eq!(
            std::fs::read_to_string(destination.join(relative)).unwrap(),
            "worker version"
        );
    }
    assert_eq!(
        std::fs::read_to_string(destination.join("nested/new.md")).unwrap(),
        "new context"
    );
    assert_eq!(
        std::fs::read_to_string(destination.join("newdir/deep.md")).unwrap(),
        "new directory"
    );
    assert!(destination.join("newdir/.hydrated").is_file());
    assert!(!destination.join("checkout").exists());
    #[cfg(unix)]
    assert_eq!(
        manifest.link_targets[&format!("{selected}/link")],
        b"nested/new.md"
    );
    assert_eq!(
        manifest.content_digests[&format!("{selected}/nested/new.md")],
        format!("file:{}", hex(&legacy_sha256_reference(b"new context")))
    );

    write_hydration_input(
        &wt.path,
        &format!("{selected}/nested/new.md"),
        "worker edit",
    );
    HYDRATION_FINGERPRINT_WALKS.with(|walks| walks.borrow_mut().clear());
    let (hydrated, errors) = hydrate_worktree(&wt.repo_root, &wt.path, &config);
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(hydrated, vec![selected]);
    HYDRATION_FINGERPRINT_WALKS.with(|walks| {
        assert_eq!(walks.borrow().len(), 4);
        assert!(walks.borrow().values().all(|count| *count == 1));
    });
    assert_eq!(
        std::fs::read_to_string(destination.join("nested/new.md")).unwrap(),
        "worker edit"
    );
    assert_eq!(
        read_hydration_manifest(&wt.path).unwrap().files[&format!("{selected}/nested/new.md")],
        manifest.files[&format!("{selected}/nested/new.md")]
    );
    config.hydrate_strategy = HydrationStrategy::None;
    write_hydration_input(
        &wt.repo_root,
        &format!("{selected}/not-copied.md"),
        "disabled",
    );
    let (_, errors) = hydrate_worktree(&wt.repo_root, &wt.path, &config);
    assert!(errors.is_empty(), "{errors:?}");
    assert!(!destination.join("not-copied.md").exists());
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

// The mode-change assertion requires Unix permission bits.
#[cfg(unix)]
#[test]
fn hydration_metadata_detects_same_size_edits_replacement_mode_and_symlink_changes() {
    use std::os::unix::fs::{symlink, PermissionsExt};
    let root = unique_tmp("hydration-metadata-changes");
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("input.md");
    std::fs::write(&path, "before").unwrap();
    let original = hydration_leaf_fingerprint(&path).unwrap();
    let modified = path.metadata().unwrap().modified().unwrap();
    std::fs::write(&path, "edited").unwrap();
    let forced_time = modified + std::time::Duration::from_secs(1);
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(forced_time))
        .unwrap();
    let edited = hydration_leaf_fingerprint(&path).unwrap();
    assert_ne!(edited, original, "same size is not the same identity");
    let replacement = root.join("replacement.md");
    std::fs::write(&replacement, "edited").unwrap();
    std::fs::File::options()
        .write(true)
        .open(&replacement)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(forced_time))
        .unwrap();
    std::fs::rename(replacement, &path).unwrap();
    let replaced = hydration_leaf_fingerprint(&path).unwrap();
    assert_ne!(
        replaced, edited,
        "replacement with equal size and mtime has a different inode"
    );
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert_ne!(hydration_leaf_fingerprint(&path).unwrap(), replaced);
    let link = root.join("link");
    symlink("input.md", &link).unwrap();
    let old_link = hydration_leaf_fingerprint(&link).unwrap();
    std::fs::remove_file(&link).unwrap();
    symlink("elsewhere.md", &link).unwrap();
    assert_ne!(hydration_leaf_fingerprint(&link).unwrap(), old_link);
    let _ = std::fs::remove_dir_all(root);
}

// Brackets exercise literal ignore rules on every platform; Windows forbids `*`.
const HYDRATED_DRAFT: &str = if cfg!(windows) {
    ".cortexkit/prefrontal/drafts/example-refire-[one].md"
} else {
    ".cortexkit/prefrontal/drafts/example-refire-[one]*.md"
};

fn unignored_hydration_fixture(prefix: &str) -> (PathBuf, TaskWorktree) {
    let root = unique_tmp(prefix);
    let repo = root.join("primary");
    std::fs::create_dir_all(&repo).unwrap();
    init_repo(&repo);
    let user_excludes = root.join("user-ignore");
    std::fs::write(&user_excludes, "user-ignored.tmp\n").unwrap();
    git(
        &repo.to_string_lossy(),
        &[
            "config",
            "core.excludesFile",
            &prefrontal_process::git_path_str(user_excludes.to_str().unwrap()),
        ],
    )
    .unwrap();
    for relative in [
        HYDRATED_DRAFT,
        ".cortexkit/prefrontal/specs/campaign.md",
        ".cortexkit/prefrontal/reports/report.md",
        "custom-cache/input.bin",
    ] {
        let source = repo.join(relative);
        std::fs::create_dir_all(source.parent().unwrap()).unwrap();
        std::fs::write(source, "frozen parent bytes\n").unwrap();
    }
    let cfg = WorktreesConfig {
        root: Some(root.join("workers").to_string_lossy().into_owned()),
        hydrate_copy: vec![PARTIALLY_TRACKED_HYDRATE_DIR.into(), "custom-cache".into()],
        ..Default::default()
    };
    let mut wt = create_task_worktree(
        &cfg,
        "bg_unignored_hydration",
        "hydrate",
        &repo.to_string_lossy(),
    )
    .unwrap()
    .unwrap();
    hydrate_task_worktree(&mut wt, &cfg);
    hydrate_task_context(&mut wt, Some(&format!("Read `{HYDRATED_DRAFT}` and .cortexkit/prefrontal/specs/campaign.md and .cortexkit/prefrontal/reports/report.md")), None).unwrap();
    assert!(wt.hydration_errors.is_empty(), "{:?}", wt.hydration_errors);
    (root, wt)
}

#[test]
fn hydrate_unignored_tree_is_clean_with_worktree_local_leaf_excludes() {
    let (root, wt) = unignored_hydration_fixture("wt-hydrate-clean");
    let status = read_worktree_dirty_status(&wt.path).unwrap();
    assert!(status.is_empty(), "hydrated tree must be clean: {status}");
    std::fs::write(
        Path::new(&wt.path).join("user-ignored.tmp"),
        "ignored by operator\n",
    )
    .unwrap();
    assert!(
        read_worktree_dirty_status(&wt.path).unwrap().is_empty(),
        "existing user excludes must be preserved"
    );
    assert_eq!(
        classify_reclaim_dirty_status(&wt.path, &wt.repo_root).unwrap(),
        WorktreeDirtyClassification::Droppings
    );
    let parent_status = read_worktree_dirty_status(&wt.repo_root).unwrap();
    assert!(
        parent_status.contains(HYDRATED_DRAFT),
        "primary must not inherit hydration ignores: {parent_status}"
    );
    assert!(!Path::new(&wt.repo_root).join(".gitignore").exists());
    let sibling = root.join("sibling");
    git(
        &wt.repo_root,
        &[
            "worktree",
            "add",
            "--detach",
            &prefrontal_process::git_path_str(sibling.to_str().unwrap()),
            "HEAD",
        ],
    )
    .unwrap();
    std::fs::create_dir_all(sibling.join(".cortexkit/prefrontal/specs")).unwrap();
    std::fs::write(
        sibling.join(".cortexkit/prefrontal/specs/campaign.md"),
        "sibling's work\n",
    )
    .unwrap();
    assert!(
        read_worktree_dirty_status(&sibling.to_string_lossy())
            .unwrap()
            .contains("specs/campaign.md"),
        "another worktree must not inherit hydration ignores"
    );
    git(
        &wt.repo_root,
        &[
            "worktree",
            "remove",
            "--force",
            &prefrontal_process::git_path_str(&sibling.to_string_lossy()),
        ],
    )
    .unwrap();
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_leaf_excludes_leave_worker_created_files_untracked_and_reclaimable() {
    let (root, wt) = unignored_hydration_fixture("wt-hydrate-authored");
    let draft = ".cortexkit/prefrontal/drafts/worker-authored.md";
    let cache = "custom-cache/worker-authored.bin";
    for relative in [draft, cache] {
        std::fs::write(Path::new(&wt.path).join(relative), "worker output\n").unwrap();
    }
    // Readiness/prepare refreshes must not promote worker additions to core
    // provenance merely because they share a hydrated directory.
    ensure_hydration_excludes(&wt.path).unwrap();
    let status = read_worktree_dirty_status(&wt.path).unwrap();
    assert!(
        status.contains(&format!("?? {draft}")),
        "worker draft must stay visible: {status}"
    );
    assert!(
        status.contains(&format!("?? {cache}")),
        "worker file beside a cache must stay visible: {status}"
    );
    assert_eq!(
        classify_reclaim_dirty_status(&wt.path, &wt.repo_root).unwrap(),
        WorktreeDirtyClassification::Authored
    );
    std::fs::remove_file(Path::new(&wt.path).join(draft)).unwrap();
    std::fs::remove_file(Path::new(&wt.path).join(cache)).unwrap();
    std::fs::write(
        Path::new(&wt.path).join(HYDRATED_DRAFT),
        "worker edited hydrated draft\n",
    )
    .unwrap();
    assert_eq!(
        classify_reclaim_dirty_status(&wt.path, &wt.repo_root).unwrap(),
        WorktreeDirtyClassification::Authored,
        "reclaim must still preserve edits to an ignored hydrated leaf"
    );
    assert!(remove_task_worktree(&wt, true).removed);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn hydrate_clones_absent_dir_whole_tree() {
    // An absent destination is built in a sibling temporary directory and
    // published only after the complete tree and its sentinel are written.
    let src = unique_tmp("hy-src");
    std::fs::create_dir_all(src.join("nested")).unwrap();
    std::fs::write(src.join("a.txt"), "A").unwrap();
    std::fs::write(src.join("nested/b.txt"), "B").unwrap();
    let dst = unique_tmp("hy-dst").join("target");

    copy_hydrated_path(&src, &dst, HydrationStrategy::CopyOnWrite).expect("clone absent dir");

    assert_eq!(std::fs::read_to_string(dst.join("a.txt")).unwrap(), "A");
    assert_eq!(
        std::fs::read_to_string(dst.join("nested/b.txt")).unwrap(),
        "B"
    );
    // No leftover .hydrating- temp dir in the parent (atomic rename cleaned up).
    let leftover = std::fs::read_dir(dst.parent().unwrap())
        .unwrap()
        .filter_map(|e| e.ok())
        .any(|e| e.file_name().to_string_lossy().contains(".hydrating-"));
    assert!(!leftover, "no leftover hydrating temp dir");
    let _ = std::fs::remove_dir_all(&src);
    let _ = std::fs::remove_dir_all(dst.parent().unwrap());
}

#[test]
fn hydration_cow_file_matches_bytes_and_preserves_readonly_mode() {
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;
    let (_scratch, scratch) = canonical_hydration_scratch("hydration-cow-file");
    let source = scratch.join("source");
    let destination = scratch.join("worker/cache");
    let bytes: Vec<u8> = (0..32768).map(|index| (index % 251) as u8).collect();
    std::fs::write(&source, &bytes).unwrap();
    #[cfg(unix)]
    std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o444)).unwrap();
    #[cfg(windows)]
    let writable = {
        let writable = std::fs::metadata(&source).unwrap().permissions();
        let mut readonly = writable.clone();
        readonly.set_readonly(true);
        std::fs::set_permissions(&source, readonly).unwrap();
        writable
    };
    #[cfg(target_os = "macos")]
    let copies_before = HYDRATION_PLAIN_FILE_COPIES.with(|count| *count.borrow());

    copy_hydrated_path(&source, &destination, HydrationStrategy::CopyOnWrite).unwrap();
    assert_eq!(std::fs::read(&destination).unwrap(), bytes);
    #[cfg(unix)]
    assert_eq!(
        std::fs::metadata(&destination)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o444
    );
    #[cfg(windows)]
    assert!(std::fs::metadata(&destination)
        .unwrap()
        .permissions()
        .readonly());
    #[cfg(target_os = "macos")]
    assert_eq!(
        HYDRATION_PLAIN_FILE_COPIES.with(|count| *count.borrow()),
        copies_before,
        "a same-volume APFS clone must not copy bytes"
    );

    #[cfg(unix)]
    std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o644)).unwrap();
    #[cfg(windows)]
    std::fs::set_permissions(&source, writable.clone()).unwrap();
    std::fs::write(&source, b"changed source").unwrap();
    assert_eq!(
        std::fs::read(&destination).unwrap(),
        bytes,
        "the clone remains independent when its source changes"
    );
    assert_eq!(
        std::fs::read_dir(destination.parent().unwrap())
            .unwrap()
            .count(),
        1,
        "the temporary clone is removed after publication"
    );
    #[cfg(windows)]
    std::fs::set_permissions(&destination, writable).unwrap();
}

#[cfg(target_os = "macos")]
#[test]
fn hydration_macos_clone_falls_back_only_for_unsupported_or_cross_device() {
    let (_scratch, scratch) = canonical_hydration_scratch("hydration-clone-fallback");
    let source = scratch.join("source");
    std::fs::write(&source, b"fallback bytes").unwrap();
    for errno in [libc::ENOTSUP, libc::EXDEV] {
        let destination = scratch.join(format!("worker-{errno}/cache"));
        let copies_before = HYDRATION_PLAIN_FILE_COPIES.with(|count| *count.borrow());
        hydration_fs::MACOS_CLONE_ERRNO.with(|error| error.set(Some(errno)));
        copy_hydrated_path(&source, &destination, HydrationStrategy::CopyOnWrite).unwrap();
        assert_eq!(std::fs::read(&destination).unwrap(), b"fallback bytes");
        assert_eq!(
            HYDRATION_PLAIN_FILE_COPIES.with(|count| *count.borrow()),
            copies_before + 1
        );
    }
    for errno in [
        libc::EPERM,
        libc::EACCES,
        libc::ENOSPC,
        libc::EIO,
        libc::EEXIST,
    ] {
        let destination = scratch.join(format!("worker-{errno}/cache"));
        let copies_before = HYDRATION_PLAIN_FILE_COPIES.with(|count| *count.borrow());
        hydration_fs::MACOS_CLONE_ERRNO.with(|error| error.set(Some(errno)));
        let error =
            copy_hydrated_path(&source, &destination, HydrationStrategy::CopyOnWrite).unwrap_err();
        assert!(error.contains("clone hydration file"), "{error}");
        assert!(
            error.contains(&std::io::Error::from_raw_os_error(errno).to_string()),
            "{error}"
        );
        assert_eq!(
            HYDRATION_PLAIN_FILE_COPIES.with(|count| *count.borrow()),
            copies_before,
            "clone errors other than ENOTSUP/EXDEV must not copy bytes"
        );
        assert_eq!(
            std::fs::read_dir(destination.parent().unwrap())
                .unwrap()
                .count(),
            0
        );
    }
}

// This fixture uses a Linux FIFO and a Unix-domain socket pathname.
#[cfg(target_os = "linux")]
#[test]
fn hydration_refuses_special_files_by_name_in_copy_and_cow() {
    use std::os::fd::AsRawFd;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::net::UnixListener;
    let (_scratch, scratch) = canonical_hydration_scratch("hydration-special-files");
    let source = scratch.join("source");
    std::fs::create_dir(&source).unwrap();
    let fifo = source.join("pipe");
    let fifo_c = std::ffi::CString::new(fifo.as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(fifo_c.as_ptr(), 0o600) }, 0);
    let socket = source.join("socket");
    // The worker scratch root can exceed the Unix socket address limit.
    let source_fd = std::fs::File::open(&source).unwrap();
    let _listener =
        UnixListener::bind(format!("/proc/self/fd/{}/socket", source_fd.as_raw_fd())).unwrap();
    std::fs::write(source.join("ordinary"), b"safe").unwrap();

    for (index, strategy) in [HydrationStrategy::Copy, HydrationStrategy::CopyOnWrite]
        .into_iter()
        .enumerate()
    {
        let destination = scratch.join(format!("worker-{index}/cache"));
        let error = copy_hydrated_path(&source, &destination, strategy).unwrap_err();
        for refused in [&fifo, &socket] {
            assert!(
                error.contains(&format!(
                    "{}: refusing special hydration file",
                    refused.display()
                )),
                "all special files must be named: {error}"
            );
        }
        assert!(!destination.exists(), "refused tree is not published");
        assert_eq!(
            std::fs::read_dir(destination.parent().unwrap())
                .unwrap()
                .count(),
            0,
            "partial tree is cleaned up"
        );

        let leaf = scratch.join(format!("worker-{index}/leaf"));
        assert!(copy_hydrated_path(&fifo, &leaf, strategy)
            .unwrap_err()
            .contains("refusing special hydration file"));
        assert!(!leaf.exists());
        std::fs::write(&leaf, b"worker").unwrap();
        assert!(
            copy_hydrated_path(&source.join("ordinary"), &socket, strategy)
                .unwrap_err()
                .contains("refusing special hydration file")
        );
    }
}

#[test]
fn hydration_refuses_symlinked_destination_and_source_ancestors() {
    let (_scratch, scratch) = canonical_hydration_scratch("hydration-symlink-ancestors");
    let source = scratch.join("source");
    let worker = scratch.join("worker");
    let outside = scratch.join("outside");
    for path in [&source, &worker, &outside] {
        std::fs::create_dir(path).unwrap();
    }
    std::fs::write(source.join("policy.md"), b"POLICY").unwrap();
    std::fs::write(outside.join("private.md"), b"PRIVATE").unwrap();
    hydration_dir_alias(&outside, worker.join("rules"));
    hydration_dir_alias(&outside, source.join("linked"));

    for strategy in [HydrationStrategy::Copy, HydrationStrategy::CopyOnWrite] {
        let error = copy_hydrated_path(
            &source.join("policy.md"),
            &worker.join("rules/policy.md"),
            strategy,
        )
        .unwrap_err();
        assert!(
            error.contains(&worker.join("rules").display().to_string()),
            "{error}"
        );
        assert!(
            !outside.join("policy.md").exists(),
            "no write through destination ancestor"
        );
        let error = copy_hydrated_path(
            &source.join("linked/private.md"),
            &worker.join("private.md"),
            strategy,
        )
        .unwrap_err();
        assert!(
            error.contains(&source.join("linked").display().to_string()),
            "{error}"
        );
        assert!(
            !worker.join("private.md").exists(),
            "no read through source ancestor"
        );
        assert!(copy_hydrated_path(&source, &worker.join("rules"), strategy)
            .unwrap_err()
            .contains("non-directory merge destination"));
    }
    assert_eq!(
        std::fs::read(outside.join("private.md")).unwrap(),
        b"PRIVATE"
    );
    assert!(!outside.join(HYDRATION_SENTINEL).exists());
}

#[test]
fn hydration_pins_canonical_checkout_roots_before_aliases_change() {
    let (_scratch, scratch) = canonical_hydration_scratch("hydration-pinned-roots");
    let source = scratch.join("source");
    let worker = scratch.join("worker");
    let outside = scratch.join("outside");
    for path in [&source, &worker, &outside] {
        std::fs::create_dir(path).unwrap();
    }
    std::fs::write(source.join("policy.md"), b"POLICY").unwrap();
    std::fs::write(outside.join("policy.md"), b"PRIVATE").unwrap();
    let source_alias = scratch.join("source-alias");
    let worker_alias = scratch.join("worker-alias");
    hydration_dir_alias(&source, &source_alias);
    hydration_dir_alias(&worker, &worker_alias);
    let source_root = hydration_fs::Root::open(&source_alias).unwrap();
    let destination_root = hydration_fs::Root::open(&worker_alias).unwrap();
    for alias in [&source_alias, &worker_alias] {
        remove_hydration_dir_alias(alias);
        hydration_dir_alias(&outside, alias);
    }
    super::copy_hydrated_path(
        &source_root,
        &source_alias.join("policy.md"),
        &destination_root,
        &worker_alias.join("policy.md"),
        HydrationStrategy::CopyOnWrite,
    )
    .unwrap();
    assert_eq!(std::fs::read(worker.join("policy.md")).unwrap(), b"POLICY");
    assert_eq!(
        std::fs::read(outside.join("policy.md")).unwrap(),
        b"PRIVATE"
    );
}

#[test]
fn hydration_resolves_checkout_root_aliases_but_refuses_links_below_roots() {
    let (_scratch, scratch) = canonical_hydration_scratch("hydration-root-aliases");
    let physical = scratch.join("physical");
    let source = physical.join("source");
    let worker = physical.join("worker");
    let outside = scratch.join("outside");
    for path in [&source, &worker, &outside] {
        std::fs::create_dir_all(path).unwrap();
    }
    init_repo(&source);
    init_repo(&worker);
    let rules = Path::new(".cortexkit/prefrontal/rules");
    std::fs::create_dir_all(source.join(rules)).unwrap();
    std::fs::write(source.join(rules).join("policy.md"), b"POLICY").unwrap();
    let registered = scratch.join("registered");
    // The registered-directory symlink belongs to the trusted root paths;
    // source-link and worker-link below the roots must still be refused.
    hydration_dir_alias(&physical, &registered);
    let source_alias = scratch.join("source-alias");
    let worker_alias = scratch.join("worker-alias");
    hydration_dir_alias(registered.join("source"), &source_alias);
    hydration_dir_alias(registered.join("worker"), &worker_alias);
    let config = WorktreesConfig {
        hydrate_copy: vec![rules.to_string_lossy().into_owned()],
        hydrate_strategy: HydrationStrategy::CopyOnWrite,
        ..Default::default()
    };
    let (hydrated, errors) = hydrate_worktree(
        &source_alias.to_string_lossy(),
        &worker_alias.to_string_lossy(),
        &config,
    );
    assert!(errors.is_empty(), "trusted root aliases: {errors:?}");
    assert_eq!(hydrated, vec![rules.to_string_lossy().into_owned()]);
    assert_eq!(
        std::fs::read(worker.join(rules).join("policy.md")).unwrap(),
        b"POLICY"
    );

    std::fs::write(outside.join("private.md"), b"PRIVATE").unwrap();
    hydration_dir_alias(&outside, source.join(rules).join("source-link"));
    std::fs::create_dir(source.join(rules).join("worker-link")).unwrap();
    std::fs::write(source.join(rules).join("worker-link/policy.md"), b"BLOCKED").unwrap();
    hydration_dir_alias(&outside, worker.join(rules).join("worker-link"));
    let config = WorktreesConfig {
        hydrate_copy: vec![
            ".cortexkit/prefrontal/rules/source-link/private.md".into(),
            ".cortexkit/prefrontal/rules/worker-link/policy.md".into(),
        ],
        ..config
    };
    let (hydrated, errors) = hydrate_worktree(
        &source_alias.to_string_lossy(),
        &worker_alias.to_string_lossy(),
        &config,
    );
    assert!(hydrated.is_empty(), "{hydrated:?}");
    for link in ["source-link", "worker-link"] {
        assert!(
            errors.iter().any(|error| error.contains(link)),
            "{errors:?}"
        );
    }
    assert_eq!(
        std::fs::read(outside.join("private.md")).unwrap(),
        b"PRIVATE"
    );
    assert!(!outside.join("policy.md").exists());
    assert!(!worker.join(rules).join("source-link").exists());
    assert!(!outside.join(HYDRATION_SENTINEL).exists());
}

#[test]
fn hydration_rejects_symlinked_rules_and_sentinel() {
    let (_scratch, scratch) = canonical_hydration_scratch("hydration-rules-sentinel");
    let repo = scratch.join("repo");
    let worker = scratch.join("worker");
    let outside = scratch.join("outside");
    for path in [&repo, &worker, &outside] {
        std::fs::create_dir(path).unwrap();
    }
    init_repo(&repo);
    init_repo(&worker);
    std::fs::create_dir_all(repo.join(".cortexkit/prefrontal/rules")).unwrap();
    std::fs::write(
        repo.join(".cortexkit/prefrontal/rules/policy.md"),
        b"POLICY",
    )
    .unwrap();
    std::fs::create_dir_all(worker.join(".cortexkit/prefrontal")).unwrap();
    let rules = worker.join(".cortexkit/prefrontal/rules");
    hydration_dir_alias(&outside, &rules);
    std::fs::create_dir(repo.join("cache")).unwrap();
    std::fs::write(repo.join("cache/artifact"), b"ARTIFACT").unwrap();
    std::fs::create_dir(worker.join("cache")).unwrap();
    std::fs::write(outside.join("protected"), b"PROTECTED").unwrap();
    let sentinel = worker.join("cache").join(HYDRATION_SENTINEL);
    #[cfg(unix)]
    std::os::unix::fs::symlink(outside.join("protected"), &sentinel).unwrap();
    #[cfg(windows)]
    hydration_dir_alias(&outside, &sentinel);
    let config = WorktreesConfig {
        hydrate_copy: vec![".cortexkit/prefrontal/rules".into(), "cache".into()],
        hydrate_strategy: HydrationStrategy::Copy,
        ..Default::default()
    };
    let (hydrated, errors) =
        hydrate_worktree(&repo.to_string_lossy(), &worker.to_string_lossy(), &config);
    assert!(hydrated.is_empty(), "{hydrated:?}");
    for path in [&rules, &sentinel] {
        assert!(
            errors
                .iter()
                .any(|error| error.contains(&path.display().to_string())),
            "refusal names {}: {errors:?}",
            path.display()
        );
    }
    assert_eq!(
        std::fs::read(outside.join("protected")).unwrap(),
        b"PROTECTED"
    );
    assert!(!outside.join("policy.md").exists());
    assert!(!outside.join(HYDRATION_SENTINEL).exists());
    assert!(write_hydration_sentinel(&worker.join("cache"))
        .unwrap_err()
        .contains("unsafe hydration sentinel"));
    remove_hydration_dir_alias(&sentinel);
    hydration_dir_alias(&outside, worker.join("cache/linked"));
    hydration_fs::remove(&hydration_test_root(), &worker.join("cache")).unwrap();
    assert_eq!(
        std::fs::read(outside.join("protected")).unwrap(),
        b"PROTECTED",
        "cleanup unlinks but never traverses links"
    );
}

#[test]
fn hydration_fd_copy_is_not_redirected_by_ancestor_replacement() {
    let (_scratch, scratch) = canonical_hydration_scratch("hydration-ancestor-swap");
    let source = scratch.join("source");
    let worker = scratch.join("worker");
    let outside = scratch.join("outside");
    for path in [&source, &worker, &outside] {
        std::fs::create_dir(path).unwrap();
    }
    std::fs::write(source.join("policy.md"), b"POLICY").unwrap();
    std::fs::write(outside.join("policy.md"), b"PRIVATE").unwrap();
    let source_saved = scratch.join("source-saved");
    let worker_saved = scratch.join("worker-saved");
    let (src, dst, ext, src_saved, dst_saved) = (
        source.clone(),
        worker.clone(),
        outside.clone(),
        source_saved.clone(),
        worker_saved.clone(),
    );
    hydration_fs::BEFORE_COPY.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            // Substitute symlinks for the source and destination directories
            // after hydration has opened both directories for the file copy.
            std::fs::rename(&src, &src_saved).unwrap();
            std::fs::rename(&dst, &dst_saved).unwrap();
            hydration_dir_alias(&ext, &src);
            hydration_dir_alias(&ext, &dst);
        }))
    });
    copy_hydrated_path(
        &source.join("policy.md"),
        &worker.join("policy.md"),
        HydrationStrategy::Copy,
    )
    .unwrap();
    assert_eq!(
        std::fs::read(worker_saved.join("policy.md")).unwrap(),
        b"POLICY"
    );
    assert_eq!(
        std::fs::read(outside.join("policy.md")).unwrap(),
        b"PRIVATE"
    );
}

#[cfg(unix)]
#[test]
fn hydration_never_uses_primary_target_even_without_remote_policy() {
    let (_scratch, scratch) = canonical_hydration_scratch("hydration-external-target");
    let repo = scratch.join("primary");
    let worker = scratch.join("worker");
    let external = scratch.join("external-volume");
    for path in [&repo, &worker, &external] {
        std::fs::create_dir(path).unwrap();
    }
    init_repo(&repo);
    init_repo(&worker);
    std::fs::write(external.join("private-build-output"), "external").unwrap();
    std::os::unix::fs::symlink(&external, repo.join("target")).unwrap();
    std::fs::write(repo.join("context.txt"), "context").unwrap();
    let config = WorktreesConfig {
        hydrate_copy: vec!["target".into(), "target/debug".into(), "context.txt".into()],
        hydrate_strategy: HydrationStrategy::Copy,
        ..Default::default()
    };
    let (hydrated, errors) =
        hydrate_worktree(&repo.to_string_lossy(), &worker.to_string_lossy(), &config);
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(hydrated, vec!["context.txt"]);
    assert!(std::fs::symlink_metadata(worker.join("target")).is_err());
    assert_eq!(
        std::fs::read(worker.join("context.txt")).unwrap(),
        b"context"
    );
    std::fs::remove_file(repo.join("target")).unwrap();
    std::fs::create_dir_all(repo.join("target/debug")).unwrap();
    std::fs::write(repo.join("target/debug/primary-output"), "primary").unwrap();
    let (hydrated, errors) =
        hydrate_worktree(&repo.to_string_lossy(), &worker.to_string_lossy(), &config);
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(hydrated, vec!["context.txt"]);
    assert!(std::fs::symlink_metadata(worker.join("target")).is_err());
}

#[cfg(unix)]
#[test]
fn hydration_skips_external_symlink_before_nested_checkout_probe() {
    let (_scratch, scratch) = canonical_hydration_scratch("hydration-symlink-probe");
    let repo = scratch.join("primary");
    let external = scratch.join("external-volume");
    std::fs::create_dir(&repo).unwrap();
    std::fs::create_dir(&external).unwrap();
    std::fs::write(external.join("context.txt"), "external").unwrap();
    std::os::unix::fs::symlink(&external, repo.join("target")).unwrap();
    // Both the link and its descendants must be rejected before probing .git.
    assert!(hydration_context::inside_nested_worktree(
        &repo,
        &repo.join("target")
    ));
    assert!(hydration_context::inside_nested_worktree(
        &repo,
        &repo.join("target/context.txt")
    ));
    // Missing named inputs are not nested worktrees and may be carried from a retry.
    assert!(!hydration_context::inside_nested_worktree(
        &repo,
        &repo.join("missing/internal-docs/report.md")
    ));
    std::fs::create_dir(repo.join("context")).unwrap();
    assert!(!hydration_context::inside_nested_worktree(
        &repo,
        &repo.join("context")
    ));
}

#[cfg(unix)]
#[test]
#[cfg(target_os = "linux")]
#[ignore = "requires Linux strace for syscall-level volume-access regression"]
fn hydration_syscalls_never_stat_through_checkout_symlinks() {
    const CHILD: &str = "PREFRONTAL_VOLUME_SYSCALL_CHILD";
    const TEST: &str = "worktree::tests::hydration_syscalls_never_stat_through_checkout_symlinks";
    if std::env::var_os(CHILD).is_some() {
        let (_scratch, scratch) = canonical_hydration_scratch("hydration-volume-syscalls");
        let repo = scratch.join("primary");
        let external = scratch.join("external-volume");
        std::fs::create_dir(&repo).unwrap();
        std::fs::create_dir(&external).unwrap();
        std::os::unix::fs::symlink(&external, repo.join("target")).unwrap();
        // The parent checks actual syscalls, including unsuccessful stats.
        let _ = hydration_context::inside_nested_worktree(&repo, &repo.join("target"));
        let _ = hydration_context::inside_nested_worktree(&repo, &repo.join("target/debug"));
        return;
    }
    let scratch = prefrontal_test_support::ScratchDir::new("hydration-volume-trace");
    let trace = scratch.join("syscalls.log");
    let output = std::process::Command::new("strace")
        .args(["-f", "-e", "trace=%file", "-o"])
        .arg(&trace)
        .arg(prefrontal_test_support::current_test_exe().unwrap())
        .args(["--exact", TEST, "--ignored", "--nocapture"])
        .env(CHILD, "1")
        .output()
        .expect("install strace to run the syscall regression");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let syscalls = std::fs::read_to_string(trace).unwrap();
    assert!(
        syscalls.contains("/primary/target\""),
        "trace must observe the link's lstat"
    );
    let followed: Vec<_> = syscalls
        .lines()
        .filter(|line| {
            line.contains("/primary/target/")
                || (line.contains("/primary/target\"")
                    && ["newfstatat(", "statx(", "openat(", "access("]
                        .iter()
                        .any(|call| line.contains(call))
                    && !line.contains("AT_SYMLINK_NOFOLLOW")
                    && !line.contains("O_NOFOLLOW"))
        })
        .collect();
    assert!(
        followed.is_empty(),
        "checkout symlink was traversed: {followed:#?}"
    );
}

// Windows exercises the privilege-dependent link outcome in hydration_fs.
#[cfg(unix)]
#[test]
fn hydrate_preserves_symlink_root_without_dereferencing_external_target() {
    // A hydrate source that is a SYMLINK (e.g. `target -> /some/external`) must be
    // recreated as a link, NEVER dereferenced into a whole-tree copy of the external target.
    let ext = unique_tmp("hy-ext");
    std::fs::write(ext.join("big.bin"), vec![0u8; 4096]).unwrap();
    let srcparent = unique_tmp("hy-slp");
    let src_link = srcparent.join("target");
    std::os::unix::fs::symlink(&ext, &src_link).unwrap();
    let dst = unique_tmp("hy-sld").join("target");

    copy_hydrated_path(&src_link, &dst, HydrationStrategy::CopyOnWrite).expect("recreate symlink");

    let meta = std::fs::symlink_metadata(&dst).unwrap();
    assert!(
        meta.file_type().is_symlink(),
        "dest is a symlink, not a copied tree"
    );
    assert_eq!(
        std::fs::read_link(&dst).unwrap(),
        ext,
        "points at the same target"
    );
    // The external tree was NOT copied under dst's parent.
    assert!(!dst.parent().unwrap().join("big.bin").exists());
    let _ = std::fs::remove_dir_all(&ext);
    let _ = std::fs::remove_dir_all(&srcparent);
    let _ = std::fs::remove_dir_all(dst.parent().unwrap());
}

#[test]
fn hydrate_plain_copy_skips_a_nested_git_worktree() {
    // Embedded repositories are another session's working state, not cache
    // inputs. Neither plain copy nor a whole-tree backend may carry them.
    let src = unique_tmp("hy-git-src");
    std::fs::create_dir_all(src.join(".git")).unwrap();
    std::fs::write(src.join(".git/HEAD"), "ref: refs/heads/x\n").unwrap();
    std::fs::write(src.join("pkg.json"), "{}").unwrap();
    let dst = unique_tmp("hy-git-dst").join("node_modules");

    copy_hydrated_path(&src, &dst, HydrationStrategy::Copy).expect("plain copy with .git");

    assert!(!dst.exists());
    let _ = std::fs::remove_dir_all(&src);
    let _ = std::fs::remove_dir_all(dst.parent().unwrap());
}

#[test]
fn hydrate_skips_already_present_gitignored_dir() {
    // Completed cache hydration must not overwrite worker-produced content.
    let repo = unique_tmp("hy-repo");
    init_repo(&repo);
    std::fs::create_dir_all(repo.join("cache")).unwrap();
    std::fs::write(repo.join("cache/parent-artifact"), "PARENT").unwrap();
    let wt = unique_tmp("hy-wt");
    init_repo(&wt);
    std::fs::create_dir_all(wt.join("cache")).unwrap();
    std::fs::write(wt.join("cache/worker-artifact"), "WORKER").unwrap();
    std::fs::write(wt.join("cache/.hydrated"), "complete\n").unwrap();
    let cfg = WorktreesConfig {
        hydrate_copy: vec!["cache".to_string()],
        hydrate_strategy: HydrationStrategy::CopyOnWrite,
        ..Default::default()
    };
    let (hydrated, errors) = hydrate_worktree(&repo.to_string_lossy(), &wt.to_string_lossy(), &cfg);
    assert!(errors.is_empty(), "no hydration errors: {errors:?}");
    assert!(hydrated.contains(&"cache".to_string()));
    assert_eq!(
        std::fs::read_to_string(wt.join("cache/worker-artifact")).unwrap(),
        "WORKER"
    );
    assert!(!wt.join("cache/parent-artifact").exists());
    let _ = std::fs::remove_dir_all(&repo);
    let _ = std::fs::remove_dir_all(&wt);
}

#[test]
fn hydrate_replaces_sentinel_less_partial_destination() {
    let repo = unique_tmp("hy-partial-repo");
    init_repo(&repo);
    std::fs::create_dir_all(repo.join("cache/pkg")).unwrap();
    std::fs::write(repo.join("cache/pkg/complete.js"), "complete").unwrap();
    let wt = unique_tmp("hy-partial-wt");
    init_repo(&wt);
    std::fs::create_dir_all(wt.join("cache/pkg")).unwrap();
    std::fs::write(wt.join("cache/pkg/truncated.js"), "partial").unwrap();
    let cfg = WorktreesConfig {
        hydrate_copy: vec!["cache".to_string()],
        hydrate_strategy: HydrationStrategy::Copy,
        ..Default::default()
    };
    let (hydrated, errors) = hydrate_worktree(&repo.to_string_lossy(), &wt.to_string_lossy(), &cfg);
    assert!(
        errors.is_empty(),
        "partial destination recovery: {errors:?}"
    );
    assert_eq!(hydrated, vec!["cache".to_string()]);
    assert!(wt.join("cache/.hydrated").exists());
    assert!(wt.join("cache/pkg/complete.js").exists());
    assert!(
        !wt.join("cache/pkg/truncated.js").exists(),
        "sentinel-less partial output must be cleared"
    );
    let _ = std::fs::remove_dir_all(&repo);
    let _ = std::fs::remove_dir_all(&wt);
}

#[test]
fn hydration_preserves_pinned_maven_wrapper_and_rejects_tracked_cache_roots() {
    let (_scratch, scratch) = canonical_hydration_scratch("wt-tracked-hydration");
    let repo = scratch.join("repo");
    std::fs::create_dir(&repo).unwrap();
    init_repo(&repo);
    std::fs::create_dir_all(repo.join(".mvn/wrapper")).unwrap();
    std::fs::write(
        repo.join(".mvn/wrapper/maven-wrapper.properties"),
        "pinned wrapper\n",
    )
    .unwrap();
    git(&repo.to_string_lossy(), &["add", ".mvn"]).unwrap();
    fixture_git(&repo, &["commit", "-qm", "pin wrapper"]);
    let path = scratch.join("worker");
    git(
        &repo.to_string_lossy(),
        &[
            "worktree",
            "add",
            "-b",
            "worker",
            &prefrontal_process::git_path_str(&path.to_string_lossy()),
        ],
    )
    .unwrap();
    std::fs::write(
        repo.join(".mvn/wrapper/maven-wrapper.properties"),
        "uncommitted parent wrapper\n",
    )
    .unwrap();
    let config = WorktreesConfig {
        hydrate_strategy: HydrationStrategy::Copy,
        ..Default::default()
    };
    let (_, errors) = hydrate_worktree(&repo.to_string_lossy(), &path.to_string_lossy(), &config);
    // The default Node entry now reports missing package inputs. It is
    // informational; no tracked-cache refusal or other error is allowed.
    assert_eq!(
        errors,
        vec![format!(
            "node_modules not hydrated: no package.json/lockfile in {}",
            path.display()
        )],
        "default must not treat .mvn as cache"
    );
    assert_eq!(
        std::fs::read(path.join(".mvn/wrapper/maven-wrapper.properties")).unwrap(),
        b"pinned wrapper\n"
    );
    assert!(!path.join(".mvn/.hydrated").exists());

    // Explicit configuration cannot opt a tracked build input back into the
    // destructive cache branch, including on a reattach with a sentinel.
    std::fs::write(path.join(".mvn/.hydrated"), "complete\n").unwrap();
    let config = WorktreesConfig {
        hydrate_copy: vec![".mvn".into()],
        ..config
    };
    let (hydrated, errors) =
        hydrate_worktree(&repo.to_string_lossy(), &path.to_string_lossy(), &config);
    assert!(hydrated.is_empty());
    assert!(errors.iter().any(|error| error.contains("tracked files")));
    assert_eq!(
        std::fs::read(path.join(".mvn/wrapper/maven-wrapper.properties")).unwrap(),
        b"pinned wrapper\n"
    );

    // The parent no longer tracks the directory, but the pinned worker does.
    git(&repo.to_string_lossy(), &["rm", "-r", "--cached", ".mvn"]).unwrap();
    let (hydrated, errors) =
        hydrate_worktree(&repo.to_string_lossy(), &path.to_string_lossy(), &config);
    assert!(hydrated.is_empty());
    assert!(errors.iter().any(|error| error.contains("tracked files")));
    assert_eq!(
        std::fs::read(path.join(".mvn/wrapper/maven-wrapper.properties")).unwrap(),
        b"pinned wrapper\n"
    );

    // A parent-only tracked root must also be protected. Its name contains
    // Git pathspec syntax, but configuration entries are literal paths.
    std::fs::create_dir(repo.join("cache[0]")).unwrap();
    std::fs::write(repo.join("cache[0]/input"), "tracked parent input").unwrap();
    git(
        &repo.to_string_lossy(),
        &["--literal-pathspecs", "add", "--", "cache[0]"],
    )
    .unwrap();
    std::fs::create_dir(path.join("cache[0]")).unwrap();
    std::fs::write(path.join("cache[0]/input"), "unowned worker bytes").unwrap();
    let config = WorktreesConfig {
        hydrate_copy: vec!["cache[0]".into()],
        ..config
    };
    let (hydrated, errors) =
        hydrate_worktree(&repo.to_string_lossy(), &path.to_string_lossy(), &config);
    assert!(hydrated.is_empty());
    assert!(errors.iter().any(|error| error.contains("tracked files")));
    assert_eq!(
        std::fs::read(path.join("cache[0]/input")).unwrap(),
        b"unowned worker bytes"
    );
}

#[test]
fn plain_fallback_clears_backend_partial_output() {
    let temp = unique_tmp("hy-fallback-partial");
    std::fs::write(temp.join("partial.bin"), "partial").unwrap();
    clear_partial_hydration_temp(&temp).unwrap();
    assert!(!temp.exists(), "fallback starts from an empty temp path");
}

#[test]
fn hydrate_merges_partially_tracked_dir_without_clobbering_tracked_files() {
    // .cortexkit/prefrontal is partially TRACKED (rules/ is checked out), so it always partially
    // exists → the bounded merge must seed gitignored plans/ WITHOUT wiping tracked rules/.
    // A whole-tree clone here would remove-then-clone and destroy rules/; this asserts we don't.
    let repo = unique_tmp("hy-repo2");
    std::fs::create_dir_all(repo.join(".cortexkit/prefrontal/plans")).unwrap();
    std::fs::create_dir_all(repo.join(".cortexkit/prefrontal/rules")).unwrap();
    std::fs::write(repo.join(".cortexkit/prefrontal/plans/p.md"), "PLAN").unwrap();
    std::fs::write(repo.join(".cortexkit/prefrontal/rules/r.md"), "RULE-parent").unwrap();
    let wt = unique_tmp("hy-wt2");
    // A real worktree is a git checkout; provenance asks git which leaves are ignored
    // and treats an unanswerable question as unknowable (no authority), so the fixture
    // must be a repository for the merge to record authority at all.
    std::fs::create_dir_all(&wt).unwrap();
    git(&wt.to_string_lossy(), &["init", "-q"]).unwrap();
    // Worktree already has the TRACKED rules/ checked out (git worktree add did this).
    std::fs::create_dir_all(wt.join(".cortexkit/prefrontal/rules")).unwrap();
    std::fs::write(
        wt.join(".cortexkit/prefrontal/rules/r.md"),
        "RULE-committed",
    )
    .unwrap();

    let cfg = WorktreesConfig {
        hydrate_copy: vec![
            PARTIALLY_TRACKED_HYDRATE_DIR.to_string(),
            ".cortexkit/prefrontal/plans/p.md".to_string(),
        ],
        hydrate_strategy: HydrationStrategy::CopyOnWrite,
        ..Default::default()
    };
    let (hydrated, errors) = hydrate_worktree(&repo.to_string_lossy(), &wt.to_string_lossy(), &cfg);

    assert!(errors.is_empty(), "no hydration errors: {errors:?}");
    assert!(hydrated.contains(&".cortexkit/prefrontal/plans/p.md".to_string()));
    assert!(
        wt.join(".cortexkit/prefrontal/rules/.hydrated").exists(),
        "bounded merge writes its completion sentinel"
    );
    let merge_temp_left = std::fs::read_dir(wt.join(".cortexkit/prefrontal/plans"))
        .unwrap()
        .filter_map(Result::ok)
        .any(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .contains("hydrating-file")
        });
    assert!(!merge_temp_left, "per-file temp is renamed away");
    // Gitignored plans/ seeded from parent...
    assert_eq!(
        std::fs::read_to_string(wt.join(".cortexkit/prefrontal/plans/p.md")).unwrap(),
        "PLAN"
    );
    // ...but the worktree's OWN committed rules/ file is preserved, NOT overwritten by parent's.
    assert_eq!(
        std::fs::read_to_string(wt.join(".cortexkit/prefrontal/rules/r.md")).unwrap(),
        "RULE-committed"
    );
    let _ = std::fs::remove_dir_all(&repo);
    remove_hydration_manifest(&wt.to_string_lossy());
    let _ = std::fs::remove_dir_all(&wt);
}

// ── ensure_sibling_links tests ────────────────────────────────────────────

/// Build a fake repo + sibling + worktrees-root layout and return
/// (base_dir, repo_root, worktrees_root). The repo's root Cargo.toml
/// carries the given manifest body; extra files can be added by the caller.
fn sibling_link_fixture(manifest_body: &str) -> (PathBuf, PathBuf, PathBuf) {
    let base = unique_tmp("sibling-links");
    let repo = base.join("repo");
    let sibx = base.join("sibx");
    let worktrees = base.join("worktrees");
    std::fs::create_dir_all(&repo).unwrap();
    std::fs::create_dir_all(sibx.join("crates/a")).unwrap();
    std::fs::create_dir_all(&worktrees).unwrap();
    std::fs::write(repo.join("Cargo.toml"), manifest_body).unwrap();
    (base, repo, worktrees)
}

#[test]
fn quick_sessions_entry_is_not_claimed_by_a_sibling_link() {
    let (base, repo, worktrees) = sibling_link_fixture("");
    std::fs::create_dir_all(base.join("quick-sessions/.git")).unwrap();
    ensure_sibling_links(&repo.to_string_lossy(), &worktrees);
    assert!(!worktrees.join("quick-sessions").exists());
}

fn set_fixture_directory_mtime(dir: &Path, time: std::time::SystemTime) {
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_BACKUP_SEMANTICS, FILE_WRITE_ATTRIBUTES,
        };
        options
            .access_mode(FILE_WRITE_ATTRIBUTES)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS);
    }
    options.open(dir).unwrap().set_modified(time).unwrap();
}

#[test]
fn one_launch_scans_for_sibling_links_once_until_the_source_parent_changes() {
    let (base, repo, worktrees) = sibling_link_fixture("");
    std::fs::create_dir_all(base.join("sibx/.git")).unwrap();
    // Two directory mutations can share a timestamp. Start from an explicitly older time.
    set_fixture_directory_mtime(&base, std::time::UNIX_EPOCH + Duration::from_secs(86_400));
    let repo_str = repo.to_string_lossy();
    let scans = || launch_memo::take_work("sibling_link_scan");
    scans();
    let launch = LaunchMemo::new();
    {
        let _scope = launch.enter();
        // Creation, hydration, the build budget and prepare each ask.
        for _ in 0..5 {
            ensure_sibling_links(&repo_str, &worktrees);
        }
        assert_eq!(scans(), 1, "one scan per container in a launch");
        assert!(worktrees
            .join("sibx")
            .symlink_metadata()
            .unwrap()
            .is_symlink());
        // A repository added beside the source changes its parent
        // directory, so the next call scans again and links it.
        let before = launch_memo::sibling_parent_stamp(&base).unwrap();
        std::fs::create_dir_all(base.join("sibz/.git")).unwrap();
        assert_ne!(before, launch_memo::sibling_parent_stamp(&base).unwrap());
        ensure_sibling_links(&repo_str, &worktrees);
        ensure_sibling_links(&repo_str, &worktrees);
        assert_eq!(scans(), 1);
        assert!(worktrees
            .join("sibz")
            .symlink_metadata()
            .unwrap()
            .is_symlink());
        // Another container is a separate entry.
        let other = base.join("other-worktrees");
        std::fs::create_dir_all(&other).unwrap();
        ensure_sibling_links(&repo_str, &other);
        assert_eq!(scans(), 1);
    }
    // Outside a launch every call scans.
    ensure_sibling_links(&repo_str, &worktrees);
    ensure_sibling_links(&repo_str, &worktrees);
    assert_eq!(scans(), 2);
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn a_new_launch_discovers_sibling_links_with_an_unchanged_parent_mtime() {
    let (base, repo, worktrees) = sibling_link_fixture("");
    let repo = repo.to_string_lossy();
    let scans = || launch_memo::take_work("sibling_link_scan");
    scans();
    {
        let launch = LaunchMemo::new();
        let _scope = launch.enter();
        ensure_sibling_links(&repo, &worktrees);
        assert_eq!(scans(), 1);
    }
    let time = std::fs::metadata(&base).unwrap().modified().unwrap();
    std::fs::create_dir_all(base.join("sibz/.git")).unwrap();
    set_fixture_directory_mtime(&base, time);
    assert_eq!(std::fs::metadata(&base).unwrap().modified().unwrap(), time);
    {
        let launch = LaunchMemo::new();
        let _scope = launch.enter();
        ensure_sibling_links(&repo, &worktrees);
        assert_eq!(scans(), 1);
    }
    assert!(worktrees
        .join("sibz")
        .symlink_metadata()
        .unwrap()
        .is_symlink());
    std::fs::remove_dir_all(&base).unwrap();
}

#[test]
fn registration_of_a_linked_worktree_is_read_without_listing_every_worktree() {
    let base = unique_tmp("registration-lookup");
    let repo = base.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let head = init_repo(&repo);
    let repo_str = repo.to_string_lossy().into_owned();
    let on_branch = base.join("on-branch");
    let detached = base.join("detached");
    fixture_git(
        &repo,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "feature",
            &prefrontal_process::git_path_str(on_branch.to_str().unwrap()),
        ],
    );
    fixture_git(
        &repo,
        &[
            "worktree",
            "add",
            "-q",
            "--detach",
            &prefrontal_process::git_path_str(detached.to_str().unwrap()),
            &head,
        ],
    );
    let listings = || git_command_count_for_test(&repo_str, "worktree list");
    let before = listings();
    let registered = registered_worktree_for_path(&repo_str, &on_branch.to_string_lossy())
        .unwrap()
        .expect("branch worktree is registered");
    assert_eq!(registered.branch.as_deref(), Some("feature"));
    assert!(!registered.detached);
    let registered = registered_worktree_for_path(&repo_str, &detached.to_string_lossy())
        .unwrap()
        .expect("detached worktree is registered");
    assert_eq!(registered.branch, None);
    assert!(registered.detached);
    // The common directory itself names the same repository.
    let common = repo.join(".git").to_string_lossy().into_owned();
    assert!(
        registered_worktree_for_path(&common, &on_branch.to_string_lossy())
            .unwrap()
            .is_some()
    );
    assert_eq!(
        listings() - before,
        0,
        "a linked worktree needs no full listing"
    );

    // A folder whose `.git` file borrows another worktree's administrative
    // directory fails the back-pointer check, and Git's listing decides.
    let forged = base.join("forged");
    std::fs::create_dir_all(&forged).unwrap();
    std::fs::copy(on_branch.join(".git"), forged.join(".git")).unwrap();
    assert!(
        registered_worktree_for_path(&repo_str, &forged.to_string_lossy())
            .unwrap()
            .is_none()
    );
    assert_eq!(listings() - before, 1);
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn evidence_path_lock_is_dropped_after_its_last_holder_releases_it() {
    let path = unique_tmp("evidence-lock")
        .join("evidence")
        .to_string_lossy()
        .into_owned();
    with_evidence_worktree_lock(&path, || {
        assert!(evidence_path_lock_held_for_test(&path));
    });
    assert!(!evidence_path_lock_held_for_test(&path));
    // A failed creation releases it too.
    let failed = std::panic::catch_unwind(|| {
        with_evidence_worktree_lock(&path, || panic!("creation failed"))
    });
    assert!(failed.is_err());
    assert!(!evidence_path_lock_held_for_test(&path));

    // While a second caller waits, the first one's release keeps the entry
    // for it; the entry goes when the waiter is done.
    let (entered, wait_entered) = std::sync::mpsc::channel();
    let (release, wait_release) = std::sync::mpsc::channel::<()>();
    let first_path = path.clone();
    let first = std::thread::spawn(move || {
        with_evidence_worktree_lock(&first_path, || {
            entered.send(()).unwrap();
            wait_release.recv().unwrap();
        })
    });
    wait_entered.recv().unwrap();
    let waiting_path = path.clone();
    let waiter = std::thread::spawn(move || {
        with_evidence_worktree_lock(&waiting_path, || {
            evidence_path_lock_held_for_test(&waiting_path)
        })
    });
    // The waiter's clone of the lock is the third reference to it.
    while evidence_path_locks()
        .lock()
        .unwrap()
        .get(&path)
        .map_or(0, std::sync::Arc::strong_count)
        < 3
    {
        std::thread::yield_now();
    }
    release.send(()).unwrap();
    first.join().unwrap();
    assert!(
        waiter.join().unwrap(),
        "the waiter ran under the same entry"
    );
    assert!(!evidence_path_lock_held_for_test(&path));
}

#[test]
fn sibling_links_created_for_node_file_and_link_dependencies() {
    for section in ["dependencies", "devDependencies", "optionalDependencies"] {
        for protocol in ["file", "link"] {
            let (base, repo, worktrees) = sibling_link_fixture("");
            std::fs::remove_file(repo.join("Cargo.toml")).unwrap();
            std::fs::write(
                repo.join("package.json"),
                format!(r#"{{"{section}":{{"pkg":"{protocol}:../sibx/crates/a"}}}}"#),
            )
            .unwrap();
            ensure_sibling_links(&repo.to_string_lossy(), &worktrees);
            let link = worktrees.join("sibx");
            assert!(link.symlink_metadata().unwrap().file_type().is_symlink());
            assert_eq!(
                link.canonicalize().unwrap(),
                base.join("sibx").canonicalize().unwrap(),
                "{section}: {protocol}"
            );
            let _ = std::fs::remove_dir_all(&base);
        }
    }
}

#[test]
fn node_sibling_links_preserve_correct_links_and_real_directories() {
    let (base, repo, worktrees) = sibling_link_fixture("");
    std::fs::remove_file(repo.join("Cargo.toml")).unwrap();
    std::fs::write(
        repo.join("package.json"),
        r#"{"dependencies":{"pkg":"file:../sibx/crates/a"}}"#,
    )
    .unwrap();
    let link = worktrees.join("sibx");
    symlink_dir(Path::new("../sibx"), &link).unwrap();
    for _ in 0..2 {
        ensure_sibling_links(&repo.to_string_lossy(), &worktrees);
        assert_eq!(std::fs::read_link(&link).unwrap(), Path::new("../sibx"));
    }
    prefrontal_test_support::remove_fixture_dir_symlink(&link).unwrap();
    std::fs::create_dir_all(&link).unwrap();
    std::fs::write(link.join("marker"), "operator directory").unwrap();
    ensure_sibling_links(&repo.to_string_lossy(), &worktrees);
    assert!(!link.symlink_metadata().unwrap().file_type().is_symlink());
    assert_eq!(
        std::fs::read_to_string(link.join("marker")).unwrap(),
        "operator directory"
    );
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn node_sibling_links_follow_deep_workspace_members_and_cycles() {
    for workspaces in [
        r#"["nested/workspace/members/*"]"#,
        r#"{"packages":["nested/workspace/members/*"]}"#,
    ] {
        let (base, repo, worktrees) = sibling_link_fixture("");
        std::fs::remove_file(repo.join("Cargo.toml")).unwrap();
        std::fs::write(
            repo.join("package.json"),
            format!(r#"{{"workspaces":{workspaces}}}"#),
        )
        .unwrap();
        let member = repo.join("nested/workspace/members/deep");
        std::fs::create_dir_all(&member).unwrap();
        std::fs::write(
            member.join("package.json"),
            r#"{"dependencies":{"pkg":"file:../../../../../sibx/crates/a"}}"#,
        )
        .unwrap();
        std::fs::create_dir_all(base.join("siby/client")).unwrap();
        std::fs::write(
            base.join("sibx/package.json"),
            r#"{"devDependencies":{"client":"link:../siby/client"}}"#,
        )
        .unwrap();
        std::fs::write(
            base.join("siby/package.json"),
            r#"{"optionalDependencies":{"cycle":"file:../repo"}}"#,
        )
        .unwrap();
        ensure_sibling_links(&repo.to_string_lossy(), &worktrees);
        let expected: Vec<String> = ["sibx", "siby"]
            .into_iter()
            .map(|sibling| {
                let target = base.join(sibling).canonicalize().unwrap();
                assert_eq!(worktrees.join(sibling).canonicalize().unwrap(), target);
                target.to_string_lossy().into_owned()
            })
            .collect();
        assert_eq!(resolved_siblings(&repo.to_string_lossy()), expected);
        assert!(!worktrees.join("repo").exists());
        let _ = std::fs::remove_dir_all(&base);
    }
}

#[test]
fn node_sibling_links_skip_missing_internal_absolute_and_escaping_paths() {
    let (base, repo, worktrees) = sibling_link_fixture("");
    std::fs::remove_file(repo.join("Cargo.toml")).unwrap();
    std::fs::create_dir_all(repo.join("internal")).unwrap();
    let rebound = format!(
        "file:../../{}/sibx",
        base.file_name().unwrap().to_string_lossy()
    );
    std::fs::write(
        repo.join("package.json"),
        serde_json::to_vec(&serde_json::json!({
            "dependencies": {
                "missing": "file:../missing/client",
                "escaping": "link:../../sibx/crates/a",
                "rebound": rebound,
                "internal": "file:../repo/internal",
                "absolute": format!("file:{}", base.join("sibx").display()),
                "registry": "1.0.0"
            }
        }))
        .unwrap(),
    )
    .unwrap();
    ensure_sibling_links(&repo.to_string_lossy(), &worktrees);
    assert_eq!(std::fs::read_dir(&worktrees).unwrap().count(), 0);
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn sibling_link_created_for_relative_dep_and_idempotent_on_second_call() {
    let (base, repo, worktrees) =
        sibling_link_fixture("[dependencies]\nfoo = { path = \"../sibx/crates/a\" }\n");
    ensure_sibling_links(&repo.to_string_lossy(), &worktrees);
    let link = worktrees.join("sibx");
    assert_eq!(
        link.canonicalize().unwrap(),
        base.join("sibx").canonicalize().unwrap(),
        "symlink must resolve to the sibling directory"
    );

    // Second call must no-op: same target, no error, still a symlink.
    ensure_sibling_links(&repo.to_string_lossy(), &worktrees);
    assert!(
        std::fs::symlink_metadata(&link)
            .unwrap()
            .file_type()
            .is_symlink(),
        "still a symlink after second call"
    );
    assert_eq!(
        link.canonicalize().unwrap(),
        base.join("sibx").canonicalize().unwrap(),
        "target unchanged after second call"
    );
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn sibling_link_refuses_preexisting_real_directory() {
    let (base, repo, worktrees) =
        sibling_link_fixture("[dependencies]\nfoo = { path = \"../sibx/crates/a\" }\n");
    // Pre-create a REAL directory where the symlink would go.
    let blocker = worktrees.join("sibx");
    std::fs::create_dir_all(&blocker).unwrap();
    std::fs::write(blocker.join("marker.txt"), "mine").unwrap();

    ensure_sibling_links(&repo.to_string_lossy(), &worktrees);

    // Must remain a real directory, untouched.
    let meta = std::fs::symlink_metadata(&blocker).unwrap();
    assert!(
        !meta.file_type().is_symlink(),
        "real directory must NOT be replaced by a symlink"
    );
    assert!(
        blocker.join("marker.txt").exists(),
        "contents of the real directory must be preserved"
    );
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn sibling_link_skips_absolute_path_deps() {
    let base = unique_tmp("sibling-links-abs");
    let repo = base.join("repo");
    let worktrees = base.join("worktrees");
    std::fs::create_dir_all(&repo).unwrap();
    std::fs::create_dir_all(&worktrees).unwrap();
    std::fs::write(
        repo.join("Cargo.toml"),
        "[dependencies]\nfoo = { path = \"/abs/sibx/crates/a\" }\n",
    )
    .unwrap();

    ensure_sibling_links(&repo.to_string_lossy(), &worktrees);

    assert!(
        !worktrees.join("sibx").exists(),
        "absolute path dep must not produce a sibling link"
    );
    // No other entries should appear either.
    let count = std::fs::read_dir(&worktrees).unwrap().count();
    assert_eq!(count, 0, "worktrees root must stay empty");
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn sibling_link_skips_in_repo_relative_deps() {
    let base = unique_tmp("sibling-links-inrepo");
    let repo = base.join("repo");
    let worktrees = base.join("worktrees");
    std::fs::create_dir_all(repo.join("crates/foo")).unwrap();
    std::fs::create_dir_all(repo.join("crates/bar")).unwrap();
    std::fs::create_dir_all(&worktrees).unwrap();
    // Root manifest exists (required to not bail early) but has no ../ deps.
    std::fs::write(
        repo.join("Cargo.toml"),
        "[workspace]\nmembers = [\"crates/foo\"]\n",
    )
    .unwrap();
    // Sub-crate references a SIBLING CRATE inside the same repo: resolves
    // to repo/crates/bar, which is INSIDE repo_root -> no link.
    std::fs::write(
        repo.join("crates/foo/Cargo.toml"),
        "[dependencies]\nbar = { path = \"../bar\" }\n",
    )
    .unwrap();

    ensure_sibling_links(&repo.to_string_lossy(), &worktrees);

    let count = std::fs::read_dir(&worktrees).unwrap().count();
    assert_eq!(
        count, 0,
        "in-repo relative dep must not produce a sibling link"
    );
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn sibling_links_follow_workspace_members_and_cycles() {
    let (base, repo, worktrees) =
        sibling_link_fixture("[dependencies]\nb = { path = \"../sibx/crates/a\" }\n");
    let member = base.join("sibx/nested/workspace/members/deep");
    std::fs::create_dir_all(&member).unwrap();
    std::fs::create_dir_all(base.join("siby/crates/c")).unwrap();
    std::fs::write(
        base.join("sibx/Cargo.toml"),
        "[workspace]\nmembers = [\"nested/workspace/members/*\"]\n\
             [workspace.dependencies]\na = { path = \"../repo\" }\n",
    )
    .unwrap();
    // This member is beyond the shallow directory scan. Its dependency must
    // be resolved relative to the member, not the sibling checkout's root.
    std::fs::write(
        member.join("Cargo.toml"),
        "[dependencies]\nc = { path = \"../../../../../siby/crates/c\" }\n",
    )
    .unwrap();
    std::fs::write(
        base.join("siby/Cargo.toml"),
        "[dependencies]\nb = { path = \"../sibx/crates/a\" }\n",
    )
    .unwrap();

    let group = worktrees.join("project-key/root-hash");
    std::fs::create_dir_all(&group).unwrap();
    for container in [&worktrees, &group] {
        ensure_sibling_links(&repo.to_string_lossy(), container);
        for sibling in ["sibx", "siby"] {
            let link = container.join(sibling);
            assert!(link.symlink_metadata().unwrap().file_type().is_symlink());
            assert_eq!(
                link.canonicalize().unwrap(),
                base.join(sibling).canonicalize().unwrap()
            );
        }
        assert!(container.join("repo").symlink_metadata().is_err());
    }
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn sibling_link_skips_missing_targets_and_paths_outside_source_parent() {
    let (base, repo, worktrees) = sibling_link_fixture(
        "[dependencies]\n\
             missing = { path = \"../missing/crates/a\" }\n\
             outside = { path = \"../../sibx/crates/a\" }\n",
    );
    ensure_sibling_links(&repo.to_string_lossy(), &worktrees);
    assert_eq!(
        std::fs::read_dir(&worktrees).unwrap().count(),
        0,
        "a same-named directory beside the source is not the outside dependency"
    );
    let _ = std::fs::remove_dir_all(&base);
}

/// Lay out a source parent with three sibling repositories (`alpha` is the
/// only declared dependency, and `gamma` has a `.git` file the way a linked
/// worktree does), a plain directory, a link to that plain directory, a link back to
/// the source checkout and a hidden repository. Returns (base, repo).
#[cfg(unix)]
fn git_sibling_fixture() -> (PathBuf, PathBuf) {
    let base = unique_tmp("git-siblings");
    let repo = base.join("repo");
    std::fs::create_dir_all(repo.join(".git")).unwrap();
    std::fs::write(
        repo.join("Cargo.toml"),
        "[dependencies]\na = { path = \"../alpha/crates/a\" }\n",
    )
    .unwrap();
    std::fs::create_dir_all(base.join("alpha/crates/a")).unwrap();
    std::fs::create_dir_all(base.join("alpha/.git")).unwrap();
    std::fs::create_dir_all(base.join("beta/.git")).unwrap();
    std::fs::create_dir_all(base.join("gamma")).unwrap();
    std::fs::write(
        base.join("gamma/.git"),
        "gitdir: ../beta/.git/worktrees/g\n",
    )
    .unwrap();
    std::fs::create_dir_all(base.join("plain/sub")).unwrap();
    std::fs::create_dir_all(base.join(".hidden/.git")).unwrap();
    symlink_dir(&base.join("plain"), &base.join("plain-link")).unwrap();
    symlink_dir(&repo, &base.join("repo-link")).unwrap();
    (base, repo)
}

#[cfg(unix)]
fn entry_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

#[cfg(unix)]
#[test]
fn local_sibling_links_cover_every_git_sibling_while_remote_siblings_stay_declared() {
    let (base, repo) = git_sibling_fixture();
    let repo_str = repo.to_string_lossy().into_owned();
    let repos = ["alpha", "beta", "gamma"];
    // The list frozen into worker params and synced to remote workspaces
    // stays the declared dependencies only; every git sibling is linked
    // locally alone, because syncing all of them would slow remote jobs.
    let declared = vec![base
        .join("alpha")
        .canonicalize()
        .unwrap()
        .to_string_lossy()
        .into_owned()];
    assert_eq!(resolved_siblings(&repo_str), declared);

    let containers = base.join("containers");
    let with_manifest = containers.join("with-manifest");
    std::fs::create_dir_all(&with_manifest).unwrap();
    ensure_sibling_links(&repo_str, &with_manifest);
    assert_eq!(
        entry_names(&with_manifest),
        repos,
        "only repositories are linked"
    );
    for name in repos {
        let link = with_manifest.join(name);
        assert!(link.symlink_metadata().unwrap().file_type().is_symlink());
        assert_eq!(
            link.canonicalize().unwrap(),
            base.join(name).canonicalize().unwrap()
        );
    }

    // A project with no Cargo or Node manifest (an Xcode project, say) still
    // sees every sibling repository.
    std::fs::remove_file(repo.join("Cargo.toml")).unwrap();
    let without_manifest = containers.join("without-manifest");
    std::fs::create_dir_all(&without_manifest).unwrap();
    ensure_sibling_links(&repo_str, &without_manifest);
    assert_eq!(entry_names(&without_manifest), repos);
    assert!(
        resolved_siblings(&repo_str).is_empty(),
        "without a declaring manifest nothing is synced to remote workspaces"
    );

    // Entries already in the container keep their place: a real directory
    // and a link to another target are left exactly as found.
    let occupied = containers.join("occupied");
    std::fs::create_dir_all(occupied.join("beta")).unwrap();
    std::fs::write(occupied.join("beta/marker"), "operator").unwrap();
    symlink_dir(&base.join("plain"), &occupied.join("gamma")).unwrap();
    ensure_sibling_links(&repo_str, &occupied);
    assert_eq!(entry_names(&occupied), repos);
    assert_eq!(
        std::fs::read_to_string(occupied.join("beta/marker")).unwrap(),
        "operator"
    );
    assert_eq!(
        std::fs::read_link(occupied.join("gamma")).unwrap(),
        base.join("plain")
    );

    // A sibling repository that holds the container would link the
    // container to its own ancestor; it is skipped, the others still land.
    let nested = base.join("outer/worktrees/container");
    std::fs::create_dir_all(base.join("outer/.git")).unwrap();
    std::fs::create_dir_all(&nested).unwrap();
    ensure_sibling_links(&repo_str, &nested);
    assert_eq!(entry_names(&nested), repos);

    // The source parent itself is never given links to its own children.
    let before = entry_names(&base);
    ensure_sibling_links(&repo_str, &base);
    assert_eq!(entry_names(&base), before);

    // The plain directory and the siblings' `.git` entries are still in place.
    assert!(base.join("plain/sub").is_dir());
    assert!(base.join("beta/.git").is_dir());
    assert!(base.join("gamma/.git").is_file());
    let _ = std::fs::remove_dir_all(&base);
}

/// The pool and reclaim paths see the extra links as foreign entries: a
/// sibling repository named like a pool slot or a task is neither listed nor
/// offered for reclaim, and removing worktrees never reaches the targets.
#[cfg(unix)]
#[test]
fn git_sibling_links_survive_pool_adoption_reclaim_and_purge_untouched() {
    assert!(
        git_available(),
        "git is required to exercise materialization"
    );
    let base = unique_tmp("git-siblings-lifecycle");
    let repo = base.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    init_repo(&repo);
    std::fs::write(
        repo.join("Cargo.toml"),
        "[dependencies]\na = { path = \"../alpha/crates/a\" }\n",
    )
    .unwrap();
    let repo_path = repo.to_string_lossy().into_owned();
    git(&repo_path, &["add", "."]).unwrap();
    fixture_git(&repo, &["commit", "-q", "-m", "manifest"]);
    let base_sha = git(&repo_path, &["rev-parse", "HEAD"]).unwrap();
    let siblings = ["alpha", "beta", "bg_shared", "pool-vectors"];
    for name in siblings {
        let sibling = base.join(name);
        std::fs::create_dir_all(sibling.join("crates/a")).unwrap();
        init_repo(&sibling);
        std::fs::write(sibling.join("crates/a/vector.json"), name).unwrap();
    }
    std::fs::create_dir_all(base.join("plain")).unwrap();
    std::fs::write(base.join("plain/keep"), "plain").unwrap();

    let root = base.join("worktrees");
    let cfg = WorktreesConfig {
        root: Some(root.to_string_lossy().into_owned()),
        hydrate_enabled: false,
        ..Default::default()
    };
    let planned = plan_task_worktree(&cfg, "bg_lifecycle", "lifecycle", &repo_path)
        .unwrap()
        .unwrap();
    let worktree = materialize_task_worktree(&cfg, planned).expect("materialize");
    let container = Path::new(&worktree.path).parent().unwrap().to_path_buf();
    let links = |dir: &Path| -> Vec<String> {
        entry_names(dir)
            .into_iter()
            .filter(|name| {
                dir.join(name)
                    .symlink_metadata()
                    .is_ok_and(|meta| meta.file_type().is_symlink())
            })
            .collect()
    };
    assert_eq!(
        links(&container),
        siblings,
        "every sibling repository is linked"
    );
    assert!(!container.join("plain").exists() && !container.join("repo").exists());

    // Refill and adoption: a pool slot beside the links is listed alone.
    let pool = container.join("pool-0001");
    let pool_branch = "alfonso/pool/lifecycle";
    materialize_pool_worktree(&repo_path, &pool.to_string_lossy(), pool_branch, &base_sha)
        .expect("pool refill");
    assert_eq!(list_pool_directories(&container), vec![pool.clone()]);
    prepare_pool_worktree_for_task(
        &repo_path,
        &pool.to_string_lossy(),
        pool_branch,
        "alfonso/task/adopted",
        &base_sha,
        &base_sha,
    )
    .expect("pool adoption");
    assert_eq!(links(&container), siblings);

    // Reclaim enumeration offers only real task directories, never a link.
    let report = crate::disk_truth::enumerate_candidates(&[root.clone()], &[]);
    let candidates: Vec<String> = report
        .candidates
        .iter()
        .map(|candidate| candidate.task_id.clone())
        .collect();
    assert_eq!(candidates, ["bg_lifecycle"], "{:?}", report.diagnostics);

    // Purge both checkouts; the links stay links and the targets are intact.
    remove_pool_directory(&repo_path, &pool).expect("pool purge");
    let removal = remove_task_worktree(&worktree, true);
    assert!(removal.removed, "cleanup failed: {:?}", removal.error);
    assert_eq!(links(&container), siblings);
    for name in siblings {
        assert_eq!(
            std::fs::read_to_string(base.join(name).join("crates/a/vector.json")).unwrap(),
            name
        );
        assert!(base.join(name).join(".git").is_dir());
        assert_eq!(
            git(
                &base.join(name).to_string_lossy(),
                &["status", "--porcelain"]
            )
            .unwrap(),
            "?? crates/"
        );
    }
    assert_eq!(
        std::fs::read_to_string(base.join("plain/keep")).unwrap(),
        "plain"
    );
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn worktree_build_budget_rejects_unprepared_paths_without_writing() {
    let scratch = prefrontal_test_support::ScratchDir::new("unprepared-build-budget");
    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    for kind in ["missing", "directory", "fake-git"] {
        let parent = scratch.path().join(kind);
        let path = parent.join("task");
        std::fs::create_dir_all(&parent).unwrap();
        if kind != "missing" {
            std::fs::create_dir_all(&path).unwrap();
        }
        if kind == "fake-git" {
            std::fs::write(path.join(".git"), "not Git metadata\n").unwrap();
        }
        let requested_path = path.to_str().unwrap();
        let error = check_budget_for_path(&repo, requested_path).unwrap_err();
        assert!(error.contains(&format!("{requested_path:?}")), "{error}");
        assert!(error.contains("worktree is not prepared"), "{error}");
        assert!(!parent.join(".cargo").exists(), "{kind} published a budget");
    }
}

fn check_budget_for_path(repo: &Path, path: &str) -> Result<(), String> {
    let wt = TaskWorktree::new(
        path.into(),
        String::new(),
        String::new(),
        repo.to_str().unwrap().into(),
        false,
        false,
        Vec::new(),
    );
    ensure_worktree_build_budget(&wt, &WorktreesConfig::default())
}

#[test]
fn worktree_build_budget_rejects_implicit_paths_and_root_parents_by_name() {
    let scratch = prefrontal_test_support::ScratchDir::new("implicit-build-budget");
    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    for path in ["", "task", "relative/task"] {
        let error = check_budget_for_path(&repo, path).unwrap_err();
        assert!(error.contains(&format!("{path:?}")), "{error}");
        assert!(error.contains("explicit absolute worktree path"), "{error}");
    }
    // Derive the filesystem root so this also exercises Windows drive roots.
    let root = scratch.path().ancestors().last().unwrap();
    for path in [root.to_path_buf(), root.join("tmp")] {
        let requested_path = path.to_str().unwrap();
        let error = check_budget_for_path(&repo, requested_path).unwrap_err();
        assert!(error.contains(&format!("{requested_path:?}")), "{error}");
        assert!(
            error.contains("parent must not be the filesystem root"),
            "{error}"
        );
    }
}

#[test]
fn worktree_build_budget_preserves_prepared_worktree_paths() {
    let _settings = crate::core_config::applied::fixtures::scoped_user(
        serde_json::json!({"workers":{"build_jobs":4}}),
    );
    let scratch = prefrontal_test_support::ScratchDir::new("prepared-build-budget");
    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    init_repo(&repo);
    // Planning stores resolved roots; macOS scratch paths sit under a /var link.
    let root = scratch.path().canonicalize().unwrap().join("worktrees");
    let cfg = WorktreesConfig {
        root: Some(root.to_str().unwrap().into()),
        hydrate_enabled: false,
        ..Default::default()
    };
    let planned = plan_task_worktree(&cfg, "bg_budget", "budget", repo.to_str().unwrap())
        .unwrap()
        .unwrap();
    let planned_path = planned.path.clone();
    let path = Path::new(&planned_path);
    assert_eq!(path.file_name().unwrap(), "bg_budget");
    assert_eq!(path.parent().unwrap().parent().unwrap(), root);
    let wt = materialize_task_worktree(&cfg, planned).unwrap();
    assert_eq!(wt.path, planned_path);
    for _ in 0..2 {
        ensure_worktree_build_budget(&wt, &cfg).unwrap();
        assert!(path.join(".git").is_file());
        assert_eq!(
            std::fs::read_to_string(path.parent().unwrap().join(".cargo/alfonso-test-threads"))
                .unwrap(),
            "2\n"
        );
        assert!(!repo.join(".cargo").exists());
    }
}

#[test]
fn materialize_links_transitive_siblings_and_repairs_existing_groups() {
    assert!(
        git_available(),
        "git is required to exercise materialization"
    );
    let (base, repo, root) =
        sibling_link_fixture("[dependencies]\nb = { path = \"../sibx/crates/a\" }\n");
    init_repo(&repo);
    std::fs::create_dir_all(base.join("siby/crates/c")).unwrap();
    std::fs::write(
        base.join("sibx/Cargo.toml"),
        "[workspace.dependencies]\nc = { path = \"../siby/crates/c\" }\n",
    )
    .unwrap();
    let repo_path = repo.to_string_lossy().to_string();
    for (task, multi_root) in [("bg_group", true), ("bg_single", false)] {
        let cfg = WorktreesConfig {
            root: Some(root.join(task).to_string_lossy().to_string()),
            hydrate_enabled: false,
            ..Default::default()
        };
        let mut planned = plan_task_worktree(&cfg, task, "siblings", &repo_path)
            .unwrap()
            .unwrap();
        let container = Path::new(&planned.path).parent().unwrap().to_path_buf();
        let group = if multi_root {
            container.join("root-hash")
        } else {
            container.clone()
        };
        planned.path = group.join(task).to_string_lossy().into_owned();
        let mut worktree = materialize_task_worktree(&cfg, planned).expect("materialize");
        for sibling in ["sibx", "siby"] {
            let link = group.join(sibling);
            assert!(
                link.symlink_metadata().unwrap().file_type().is_symlink(),
                "{sibling} must be linked beside the task worktree"
            );
            assert_eq!(
                link.canonicalize().unwrap(),
                base.join(sibling).canonicalize().unwrap()
            );
            if multi_root {
                assert!(
                    container.join(sibling).symlink_metadata().is_err(),
                    "multi-root links must not be added above the per-root group"
                );
            }
        }

        // Repair the old layout, which linked only directly referenced
        // siblings and not their dependencies, through reuse and crash recovery.
        for pending_create in [false, true] {
            prefrontal_test_support::remove_fixture_dir_symlink(&group.join("siby")).unwrap();
            worktree.pending_create = pending_create;
            worktree = materialize_task_worktree(&cfg, worktree).expect("reuse and repair");
            assert_eq!(
                group.join("siby").canonicalize().unwrap(),
                base.join("siby").canonicalize().unwrap()
            );
        }
        prefrontal_test_support::remove_fixture_dir_symlink(&group.join("siby")).unwrap();
        worktree = recreate_task_worktree_from_branch(&worktree, &cfg).expect("resume and repair");
        assert!(group.join("siby").is_dir());
        prefrontal_test_support::remove_fixture_dir_symlink(&group.join("siby")).unwrap();
        ensure_worktree_build_budget(&worktree, &cfg).expect("readiness repair");
        assert!(group.join("siby").is_dir());
        ensure_worktree_build_budget(&worktree, &cfg).expect("idempotent readiness");
        let removal = remove_task_worktree(&worktree, true);
        assert!(removal.removed, "cleanup failed: {:?}", removal.error);
    }
    let _ = std::fs::remove_dir_all(&base);
}

/// The call-site proof: the direct-call unit tests above cannot fail if the
/// materialize path forgets to invoke ensure_sibling_links (or invokes it at
/// the wrong level), so this drives the REAL worktree creation path against
/// a git repo with a relative sibling dep and asserts the link appears in
/// the worktree's immediate parent, where `../sibling` actually resolves.
/// This caught the initial delivery linking at the shared worktrees root,
/// one level too high. Mutation proof: commenting out the
/// ensure_sibling_links call in materialize_task_worktree fails this test
/// and no other.
#[test]
fn materialize_creates_sibling_links_at_the_worktree_parent() {
    if !git_available() {
        return;
    }
    let base = unique_tmp("wt-sibling-e2e");
    let repo = base.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    init_repo(&repo);
    std::fs::create_dir_all(base.join("sibx/crates/a")).unwrap();
    std::fs::write(
        repo.join("Cargo.toml"),
        "[dependencies]\nfoo = { path = \"../sibx/crates/a\" }\n",
    )
    .unwrap();
    let repo_path = repo.to_string_lossy().to_string();
    git(&repo_path, &["add", "."]).unwrap();
    fixture_git(&repo, &["commit", "-m", "add manifest"]);

    let root = base.join("worktrees-root");
    let cfg = WorktreesConfig {
        root: Some(root.to_string_lossy().to_string()),
        hydrate_enabled: false,
        ..Default::default()
    };
    let planned = plan_task_worktree(&cfg, "bg_sib", "sib", &repo_path)
        .unwrap()
        .unwrap();
    let planned = materialize_task_worktree(&cfg, planned).expect("materialize");

    let link = Path::new(&planned.path)
        .parent()
        .expect("worktree has a parent")
        .join("sibx");
    let meta = std::fs::symlink_metadata(&link).expect("sibling link exists after materialize");
    assert!(meta.file_type().is_symlink());
    assert_eq!(
        std::fs::canonicalize(&link).unwrap(),
        std::fs::canonicalize(base.join("sibx")).unwrap(),
        "link points at the real sibling checkout"
    );

    let _ = remove_task_worktree(&planned, true);
    let _ = std::fs::remove_dir_all(&base);
}

mod active_operation;

#[test]
fn reclaim_dirty_classification_protects_a_plan_under_an_ignored_ancestor() {
    // A repo that ignores `.cortexkit/` makes git report the whole directory as one
    // collapsed `!! .cortexkit/` record. What is beneath is unknowable from that record,
    // so it is protected whether or not a plan is actually there: losing a plan is
    // irreversible, keeping a cache directory one more pass is not.
    let dir = prefrontal_test_support::scratch_root().join(format!(
        "wt-reclaim-ignored-ancestor-{}-{}",
        std::process::id(),
        now_nonce()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let run = |args: &[&str]| {
        let output = std::process::Command::new("git")
            .current_dir(&dir)
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    run(&["init", "-q"]);
    std::fs::write(dir.join(".gitignore"), ".cortexkit/\n").unwrap();
    run(&["add", "-A"]);
    fixture_git(&dir, &["commit", "-qm", "ignore the whole cortexkit dir"]);

    std::fs::create_dir_all(dir.join(".cortexkit/cache")).unwrap();
    std::fs::write(dir.join(".cortexkit/cache/blob.bin"), "cache\n").unwrap();
    assert_eq!(
        classify_reclaim_dirty_status(
            &dir.to_string_lossy(),
            &dir.join("absent-primary").to_string_lossy(),
        )
        .unwrap(),
        WorktreeDirtyClassification::Authored,
        "a collapsed ignored ancestor of the authored subtree is unknowable and stays protected"
    );
    std::fs::create_dir_all(dir.join(".cortexkit/prefrontal/plans")).unwrap();
    std::fs::write(
        dir.join(".cortexkit/prefrontal/plans/authored.md"),
        "plan\n",
    )
    .unwrap();
    assert_eq!(
        classify_reclaim_dirty_status(
            &dir.to_string_lossy(),
            &dir.join("absent-primary").to_string_lossy(),
        )
        .unwrap(),
        WorktreeDirtyClassification::Authored,
        "the plan under the collapsed ancestor refuses cleanup"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn any_git_ignored_asks_once_and_answers_over_the_whole_set() {
    // Hundreds of tracked leaves and no ignored one answer false; adding one ignored
    // leaf to the same set answers true; a failing git answers an error, never false.
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let base = prefrontal_test_support::scratch_root()
        .join(format!("wt-any-ignored-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(base.join("src")).unwrap();
    let repo = base.to_string_lossy().to_string();
    git(&repo, &["init", "-q"]).unwrap();
    std::fs::write(base.join(".gitignore"), "*.bin\n").unwrap();
    let mut tracked: Vec<String> = Vec::new();
    for n in 0..300 {
        let rel = format!("src/file{n}.rs");
        std::fs::write(base.join(&rel), "// tracked\n").unwrap();
        tracked.push(rel);
    }
    git(&repo, &["add", "-A"]).unwrap();
    fixture_git(&base, &["commit", "-qm", "base"]);
    assert_eq!(any_git_ignored(&repo, tracked.iter()).unwrap(), false);
    let mut with_ignored = tracked.clone();
    with_ignored.push("src/blob.bin".to_string());
    assert_eq!(any_git_ignored(&repo, with_ignored.iter()).unwrap(), true);
    assert_eq!(any_git_ignored(&repo, std::iter::empty()).unwrap(), false);
    let not_a_repo = prefrontal_test_support::scratch_root()
        .to_string_lossy()
        .to_string();
    assert!(
        any_git_ignored(&not_a_repo, tracked.iter()).is_err(),
        "a git failure is an error, never a false negative"
    );
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn evidence_dirt_gate_reads_unstaged_first_entries_and_rename_records_whole() {
    // ` M draft.md` as the FIRST porcelain entry used to lose its leading space to the
    // trimming git helper and be parsed as path `raft.md`: an included unstaged draft was
    // refused and a suffix-matching sibling could slip through. Rename records carry
    // both paths.
    let dir = prefrontal_test_support::scratch_root().join(format!(
        "wt-evidence-dirt-{}-{}",
        std::process::id(),
        now_nonce()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let run = |args: &[&str]| {
        let output = std::process::Command::new("git")
            .current_dir(&dir)
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    run(&["init", "-q"]);
    std::fs::write(dir.join("draft.md"), "v1\n").unwrap();
    std::fs::write(dir.join("xdraft.md"), "v1\n").unwrap();
    std::fs::write(dir.join("old.md"), "o\n").unwrap();
    run(&["add", "."]);
    fixture_git(&dir, &["commit", "-qm", "base"]);
    let parent = dir.to_string_lossy().into_owned();

    // Unstaged edit to the included draft, and only that: nothing blocks.
    std::fs::write(dir.join("draft.md"), "v2\n").unwrap();
    assert_eq!(
        repository_dirty_status_except(&parent, &["draft.md".to_string()]).unwrap(),
        None,
        "an included unstaged first entry is allowed with its full path"
    );
    // An untracked file beneath an included directory is covered as well.
    std::fs::create_dir_all(dir.join("docs")).unwrap();
    std::fs::write(dir.join("docs/new.md"), "new evidence\n").unwrap();
    assert_eq!(
        repository_dirty_status_except(&parent, &["docs".to_string(), "draft.md".to_string()],)
            .unwrap(),
        None,
        "an untracked file under an included directory is allowed"
    );
    std::fs::remove_file(dir.join("docs/new.md")).unwrap();
    // A suffix-matching sibling is NOT covered by the include.
    std::fs::write(dir.join("xdraft.md"), "v2\n").unwrap();
    let status = repository_dirty_status_except(&parent, &["draft.md".to_string()])
        .unwrap()
        .expect("xdraft.md blocks");
    assert!(status.contains(" M xdraft.md"), "{status}");
    assert!(
        !status.contains("draft.md\n"),
        "the included path is not listed: {status}"
    );
    std::fs::write(dir.join("xdraft.md"), "v1\n").unwrap();

    // A staged rename lists both paths, so an include of either side is honoured.
    run(&["mv", "old.md", "new.md"]);
    let status = repository_dirty_status_except(&parent, &["draft.md".to_string()])
        .unwrap()
        .expect("rename blocks");
    assert!(status.contains("new.md -> old.md"), "{status}");
    assert_eq!(
        repository_dirty_status_except(
            &parent,
            &[
                "draft.md".to_string(),
                "new.md".to_string(),
                "old.md".to_string()
            ]
        )
        .unwrap(),
        None
    );
    let _ = std::fs::remove_dir_all(&dir);
}
