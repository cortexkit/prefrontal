use super::*;
use crate::disk_truth::file_identity;
use crate::worktree::{self, TaskWorktree};
use std::cell::Cell;
use std::time::Instant;

use super::super::{
    self as node, admin, installed_receipt, lock_for_removal, test_tool,
    tests::{
        fixture, hydrate_worker, install_trace, tool_script, worker, workspace_fixture, Fixture,
    },
};

thread_local! {
    static FREE: Cell<Option<u64>> = const { Cell::new(None) };
    static REFUSE_RENAME: Cell<bool> = const { Cell::new(false) };
}

pub(super) fn free_space_override() -> Option<u64> {
    FREE.get()
}

pub(super) fn before_take_rename() -> io::Result<()> {
    if REFUSE_RENAME.replace(false) {
        Err(io::Error::from(io::ErrorKind::PermissionDenied))
    } else {
        Ok(())
    }
}

fn without_primary_modules(fixture: Fixture) -> Fixture {
    node::remove_module_directories(&fixture.primary, None).unwrap();
    fixture
}

fn path(worktree: &TaskWorktree) -> &Path {
    Path::new(&worktree.path)
}

fn put(fixture: &Fixture, worktree: &TaskWorktree) -> PathBuf {
    FREE.set(Some(MIN_FREE_BYTES));
    let _tool = test_tool(path(worktree), &fixture.tool);
    let lease = lock_for_removal(path(worktree)).unwrap().unwrap();
    let shelf = shelf_path(&fixture.primary, path(worktree)).unwrap();
    let check = park(path(worktree), &fixture.primary, &lease, |_| Ok(()));
    assert!(!check.is_empty(), "the validated install should be moved");
    assert!(!lease.receipt.exists());
    shelf
}

fn only_set(shelf: &Path) -> Set {
    let mut sets = Shelf::lock(shelf.to_owned(), true).unwrap().sets();
    assert_eq!(sets.len(), 1);
    sets.pop().unwrap()
}

fn containers(shelf: &Path) -> [(PathBuf, PathBuf); 1] {
    let parent = shelf.parent().unwrap().parent().unwrap().to_owned();
    [(parent.clone(), parent)]
}

const PACKAGE_FILE: &str = "node_modules/.bun/pkg@1.0.0/node_modules/pkg/index.js";

fn edit_package(root: &Path) {
    let package = root.join(PACKAGE_FILE);
    let installed = fs::metadata(&package).unwrap().modified().unwrap();
    assert_eq!(fs::read(&package).unwrap(), b"package");
    fs::write(&package, b"changed").unwrap();
    fs::OpenOptions::new()
        .write(true)
        .open(package)
        .unwrap()
        .set_modified(installed - std::time::Duration::from_secs(60))
        .unwrap();
}

fn record_fixture_install(fixture: &Fixture, worker: &TaskWorktree) {
    let _tool = test_tool(path(worker), &fixture.tool);
    node::record_install(path(worker)).unwrap();
}

#[test]
fn same_size_package_edit_is_not_offered_to_the_next_worker() {
    let fixture = without_primary_modules(fixture());
    let source = worker(&fixture, "bg_package_shelf_edited");
    hydrate_worker(&fixture, &source);
    edit_package(path(&source));
    FREE.set(Some(MIN_FREE_BYTES));
    let _tool = test_tool(path(&source), &fixture.tool);
    let lease = lock_for_removal(path(&source)).unwrap().unwrap();
    park(path(&source), &fixture.primary, &lease, |_| Ok(()));

    let destination = worker(&fixture, "bg_package_shelf_after_edit");
    hydrate_worker(&fixture, &destination);
    assert_eq!(
        fs::read(path(&destination).join("node_modules/pkg/index.js")).unwrap(),
        b"package"
    );
    assert!(install_trace(&destination).is_some());
}

#[test]
fn take_detects_a_deep_edit_and_names_the_path_only_with_a_valid_sidecar() {
    let fixture = without_primary_modules(fixture());
    let source = worker(&fixture, "bg_package_shelf_before_tamper");
    let expected = hydrate_worker(&fixture, &source);
    let shelf = put(&fixture, &source);
    let set = only_set(&shelf);
    let destination = worker(&fixture, "bg_package_shelf_after_tamper");
    edit_package(&set.path);
    let relative: PathBuf = PACKAGE_FILE.split('/').collect();
    let refuse = || {
        validate(
            &set,
            path(&destination),
            &expected,
            &mut tree_stamp::Stamp::default(),
        )
        .err()
        .expect("altered package must not pass validation")
    };
    assert!(refuse().contains(relative.to_str().unwrap()));
    fs::write(set.path.join(tree_stamp::SIDECAR), b"truncated").unwrap();
    assert!(!refuse().contains(relative.to_str().unwrap()));
    hydrate_worker(&fixture, &destination);
    assert!(install_trace(&destination).is_some());
    assert!(Shelf::lock(shelf, true).unwrap().sets().is_empty());
}

#[test]
fn older_receipt_remains_ready_but_is_not_offered() {
    let fixture = without_primary_modules(fixture());
    let source = worker(&fixture, "bg_package_shelf_legacy");
    let expected = hydrate_worker(&fixture, &source);
    let root = path(&source);
    node::record(root, expected.clone(), &BTreeMap::new()).unwrap();
    assert!(installed_receipt(root, &expected).is_some());
    assert!(!admin(root).unwrap().join(tree_stamp::SIDECAR).exists());
    FREE.set(Some(MIN_FREE_BYTES));
    let _tool = test_tool(root, &fixture.tool);
    let lease = lock_for_removal(root).unwrap().unwrap();
    assert!(Offer::inspect(root, &fixture.primary, &lease).is_none());
}

#[test]
fn move_workspace_set_reuses_links_and_never_installs_or_deletes_the_tree() {
    let fixture = without_primary_modules(workspace_fixture());
    let source = worker(&fixture, "bg_package_shelf_from");
    let expected = hydrate_worker(&fixture, &source);
    let modules = path(&source).join("node_modules");
    let package = modules.join(".bun/pkg@1.0.0/node_modules/pkg");
    // Measure a larger fixture without requiring registry access on the build server.
    fs::create_dir(package.join("fixture-files")).unwrap();
    for i in 0..4096 {
        fs::write(
            package.join("fixture-files").join(format!("{i}.js")),
            "export {};\n",
        )
        .unwrap();
    }
    fs::create_dir(modules.join(".bin")).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink("../pkg/index.js", modules.join(".bin/pkg")).unwrap();
    #[cfg(windows)]
    fs::write(
        modules.join(".bin/pkg.cmd"),
        "@type \"%~dp0..\\pkg\\index.js\"\r\n",
    )
    .unwrap();
    record_fixture_install(&fixture, &source);
    let identity = file_identity(&modules).unwrap();

    let put_started = Instant::now();
    let admitted = worktree::terminal_worktree_cache_directories(&source);
    FREE.set(Some(MIN_FREE_BYTES));
    let _tool = test_tool(path(&source), &fixture.tool);
    let reused = worktree::rust_seed::purge_with_package_sets(
        &source,
        "bg_package_shelf_from",
        0,
        &admitted,
        false,
        &fixture.config,
    );
    let put_time = put_started.elapsed();
    assert_eq!(
        reused.deletions.len(),
        3,
        "all three package roots were admitted"
    );
    assert!(reused.deletions.iter().all(|(_, bytes)| *bytes == 0));
    assert!(reused.errors.is_empty(), "{:?}", reused.errors);
    let shelf = shelf_path(&fixture.primary, path(&source)).unwrap();
    let set = only_set(&shelf);
    assert_eq!(
        file_identity(&set.path.join("node_modules")).unwrap(),
        identity
    );
    assert!(!modules.exists());

    let destination = worker(&fixture, "bg_package_shelf_to");
    let take_started = Instant::now();
    assert_eq!(hydrate_worker(&fixture, &destination), expected);
    let take_time = take_started.elapsed();
    eprintln!("4096-file package shelf fixture: put={put_time:?} take={take_time:?}");
    assert!(install_trace(&destination).is_none());
    assert!(!set.path.exists());
    let modules = path(&destination).join("node_modules");
    assert_eq!(file_identity(&modules).unwrap(), identity);
    assert_eq!(fs::read(modules.join("pkg/index.js")).unwrap(), b"package");
    #[cfg(unix)]
    assert_eq!(fs::read(modules.join(".bin/pkg")).unwrap(), b"package");
    #[cfg(windows)]
    assert_eq!(
        std::process::Command::new("cmd.exe")
            .args(["/d", "/c", "node_modules\\.bin\\pkg.cmd"])
            .current_dir(path(&destination))
            .output()
            .unwrap()
            .stdout,
        b"package"
    );
    for member in ["a", "b"] {
        assert_eq!(
            fs::read(
                path(&destination)
                    .join("packages")
                    .join(member)
                    .join("node_modules/pkg/index.js")
            )
            .unwrap(),
            b"package"
        );
    }
    assert_eq!(
        installed_receipt(path(&destination), &expected)
            .unwrap()
            .directories
            .len(),
        3
    );
}

#[test]
fn each_fingerprint_mismatch_installs_and_leaves_the_set_in_place() {
    let fixture = without_primary_modules(fixture());
    let source = worker(&fixture, "bg_shelf_mismatch_from");
    hydrate_worker(&fixture, &source);
    let shelf = put(&fixture, &source);
    let mut set = only_set(&shelf);
    let original = set.receipt.install.fingerprint.clone();
    let other = worker(&fixture, "bg_shelf_mismatch_to");
    let mutations: [fn(&mut TreeFingerprint); 7] = [
        |f| f.lockfile_sha256.push('x'),
        |f| f.manifests_sha256.push('x'),
        |f| f.local_dependencies_present = !f.local_dependencies_present,
        |f| f.local_dependencies_sha256 = Some("different local content".into()),
        |f| f.manager = "npm".into(),
        |f| f.manager_version.push('x'),
        |f| f.layout = "hoisted".into(),
    ];
    for change in mutations {
        set.receipt.install.fingerprint = original.clone();
        change(&mut set.receipt.install.fingerprint);
        atomic_state(&set.path.join(RECEIPT), &set.receipt).unwrap();
        assert_eq!(hydrate_worker(&fixture, &other), original);
        assert!(install_trace(&other).is_some());
        assert!(set.path.join("node_modules/pkg/index.js").is_file());
        node::remove_module_directories(path(&other), None).unwrap();
        fs::remove_file(admin(path(&other)).unwrap().join("node-install-trace")).unwrap();
    }
}

#[test]
fn damaged_sets_are_not_used_and_the_janitor_deletes_them() {
    let fixture = without_primary_modules(fixture());
    let first = worker(&fixture, "bg_shelf_removed_package");
    let second = worker(&fixture, "bg_shelf_foreign_folder");
    for source in [&first, &second] {
        hydrate_worker(&fixture, source);
    }
    let shelf = put(&fixture, &first);
    let set = only_set(&shelf);
    fs::remove_dir_all(set.path.join("node_modules/.bun/pkg@1.0.0")).unwrap();
    put(&fixture, &second);
    let sets = Shelf::lock(shelf.clone(), true).unwrap().sets();
    let foreign = sets.iter().find(|other| other.path != set.path).unwrap();
    fs::create_dir(foreign.path.join("foreign")).unwrap();
    let other = worker(&fixture, "bg_shelf_damage_to");
    hydrate_worker(&fixture, &other);
    assert!(install_trace(&other).is_some());
    let shelf_lock = Shelf::lock(shelf.clone(), true).unwrap();
    assert!(shelf_lock.sets().is_empty());
    assert_eq!(
        shelf_lock.entries().count(),
        2,
        "destruction must wait for the janitor"
    );
    drop(shelf_lock);
    sweep(&containers(&shelf), now_ms());
    assert_eq!(Shelf::lock(shelf, true).unwrap().entries().count(), 0);
}

#[test]
fn refused_take_rename_leaves_the_set_and_runs_frozen_install() {
    let fixture = without_primary_modules(fixture());
    let first = worker(&fixture, "bg_shelf_rename_from");
    hydrate_worker(&fixture, &first);
    let shelf = put(&fixture, &first);
    REFUSE_RENAME.set(true);
    let next = worker(&fixture, "bg_shelf_rename_to");
    hydrate_worker(&fixture, &next);
    assert!(install_trace(&next).is_some());
    assert!(only_set(&shelf)
        .path
        .join("node_modules/pkg/index.js")
        .is_file());
}

#[test]
fn limits_retire_the_oldest_set_expire_unused_sets_and_empty_under_disk_pressure() {
    let mut fixture = without_primary_modules(fixture());
    let first = worker(&fixture, "bg_shelf_limit_first");
    let second = worker(&fixture, "bg_shelf_limit_second");
    let third = worker(&fixture, "bg_shelf_limit_third");
    for source in [&first, &second, &third] {
        hydrate_worker(&fixture, source);
    }
    let shelf = put(&fixture, &first);
    let mut oldest = only_set(&shelf);
    oldest.receipt.used_at = 1;
    atomic_state(&oldest.path.join(RECEIPT), &oldest.receipt).unwrap();
    put(&fixture, &second);
    put(&fixture, &third);
    let locked = Shelf::lock(shelf.clone(), true).unwrap();
    let mut sets = locked.sets();
    assert_eq!(sets.len(), 2);
    assert_eq!(
        locked.entries().count(),
        3,
        "eviction only retires while putting"
    );
    assert!(!oldest.path.exists());
    drop(locked);
    let now = now_ms();
    let mut expired = sets.pop().unwrap();
    expired.receipt.used_at = now - IDLE_MS;
    atomic_state(&expired.path.join(RECEIPT), &expired.receipt).unwrap();
    sweep(&containers(&shelf), now);
    assert_eq!(only_set(&shelf).path, sets[0].path);

    FREE.set(Some(MIN_FREE_BYTES - 1));
    fixture.config.hydrate_strategy = HydrationStrategy::None;
    hydrate_worker(&fixture, &first);
    let _tool = test_tool(path(&first), &fixture.tool);
    let lease = lock_for_removal(path(&first)).unwrap().unwrap();
    assert!(park(path(&first), &fixture.primary, &lease, |_| Ok(())).is_empty());
    assert!(path(&first).join("node_modules").is_dir());
    assert_eq!(only_set(&shelf).path, sets[0].path);
    sweep(&containers(&shelf), now);
    assert_eq!(Shelf::lock(shelf, true).unwrap().entries().count(), 0);
}

#[test]
fn crash_leftovers_never_seed_hydration_and_sweep_removes_them() {
    let fixture = without_primary_modules(fixture());
    let first = worker(&fixture, "bg_shelf_crash_from");
    hydrate_worker(&fixture, &first);
    let shelf = put(&fixture, &first);
    let set = only_set(&shelf);
    // A staged set is ineligible even if the crash came just after the receipt write.
    fs::rename(&set.path, shelf.join("incoming-interrupted")).unwrap();
    fs::create_dir_all(shelf.join("set-without-receipt/node_modules")).unwrap();
    let next = worker(&fixture, "bg_shelf_crash_to");
    hydrate_worker(&fixture, &next);
    assert!(install_trace(&next).is_some());
    sweep(&containers(&shelf), now_ms());
    assert_eq!(Shelf::lock(shelf, true).unwrap().entries().count(), 0);
}

#[test]
fn concurrent_workers_take_distinct_complete_sets() {
    let fixture = without_primary_modules(fixture());
    let first = worker(&fixture, "bg_shelf_parallel_from_a");
    let second = worker(&fixture, "bg_shelf_parallel_from_b");
    hydrate_worker(&fixture, &first);
    hydrate_worker(&fixture, &second);
    let shelf = put(&fixture, &first);
    put(&fixture, &second);
    let first = worker(&fixture, "bg_shelf_parallel_to_a");
    let second = worker(&fixture, "bg_shelf_parallel_to_b");
    let gate = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        for destination in [&first, &second] {
            let fixture = &fixture;
            let gate = &gate;
            scope.spawn(move || {
                gate.wait();
                let expected = hydrate_worker(fixture, destination);
                assert!(install_trace(destination).is_none());
                assert!(installed_receipt(path(destination), &expected).is_some());
                assert_eq!(
                    fs::read(path(destination).join("node_modules/pkg/index.js")).unwrap(),
                    b"package"
                );
            });
        }
    });
    assert_ne!(
        file_identity(&path(&first).join("node_modules")).unwrap(),
        file_identity(&path(&second).join("node_modules")).unwrap()
    );
    assert!(Shelf::lock(shelf, true).unwrap().sets().is_empty());
}

#[test]
fn kept_checkout_prepares_invalid_package_root_before_removing_it() {
    let fixture = without_primary_modules(fixture());
    let from = worker(&fixture, "bg_shelf_kept_invalid");
    hydrate_worker(&fixture, &from);
    fs::create_dir(path(&from).join("node_modules/unrecorded")).unwrap();
    FREE.set(Some(MIN_FREE_BYTES));
    let _tool = test_tool(path(&from), &fixture.tool);
    thread_local! { static VISITED: Cell<bool> = const { Cell::new(false) }; }
    worktree::removal::PREPARE_ENTRY.set(Some(|entry| {
        if entry.ends_with("node_modules/unrecorded") {
            VISITED.set(true);
        }
        Ok(())
    }));
    let kept = worktree::KeptCheckout::observe(&from).with_package_sets(&fixture.config);
    let _teardown = worktree::begin_worktree_teardown(&from.path)
        .unwrap()
        .unwrap();
    let result = worktree::remove_kept_worktree_after_teardown(&kept, false);
    assert!(result.removed, "{:?}", result.error);
    assert!(VISITED.get());
    assert!(!path(&from).exists());
}

#[test]
fn kept_checkout_preparation_failure_leaves_registration_and_packages_in_place() {
    let fixture = without_primary_modules(fixture());
    let from = worker(&fixture, "bg_shelf_kept_prepare_fail");
    let expected = hydrate_worker(&fixture, &from);
    fs::create_dir(path(&from).join("not-packages")).unwrap();
    FREE.set(Some(MIN_FREE_BYTES));
    let _tool = test_tool(path(&from), &fixture.tool);
    worktree::removal::PREPARE_ENTRY.set(Some(|entry| {
        if entry.ends_with("not-packages") {
            Err(io::Error::other("fixture preparation refused"))
        } else {
            Ok(())
        }
    }));
    let kept = worktree::KeptCheckout::observe(&from).with_package_sets(&fixture.config);
    let _teardown = worktree::begin_worktree_teardown(&from.path)
        .unwrap()
        .unwrap();
    let result = worktree::remove_kept_worktree_after_teardown(&kept, false);
    assert!(!result.removed);
    assert!(result
        .error
        .unwrap()
        .contains("fixture preparation refused"));
    assert!(
        worktree::registered_worktree_for_path(&from.repo_root, &from.path)
            .unwrap()
            .is_some()
    );
    assert!(installed_receipt(path(&from), &expected).is_some());
}

fn absolute_directory_link(link: &Path, target: &Path) {
    #[cfg(unix)]
    std::os::unix::fs::symlink(target, link).unwrap();
    #[cfg(windows)]
    {
        // Put a real junction on the shelf as Windows package managers do. Don't use the
        // code that implements the rewrite for building its input fixture.
        // `mklink` takes a forward slash in a path for the start of a switch.
        let native = |path: &Path| {
            prefrontal_process::strip_windows_verbatim_prefix(path)
                .to_string_lossy()
                .replace('/', "\\")
        };
        let output = std::process::Command::new("cmd.exe")
            .args(["/d", "/c", "mklink", "/J"])
            .arg(native(link))
            .arg(native(target))
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[test]
fn absolute_package_and_workspace_links_follow_the_new_checkout() {
    let fixture = without_primary_modules(workspace_fixture());
    let first = worker(&fixture, "bg_package_links_from");
    hydrate_worker(&fixture, &first);
    let root = path(&first);
    let package = root.join("node_modules/.bun/pkg@1.0.0/node_modules/pkg");
    absolute_directory_link(&root.join("node_modules/absolute-pkg"), &package);
    absolute_directory_link(
        &root.join("node_modules/workspace-a"),
        &root.join("packages/a"),
    );
    record_fixture_install(&fixture, &first);
    FREE.set(Some(MIN_FREE_BYTES));
    let shelf = shelf_path(&fixture.primary, root).unwrap();
    let _tool = test_tool(root, &fixture.tool);
    let kept = worktree::KeptCheckout::observe(&first).with_package_sets(&fixture.config);
    let _teardown = worktree::begin_worktree_teardown(&first.path)
        .unwrap()
        .unwrap();
    let result = worktree::remove_kept_worktree_after_teardown(&kept, false);
    assert!(result.removed, "{:?}", result.error);
    // Both the package target AND the original checkout must be absent when taking it.
    assert!(!root.exists());
    assert!(only_set(&shelf).path.join("node_modules").is_dir());
    let next = worker(&fixture, "bg_package_links_to");
    hydrate_worker(&fixture, &next);
    assert!(install_trace(&next).is_none());
    assert_eq!(
        fs::read(path(&next).join("node_modules/absolute-pkg/index.js")).unwrap(),
        b"package"
    );
    assert_eq!(
        path(&next)
            .join("node_modules/workspace-a")
            .canonicalize()
            .unwrap(),
        path(&next).join("packages/a").canonicalize().unwrap()
    );
    assert!(Shelf::lock(shelf, true).unwrap().sets().is_empty());
}

#[test]
fn absolute_link_outside_the_old_checkout_is_not_handed_on() {
    let fixture = without_primary_modules(fixture());
    let from = worker(&fixture, "bg_shelf_external_link_from");
    hydrate_worker(&fixture, &from);
    let similarly_named = PathBuf::from(format!("{}-other", from.path));
    fs::create_dir(&similarly_named).unwrap();
    absolute_directory_link(&path(&from).join("node_modules/external"), &similarly_named);
    record_fixture_install(&fixture, &from);
    let shelf = put(&fixture, &from);
    let to = worker(&fixture, "bg_shelf_external_link_to");
    hydrate_worker(&fixture, &to);
    assert!(install_trace(&to).is_some());
    assert!(similarly_named.is_dir());
    assert!(Shelf::lock(shelf, true).unwrap().sets().is_empty());
}

#[test]
#[cfg(target_os = "macos")]
fn the_last_set_is_cloned_only_while_another_worker_is_preparing() {
    let fixture = without_primary_modules(fixture());
    let from = worker(&fixture, "bg_shelf_parallel_mac_from");
    hydrate_worker(&fixture, &from);
    let shelf = put(&fixture, &from);
    let set = only_set(&shelf);
    let source_id = file_identity(&set.path.join("node_modules")).unwrap();
    let first = worker(&fixture, "bg_shelf_parallel_mac_first");
    let second = worker(&fixture, "bg_shelf_parallel_mac_second");
    let preparing = Preparation::begin(&fixture.primary, path(&second), &fixture.config);
    hydrate_worker(&fixture, &first);
    assert!(install_trace(&first).is_none());
    assert_ne!(
        file_identity(&path(&first).join("node_modules")).unwrap(),
        source_id
    );
    assert_eq!(only_set(&shelf).path, set.path);
    drop(preparing);
    hydrate_worker(&fixture, &second);
    assert!(install_trace(&second).is_none());
    assert_eq!(
        file_identity(&path(&second).join("node_modules")).unwrap(),
        source_id
    );
    assert!(!set.path.exists());
}

fn other_manager_workspace(manager: &str, lockfile: &str, lock: &str, isolated: bool) {
    let fixture = without_primary_modules(fixture());
    fs::remove_file(fixture.primary.join("bun.lock")).unwrap();
    fs::write(fixture.primary.join(lockfile), lock).unwrap();
    fs::write(
        fixture.primary.join("package.json"),
        format!(
            r#"{{"private":true,"packageManager":"{manager}@1.4.2","workspaces":["packages/*"]}}"#
        ),
    )
    .unwrap();
    fs::create_dir_all(fixture.primary.join("packages/member")).unwrap();
    fs::write(
        fixture.primary.join("packages/member/package.json"),
        r#"{"name":"member","dependencies":{"pkg":"1.0.0"}}"#,
    )
    .unwrap();
    if manager == "pnpm" {
        fs::write(
            fixture.primary.join("pnpm-workspace.yaml"),
            "packages:\n  - packages/*\n",
        )
        .unwrap();
    } else if manager == "bun" {
        fs::write(
            fixture.primary.join("bunfig.toml"),
            "[install]\nlinker = \"hoisted\"\n",
        )
        .unwrap();
    }
    worktree::git(&fixture.primary.to_string_lossy(), &["add", "-A"]).unwrap();
    worktree::git(
        &fixture.primary.to_string_lossy(),
        &["commit", "-qm", "manager inputs"],
    )
    .unwrap();
    let store = if isolated {
        "mkdir -p node_modules/.pnpm/pkg@1.0.0\n"
    } else {
        ""
    };
    fs::write(tool_script(&fixture.tool), format!("#!/bin/sh\nif test \"$1\" = --version; then echo 1.4.2; exit 0; fi\nprintf '%s\\n' \"$*\" >> \"$(git rev-parse --absolute-git-dir)/node-install-trace\"\n{store}mkdir -p node_modules/pkg packages/member/node_modules/pkg\nprintf main > node_modules/pkg/index.js\nprintf member > packages/member/node_modules/pkg/index.js\n")).unwrap();
    let from = worker(&fixture, "bg_shelf_manager_from");
    let expected = hydrate_worker(&fixture, &from);
    let shelf = put(&fixture, &from);
    let to = worker(&fixture, "bg_shelf_manager_to");
    assert_eq!(hydrate_worker(&fixture, &to), expected);
    assert!(install_trace(&to).is_none());
    assert_eq!(
        fs::read(path(&to).join("packages/member/node_modules/pkg/index.js")).unwrap(),
        b"member"
    );
    assert!(installed_receipt(path(&to), &expected).is_some());
    assert!(Shelf::lock(shelf, true).unwrap().sets().is_empty());
}

#[test]
fn bun_hoisted_workspace_sets_move() {
    other_manager_workspace(
        "bun",
        "bun.lock",
        r#"{"lockfileVersion":1,"workspaces":{},"packages":{}}"#,
        false,
    );
}

#[test]
fn npm_workspace_sets_move() {
    other_manager_workspace(
        "npm",
        "package-lock.json",
        r#"{"lockfileVersion":3,"packages":{}}"#,
        false,
    );
}

#[test]
fn pnpm_isolated_workspace_sets_move() {
    other_manager_workspace(
        "pnpm",
        "pnpm-lock.yaml",
        "lockfileVersion: '9.0'\npackages:\n  pkg@1.0.0: {}\nsnapshots:\n  pkg@1.0.0: {}\n",
        true,
    );
}
