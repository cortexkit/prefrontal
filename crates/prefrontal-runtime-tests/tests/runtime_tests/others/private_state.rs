#[cfg(unix)]
use crate::private_state::create_private_dir;
#[cfg(unix)]
use crate::private_state::write_private_file;
use std::fs;
#[cfg(unix)]
use std::path::Path;
use std::path::PathBuf;

fn fresh_scratch() -> PathBuf {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let root = prefrontal_core_store::scratch_root().join(format!(
        "private-state-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    fs::create_dir(&root).expect("create test scratch root");
    root
}

#[cfg(unix)]
fn assert_owner_only_tree(root: &Path, skip_subtree: Option<&Path>) {
    use std::os::unix::fs::PermissionsExt;

    let mut pending = vec![root.to_path_buf()];
    while let Some(path) = pending.pop() {
        if skip_subtree.is_some_and(|skip| path == skip) {
            continue;
        }
        let metadata = fs::symlink_metadata(&path).expect("stat state path");
        let mode = metadata.permissions().mode() & 0o777;
        if metadata.is_dir() {
            assert_eq!(
                mode,
                0o700,
                "directory is not owner-only: {}",
                path.display()
            );
            pending.extend(
                fs::read_dir(&path)
                    .expect("list state directory")
                    .map(|entry| entry.unwrap().path()),
            );
        } else {
            assert_eq!(
                mode & 0o077,
                0,
                "file is accessible to another uid: {}",
                path.display()
            );
            if matches!(
                path.file_name().and_then(|name| name.to_str()),
                Some("rustc-lowprio-direct" | "prefrontal-build-slot")
            ) {
                assert_eq!(mode, 0o700, "private build wrapper must remain executable");
            } else {
                assert_eq!(
                    mode,
                    0o600,
                    "state files should be 0600: {}",
                    path.display()
                );
            }
        }
    }
}

// Checks owner-only Unix permission bits on runtime state.
#[cfg(unix)]
#[test]
fn core_state_creators_keep_every_scratch_path_owner_only() {
    use std::os::unix::fs::PermissionsExt;

    let root = fresh_scratch();

    let modules = root.join("cortexkit");
    let core = modules.join(prefrontal_core::MODULE_ID);
    create_private_dir(&core).expect("create core data root");
    write_private_file(&core.join("health-sentinel-state.json"), b"{}\n")
        .expect("write sentinel state");
    crate::boot_breaker::BootAttempt::begin(
        crate::boot_breaker::ledger_path_for_store(&core.join("store.db")),
        1,
    );
    let descriptor = prefrontal_core_store::dev_descriptor(
        "private-state-test",
        core.join("store.db").to_string_lossy(),
    );
    let store = prefrontal_core_store::open_migrated_for_tests(&descriptor)
        .expect("open core state database under scratch root");

    let answers = core.join("sidekick-answers");
    let answer = "r".repeat(crate::sidekick::SIDEKICK_MAX_INLINE_TOKENS * 4 + 4);
    crate::manager_runtime::sidekick_detach::inline_or_saved_answer("research", &answer, &answers);

    let artifacts = core.join("artifacts");
    crate::artifacts_v2::create_staging_file(&artifacts, "artifact_01")
        .expect("create staged artifact");
    crate::artifacts_v2::publish_inline(&artifacts, b"private artifact bytes")
        .expect("publish content-addressed artifact");

    let build_slots = core.join("build-slots");
    crate::build_budget::install_at(&build_slots, 1).expect("install private build slot");

    let worktrees = modules.join("alfonso").join("worktrees");
    let container = crate::worktree::private_worktree_container(&worktrees, "project-hash")
        .expect("create private worktree container");
    let checkout = container.join("worker-checkout");
    fs::create_dir(&checkout).expect("create ordinary checkout");
    fs::write(checkout.join("source.txt"), b"normal worker file")
        .expect("write ordinary checkout file");

    assert_owner_only_tree(&core, None);
    assert_owner_only_tree(&worktrees, Some(&checkout));
    assert_owner_only_tree(&container, Some(&checkout));
    drop(store);

    assert_eq!(
        fs::metadata(&checkout).unwrap().permissions().mode() & 0o700,
        0o755 & 0o700,
        "the container is private, but normal checkout permissions stay unchanged"
    );
    let _ = fs::remove_dir_all(root);
}
