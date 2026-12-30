//! Reclaim rowless pool checkouts without guessing which repository owns them.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_store::AlfonsoCoreStore;

pub fn list_pool_directories(prefix: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(prefix)
        .ok()
        .into_iter()
        .flat_map(|entries| entries.filter_map(Result::ok))
        .filter_map(|entry| {
            let path = entry.path();
            (entry.file_type().ok()?.is_dir()
                && path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with("pool-")))
            .then_some(path)
        })
        .collect()
}

#[cfg(all(test, unix))]
pub(super) fn remove_pool_directory(
    repo_root: &str,
    path: &Path,
) -> Result<(), super::WorktreeError> {
    let _node_lease =
        super::node_hydration::invalidate_for_removal(path).map_err(super::WorktreeError::Io)?;
    let path_string = path.to_string_lossy();
    if super::git(
        repo_root,
        &[
            "worktree",
            "remove",
            "--force",
            &prefrontal_process::git_path_str(&path_string),
        ],
    )
    .is_err()
    {
        std::fs::remove_dir_all(path)
            .map_err(|error| super::WorktreeError::Io(error.to_string()))?;
    }
    let _ = super::git(repo_root, &["worktree", "prune"]);
    Ok(())
}

const INSPECTIONS_PER_PASS: usize = 8;

fn pool_branch(path: &Path) -> Option<String> {
    let id = path.file_name()?.to_str()?.strip_prefix("pool-")?;
    (!id.is_empty() && id.bytes().all(|ch| ch.is_ascii_digit()))
        .then(|| format!("alfonso/pool/{id}"))
}

pub fn sweep(
    store: &AlfonsoCoreStore,
    config: &super::WorktreesConfig,
    root: &Path,
    containers: &[(PathBuf, PathBuf)],
    now: i64,
) {
    let Ok(root) = root.canonicalize() else {
        return;
    };
    let (Ok(task_paths), Ok(pool_rows)) = (
        store.list_worktree_task_paths(),
        store.list_worktree_pool_slots(None),
    ) else {
        return;
    };
    let owned = task_paths
        .into_iter()
        .chain(pool_rows.into_iter().map(|slot| slot.path))
        .flat_map(|owned| {
            let path = PathBuf::from(owned);
            let _folder = crate::worktree::project_io::enter(&path);
            let physical = path.canonicalize().ok();
            std::iter::once(path).chain(physical)
        })
        .collect::<HashSet<_>>();
    let mut candidates = containers
        .iter()
        .filter(|(_, physical)| {
            physical.parent() == Some(root.as_path())
                && physical
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| {
                        name.len() == 16 && name.bytes().all(|ch| ch.is_ascii_hexdigit())
                    })
        })
        .flat_map(|(_, physical)| super::list_pool_directories(physical))
        .filter(|path| !owned.contains(path) && pool_branch(path).is_some())
        .collect::<Vec<_>>();
    candidates.sort_unstable();
    candidates.dedup();
    if candidates.is_empty() {
        return;
    }
    static CURSORS: OnceLock<Mutex<HashMap<PathBuf, PathBuf>>> = OnceLock::new();
    let mut cursors = prefrontal_core::held_memory::once("worktree.orphan_cursors", &CURSORS)
        .lock()
        .unwrap();
    let start = cursors.get(&root).map_or(0, |cursor| {
        candidates.partition_point(|path| path <= cursor)
    });
    let selected = candidates[start..]
        .iter()
        .chain(&candidates[..start])
        .take(INSPECTIONS_PER_PASS)
        .collect::<Vec<_>>();
    if cursors.len() >= 128 && !cursors.contains_key(&root) {
        cursors.clear();
    }
    cursors.insert(
        root.clone(),
        selected.last().expect("nonempty selection").to_path_buf(),
    );
    drop(cursors);
    for path in selected {
        reclaim(store, config, &root, path, now);
    }
}

fn reclaim(
    store: &AlfonsoCoreStore,
    config: &super::WorktreesConfig,
    root: &Path,
    path: &Path,
    now: i64,
) {
    let checkout_folder = crate::worktree::project_io::enter(path);
    let Some(branch) = pool_branch(path) else {
        return;
    };
    let Some(path_text) = path.to_str() else {
        return;
    };
    let Ok(worker) = crate::git_policy::worker::require(path) else {
        return;
    };
    let _git = crate::git_policy::worker::scope(Some(worker));
    if !std::fs::symlink_metadata(path.join(".git")).is_ok_and(|meta| meta.is_file()) {
        return;
    }
    let (Ok(common), Ok(primary)) = (
        super::discover_git_common_directory(path),
        super::primary_checkout(path_text),
    ) else {
        return;
    };
    drop(checkout_folder);
    let _folder = crate::worktree::project_io::enter(&primary);
    if path.parent() != Some(root.join(super::sha256_hex16(&primary)).as_path())
        || super::discover_git_common_directory(Path::new(&primary)).as_ref() != Ok(&common)
    {
        return;
    }
    if let Err(error) =
        remove_unowned_checkout(store, config, &primary, path, path_text, &branch, now)
    {
        log_removal_failure_once(path, &error);
    }
}

/// Claim a checkout for removal if it is only a pool slot that nobody has used: registered on the
/// slot's own branch, without a change or a file that preparation didn't put there, and without a
/// task, a process or more than `rows` pool rows that name it. The caller holds the returned
/// claim until the folder is gone. The error says what holds the checkout.
pub(super) fn claim_unused(
    store: &AlfonsoCoreStore,
    primary: &str,
    path_text: &str,
    branch: &str,
    rows: usize,
    now: i64,
) -> Result<(impl Sized, Option<super::node_hydration::RemovalLease>), &'static str> {
    let path = Path::new(path_text);
    let Ok(Some(teardown)) = super::begin_worktree_teardown(path_text) else {
        return Err("another removal holds it");
    };
    let Ok(lease) = super::node_hydration::lock_for_removal(path) else {
        return Err("its installed packages are in use");
    };
    if !store
        .worktree_reclaim_path_owners(path)
        .is_ok_and(|owners| owners.is_empty())
    {
        return Err("a task may own it");
    }
    if !store.list_worktree_pool_slots(None).is_ok_and(|recorded| {
        let naming = recorded.iter().filter(|row| {
            Path::new(&row.path) == path
                || Path::new(&row.path)
                    .canonicalize()
                    .is_ok_and(|recorded| recorded == path)
        });
        naming.count() <= rows
    }) {
        return Err("another pool slot may own it");
    }
    if crate::worktree::activity::skip_if_in_use(path, now)
        || !matches!(super::probe_worktree_bridge_alive(path_text), Ok(false))
        || !matches!(
            crate::worktree::checkout_processes::live_cargo_in_checkout(path),
            Ok(None)
        )
    {
        return Err("it may be in use");
    }
    let Some(tip) = super::branch_head_sha(primary, branch) else {
        return Err("the slot's own branch is gone");
    };
    let Ok(git) = super::pool_git_scope(primary, path_text, &tip) else {
        return Err("Git doesn't have it registered for this repository");
    };
    if !super::registered_worktree_on_branch_at(primary, path_text, branch, &tip) {
        return Err("it isn't on the slot's own branch");
    }
    if !super::read_worktree_dirty_status(path_text).is_some_and(|status| status.is_empty())
        || !matches!(
            super::classify_reclaim_dirty_status(path_text, primary),
            Ok(super::WorktreeDirtyClassification::Clean
                | super::WorktreeDirtyClassification::Droppings)
        )
    {
        return Err("it may hold changes");
    }
    Ok(((teardown, git), lease))
}

fn remove_unowned_checkout(
    store: &AlfonsoCoreStore,
    config: &super::WorktreesConfig,
    primary: &str,
    path: &Path,
    path_text: &str,
    branch: &str,
    now: i64,
) -> Result<(), String> {
    let Ok((_unused, lease)) = claim_unused(store, primary, path_text, branch, 0, now) else {
        return Ok(());
    };
    super::removal::park_before_git_removal(path, primary, config, lease.as_ref())?;
    // Git's non-forced removal provides the final dirty/locked-worktree check.
    let seal = crate::git_policy::worker::CheckoutSealCleanup::capture(path);
    super::git(
        primary,
        &[
            "worktree",
            "remove",
            "--",
            &prefrontal_process::git_path_str(path_text),
        ],
    )?;
    seal.forget();
    super::remove_hydration_manifest(path_text);
    if let Err(error) = super::delete_pool_branch(primary, branch) {
        log_removal_failure_once(path, &error.to_string());
    }
    Ok(())
}

fn failures() -> &'static Mutex<HashSet<PathBuf>> {
    static FAILURES: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();
    prefrontal_core::held_memory::once("worktree.failed_removals", &FAILURES)
}

pub fn failed_removal(path: &Path) -> bool {
    path.canonicalize()
        .is_ok_and(|physical| failures().lock().unwrap().contains(&physical))
}

fn log_removal_failure_once(path: &Path, error: &str) {
    if failures().lock().unwrap().insert(path.to_path_buf()) {
        eprintln!(
            "[{}] an unowned pool checkout couldn't be removed, so it stays in place path={}: {error}",
            prefrontal_core::MODULE_ID,
            path.display()
        );
    }
}
