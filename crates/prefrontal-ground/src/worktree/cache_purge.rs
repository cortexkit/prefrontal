#[cfg(any(test, feature = "test-support"))]
use super::run_reclaim_remove_hook_for_test;
use super::{
    build_output, filesystem_free_bytes, is_dependency_cache, is_git_ignored, node_hydration,
    package_sets, refuse_tracked_hydration_directory, shallow_nested_checkout,
    write_reclaim_marker_before_removal, TaskWorktree, WorktreeCachePurgeResult,
};
use std::path::{Path, PathBuf};

fn validate_cache(root: &Path, name: &str, path: &Path) -> Result<(), String> {
    // Refuse substitutions between selection and deletion, including symlinked ancestors.
    let mut current = root.to_path_buf();
    let safe = std::fs::symlink_metadata(&current)
        .is_ok_and(|metadata| metadata.is_dir() && !metadata.file_type().is_symlink())
        && Path::new(name).components().all(|component| {
            current.push(component);
            std::fs::symlink_metadata(&current).is_ok_and(|metadata| {
                (current == *path && metadata.file_type().is_symlink())
                    || (metadata.is_dir()
                        && !metadata.file_type().is_symlink()
                        && current.join(".git").symlink_metadata().is_err())
            })
        });
    if !safe || current != path {
        return Err(format!(
            "{}: cache path is not a real local directory",
            path.display()
        ));
    }
    refuse_tracked_hydration_directory(root, Path::new(name))?;
    let is_link =
        std::fs::symlink_metadata(path).is_ok_and(|metadata| metadata.file_type().is_symlink());
    if !is_link && !is_git_ignored(&root.to_string_lossy(), name).unwrap_or(false) {
        return Err(format!(
            "{}: cache is no longer ignored, or git could not answer",
            path.display()
        ));
    }
    if let Some(nested) = (!is_link).then(|| shallow_nested_checkout(path)).flatten() {
        return Err(format!(
            "{}: cache holds a nested checkout at {}",
            path.display(),
            nested.display()
        ));
    }
    Ok(())
}

fn mark_cache(root: &Path, name: &str) -> Result<(), String> {
    // A checkout-level marker would falsely say the delivery itself was reclaimed.
    let marker_subject = format!("{}.build-output-{}", root.display(), name.replace('/', "-"));
    write_reclaim_marker_before_removal(
        &marker_subject,
        None,
        None,
        "terminal_build_output_reclaim",
    )
}

pub(super) fn park_selected(
    worktree: &TaskWorktree,
    cache_directories: &[(String, PathBuf)],
) -> Vec<PathBuf> {
    if !cache_directories
        .iter()
        .any(|(name, _)| name == "node_modules")
    {
        return Vec::new();
    }
    let root = Path::new(&worktree.path);
    let Ok(Some(lease)) = node_hydration::lock_for_removal(root) else {
        return Vec::new();
    };
    let _qos = build_output::BackgroundQos::enter();
    package_sets::park(root, Path::new(&worktree.repo_root), &lease, |paths| {
        let selected = paths
            .iter()
            .map(|relative| {
                let destination = root.join(relative);
                cache_directories
                    .iter()
                    .find(|(name, path)| Path::new(name) == relative && *path == destination)
                    .ok_or("not all package roots were admitted for cache removal")
            })
            .collect::<Result<Vec<_>, _>>()?;
        for (name, path) in &selected {
            validate_cache(root, name, path)?;
            mark_cache(root, name)?;
        }
        for (name, _path) in selected {
            #[cfg(any(test, feature = "test-support"))]
            run_reclaim_remove_hook_for_test(&_path.to_string_lossy());
            refuse_tracked_hydration_directory(root, Path::new(name))?;
        }
        Ok(())
    })
}

/// Delete only cache roots selected before the terminal-state compare-and-swap. Symlinks are removed as
/// links by `remove_dir_all`; they are never followed into shared package-store directories. Byte
/// reporting uses two volume free-space queries per root, not a separate traversal of its files.
/// The delta is approximate (other processes can allocate/free blocks), and zero if unavailable.
pub fn purge_terminal_worktree_caches(
    cache_directories: &[(String, PathBuf)],
) -> WorktreeCachePurgeResult {
    let mut result = WorktreeCachePurgeResult::default();
    for (name, path) in cache_directories {
        let Some(root) = path.ancestors().nth(Path::new(name).components().count()) else {
            continue;
        };
        if let Err(error) = validate_cache(root, name, path) {
            result.errors.push(error);
            continue;
        }
        let node_lease = if is_dependency_cache(name) {
            match node_hydration::lock_for_removal(root) {
                Ok(lease) => lease,
                Err(error) => {
                    result.retry = true;
                    result.errors.push(error);
                    continue;
                }
            }
        } else {
            None
        };
        if let Err(error) = mark_cache(root, name) {
            result.errors.push(error);
            continue;
        }
        let _qos = build_output::BackgroundQos::enter();
        #[cfg(any(test, feature = "test-support"))]
        run_reclaim_remove_hook_for_test(&path.to_string_lossy());
        if let Err(error) = refuse_tracked_hydration_directory(root, Path::new(name)) {
            result.errors.push(error);
            continue;
        }
        if let Some(lease) = &node_lease {
            if let Err(error) = lease.invalidate_receipt() {
                result.retry = true;
                result.errors.push(error);
                continue;
            }
        }
        let before = filesystem_free_bytes(root);
        match build_output::remove(root, path) {
            Ok(true) => {
                let bytes = before
                    .zip(filesystem_free_bytes(root))
                    .map_or(0, |(before, after)| after.saturating_sub(before));
                result.bytes_reclaimed = result.bytes_reclaimed.saturating_add(bytes);
                result.deletions.push((name.clone(), bytes));
            }
            Ok(false) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
                // The cache stays on disk and the other caches are still purged; name the
                // command that lets a later pass delete it.
                result.errors.push(format!(
                    "{}: cache deletion failed: {error}; fix: chmod -R u+rwX '{}'",
                    path.display(),
                    path.to_string_lossy().replace('\'', "'\\''")
                ))
            }
            Err(error) => result.errors.push(format!(
                "{}: cache deletion failed: {error}",
                path.display()
            )),
        }
    }
    result
}
