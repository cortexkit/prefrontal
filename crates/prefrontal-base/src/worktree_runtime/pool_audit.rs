use std::{collections::HashSet, path::Path};

use crate::projects_consumer::ExecutionBinding;

pub fn audit_artifacts(
    repo: &str,
    binding: Option<&ExecutionBinding>,
    prefix: &Path,
    live: &HashSet<String>,
    live_paths: &HashSet<String>,
    manager_paths: &HashSet<String>,
) -> Result<(usize, Vec<String>), String> {
    if binding.is_some_and(|binding| {
        !crate::task_lifecycle::launch_admission::read_checkout_identity(repo).is_ok_and(
            |(common, incarnation)| {
                common == binding.common_dir && incarnation == binding.incarnation
            },
        )
    }) {
        return Err("checkout identity changed before audit".into());
    }
    let mut remaining_orphan_directories = 0;
    for path in crate::worktree::list_pool_directories(prefix) {
        let path_string = path.to_string_lossy();
        if live_paths.contains(path_string.as_ref()) || manager_paths.contains(path_string.as_ref())
        {
            continue;
        }
        // The janitor owns directory removal. The audit only counts its failures.
        if crate::worktree::orphan_pool::failed_removal(&path) {
            remaining_orphan_directories += 1;
        }
    }
    let branches = crate::worktree::list_pool_branches(repo).map_err(|error| error.to_string())?;
    let failed_branches = branches
        .into_iter()
        .filter(|branch| {
            !live.contains(branch) && crate::worktree::delete_pool_branch(repo, branch).is_err()
        })
        .collect();
    Ok((remaining_orphan_directories, failed_branches))
}
