use std::{
    fs,
    io::{self, Read, Write},
    path::{Component, Path},
};

use prefrontal_base::{
    disk_truth,
    worktree::{default_worktree_root, WorktreesConfig},
};
use prefrontal_core_store::{folder_change::CheckoutRepair, AlfonsoCoreStore};

use crate::ManagerRuntime;

pub(super) async fn repair_due(
    manager: &ManagerRuntime,
    store: &AlfonsoCoreStore,
    now: i64,
) -> Result<(), String> {
    let repairs = store
        .due_folder_checkout_repairs(now)
        .map_err(|error| error.to_string())?;
    if repairs.is_empty() {
        return Ok(());
    }
    let config = manager
        .core_ctx
        .worktrees
        .lock()
        .expect("worktrees poisoned")
        .clone();
    let outcomes = tokio::task::spawn_blocking(move || {
        repairs
            .into_iter()
            .map(|repair| {
                let result = repair_pointer(&config, &repair);
                (repair, result)
            })
            .collect::<Vec<_>>()
    })
    .await
    .map_err(|error| error.to_string())?;
    for (repair, result) in outcomes {
        let trouble = super::Trouble::Checkout {
            task: &repair.task_id,
            path: &repair.path,
        };
        let retry = if let Err(error) = result {
            tracing::debug!(task_id = %repair.task_id, %error, "project folder checkout pointer remains unverified");
            if let Some(row) = store
                .folder_change(repair.change_id)
                .map_err(|error| error.to_string())?
            {
                super::tell(store, &row, trouble)?;
            }
            Some(now.saturating_add(60_000))
        } else {
            super::over(store, repair.change_id, trouble)?;
            None
        };
        store
            .finish_folder_checkout_repair(repair.change_id, &repair.task_id, retry)
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

fn unproved() -> io::Error {
    io::Error::other("recorded checkout ownership or Git binding could not be verified")
}

fn read_small_file(path: &Path) -> io::Result<String> {
    if !fs::symlink_metadata(path)?.is_file() {
        return Err(unproved());
    }
    let mut value = String::new();
    fs::File::open(path)?
        .take(8193)
        .read_to_string(&mut value)?;
    if value.len() > 8192 {
        return Err(unproved());
    }
    Ok(value)
}

fn repair_pointer(config: &WorktreesConfig, repair: &CheckoutRepair) -> io::Result<()> {
    let path = Path::new(&repair.path);
    let root = config
        .root
        .as_ref()
        .map(std::path::PathBuf::from)
        .unwrap_or_else(default_worktree_root);
    let relative = path.strip_prefix(&root).map_err(|_| unproved())?;
    let mut checked = root.clone();
    for part in relative.components() {
        if !matches!(part, Component::Normal(_)) {
            return Err(unproved());
        }
        checked.push(part);
        if !fs::symlink_metadata(&checked)?.is_dir() {
            return Err(unproved());
        }
    }
    let nested = config
        .reclaim_nested_containers
        .iter()
        .map(std::path::PathBuf::from)
        .collect::<Vec<_>>();
    disk_truth::recorded_checkout_container(&root, &nested, &repair.task_id, path, false)
        .map_err(|_| unproved())?;
    let id = Path::new(repair.git_admin_id.as_deref().ok_or_else(unproved)?);
    let mut components = id.components();
    if !matches!(components.next(), Some(Component::Normal(_))) || components.next().is_some() {
        return Err(unproved());
    }
    let common = Path::new(&repair.to_common);
    if !fs::symlink_metadata(common)?.is_dir()
        || read_small_file(&common.join("cortexkit-root-incarnation"))?.trim() != repair.incarnation
    {
        return Err(unproved());
    }
    let worktrees = common.join("worktrees");
    let next = worktrees.join(id);
    if !fs::symlink_metadata(worktrees)?.is_dir() || !fs::symlink_metadata(&next)?.is_dir() {
        return Err(unproved());
    }
    let previous = Path::new(&repair.from_common).join("worktrees").join(id);
    let pointer = path.join(".git");
    if Path::new(read_small_file(&next.join("gitdir"))?.trim()) != pointer {
        return Err(unproved());
    }
    let original = read_small_file(&pointer)?;
    let named = Path::new(
        original
            .trim()
            .strip_prefix("gitdir: ")
            .ok_or_else(unproved)?,
    );
    if named == next {
        return Ok(());
    }
    if named != previous {
        return Err(unproved());
    }
    let mut temp = tempfile::NamedTempFile::new_in(path)?;
    writeln!(temp, "gitdir: {}", next.to_str().ok_or_else(unproved)?)?;
    temp.as_file().sync_all()?;
    if read_small_file(&pointer)? != original {
        return Err(unproved());
    }
    temp.persist(&pointer)?;
    fs::File::open(path)?.sync_all()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewrites_only_a_checkout_with_the_recorded_git_backlink() {
        let scratch = prefrontal_core_store::ScratchDir::new("folder-follow-pointer");
        let scratch = scratch.path().canonicalize().unwrap();
        let root = scratch.join("checkouts");
        let checkout = root.join("bg_orchard");
        let old = scratch.join("old/.git");
        let new = scratch.join("new/.git");
        let new_admin = new.join("worktrees/bg_orchard");
        fs::create_dir_all(&checkout).unwrap();
        fs::create_dir_all(&new_admin).unwrap();
        fs::write(new.join("cortexkit-root-incarnation"), "same-repo\n").unwrap();
        let pointer = checkout.join(".git");
        let old_pointer = format!("gitdir: {}\n", old.join("worktrees/bg_orchard").display());
        fs::write(&pointer, &old_pointer).unwrap();
        let config = WorktreesConfig {
            root: Some(root.display().to_string()),
            ..Default::default()
        };
        let repair = CheckoutRepair {
            change_id: 1,
            task_id: "bg_orchard".into(),
            path: checkout.display().to_string(),
            git_admin_id: Some("bg_orchard".into()),
            from_common: old.display().to_string(),
            to_common: new.display().to_string(),
            incarnation: "same-repo".into(),
        };
        fs::write(new_admin.join("gitdir"), "someone-elses-checkout/.git\n").unwrap();
        assert!(repair_pointer(&config, &repair).is_err());
        assert_eq!(fs::read_to_string(&pointer).unwrap(), old_pointer);
        fs::write(new_admin.join("gitdir"), format!("{}\n", pointer.display())).unwrap();
        repair_pointer(&config, &repair).unwrap();
        repair_pointer(&config, &repair).unwrap();
        assert_eq!(
            fs::read_to_string(&pointer).unwrap(),
            format!("gitdir: {}\n", new_admin.display())
        );
    }
}
