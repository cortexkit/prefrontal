use super::RegisteredWorktree;
use crate::internal_docs::{inspect_child, open_directory, open_root};
use prefrontal_core::stored_path::resolve_stored_path;
use std::fs::File;
use std::io::Read;
use std::path::Path;

/// Check membership without starting Git in a proposed checkout or trusting
/// its `.git` pointer alone. The registered primary must point back to it.
pub fn is_linked_worktree_of(primary: &Path, checkout: &Path) -> bool {
    registration(primary, checkout).is_some()
}

/// Read the registration Git uses. Leave branch identity to the caller's Git
/// fallback when HEAD is unrecognized or only a placeholder.
pub(super) fn lookup(repo_root: &Path, worktree_path: &Path) -> Option<RegisteredWorktree> {
    let (checkout, admin) = registration(repo_root, worktree_path)?;
    let head = read_record(&admin, "HEAD")?;
    let head = head.trim();
    let (branch, detached) = match head.strip_prefix("ref:") {
        Some(reference) if reference.trim() == "refs/heads/.invalid" => return None,
        Some(reference) => {
            let reference = reference.trim();
            let branch = reference.strip_prefix("refs/heads/").unwrap_or(reference);
            (Some(branch.to_string()), false)
        }
        None if head.len() >= 40 && head.bytes().all(|byte| byte.is_ascii_hexdigit()) => {
            (None, true)
        }
        None => return None,
    };
    Some(RegisteredWorktree {
        path: checkout,
        branch,
        detached,
    })
}

pub(super) fn registration(
    repo_root: &Path,
    worktree_path: &Path,
) -> Option<(std::path::PathBuf, File)> {
    if ["GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE"]
        .iter()
        .any(|key| std::env::var_os(key).is_some())
    {
        return None;
    }
    let repo = resolve_stored_path(repo_root).canonicalize().ok()?;
    let common = if repo.join(".git").is_dir() {
        repo.join(".git").canonicalize().ok()?
    } else if repo.join("HEAD").is_file() && repo.join("objects").is_dir() {
        repo
    } else {
        return None;
    };
    let worktrees = common.join("worktrees");
    let worktrees_dir = open_root(&worktrees).ok()?;

    let checkout = resolve_stored_path(worktree_path).canonicalize().ok()?;
    let checkout_dir = open_root(&checkout).ok()?;
    let pointer = read_record(&checkout_dir, ".git")?;
    let admin = checkout
        .join(pointer.strip_prefix("gitdir:")?.trim())
        .canonicalize()
        .ok()?;
    if admin.parent() != Some(worktrees.as_path()) {
        return None;
    }
    let admin_dir = open_directory(&worktrees_dir, admin.file_name()?).ok()?;
    // Relative `gitdir` entries are relative to the administrative directory.
    let back = read_record(&admin_dir, "gitdir")?;
    if admin.join(back.trim()).canonicalize().ok()? != checkout.join(".git") {
        return None;
    }
    Some((checkout, admin_dir))
}

pub(super) fn read_record(directory: &File, name: &str) -> Option<String> {
    const LIMIT: u64 = 4096;
    let file = inspect_child(directory, name.as_ref()).ok()?;
    let metadata = file.metadata().ok()?;
    if !metadata.is_file() || metadata.len() > LIMIT {
        return None;
    }
    let mut text = String::new();
    file.take(LIMIT + 1).read_to_string(&mut text).ok()?;
    (text.len() as u64 <= LIMIT).then_some(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn registration_reads_a_regular_git_pointer_but_refuses_a_symlink() {
        let scratch = prefrontal_test_support::ScratchDir::new("worktree-registration");
        let root = scratch.path().canonicalize().unwrap();
        let repo = root.join("repo");
        let checkout = root.join("checkout");
        let worktrees = repo.join(".git").join("worktrees");
        let admin = worktrees.join("checkout");
        fs::create_dir_all(&admin).unwrap();
        fs::create_dir(&checkout).unwrap();
        let pointer = checkout.join(".git");
        fs::write(&pointer, format!("gitdir: {}\n", admin.display())).unwrap();
        fs::write(admin.join("gitdir"), format!("{}\n", pointer.display())).unwrap();
        assert!(is_linked_worktree_of(&repo, &checkout));

        let moved = checkout.join("git-pointer");
        fs::rename(&pointer, &moved).unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&moved, &pointer).unwrap();
        #[cfg(windows)]
        if let Err(error) = std::os::windows::fs::symlink_file(&moved, &pointer) {
            use windows_sys::Win32::Foundation::{ERROR_ACCESS_DENIED, ERROR_PRIVILEGE_NOT_HELD};
            assert!(matches!(
                error.raw_os_error().map(|code| code as u32),
                Some(ERROR_ACCESS_DENIED | ERROR_PRIVILEGE_NOT_HELD)
            ));
            // The real pointer was checked above; the link requires Windows symlink permission.
            return;
        }

        assert!(pointer.is_file());
        assert!(read_record(&open_root(&checkout).unwrap(), ".git").is_none());
        assert!(!is_linked_worktree_of(&repo, &checkout));
    }
}
