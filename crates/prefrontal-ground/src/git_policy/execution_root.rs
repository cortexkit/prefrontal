//! Where a bound checkout lives on disk, and whether Git still agrees with the identity it was admitted under.

use crate::project_root_guard::root_paths_equal;
use crate::projects_consumer::ExecutionBinding;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BindingRefusal {
    pub code: &'static str,
    pub message: String,
}

impl BindingRefusal {
    pub fn new(code: &'static str) -> Self {
        Self {
            code,
            message: code.into(),
        }
    }
}

impl From<BindingRefusal> for crate::op_error::ManagerOpError {
    fn from(value: BindingRefusal) -> Self {
        Self {
            code: value.code,
            message: value.message,
        }
    }
}

pub fn refusal(code: &str, root: &str, binding: &str, approval: &str) -> String {
    format!("{code}: root {root}; binding={binding}; approval={approval}. Run `ck projects approve {root}`; if project identity is unavailable, retry after Entorhinal recovers.")
}

/// The folder belongs to a project other than `expected`. Approving it can't
/// put it into `expected`, so this refusal must not send the reader to
/// `ck projects approve`.
pub fn foreign_root_refusal(root: &str, owner: &str, expected: &str) -> String {
    format!("root_not_in_project: root {root}; binding=foreign; owner={owner}; expected={expected}. This folder belongs to another project, so approving it doesn't help. Choose a folder of the expected project; for work in this folder, ask the Fonso of the project that owns it.")
}

pub fn binding_container(
    config: &crate::worktree::WorktreesConfig,
    binding: &ExecutionBinding,
) -> PathBuf {
    use sha2::{Digest, Sha256};
    let base = match config.root.as_deref() {
        None | Some("auto") => crate::worktree::default_worktree_root(),
        Some(path) if Path::new(path).is_absolute() => PathBuf::from(path),
        Some(path) => Path::new(&binding.root).join(path),
    };
    let fingerprint = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(binding).expect("binding serializes"))
    );
    base.join(crate::worktree::sha256_hex16(&binding.root))
        .join(fingerprint)
}

pub fn verify_git_identity(source: &str, binding: &ExecutionBinding) -> Result<(), String> {
    let mut command = crate::git_policy::operation_command(
        Path::new(source),
        "git".as_ref(),
        "rev-parse".as_ref(),
    )?;
    command.args([
        "rev-parse",
        "--path-format=absolute",
        "--show-toplevel",
        "--git-common-dir",
    ]);
    let output = crate::call_keepalive::blocking::output(command).map_err(|e| e.to_string())?;
    let text = String::from_utf8_lossy(&output.stdout);
    let mut lines = text.lines();
    if !output.status.success()
        || !lines
            .next()
            .is_some_and(|top| root_paths_equal(top, source))
        || !lines
            .next()
            .is_some_and(|common| root_paths_equal(common, &binding.common_dir))
    {
        return Err(refusal(
            "root_replaced",
            source,
            "Git disagrees with admitted identity",
            "approved",
        ));
    }
    Ok(())
}

pub fn same_identity(left: &ExecutionBinding, right: &ExecutionBinding) -> bool {
    let ExecutionBinding {
        project_id,
        root,
        incarnation,
        registration_epoch,
        common_dir,
    } = left;
    project_id == &right.project_id
        && root_paths_equal(root, &right.root)
        && incarnation == &right.incarnation
        && registration_epoch == &right.registration_epoch
        && root_paths_equal(common_dir, &right.common_dir)
}
