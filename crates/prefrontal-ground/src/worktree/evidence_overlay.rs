use std::path::{Path, PathBuf};

#[cfg(any(test, feature = "test-support"))]
use super::EVIDENCE_WORKTREE_FAILURE;
use super::{
    ensure_sibling_links, evidence_worktree_record, git, git_commands,
    maybe_write_worktree_cargo_config, validate_existing_evidence_worktree,
    with_evidence_worktree_lock, WorktreeError, WorktreesConfig,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvidenceWorktree {
    pub path: String,
    pub repo_root: String,
    pub head_sha: String,
}

impl EvidenceWorktree {
    /// Keep overlay completion with the Git registration, outside the evidence tree.
    pub fn include_overlay_marker_path(&self) -> Result<PathBuf, String> {
        let admin = git(&self.path, &["rev-parse", "--absolute-git-dir"])?;
        Ok(Path::new(&admin).join("prefrontal-evidence-includes-complete"))
    }
}

/// Materialize a detached, branchless checkout for evidence reads at one durable SHA.
pub fn materialize_evidence_worktree(
    config: &WorktreesConfig,
    consult_id: &str,
    parent_directory: &str,
    evidence_head_sha: &str,
) -> Result<EvidenceWorktree, WorktreeError> {
    with_materialized_evidence_worktree(
        config,
        consult_id,
        parent_directory,
        evidence_head_sha,
        std::convert::identity,
    )
}

/// Resolve the pinned checkout once, then validate or create it under its path
/// lock. Finish the include overlay under the same lock so no reader sees a
/// partially populated checkout.
pub fn with_materialized_evidence_worktree<T>(
    config: &WorktreesConfig,
    consult_id: &str,
    parent_directory: &str,
    evidence_head_sha: &str,
    use_checkout: impl FnOnce(EvidenceWorktree) -> T,
) -> Result<T, WorktreeError> {
    let worktree =
        evidence_worktree_record(config, consult_id, parent_directory, evidence_head_sha)?;
    let path = worktree.path.clone();
    with_evidence_worktree_lock(&path, || {
        #[cfg(any(test, feature = "test-support"))]
        if let Some((failed_consult_id, message)) = EVIDENCE_WORKTREE_FAILURE
            .lock()
            .expect("evidence worktree failure hook poisoned")
            .clone()
        {
            if failed_consult_id == consult_id {
                return Err(WorktreeError::Io(message));
            }
        }

        let parent = Path::new(&path).parent();
        if !Path::new(&path).try_exists().map_err(|error| {
            WorktreeError::Io(format!("cannot inspect evidence worktree path: {error}"))
        })? {
            if let Some(parent) = parent {
                std::fs::create_dir_all(parent)
                    .map_err(|error| WorktreeError::Io(error.to_string()))?;
                maybe_write_worktree_cargo_config(&worktree.repo_root, parent);
            }
            let _ = super::removal::forget_missing_checkout(&worktree.repo_root, &path);
            git_commands::add(
                &worktree.repo_root,
                &path,
                &["--detach"],
                &worktree.head_sha,
            )?;
        }
        validate_existing_evidence_worktree(&worktree)
            .map_err(WorktreeError::InvalidExistingPath)?;
        #[cfg(target_os = "macos")]
        super::evidence_backup::request_exclusion(&path);
        if let Some(parent) = parent {
            ensure_sibling_links(&worktree.repo_root, parent);
        }
        Ok(use_checkout(worktree))
    })
}
