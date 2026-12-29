use std::path::{Path, PathBuf};

#[cfg(any(test, feature = "test-support"))]
use super::EVIDENCE_WORKTREE_FAILURE;
use super::{
    ensure_sibling_links, git, git_commands, maybe_write_worktree_cargo_config,
    remove_task_worktree, resolve_task_base_sha, resolve_worktree_root, sha256_hex16, slugify,
    validate_existing_evidence_worktree, with_evidence_worktree_lock, TaskWorktree, WorktreeError,
    WorktreeRemovalResult, WorktreesConfig,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvidenceWorktree {
    pub path: String,
    pub repo_root: String,
    pub head_sha: String,
}

fn evidence_worktree_record(
    config: &WorktreesConfig,
    consult_id: &str,
    parent_directory: &str,
    evidence_head_sha: &str,
) -> Result<EvidenceWorktree, WorktreeError> {
    let repo_root =
        git(parent_directory, &["rev-parse", "--show-toplevel"]).map_err(WorktreeError::Git)?;
    let head_sha = resolve_task_base_sha(&repo_root, Some(evidence_head_sha))?;
    evidence_worktree_at(config, consult_id, &repo_root, &head_sha)
}

fn evidence_worktree_at(
    config: &WorktreesConfig,
    consult_id: &str,
    repo_root: &str,
    head_sha: &str,
) -> Result<EvidenceWorktree, WorktreeError> {
    let root = resolve_worktree_root(&config.root, repo_root)?;
    let repo_key = sha256_hex16(repo_root);
    let snapshot_key = sha256_hex16(&format!("{consult_id}:{head_sha}"));
    let path = root
        .join(repo_key)
        .join(format!("evidence-{}-{snapshot_key}", slugify(consult_id)));
    Ok(EvidenceWorktree {
        path: path.to_string_lossy().into_owned(),
        repo_root: repo_root.to_owned(),
        head_sha: head_sha.to_owned(),
    })
}

pub fn evidence_worktree_path(
    config: &WorktreesConfig,
    consult_id: &str,
    parent_directory: &str,
    evidence_head_sha: &str,
) -> Result<String, WorktreeError> {
    evidence_worktree_record(config, consult_id, parent_directory, evidence_head_sha)
        .map(|worktree| worktree.path)
}

/// The panel and source paths share one repository and commit lookup. Only existing
/// checkouts need further Git calls for removal.
pub fn reclaim_consult_evidence_worktrees(
    config: &WorktreesConfig,
    consult_id: &str,
    parent_directory: &str,
    evidence_head_sha: &str,
    keep_panel_overlay: bool,
) -> Result<Vec<WorktreeRemovalResult>, WorktreeError> {
    let panel = evidence_worktree_record(config, consult_id, parent_directory, evidence_head_sha)?;
    let source = evidence_worktree_at(
        config,
        &format!("source-{consult_id}"),
        &panel.repo_root,
        &panel.head_sha,
    )?;
    Ok([Some(source), (!keep_panel_overlay).then_some(panel)]
        .into_iter()
        .flatten()
        .filter(|worktree| Path::new(&worktree.path).exists())
        .map(|worktree| {
            remove_task_worktree(
                &TaskWorktree::new(
                    worktree.path,
                    format!("detached@{}", &worktree.head_sha[..12]),
                    worktree.head_sha,
                    worktree.repo_root,
                    false,
                    false,
                    Vec::new(),
                ),
                false,
            )
        })
        .collect())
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
