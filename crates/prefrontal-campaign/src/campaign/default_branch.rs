//! The branch of a spec campaign that nobody named one for: the repository's
//! default branch. The fire resolves it once and records it with the campaign, so
//! the panel reviews the code the slices start from, and a default that changes
//! later moves no running campaign.

use std::collections::BTreeSet;
use std::path::Path;

use prefrontal_base::op_error::ManagerOpError;
use prefrontal_base::worktree;
use serde_json::Value;

use crate::consult::runtime::{evidence_prompt_tokens, evidence_range_suffix};
use crate::spec::evidence_paths::{draft_path, prefix_matches};
use crate::spec::runtime::{split_front_matter, ValidatedSpecDraft};

/// The consult envelope key that holds the branch of a campaign nobody named one for.
pub(crate) const UNNAMED_INTEGRATION_REF_KEY: &str = "unnamedIntegrationRef";

/// The most paths a refusal lists.
const LISTED_PATHS: usize = 20;

/// The branch this consult's fire resolved because nobody named one.
pub(crate) fn unnamed_integration_ref(prompt_json: &str) -> Option<String> {
    serde_json::from_str::<Value>(prompt_json).ok()?[UNNAMED_INTEGRATION_REF_KEY]
        .as_str()
        .map(str::to_owned)
}

/// Whether `reference` is the campaign's branch only because nobody named one. A
/// stale branch then never stops the campaign. `work integrate` names a branch, and
/// records that in the envelope.
pub(crate) fn is_unnamed_integration_ref(prompt_json: &str, reference: &str) -> bool {
    let envelope: Value = serde_json::from_str(prompt_json).unwrap_or(Value::Null);
    envelope[UNNAMED_INTEGRATION_REF_KEY] == reference
        && envelope["specEvidenceRepinIntegrationRef"].is_null()
}

fn refusal(error: worktree::Refusal) -> ManagerOpError {
    ManagerOpError {
        code: error.code,
        message: error.message,
    }
}

/// Slices are built in Git worktrees, which need a repository and a commit to start
/// from. Refuse a campaign without them before its review rounds are paid for.
pub(crate) fn require_repository_with_commit(folder: &str) -> Result<(), ManagerOpError> {
    if let Err(error) = worktree::repository_root(folder) {
        let error = error.to_string();
        if !error.contains("not a git repository") {
            return Err(ManagerOpError::invalid(format!(
                "cannot resolve evidence repository: {error}"
            )));
        }
        return Err(ManagerOpError {
            code: "not_a_git_repository",
            message: format!("A spec campaign builds in Git worktrees, and {folder} isn't in a Git repository. Run `git init` there and make a first commit, then fire again."),
        });
    }
    if worktree::repository_has_no_commit(folder) {
        return Err(ManagerOpError {
            code: "repository_has_no_commit",
            message: format!("A spec campaign builds in Git worktrees, and {folder} has no commit yet. Make a first commit, then fire again."),
        });
    }
    Ok(())
}

pub(crate) struct DefaultBranch {
    folder: String,
    pub(crate) branch: String,
    checked_out: Option<String>,
}

impl DefaultBranch {
    pub(crate) fn resolve(folder: &str) -> Result<Self, ManagerOpError> {
        let checked_out = worktree::checked_out_branch(folder).map_err(refusal)?;
        let missing = |default: String| {
            let example = checked_out
                .as_deref()
                .filter(|branch| worktree::campaign_branch(folder, Some(branch)).is_ok())
                .map(|branch| format!(", for example `{branch}`"))
                .unwrap_or_default();
            ManagerOpError {
                code: "integration_ref_not_found",
                message: format!("{default}, so no slice could start. Set `integration_ref` in the draft to an existing local branch{example}, and fire again."),
            }
        };
        let branch = match worktree::campaign_branch(folder, None) {
            Ok(branch) => branch,
            Err(error) if error.code == "integration_ref_not_found" => {
                let name = worktree::campaign_branch_name(folder, None).map_err(refusal)?;
                return Err(missing(format!(
                    "This repository's default branch `{name}` doesn't exist here"
                )));
            }
            Err(error) if error.code == "integration_branch_unavailable" => {
                return Err(missing("This repository has no default branch".to_owned()));
            }
            Err(error) => return Err(refusal(error)),
        };
        Ok(Self {
            folder: folder.to_owned(),
            branch,
            checked_out,
        })
    }

    fn other_checkout(&self) -> Option<&str> {
        self.checked_out
            .as_deref()
            .filter(|branch| *branch != self.branch)
    }

    /// Tells the caller that the campaign isn't built on what is checked out.
    pub(crate) fn notice(&self) -> Option<String> {
        let Self { folder, branch, .. } = self;
        let built = format!(
            "Reviewed and built on `{branch}`: its slices start from `{branch}` and merge into it."
        );
        match (&self.checked_out, self.other_checkout()) {
            (_, Some(other)) => Some(format!("{built} `{other}` is checked out; to build on that instead, cancel this campaign and fire it with `integration_ref: {other}`.")),
            (None, _) => Some(format!("{built} No branch is checked out in {folder}; to build on another one, cancel this campaign and fire it with `integration_ref: <branch>`.")),
            _ => None,
        }
    }

    /// Refuse a spec about code that is only on the checked-out branch: reviewed and
    /// built on the default branch, it would describe files that aren't there. A path
    /// the draft creates is fine, and so is one that exists on neither branch.
    pub(crate) fn refuse_paths_only_on_checkout(
        &self,
        commit: &str,
        draft: &ValidatedSpecDraft,
        includes: &[String],
    ) -> Result<(), ManagerOpError> {
        let Some(other) = self.other_checkout() else {
            return Ok(());
        };
        let root = worktree::repository_root(&self.folder)
            .map_err(|error| ManagerOpError::invalid(error.to_string()))?;
        let added = worktree::paths_added_between(&root, commit, &format!("refs/heads/{other}"))
            .map_err(refusal)?;
        if added.is_empty() {
            return Ok(());
        }
        let root = Path::new(&root);
        let text = String::from_utf8_lossy(&draft.bytes);
        let body = split_front_matter(&text).map_or(text.as_ref(), |(_, body)| body);
        let created = prefrontal_base::task_lifecycle::brief_validation::planned_paths(&[], body);
        let draft_file = draft_path(&draft.path, root);
        let mut named = evidence_prompt_tokens(body)
            .iter()
            .filter_map(|token| draft_path(token, root))
            .filter(|path| !created.contains(path) && draft_file.as_ref() != Some(path))
            .collect::<BTreeSet<_>>();
        named.extend(
            draft
                .includes
                .iter()
                .chain(includes)
                .map(|entry| evidence_range_suffix(entry).map_or(entry.as_str(), |(path, _)| path))
                .chain(draft.read_only.iter().map(String::as_str))
                .filter_map(|entry| {
                    draft_path(entry.trim_end_matches('/'), root)
                        .or_else(|| crate::spec::evidence_paths::relative_path(Path::new(entry)))
                }),
        );
        named.retain(|path| !prefix_matches(&draft.evidence_excludes, Path::new(path)));
        let only_there = named
            .into_iter()
            .filter(|path| {
                added.contains(path) || {
                    // A folder is only there when nothing on the default branch is in it.
                    let folder = format!("{path}/");
                    added
                        .range(folder.clone()..)
                        .next()
                        .is_some_and(|file| file.starts_with(&folder))
                        && !worktree::repository_tree_path_exists(
                            &root.to_string_lossy(),
                            commit,
                            path,
                        )
                        .unwrap_or(true)
                }
            })
            .collect::<Vec<_>>();
        if only_there.is_empty() {
            return Ok(());
        }
        let mut paths = only_there
            .iter()
            .take(LISTED_PATHS)
            .map(|path| format!("`{path}`"))
            .collect::<Vec<_>>()
            .join(", ");
        if only_there.len() > LISTED_PATHS {
            paths.push_str(&format!(" and {} more", only_there.len() - LISTED_PATHS));
        }
        let default = &self.branch;
        Err(ManagerOpError::draft_invalid(format!("The spec names paths that exist on `{other}`, which is checked out, but not on `{default}`, where this campaign would be reviewed and built: {paths}. To build on `{other}`, fire again with `integration_ref: {other}`. To build on `{default}` anyway, fire again with `integration_ref: {default}`.")))
    }
}
