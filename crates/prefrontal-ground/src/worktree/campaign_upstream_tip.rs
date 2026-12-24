//! The remote-tracking tip of a campaign branch, read the simple way for tests
//! to compare against the production upstream status.

use super::{campaign_git_text, optional_commit, Refusal};

pub fn campaign_branch_upstream_tip(
    repo_path: &str,
    branch: &str,
) -> Result<Option<(String, String)>, Refusal> {
    let upstream = campaign_git_text(
        repo_path,
        &[
            "for-each-ref",
            "--format=%(upstream)",
            &format!("refs/heads/{branch}"),
        ],
    )?;
    let reference = if upstream.starts_with("refs/remotes/") {
        upstream
    } else {
        format!("refs/remotes/origin/{branch}")
    };
    Ok(optional_commit(repo_path, &reference)?.map(|tip| (reference, tip)))
}
