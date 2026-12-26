//! The branch a campaign's slices start from and merge into.

use super::*;

/// Campaign integration points must move as deliveries land, not freeze a commit.
pub fn campaign_branch(repo_path: &str, reference: Option<&str>) -> Result<String, Refusal> {
    let branch = campaign_branch_name(repo_path, reference)?;
    if !local_branch_ref_exists(repo_path, &branch) {
        return Err(Refusal::new("integration_ref_not_found", format!("integration branch {branch} does not exist in {repo_path}; create the branch there before setting integration_ref")));
    }
    Ok(branch)
}

/// The name of a campaign's branch, whether or not that branch exists here. A
/// campaign that names none is built on the repository's default branch: the one
/// `origin/HEAD` names, else `main` or `master`, else the checked-out branch.
pub fn campaign_branch_name(repo_path: &str, reference: Option<&str>) -> Result<String, Refusal> {
    let branch = match reference {
        // Older campaigns can store the fully qualified spelling of a local
        // branch. It still moves as slices land; normalize it, not a tag or SHA.
        Some(reference) => reference
            .strip_prefix("refs/heads/")
            .unwrap_or(reference)
            .to_string(),
        None => {
            let remote = git(
                repo_path,
                &[
                    "symbolic-ref",
                    "--quiet",
                    "--short",
                    "refs/remotes/origin/HEAD",
                ],
            )
            .ok();
            let default = remote
                .and_then(|name| name.strip_prefix("origin/").map(str::to_owned))
                .or_else(|| {
                    ["main", "master"]
                        .into_iter()
                        .find(|branch| local_branch_ref_exists(repo_path, branch))
                        .map(str::to_owned)
                });
            match default {
                Some(branch) => branch,
                None => integration_branch(repo_path)?
                    .trim_start_matches("refs/heads/")
                    .to_string(),
            }
        }
    };
    if (branch.len() >= 7 && branch.bytes().all(|byte| byte.is_ascii_hexdigit()))
        || branch.starts_with("refs/")
        || git(
            repo_path,
            &["check-ref-format", &format!("refs/heads/{branch}")],
        )
        .is_err()
    {
        return Err(Refusal::new("integration_ref_not_branch", format!("integration_ref {branch:?} must be a branch name, not a commit SHA or revision expression; the integration branch must move as slices land")));
    }
    Ok(branch)
}

/// The branch checked out in this folder's checkout, or None when HEAD is detached.
pub fn checked_out_branch(repo_path: &str) -> Result<Option<String>, Refusal> {
    let output = git_raw(repo_path, &["symbolic-ref", "--quiet", "HEAD"])?;
    Ok(String::from_utf8_lossy(&output.stdout)
        .trim()
        .strip_prefix("refs/heads/")
        .filter(|_| output.status.success())
        .map(str::to_owned))
}

pub fn campaign_branch_tip(repo_path: &str, branch: &str) -> Result<String, Refusal> {
    resolve_commit_ref(
        repo_path,
        &format!("refs/heads/{branch}"),
        "campaign integration branch",
    )
}

/// The files `to` has and `from` doesn't, named from the top of the repository.
pub fn paths_added_between(
    repo_path: &str,
    from: &str,
    to: &str,
) -> Result<BTreeSet<String>, Refusal> {
    let listing = campaign_git_text(
        repo_path,
        &[
            "diff",
            "--name-status",
            "-z",
            "--no-renames",
            "--end-of-options",
            from,
            to,
            "--",
        ],
    )?;
    // Without renames, each entry is a status letter and one path.
    let mut fields = listing.split('\0');
    let mut added = BTreeSet::new();
    while let (Some(status), Some(path)) = (fields.next(), fields.next()) {
        if status == "A" {
            added.insert(path.to_owned());
        }
    }
    Ok(added)
}

/// Why a campaign branch couldn't be brought up to date with its upstream: the
/// refusal a branch the owner named gets, and the reason alone for a branch
/// nobody named, whose campaign goes on from the local commit.
struct Unrefreshed {
    refusal: Refusal,
    reason: String,
}

impl Unrefreshed {
    fn new(code: &'static str, message: String, reason: String) -> Self {
        Self {
            refusal: Refusal::new(code, message),
            reason,
        }
    }
}

impl From<Refusal> for Unrefreshed {
    fn from(refusal: Refusal) -> Self {
        Self {
            reason: refusal.message.clone(),
            refusal,
        }
    }
}

/// Refresh only the configured upstream, then advance the integration branch only
/// when its tip is an ancestor of that upstream's tip.
/// A checked-out branch advances through merge so Git updates its ref, index and
/// files together. A branch without a checkout uses a compare-and-swap ref update.
pub fn prepare_campaign_integration_branch(
    repo_path: &str,
    reference: &str,
) -> Result<(CampaignIntegrationBranch, Option<String>), Refusal> {
    let resolved = resolve_campaign_integration_branch(repo_path, reference)?;
    fetch_campaign_upstream(repo_path, &resolved)
        .and_then(|()| fast_forward_campaign_branch(repo_path, reference))
        .map_err(|unrefreshed| unrefreshed.refusal)
}

/// `prepare_campaign_integration_branch` for a branch the owner didn't name. Nobody
/// chose it, so a branch that can't be refreshed (no network, no key for the
/// remote, a diverged or edited checkout) doesn't refuse the campaign: it starts
/// from the local commit, and the notice says why.
pub fn prepare_default_campaign_branch(
    repo_path: &str,
    branch: &str,
) -> Result<(CampaignIntegrationBranch, Option<String>), Refusal> {
    let resolved = resolve_campaign_integration_branch(repo_path, branch)?;
    match fetch_campaign_upstream(repo_path, &resolved)
        .and_then(|()| fast_forward_campaign_branch(repo_path, branch))
    {
        Ok(prepared) => Ok(prepared),
        Err(unrefreshed) => {
            let resolved = resolve_campaign_integration_branch(repo_path, branch)?;
            // Git's own words can span lines; the notice is one sentence.
            let words: Vec<_> = unrefreshed.reason.split_whitespace().collect();
            let notice = format!(
                "`{branch}` couldn't be refreshed from its remote ({}), so this campaign starts from the local commit {}.",
                words.join(" "), resolved.sha
            );
            Ok((resolved, Some(notice)))
        }
    }
}

fn fetch_campaign_upstream(
    repo_path: &str,
    resolved: &CampaignIntegrationBranch,
) -> Result<(), Unrefreshed> {
    if matches!(resolved.upstream, CampaignUpstreamStatus::NoUpstream) {
        return Ok(());
    }
    let branch_ref = format!("refs/heads/{}", resolved.branch);
    let remote = campaign_internal_git_text(
        repo_path,
        &[
            "for-each-ref",
            "--format=%(upstream:remotename)",
            &branch_ref,
        ],
    )?;
    let remote_ref = campaign_internal_git_text(
        repo_path,
        &[
            "for-each-ref",
            "--format=%(upstream:remoteref)",
            &branch_ref,
        ],
    )?;
    let upstream_ref = campaign_git_text(
        repo_path,
        &["for-each-ref", "--format=%(upstream)", &branch_ref],
    )?;
    if remote != "." && !upstream_ref.starts_with("refs/remotes/") {
        return Err(Unrefreshed::new("integration_ref_unsafe_upstream", format!(
            "integration_ref {} maps its remote upstream into {upstream_ref}, not a remote-tracking ref; no fetch or branch update was attempted. Remove that mapping before retrying; inspect it with `git -C {} config --get-all {}`",
            resolved.branch, quote_shell_argument(repo_path), quote_shell_argument(&format!("remote.{remote}.fetch"))
        ), format!("its upstream {upstream_ref} isn't a remote-tracking branch")));
    }
    let refspec = format!("+{remote_ref}:{upstream_ref}");
    let fetch =
        campaign_internal_git_output(repo_path, &["fetch", "--no-tags", "--", &remote, &refspec])?;
    if !fetch.status.success() {
        let failure = git_failure(&fetch);
        return Err(Unrefreshed::new("integration_ref_fetch_failed", format!(
            "could not fetch integration_ref {} upstream: {failure}; run `git -C {} fetch --no-tags -- {} {}` and retry",
            resolved.branch, quote_shell_argument(repo_path), quote_shell_argument(&remote), quote_shell_argument(&refspec)
        ), failure));
    }
    Ok(())
}

fn fast_forward_campaign_branch(
    repo_path: &str,
    reference: &str,
) -> Result<(CampaignIntegrationBranch, Option<String>), Unrefreshed> {
    let resolved = resolve_campaign_integration_branch(repo_path, reference)?;
    let CampaignUpstreamStatus::Tracked(upstream) = &resolved.upstream else {
        return Ok((
            validate_campaign_integration_branch(repo_path, reference)?,
            None,
        ));
    };
    let branch_ref = format!("refs/heads/{}", resolved.branch);
    if upstream.ahead > 0 && upstream.behind > 0 {
        return Err(Unrefreshed::new("integration_ref_diverged_from_upstream", format!(
            "integration_ref {} at {} has diverged from upstream {} at {} ({} ahead, {} behind); reconcile manually, starting with `git -C {} log --left-right --oneline {}...{}`; no branch or checkout was changed",
            resolved.branch, resolved.sha, upstream.reference, upstream.sha, upstream.ahead, upstream.behind,
            quote_shell_argument(repo_path), quote_shell_argument(&branch_ref), quote_shell_argument(&upstream.reference)
        ), format!(
            "it has diverged from {}: {} commit(s) ahead, {} behind",
            upstream.reference, upstream.ahead, upstream.behind
        )));
    }
    if upstream.behind == 0 {
        return Ok((resolved, None));
    }
    let listing = git_discovery::worktree_list(|args| campaign_internal_git_text(repo_path, args))?;
    let mut checkouts = Vec::new();
    let mut detached_checkouts = Vec::new();
    let mut path = None;
    for field in &listing {
        if let Some(value) = field.strip_prefix("worktree ") {
            path = Some(value.to_string());
        } else if field.strip_prefix("branch ") == Some(branch_ref.as_str()) {
            if let Some(path) = path.take() {
                checkouts.push(path);
            }
        } else if field == "detached" {
            if let Some(path) = path.take() {
                detached_checkouts.push(path);
            }
        }
    }
    // Rebase detaches HEAD but still reserves its original branch. Treat that
    // worktree as a holder instead of updating the branch underneath the rebase.
    for checkout in detached_checkouts {
        for owner_path in campaign_git_paths(
            &checkout,
            &["rebase-merge/head-name", "rebase-apply/head-name"],
        )? {
            match std::fs::read_to_string(&owner_path) {
                Ok(owner) if owner.trim() == branch_ref => {
                    checkouts.push(checkout);
                    break;
                }
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(Refusal::new(
                        "git_unavailable",
                        format!(
                            "cannot inspect rebase branch ownership at {}: {error}",
                            owner_path.display()
                        ),
                    )
                    .into())
                }
            }
        }
    }
    // Inspect every registered holder, including branches forcibly checked out
    // twice. Never update multiple checkouts independently of their shared ref.
    for checkout in &checkouts {
        require_campaign_checkout_idle(checkout, &resolved.branch)?;
        let dirty = campaign_internal_git_text(
            checkout,
            &[
                "status",
                "--porcelain=v1",
                "--untracked-files=no",
                "--ignore-submodules=none",
            ],
        )?;
        if !dirty.is_empty() {
            return Err(Unrefreshed::new("integration_ref_dirty_checkout", format!(
                "integration_ref {} cannot fast-forward from {} to {}: checkout {checkout} has uncommitted changes to tracked files; inspect with `git -C {} status --short --untracked-files=no`, commit or save those changes, then retry; no branch or checkout was changed",
                resolved.branch, resolved.sha, upstream.sha, quote_shell_argument(checkout)
            ), format!("its checkout {checkout} has uncommitted changes")));
        }
    }
    if checkouts.len() > 1 {
        return Err(Unrefreshed::new("integration_ref_multiple_checkouts", format!(
            "integration_ref {} is checked out in multiple worktrees: {}; detach all but one before retrying; inspect with `git -C {} worktree list --porcelain`; no branch or checkout was changed",
            resolved.branch, checkouts.join(", "), quote_shell_argument(repo_path)
        ), "it is checked out in more than one worktree".into()));
    }
    if let Some(checkout) = checkouts.first() {
        // Without --no-overwrite-ignore, Git silently replaces an ignored file, such as a
        // private config, when the upstream has begun to track a file of that name.
        let update = campaign_internal_git_output(
            checkout,
            &[
                "merge",
                "--ff-only",
                "--no-edit",
                "--no-overwrite-ignore",
                &upstream.sha,
            ],
        )?;
        if !update.status.success() {
            return Err(Unrefreshed::new("integration_ref_checkout_update_failed", format!(
                "could not fast-forward integration_ref {} in checkout {checkout}: {}; inspect with `git -C {} status --short` before retrying",
                resolved.branch, git_failure(&update), quote_shell_argument(checkout)
            ), git_failure(&update)));
        }
    } else {
        let update = campaign_internal_git_output(
            repo_path,
            &["update-ref", &branch_ref, &upstream.sha, &resolved.sha],
        )?;
        if !update.status.success() {
            return Err(Unrefreshed::new("integration_ref_update_failed", format!(
                "integration_ref {} moved while fast-forwarding: {}; inspect with `git -C {} status --short` before retrying",
                resolved.branch, git_failure(&update), quote_shell_argument(repo_path)
            ), git_failure(&update)));
        }
    }
    let notice = format!(
        "Fast-forwarded integration_ref {} from {} to {} (upstream {}).",
        resolved.branch, resolved.sha, upstream.sha, upstream.reference
    );
    Ok((
        resolve_campaign_integration_branch(repo_path, reference)?,
        Some(notice),
    ))
}

/// Loose and packed refs need no Git process. Reftable repositories delegate the
/// query to Git because their refs are not represented by those files. The folder
/// can be a subfolder of its checkout, as a project's folder can.
pub(super) fn local_branch_ref_exists(folder: &str, branch: &str) -> bool {
    if branch.is_empty() {
        return false;
    }
    let folder_path = prefrontal_core::stored_path::resolve_stored_path(folder);
    let Some(git_dir) = folder_path
        .ancestors()
        .find(|directory| directory.join(".git").exists())
        .and_then(|top| git_discovery::local_common_dir(&top.to_string_lossy()))
    else {
        return false;
    };
    if git_dir.join("reftable").is_dir() {
        // A failed lookup must not silently skip branch cleanup.
        return !local_branch_ref_is_missing(folder, branch);
    }
    if git_dir.join("refs/heads").join(branch).is_file() {
        return true;
    }
    let Ok(packed) = std::fs::read_to_string(git_dir.join("packed-refs")) else {
        return false;
    };
    let wanted = format!("refs/heads/{branch}");
    packed.lines().any(|line| {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with('^') {
            return false;
        }
        line.split_whitespace().nth(1) == Some(wanted.as_str())
    })
}
