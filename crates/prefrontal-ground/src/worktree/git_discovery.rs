//! Git discovery for recorded workers and operator-owned checkout roots.

use super::*;

#[cfg(test)]
#[path = "git_discovery_tests.rs"]
mod tests;

pub struct BranchTip {
    pub commit: String,
    pub upstream: String,
    pub symref_short: String,
    pub(crate) checked_out: bool,
}

pub fn local_common_dir(repo: &str) -> Option<PathBuf> {
    let root = prefrontal_core::stored_path::resolve_stored_path(repo);
    let dot_git = root.join(".git");
    let admin = if dot_git.is_dir() {
        dot_git
    } else if let Ok(pointer) = std::fs::read_to_string(dot_git) {
        let path = pointer.trim().strip_prefix("gitdir:")?;
        root.join(path.trim())
    } else if root.join("HEAD").is_file() && root.join("objects").is_dir() {
        root
    } else {
        return None;
    };
    let common = match std::fs::read_to_string(admin.join("commondir")) {
        Ok(relative) => admin.join(relative.trim()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => admin,
        Err(_) => return None,
    };
    Some(common)
}

fn may_exist(path: &Path) -> bool {
    !std::fs::symlink_metadata(path)
        .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
}

pub struct ShippingBranchSnapshot {
    pub tips: BTreeMap<String, BranchTip>,
    origin_head_may_be_hidden: bool,
    pub remapped_graph: bool,
    pub(super) may_rewrite_commits: bool,
}

impl ShippingBranchSnapshot {
    pub fn default_branch(&self, repo: &str) -> Result<String, String> {
        let fallback = || campaign_branch(repo, None).map_err(|error| error.message);
        if self.origin_head_may_be_hidden {
            return fallback();
        }
        let candidate = self
            .tips
            .get("refs/remotes/origin/HEAD")
            .and_then(|tip| tip.symref_short.strip_prefix("origin/"))
            .or_else(|| {
                ["main", "master"]
                    .into_iter()
                    .find(|branch| self.tips.contains_key(&format!("refs/heads/{branch}")))
            })
            .or_else(|| {
                self.tips.iter().find_map(|(name, tip)| {
                    tip.checked_out
                        .then(|| name.strip_prefix("refs/heads/"))
                        .flatten()
                })
            });
        let Some(branch) = candidate else {
            return fallback();
        };
        if branch.starts_with("refs/")
            || (branch.len() >= 7 && branch.bytes().all(|byte| byte.is_ascii_hexdigit()))
        {
            return Err(format!(
                "default branch {branch:?} is not a valid integration branch in {repo}"
            ));
        }
        Ok(branch.to_owned())
    }
}

pub fn shipping_branch_snapshot(repo: &str) -> Result<ShippingBranchSnapshot, String> {
    let (tips, has_replacements) = read_branch_tips(repo, true)?;
    let common = local_common_dir(repo);
    // A dangling origin/HEAD can still select a valid local branch even though
    // Git omits the ref from for-each-ref.
    let origin_head_may_be_hidden = !tips.contains_key("refs/remotes/origin/HEAD")
        && common.as_ref().is_none_or(|dir| {
            may_exist(&dir.join("reftable")) || may_exist(&dir.join("refs/remotes/origin/HEAD"))
        });
    // Git can change a frozen commit's parents or tree without changing its ID.
    let may_rewrite_commits = has_replacements
        || ["GIT_SHALLOW_FILE", "GIT_GRAFT_FILE", "GIT_REPLACE_REF_BASE"]
            .iter()
            .any(|key| std::env::var_os(key).is_some())
        || common
            .as_ref()
            .is_none_or(|dir| may_exist(&dir.join("info/grafts")));
    let remapped_graph =
        may_rewrite_commits || common.is_some_and(|dir| may_exist(&dir.join("shallow")));
    Ok(ShippingBranchSnapshot {
        tips,
        origin_head_may_be_hidden,
        remapped_graph,
        may_rewrite_commits,
    })
}

/// Snapshot local and remote branch tips once, without fetching. Callers select
/// which branches qualify; enumerating a local branch does not make it shipped.
pub fn branch_tips(repo: &str) -> Result<BTreeMap<String, BranchTip>, String> {
    read_branch_tips(repo, false).map(|(tips, _)| tips)
}

fn read_branch_tips(
    repo: &str,
    check_replacements: bool,
) -> Result<(BTreeMap<String, BranchTip>, bool), String> {
    let mut args = vec![
        "for-each-ref",
        "--format=%(refname)%00%(objectname)%00%(upstream)%00%(symref:short)%00%(HEAD)",
        "refs/heads/",
        "refs/remotes/",
    ];
    if check_replacements {
        args.push("refs/replace/");
    }
    let output = git_raw_until(repo, &args, Instant::now() + Duration::from_secs(5))
        .map_err(|error| error.message)?;
    if !output.status.success() {
        return Err(format!(
            "git could not snapshot branch tips: {}",
            git_failure(&output)
        ));
    }
    let mut tips = BTreeMap::new();
    let mut has_replacements = false;
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        let fields: Vec<_> = line.split('\0').collect();
        if fields[0].starts_with("refs/replace/") {
            has_replacements = true;
            continue;
        }
        if fields.len() != 5 || !is_full_sha(fields[1]) {
            return Err("git returned an invalid branch tip snapshot".to_owned());
        }
        tips.insert(
            fields[0].to_owned(),
            BranchTip {
                commit: fields[1].to_owned(),
                upstream: fields[2].to_owned(),
                symref_short: fields[3].to_owned(),
                checked_out: fields[4] == "*",
            },
        );
    }
    Ok((tips, has_replacements))
}

/// Git metadata associated with a live worker checkout. The recorded source checkout is used
/// for `git worktree remove`, while the branch and HEAD identify the work to preserve.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableWorktreeMetadata {
    pub branch: String,
    pub repo_root: String,
    pub head_sha: String,
}

/// Resolve the branch name, repository root, and HEAD directly from Git metadata.
pub fn discover_durable_worktree_metadata(
    worktree_path: &Path,
) -> Result<DurableWorktreeMetadata, String> {
    let worker = crate::git_policy::worker::require(worktree_path)?;
    let repo_root = worker
        .source()
        .ok_or("no recorded source for this worker checkout")?
        .to_string_lossy()
        .into_owned();
    let _git = crate::git_policy::worker::scope(Some(worker));
    let path = worktree_path.to_string_lossy();
    let branch = git(&path, &["symbolic-ref", "--quiet", "--short", "HEAD"])
        .map_err(|error| format!("branch identity lookup failed: {error}"))?;
    if branch.is_empty() {
        return Err("worktree is detached or has no branch identity".to_string());
    }
    let head_sha = git(&path, &["rev-parse", "HEAD"])
        .map_err(|error| format!("worktree HEAD lookup failed: {error}"))?;
    if head_sha.is_empty() {
        return Err("worktree HEAD is empty".to_string());
    }
    Ok(DurableWorktreeMetadata {
        branch,
        repo_root,
        head_sha,
    })
}

/// Use the checkout's top level as the Git command directory, including linked
/// worktrees and submodules. Bare repositories have no checkout; use their Git directory.
pub fn durable_repository_root(path: &Path) -> Result<String, String> {
    if crate::git_policy::worker::lookup(path)?.is_some() {
        return git_at_checkout_root(path, &["rev-parse", "--show-toplevel"]);
    }
    let path_text = path.to_string_lossy();
    let root = match git_at_checkout_root(path, &["rev-parse", "--show-toplevel"]) {
        Ok(root) => root,
        Err(error) => {
            let mut command = core_git_command(path_text.as_ref());
            command.args([
                "--git-dir=.",
                "rev-parse",
                "--is-bare-repository",
                "--absolute-git-dir",
            ]);
            let output = run_core_git_command(command)?;
            if !output.status.success() {
                return Err(error);
            }
            let bare = String::from_utf8_lossy(&output.stdout);
            let Some(root) = bare.strip_prefix("true\n") else {
                return Err(error);
            };
            root.trim_end().to_owned()
        }
    };
    std::fs::canonicalize(root)
        .map(|root| root.to_string_lossy().into_owned())
        .map_err(|error| format!("repository-root lookup failed: {error}"))
}

#[cfg(test)]
static COMMON_DIRECTORY_LOOKUPS: std::sync::Mutex<std::collections::BTreeMap<PathBuf, usize>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

#[cfg(test)]
pub(super) fn common_directory_lookups_for_test(path: &Path) -> usize {
    COMMON_DIRECTORY_LOOKUPS
        .lock()
        .unwrap()
        .get(path)
        .copied()
        .unwrap_or(0)
}

/// Resolve only the candidate's own Git metadata and exact worktree registration.
/// Damaged or absent metadata must never borrow authority from an enclosing repository.
pub fn discover_git_common_directory(worktree_path: &Path) -> Result<String, String> {
    #[cfg(test)]
    {
        // A missing checkout fails before Git starts, so count the discovery attempt itself.
        *COMMON_DIRECTORY_LOOKUPS
            .lock()
            .unwrap()
            .entry(worktree_path.to_path_buf())
            .or_default() += 1;
    }
    let raw = git_at_checkout_root(worktree_path, &["rev-parse", "--git-common-dir"])?;
    let common = std::fs::canonicalize(worktree_path.join(raw))
        .map_err(|error| format!("git common-directory lookup failed: {error}"))?;
    // An exact checkout whose own .git directory is the common directory is
    // the primary. A .git pointer doesn't prove registration: linked checkouts
    // must still match the common directory's record of them.
    let dot_git = worktree_path.join(".git");
    if std::fs::symlink_metadata(&dot_git).is_ok_and(|metadata| metadata.is_dir())
        && dot_git.canonicalize().is_ok_and(|path| path == common)
    {
        return Ok(common.to_string_lossy().into_owned());
    }
    let common = common.to_string_lossy().into_owned();
    if registered_worktree_for_path(&common, &worktree_path.to_string_lossy())?.is_none() {
        return Err("candidate has no exact Git worktree registration".into());
    }
    Ok(common)
}

/// The fields of Git's worktree list. Git before 2.36 can only separate them by
/// line ends, which is wrong for a path that contains one.
pub(super) fn worktree_list<E>(
    run: impl FnOnce(&[&str]) -> Result<String, E>,
) -> Result<Vec<String>, E> {
    let mut args = vec!["worktree", "list", "--porcelain"];
    let mut separator = '\n';
    if prefrontal_process::git_at_least(2, 36) {
        args.push("-z");
        separator = '\0';
    }
    Ok(run(&args)?.split(separator).map(str::to_owned).collect())
}

/// Whether any worktree of the repository has the branch checked out.
pub(super) fn is_checked_out<E>(
    branch_ref: &str,
    run: impl FnOnce(&[&str]) -> Result<String, E>,
) -> Result<bool, E> {
    let listing = worktree_list(run)?;
    Ok(listing
        .iter()
        .any(|field| field.strip_prefix("branch ") == Some(branch_ref)))
}

/// Git lists the primary checkout first, even when queried from a linked checkout.
pub fn primary_checkout(repo_path: &str) -> Result<String, String> {
    let listing = worktree_list(|args| git_at_checkout_root(Path::new(repo_path), args))?;
    listing
        .first()
        .and_then(|line| line.strip_prefix("worktree "))
        .filter(|path| !path.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| "Git did not name a primary checkout".to_string())
}

/// Run Git at a positively identified checkout root, with upward discovery and
/// ambient repository redirects disabled. Subdirectories are not checkout roots.
pub(super) fn git_at_checkout_root(path: &Path, args: &[&str]) -> Result<String, String> {
    if let Some(worker) = crate::git_policy::worker::lookup(path)? {
        if !path
            .canonicalize()
            .is_ok_and(|root| root == worker.checkout())
        {
            return Err("candidate is not a real checkout directory".into());
        }
        return worker.text(args).map(|output| output.trim().to_owned());
    }
    let metadata = std::fs::symlink_metadata(path).map_err(|error| error.to_string())?;
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return Err("candidate is not a real checkout directory".into());
    }
    let metadata = std::fs::symlink_metadata(path.join(".git")).map_err(|error| {
        format!("candidate is not a git repository with direct metadata: {error}")
    })?;
    if metadata.file_type().is_symlink() || !(metadata.is_file() || metadata.is_dir()) {
        return Err("candidate Git metadata is not a regular file or directory".into());
    }
    let path = std::fs::canonicalize(path).map_err(|error| error.to_string())?;
    let run = |args: &[&str]| {
        let mut command = core_git_command(&path);
        command.args(args).env(
            "GIT_CEILING_DIRECTORIES",
            prefrontal_process::git_path(path.parent().unwrap_or(&path)).as_ref(),
        );
        note_git_command(&path.to_string_lossy(), args);
        let output = run_core_git(command, None, Instant::now() + CORE_GIT_TIMEOUT)?;
        if !output.status.success() {
            return Err(format!("git {}: {}", args.join(" "), git_failure(&output)));
        }
        Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
    };
    let (top, common) = if args == ["rev-parse", "--git-common-dir"] {
        let output = run(&["rev-parse", "--git-common-dir", "--show-toplevel"])?;
        let (common, top) = output
            .split_once('\n')
            .ok_or("Git did not name the common directory and checkout root")?;
        (
            top.to_owned(),
            Some(common.trim_end_matches('\r').to_owned()),
        )
    } else {
        (run(&["rev-parse", "--show-toplevel"])?, None)
    };
    if std::fs::canonicalize(top.trim()).map_err(|error| error.to_string())? != path {
        return Err("Git discovered a different checkout root".into());
    }
    if let Some(common) = common {
        Ok(common)
    } else if args == ["rev-parse", "--show-toplevel"] {
        Ok(top)
    } else {
        run(args)
    }
}

pub(super) fn validate_registered_removal(
    path: &str,
    repo: &str,
    branch: Option<&str>,
) -> Result<(), String> {
    let metadata = std::fs::symlink_metadata(Path::new(path).join(".git"))
        .map_err(|error| format!("cannot verify linked-worktree ownership: {error}"))?;
    if !metadata.is_file() || metadata.file_type().is_symlink() {
        return Err("removal requires a linked worktree, not a primary repository".into());
    }
    // Evidence callers already hold the verified common directory; task callers
    // carry the expected source checkout. Neither may be inferred from a parent.
    let repo = Path::new(repo);
    let common = if let Some(worker) = crate::git_policy::worker::lookup(repo)? {
        worker.validate()?;
        worker.common().to_owned()
    } else if repo.join("HEAD").is_file() && repo.join("objects").is_dir() {
        repo.canonicalize().map_err(|error| error.to_string())?
    } else {
        PathBuf::from(discover_git_common_directory(repo)?)
    };
    let worker = crate::git_policy::worker::WorkerGit::in_common(
        &common,
        Path::new(path),
        None,
        None,
        path,
    )?;
    if let Some(sealed) = crate::git_policy::worker::lookup(Path::new(path))? {
        if sealed.admin() != worker.admin() || sealed.common() != worker.common() {
            return Err("candidate belongs to a different Git common directory".into());
        }
        sealed.validate()?;
    }
    let registered = registered_worktree_for_path(&common.to_string_lossy(), path)?
        .ok_or("candidate has no exact Git worktree registration")?;
    if let Some(branch) = branch {
        let matches = if branch.starts_with("detached@") {
            registered.detached
        } else {
            registered.branch.as_deref() == Some(branch)
        };
        if !matches {
            return Err("candidate Git branch does not match recorded ownership".into());
        }
    }
    Ok(())
}
