//! Reclaimed deliveries no longer need a recovery ref once an integration branch holds them.

use crate::worktree::{core_git_command, git_discovery::shipping_branch_snapshot};
use std::fmt::Write;
use std::path::Path;
use std::time::{Duration, Instant};

const RECLAIMED_PREFIX: &str = "refs/alfonso/reclaimed/";
const RECLAIMED_REF_PRUNE_CHUNK: usize = 200;

pub(super) fn prune(repo: &Path) -> Result<usize, String> {
    let (witnesses, candidates) = candidates(repo, RECLAIMED_REF_PRUNE_CHUNK)?;
    delete(repo, &witnesses, &candidates)
}

type RefTip = (String, String);

fn candidates(repo: &Path, limit: usize) -> Result<(Vec<RefTip>, Vec<RefTip>), String> {
    let snapshot = shipping_branch_snapshot(repo.to_str().ok_or("non-UTF-8 repository path")?)?;
    if limit == 0 || snapshot.remapped_graph {
        return Ok((Vec::new(), Vec::new()));
    }
    let origin_default = snapshot
        .tips
        .get("refs/remotes/origin/HEAD")
        .and_then(|tip| tip.symref_short.strip_prefix("origin/"));
    // Never use the current checkout as evidence of integration: it may be a task branch.
    let default = origin_default.or_else(|| {
        ["main", "master"]
            .into_iter()
            .find(|branch| snapshot.tips.contains_key(&format!("refs/heads/{branch}")))
    });
    let mut branches = vec!["refs/remotes/origin/main".to_owned()];
    if let Some(default) = default {
        branches.push(format!("refs/heads/{default}"));
    }
    if let Some(default) = origin_default.filter(|branch| *branch != "main") {
        branches.push(format!("refs/remotes/origin/{default}"));
    }
    let witnesses: Vec<RefTip> = branches
        .into_iter()
        .filter_map(|name| {
            let tip = snapshot.tips.get(&name)?;
            tip.symref_short
                .is_empty()
                .then(|| (name, tip.commit.clone()))
        })
        .collect();
    if witnesses.is_empty() {
        return Ok((witnesses, Vec::new()));
    }

    let mut args = vec![
        "for-each-ref".to_owned(),
        format!("--count={limit}"),
        "--format=%(refname)%00%(objectname)%00%(symref)".to_owned(),
    ];
    args.extend(witnesses.iter().map(|(_, oid)| format!("--merged={oid}")));
    args.push(RECLAIMED_PREFIX.to_owned());
    let output = git(repo, args.iter().map(String::as_str), None)?;
    let candidates = output
        .split(|&byte| byte == b'\n')
        .filter_map(|line| {
            let mut fields = std::str::from_utf8(line).ok()?.split('\0');
            let name = fields.next()?;
            let oid = fields.next()?;
            if !name.starts_with(RECLAIMED_PREFIX) || fields.next()? != "" {
                return None;
            }
            Some((name.to_owned(), oid.to_owned()))
        })
        .collect();
    Ok((witnesses, candidates))
}

fn delete(repo: &Path, witnesses: &[RefTip], candidates: &[RefTip]) -> Result<usize, String> {
    if candidates.is_empty() {
        return Ok(0);
    }
    let mut transaction = String::new();
    // If an integration tip moves, retry with fresh reachability evidence next pass.
    for (name, oid) in witnesses {
        writeln!(transaction, "option no-deref\nverify {name} {oid}").unwrap();
    }
    // Compare each old OID inside the transaction. Never dereference a reclaimed ref
    // that became symbolic after enumeration, as it could now point outside the namespace.
    for (name, oid) in candidates {
        writeln!(transaction, "option no-deref\ndelete {name} {oid}").unwrap();
    }
    git(
        repo,
        ["update-ref", "--stdin"],
        Some(transaction.as_bytes()),
    )?;
    Ok(candidates.len())
}

fn git<'a>(
    repo: &Path,
    args: impl IntoIterator<Item = &'a str>,
    stdin: Option<&[u8]>,
) -> Result<Vec<u8>, String> {
    let mut command = core_git_command(repo);
    command.args(["--git-dir=.", "--no-replace-objects"]);
    crate::git_policy::add_internal_args(&mut command, args.into_iter().map(std::ffi::OsStr::new));
    let output = crate::bounded_process::run_bounded_output(
        command,
        stdin,
        Instant::now() + Duration::from_secs(5),
        512 * 1024,
        8 * 1024,
    )?;
    match output.status {
        Some(status) if status.success() => Ok(output.stdout),
        Some(_) => Err(String::from_utf8_lossy(&output.stderr).trim().to_owned()),
        None => Err("reclaimed ref Git command reached its deadline or output limit".to_owned()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core_store::ScratchDir;

    fn checkout_git(repo: &Path, args: &[&str]) -> String {
        let mut command = core_git_command(repo);
        command
            .args([
                "-c",
                "user.name=Retention Test",
                "-c",
                "user.email=test@example.invalid",
                "-c",
                "commit.gpgSign=false",
            ])
            .args(args);
        let output = crate::worktree::run_core_git_command(command).unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    }

    fn repository() -> ScratchDir {
        let repo = ScratchDir::new("reclaimed-ref-retention");
        checkout_git(repo.path(), &["init", "-b", "main"]);
        checkout_git(repo.path(), &["commit", "--allow-empty", "-m", "initial"]);
        repo
    }

    fn add_refs(repo: &Path, names: &[&str], oid: &str) {
        let edits: String = names
            .iter()
            .map(|name| format!("update {name} {oid}\n"))
            .collect();
        git(repo, ["update-ref", "--stdin"], Some(edits.as_bytes())).unwrap();
    }

    fn refs(repo: &Path) -> Vec<String> {
        let output = git(
            repo,
            ["for-each-ref", "--format=%(refname)", "refs/alfonso/"],
            None,
        )
        .unwrap();
        String::from_utf8(output)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    #[test]
    fn prunes_only_reclaimed_refs_merged_into_main_or_origin_main() {
        let repo = repository();
        let common = repo.path().join(".git");
        let local = checkout_git(repo.path(), &["rev-parse", "HEAD"]);
        checkout_git(repo.path(), &["switch", "-c", "alfonso/task/worker"]);
        checkout_git(repo.path(), &["commit", "--allow-empty", "-m", "published"]);
        let remote = checkout_git(repo.path(), &["rev-parse", "HEAD"]);
        checkout_git(repo.path(), &["commit", "--allow-empty", "-m", "unmerged"]);
        let unmerged = checkout_git(repo.path(), &["rev-parse", "HEAD"]);
        add_refs(
            &common,
            &[
                "refs/alfonso/reclaimed/local",
                "refs/alfonso/accepted/accepted",
                "refs/alfonso/keep/keep",
            ],
            &local,
        );
        add_refs(
            &common,
            &["refs/remotes/origin/main", "refs/alfonso/reclaimed/remote"],
            &remote,
        );
        add_refs(&common, &["refs/alfonso/reclaimed/unmerged"], &unmerged);
        git(
            &common,
            [
                "symbolic-ref",
                "refs/alfonso/reclaimed/link",
                "refs/alfonso/accepted/accepted",
            ],
            None,
        )
        .unwrap();

        assert_eq!(prune(&common).unwrap(), 2);
        assert_eq!(
            refs(&common),
            [
                "refs/alfonso/accepted/accepted",
                "refs/alfonso/keep/keep",
                "refs/alfonso/reclaimed/link",
                "refs/alfonso/reclaimed/unmerged",
            ]
        );
    }

    #[test]
    fn keeps_a_reclaimed_ref_that_moves_after_the_listing() {
        let repo = repository();
        let common = repo.path().join(".git");
        let local = checkout_git(repo.path(), &["rev-parse", "HEAD"]);
        let moving = "refs/alfonso/reclaimed/moving";
        add_refs(&common, &[moving], &local);
        let (witnesses, candidates) = candidates(&common, RECLAIMED_REF_PRUNE_CHUNK).unwrap();
        assert_eq!(candidates, [(moving.to_owned(), local)]);
        checkout_git(repo.path(), &["switch", "-c", "alfonso/task/worker"]);
        checkout_git(repo.path(), &["commit", "--allow-empty", "-m", "new work"]);
        let new = checkout_git(repo.path(), &["rev-parse", "HEAD"]);
        add_refs(&common, &[moving], &new);

        assert!(delete(&common, &witnesses, &candidates).is_err());
        assert_eq!(checkout_git(repo.path(), &["rev-parse", moving]), new);
        assert_eq!(prune(&common).unwrap(), 0);
    }

    #[test]
    fn bounds_reclaimed_ref_deletions_per_repository_pass() {
        let repo = repository();
        let common = repo.path().join(".git");
        let local = checkout_git(repo.path(), &["rev-parse", "HEAD"]);
        let names: Vec<_> = (0..RECLAIMED_REF_PRUNE_CHUNK + 2)
            .map(|index| format!("{RECLAIMED_PREFIX}{index:04}"))
            .collect();
        add_refs(
            &common,
            &names.iter().map(String::as_str).collect::<Vec<_>>(),
            &local,
        );

        assert_eq!(prune(&common).unwrap(), RECLAIMED_REF_PRUNE_CHUNK);
        assert_eq!(refs(&common).len(), 2);
        assert_eq!(prune(&common).unwrap(), 2);
        assert!(refs(&common).is_empty());
    }
}
