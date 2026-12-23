use super::*;
use crate::worktree::git_command_count_for_test;
use std::{fs, path::Path};

fn git(path: &Path, args: &[&str]) -> String {
    let output = crate::git_policy::internal_command(path, "git".as_ref())
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .args(args)
        .output()
        .unwrap();
    assert!(output.status.success(), "git {args:?}: {output:?}");
    String::from_utf8(output.stdout).unwrap().trim_end().into()
}

#[test]
fn checkout_state_skips_only_redundant_git_children() {
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let repo = scratch.path().join("repo");
    let checkout = scratch.path().join("worker");
    fs::create_dir(&repo).unwrap();
    git(&repo, &["init", "-qb", "main"]);
    for (key, value) in [
        ("user.name", "Test"),
        ("user.email", "test@example.invalid"),
        ("commit.gpgsign", "false"),
    ] {
        git(&repo, &["config", key, value]);
    }
    fs::write(repo.join("tracked"), "base\n").unwrap();
    git(&repo, &["add", "tracked"]);
    git(&repo, &["commit", "-qm", "base"]);
    let base_label = git(&repo, &["log", "-1", "--format=%h %s"]);
    git(
        &repo,
        &["worktree", "add", "-qb", "task", checkout.to_str().unwrap()],
    );
    let worktree: TaskWorktree = serde_json::from_value(json!({
        "path": checkout, "branch": "task", "repoRoot": repo,
        "baseSha": git(&repo, &["rev-parse", "HEAD"]),
    }))
    .unwrap();
    worktree.seal_new_git_metadata().unwrap();
    let counts = || {
        ["rev-parse", "log", "rev-list", "status"]
            .map(|cmd| git_command_count_for_test(&worktree.path, cmd))
    };
    let read = |expected: [u64; 4]| {
        let before = counts();
        let value = read_checkout_state(&worktree);
        let after = counts();
        let observed: [u64; 4] = std::array::from_fn(|i| after[i] - before[i]);
        assert_eq!(observed, expected, "rev-parse, log, rev-list, status");
        value
    };
    let same_tip = format!(
        "Your checkout as this message was sent:\nBranch: task\nBase: {base_label}\nHEAD: {base_label}\nCommits since base:\nnone\nUncommitted changes (git status --short):\n"
    );
    assert_eq!(read([1, 1, 0, 1]).unwrap(), format!("{same_tip}none"));
    fs::write(checkout.join("tracked"), "modified\n").unwrap();
    fs::write(checkout.join("untracked"), "new\n").unwrap();
    let dirty = " M tracked\n?? untracked";
    assert_eq!(read([1, 1, 0, 1]).unwrap(), format!("{same_tip}{dirty}"));

    let labels: Vec<_> = (1..=22)
        .map(|i| {
            git(
                &checkout,
                &["commit", "--allow-empty", "-qm", &format!("step {i}")],
            );
            git(&checkout, &["log", "-1", "--format=%h %s"])
        })
        .collect();
    let head_label = labels.last().unwrap();
    let history = labels[2..]
        .iter()
        .rev()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join("\n");
    assert_eq!(
        read([1, 3, 1, 1]).unwrap(),
        format!("Your checkout as this message was sent:\nBranch: task\nBase: {base_label}\nHEAD: {head_label}\nCommits since base:\n{history}\nand 2 more\nUncommitted changes (git status --short):\n{dirty}")
    );
    let common = git(&checkout, &["rev-parse", "--git-common-dir"]);
    let info = checkout.join(common).join("info");
    fs::create_dir_all(&info).unwrap();
    fs::write(info.join("exclude"), ".cortexkit/\n").unwrap();
    for path in [
        ".cortexkit/internal-docs/audits/b.md",
        ".cortexkit/internal-docs/a.md",
        ".cortexkit/scripts/probe.sql",
    ] {
        let file = checkout.join(path);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, "x").unwrap();
    }
    assert_eq!(
        read([1, 3, 1, 1]).unwrap(),
        format!("Your checkout as this message was sent:\nBranch: task\nBase: {base_label}\nHEAD: {head_label}\nCommits since base:\n{history}\nand 2 more\nUncommitted changes (git status --short):\n{dirty}\nInternal documents copied into your checkout (git-ignored, so git status doesn't list them):\n.cortexkit/internal-docs/a.md\n.cortexkit/internal-docs/audits/b.md\n.cortexkit/scripts/probe.sql")
    );
    fs::remove_dir_all(&checkout).unwrap();
    assert_eq!(
        read([0, 0, 0, 0]).unwrap_err(),
        "checkout directory is missing"
    );
}
