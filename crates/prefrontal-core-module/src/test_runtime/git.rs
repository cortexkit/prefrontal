//! Small git repositories, and git itself.

use std::path::{Path, PathBuf};

use prefrontal_campaign::gather_evidence::runtime::git_head_for_directory;
use prefrontal_process::Command;

pub fn preservation_git(path: &Path, args: &[&str]) -> String {
    let output = Command::git()
        .arg("-C")
        .arg(prefrontal_process::git_path(path).as_ref())
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}

/// Run git in `cwd` and return trimmed stdout, failing the test on a non-zero exit.
pub fn leftover_git(cwd: &Path, args: &[&str]) -> String {
    let mut command = prefrontal_process::native_git_command();
    for key in [
        "GIT_AUTHOR_NAME",
        "GIT_AUTHOR_EMAIL",
        "GIT_COMMITTER_NAME",
        "GIT_COMMITTER_EMAIL",
        "EMAIL",
        "GIT_CONFIG_COUNT",
        "GIT_CONFIG_PARAMETERS",
    ] {
        command.env_remove(key);
    }
    let output = command
        .args(args)
        .current_dir(cwd)
        .output()
        .expect("run git");
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

/// Commit everything in `cwd` with a per-commit identity, so no machine or repo config
/// is read or written.
pub fn leftover_commit(cwd: &Path, message: &str) -> String {
    leftover_git(cwd, &["add", "-A"]);
    leftover_git(
        cwd,
        &[
            "-c",
            "user.name=Leftover Test",
            "-c",
            "user.email=leftover@test",
            "commit",
            "-qm",
            message,
        ],
    );
    leftover_git(cwd, &["rev-parse", "HEAD"])
}

pub struct LeftoverFixture {
    pub dir: PathBuf,
    pub repo: PathBuf,
    pub wt: crate::worktree::TaskWorktree,
}

pub fn leftover_repo() -> (PathBuf, PathBuf) {
    // Git for Windows caps the length of GIT_DIR even with core.longpaths.
    let dir = tempfile::Builder::new()
        .prefix("lo-")
        .tempdir_in(prefrontal_test_support::scratch_root())
        .unwrap()
        .keep();
    let repo = dir.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    assert!(
        !repo.join(".git").exists(),
        "the fixture must never initialize over an existing repository"
    );
    leftover_git(&repo, &["init", "-q", "-b", "main"]);
    // Git for Windows' system config can check out CRLF, while Core's Git
    // excludes system config. Keep both views byte-identical in this repo.
    leftover_git(&repo, &["config", "--local", "core.autocrlf", "false"]);
    std::fs::write(repo.join("README.md"), "base\n").unwrap();
    (dir, repo)
}

/// A scratch repository with one commit on `main` and a task worktree cut from it.
pub fn leftover_fixture(label: &str, task_id: &str) -> LeftoverFixture {
    let (dir, repo) = leftover_repo();
    leftover_commit(&repo, "init");
    let cfg = crate::worktree::WorktreesConfig {
        root: Some(dir.join("worktrees").to_string_lossy().into_owned()),
        hydrate_enabled: false,
        ..Default::default()
    };
    let wt = crate::worktree::create_task_worktree(&cfg, task_id, label, &repo.to_string_lossy())
        .unwrap()
        .unwrap();
    LeftoverFixture { dir, repo, wt }
}

pub fn git_before_path_override() -> String {
    #[cfg(windows)]
    {
        prefrontal_process::git_shells()
            .unwrap()
            .sh
            .with_file_name("git.exe")
            .display()
            .to_string()
    }
    #[cfg(unix)]
    {
        let output = std::process::Command::new("sh")
            .args(["-c", "command -v git"])
            .output()
            .unwrap();
        assert!(output.status.success());
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    }
}

pub fn init_git_repo(dir: &std::path::Path) -> String {
    std::fs::create_dir_all(dir).unwrap();
    assert!(
        !dir.join(".git").exists(),
        "fixture must not reuse a Git repository"
    );
    std::fs::write(dir.join("README.md"), "test\n").unwrap();
    let run = |args: &[&str]| {
        let status = Command::git()
            .arg("-C")
            .arg(prefrontal_process::git_path(dir).as_ref())
            .args(args)
            .status()
            .expect("run git");
        assert!(status.success(), "git {args:?} failed");
    };
    // Name the branch: `git init` otherwise takes `init.defaultBranch` from the machine,
    // and the tests that check out `main` by name would fail wherever it is something
    // else.
    run(&["-c", "core.autocrlf=false", "init", "-b", "main"]);
    // Pinned checkouts must preserve the LF bytes written by the fixture.
    run(&["config", "--local", "core.autocrlf", "false"]);
    // Fixture checkouts also run plain Git as a stand-in for worker tools.
    #[cfg(windows)]
    run(&["config", "core.longpaths", "true"]);
    run(&["config", "user.email", "alfonso-test@example.com"]);
    run(&["config", "user.name", "Alfonso Test"]);
    run(&["add", "README.md"]);
    run(&["commit", "-m", "init"]);
    git_head_for_directory(dir).expect("git head")
}

/// A spec campaign fires only in a repository with a commit.
pub fn ensure_git_repo(dir: &std::path::Path) {
    if !dir.join(".git").exists() {
        init_git_repo(dir);
    }
}
