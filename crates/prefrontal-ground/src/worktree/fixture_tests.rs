//! Scratch Git repositories.

use super::*;

pub fn git_available() -> bool {
    Command::new("git")
        .arg("--version")
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

pub fn unique_tmp(prefix: &str) -> PathBuf {
    let p = prefrontal_test_support::scratch_root().join(format!(
        "{prefix}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&p).unwrap();
    std::fs::canonicalize(p).unwrap()
}

/// A fresh git repo with one commit; returns (repo_root, base_sha).
pub fn init_repo(dir: &Path) -> String {
    fixture_git(dir, &["init", "-q", "-b", "main"]);
    // Fixture blobs and byte-exact assertions use LF on every OS.
    fixture_git(dir, &["config", "--local", "core.autocrlf", "false"]);
    std::fs::write(dir.join("README.md"), "hello\n").unwrap();
    fixture_git(dir, &["add", "-A"]);
    fixture_git(dir, &["commit", "-q", "-m", "init"]);
    git(&dir.to_string_lossy(), &["rev-parse", "HEAD"]).unwrap()
}

/// Run git in `dir` with a fixture identity passed on the command line, so no
/// repository config is written. Disable auto maintenance because its
/// background writes can race cleanup of these short-lived repositories.
pub fn fixture_git(dir: &Path, args: &[&str]) -> String {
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
        .args([
            "-c",
            "user.email=t@t.t",
            "-c",
            "user.name=t",
            "-c",
            "gc.auto=0",
            "-c",
            "maintenance.auto=false",
        ])
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

pub fn canonical_hydration_scratch(label: &str) -> (prefrontal_test_support::ScratchDir, PathBuf) {
    let scratch = prefrontal_test_support::ScratchDir::new(label);
    // Resolve the test-owned directory once, not selected files beneath it.
    // This removes macOS's /var alias without trusting fixture symlinks.
    let root = std::fs::canonicalize(scratch.join("")).unwrap();
    (scratch, root)
}
