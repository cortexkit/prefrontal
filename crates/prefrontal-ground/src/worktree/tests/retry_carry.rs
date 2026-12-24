use super::*;

fn conflict_fixture() -> (prefrontal_test_support::ScratchDir, String, String, String) {
    let root = prefrontal_test_support::ScratchDir::new("retry-conflict-base");
    let base = init_repo(root.path());
    let repo = root.path().to_str().unwrap();
    git(repo, &["config", "user.name", "Retry fixture"]).unwrap();
    git(repo, &["config", "user.email", "retry@example.invalid"]).unwrap();
    std::fs::write(root.path().join("README.md"), "worker version\n").unwrap();
    git(repo, &["commit", "-qam", "worker changes"]).unwrap();
    let tip = repository_head_sha(repo).unwrap();
    git(repo, &["reset", "--hard", &base]).unwrap();
    std::fs::write(root.path().join("README.md"), "campaign version\n").unwrap();
    git(repo, &["commit", "-qam", "campaign progress"]).unwrap();
    let moved = repository_head_sha(repo).unwrap();
    (root, base, tip, moved)
}

#[test]
fn retry_preserved_diff_conflict_keeps_old_base_with_message() {
    let (root, base, tip, moved) = conflict_fixture();
    let repo = root.path().to_str().unwrap();
    let carried =
        carry_retry_to_base(repo, &base, &tip, &moved, &RetryPreservationControl::new()).unwrap();
    assert_eq!(carried.tip, tip);
    assert_eq!(carried.dispatch_base, base);
    assert!(
        carried.skipped_report.contains("conflicts")
            && carried.skipped_report.contains("keeping old dispatch base"),
        "{}",
        carried.skipped_report
    );
    assert_eq!(
        git(repo, &["show", &format!("{}:README.md", carried.tip)]).unwrap(),
        "worker version"
    );
    assert_eq!(repository_head_sha(repo).unwrap(), moved);
}

#[cfg(unix)]
#[test]
fn retry_carry_distinguishes_translated_conflicts_from_git_errors_by_status() {
    let (root, base, tip, moved) = conflict_fixture();
    let repo = root.path().to_str().unwrap();
    let bin = prefrontal_test_support::ScratchDir::new("retry-merge-tree-shim");
    // The command whose exit code tells a conflict from a failure.
    let merge = if prefrontal_process::git_at_least(2, 38) {
        "merge-tree"
    } else {
        "merge-file"
    };
    let carry = |name, exit_code, diagnostic| {
        let script = format!(
            "#!/bin/sh\ncase \" $* \" in\n  *' {merge} '*) printf '%s\\n' '{diagnostic}'; exit {exit_code};;\nesac\nexec git \"$@\"\n"
        );
        let git = prefrontal_test_support::write_fake_tool(bin.path(), name, script).unwrap();
        let control = RetryPreservationControl::with_git_for_test(git, Duration::from_secs(30));
        carry_retry_to_base(repo, &base, &tip, &moved, &control)
    };

    let carried = carry("conflicted-git", 1, "KONFLIKT (Inhalt): README.md").unwrap();
    assert!(matches!(carried.carried, Carried::HeldBack { .. }));
    assert_eq!(carried.tip, tip);
    assert_eq!(carried.dispatch_base, base);

    let error = carry("failed-git", 128, "fatal: could not read CONFLICT").unwrap_err();
    assert!(error.contains("fatal: could not read CONFLICT"), "{error}");
}
