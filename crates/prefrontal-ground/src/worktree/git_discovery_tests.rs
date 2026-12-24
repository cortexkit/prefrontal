use super::*;

fn linked_checkout(source: &Path, checkout: &Path, branch: &str) {
    git(
        &source.to_string_lossy(),
        &[
            "worktree",
            "add",
            "-b",
            branch,
            &prefrontal_process::git_path(checkout).to_string_lossy(),
        ],
    )
    .unwrap();
}

#[test]
fn removal_discovers_primary_with_one_git_child_and_no_roster() {
    let scratch = prefrontal_test_support::ScratchDir::new("removal-primary-lookup");
    let root = scratch.path().canonicalize().unwrap();
    let repo = root.join("repo");
    std::fs::create_dir(&repo).unwrap();
    super::super::fixture::init_repo(&repo);
    let target = root.join("target-seat");
    linked_checkout(&repo, &target, "target-seat");
    let linked = root.join("other-seat");
    linked_checkout(&repo, &linked, "other-seat");
    linked_checkout(&repo, &root.join("third-seat"), "third-seat");

    let source = repo.to_string_lossy();
    let common = repo.join(".git");
    let common_text = common.to_string_lossy();
    let target = target.to_string_lossy();
    let probes = || git_command_count_for_test(&source, "rev-parse");
    let lists = || {
        git_command_count_for_test(&source, "worktree list")
            + git_command_count_for_test(&common_text, "worktree list")
    };
    let before = (probes(), lists());
    validate_registered_removal(&target, &source, Some("target-seat")).unwrap();
    assert_eq!((probes() - before.0, lists() - before.1), (1, 0));

    validate_registered_removal(&target, &linked.to_string_lossy(), Some("target-seat")).unwrap();
    validate_registered_removal(&target, &common_text, Some("target-seat")).unwrap();
    assert!(
        validate_registered_removal(&target, &source, Some("other-seat"))
            .unwrap_err()
            .contains("branch does not match")
    );
    let nested = repo.join("ordinary-subdirectory");
    std::fs::create_dir(&nested).unwrap();
    assert!(validate_registered_removal(&target, &nested.to_string_lossy(), None).is_err());

    #[cfg(unix)]
    {
        let alias = root.join("alias");
        std::os::unix::fs::symlink(&root, &alias).unwrap();
        validate_registered_removal(&target, &alias.join("repo").to_string_lossy(), None).unwrap();
    }

    std::fs::write(
        common.join("worktrees/other-seat/gitdir"),
        "../moved/.git\n",
    )
    .unwrap();
    assert!(validate_registered_removal(&target, &linked.to_string_lossy(), None).is_err());
    std::fs::remove_file(common.join("worktrees/target-seat/gitdir")).unwrap();
    assert!(validate_registered_removal(&target, &source, None).is_err());
}
