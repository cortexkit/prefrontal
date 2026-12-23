use super::*;

#[test]
fn retry_preservation_does_not_stage_gitignored_root_files() {
    if !isolated_git_identity_process(
        "worktree::tests::retry_ignored::retry_preservation_does_not_stage_gitignored_root_files",
    ) {
        return;
    }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    let repo = Path::new(&worktree.repo_root);
    configure_fixture_owner(repo);
    fixture_commit(repo, ".gitignore", "/ARCHITECTURE.md\n");
    git(&worktree.path, &["merge", "--ff-only", "main"]).unwrap();
    write_hydration_manifest(
        &worktree.path,
        &HydrationManifest {
            version: HYDRATION_MANIFEST_VERSION,
            roots: [PARTIALLY_TRACKED_HYDRATE_DIR.into()].into(),
            ..Default::default()
        },
    )
    .unwrap();
    let root = Path::new(&worktree.path);
    std::fs::write(root.join("README.md"), "edited tracked file\n").unwrap();
    std::fs::write(root.join("new.rs"), "// new source\n").unwrap();
    std::fs::write(root.join("ARCHITECTURE.md"), "ignored local architecture\n").unwrap();
    git(&worktree.path, &["check-ignore", "--", "ARCHITECTURE.md"]).unwrap();

    let preserved = preserve_retry_tip(
        &worktree,
        "bg_identity",
        &worktree.repo_root,
        &RetryPreservationControl::new(),
    )
    .unwrap();
    let show = |path| {
        git(
            &worktree.path,
            &["show", &format!("{}:{path}", preserved.tip)],
        )
    };
    assert_eq!(show("README.md").unwrap(), "edited tracked file");
    assert_eq!(show("new.rs").unwrap(), "// new source");
    assert!(
        show("ARCHITECTURE.md").is_err(),
        "ignored file in retry commit"
    );
    assert_eq!(
        std::fs::read_to_string(root.join("ARCHITECTURE.md")).unwrap(),
        "ignored local architecture\n"
    );
}

#[test]
fn reclaim_preservation_keeps_force_added_ignored_files_out_of_git() {
    if !isolated_git_identity_process(
        "worktree::tests::retry_ignored::reclaim_preservation_keeps_force_added_ignored_files_out_of_git",
    ) {
        return;
    }
    let (_scratch, worktree) = identity_free_worktree_fixture();
    let repo = Path::new(&worktree.repo_root);
    let root = Path::new(&worktree.path);
    configure_fixture_owner(repo);
    fixture_commit(repo, ".gitignore", "/README.md\n/STRUCTURE.md\n");
    git(&worktree.path, &["merge", "--ff-only", "main"]).unwrap();
    std::fs::write(root.join("README.md"), "tracked despite ignore\n").unwrap();
    std::fs::write(root.join("new.rs"), "// new source\n").unwrap();
    std::fs::write(root.join("STRUCTURE.md"), "staged ignored file\n").unwrap();
    git(&worktree.path, &["add", "-f", "--", "STRUCTURE.md"]).unwrap();
    std::fs::write(root.join("STRUCTURE.md"), "edited after staging\n").unwrap();

    let WipCommitOutcome::Failed(reason) = commit_worktree_changes(&worktree.path, "bg_identity")
    else {
        panic!("an open work item still owns the staged ignored file");
    };
    assert!(is_untracked_preservation_refusal(&reason), "{reason}");
    assert!(reason.contains("STRUCTURE.md"), "{reason}");
    assert_eq!(
        git(&worktree.path, &["show", "HEAD:README.md"]).unwrap(),
        "base"
    );
    assert!(git(&worktree.path, &["show", "HEAD:STRUCTURE.md"]).is_err());
    assert_eq!(
        git(&worktree.path, &["show", ":STRUCTURE.md"]).unwrap(),
        "staged ignored file"
    );

    let outcome =
        commit_released_worktree_changes(&worktree.path, "bg_identity", &worktree.base_sha);
    assert!(
        matches!(outcome, WipCommitOutcome::Committed(_)),
        "{outcome:?}"
    );
    assert_eq!(
        git(&worktree.path, &["show", "HEAD:README.md"]).unwrap(),
        "tracked despite ignore"
    );
    assert_eq!(
        git(&worktree.path, &["show", "HEAD:new.rs"]).unwrap(),
        "// new source"
    );
    assert!(git(&worktree.path, &["show", "HEAD:STRUCTURE.md"]).is_err());
    assert!(git(&worktree.path, &["show", ":STRUCTURE.md"]).is_err());
    assert_eq!(
        std::fs::read_to_string(root.join("STRUCTURE.md")).unwrap(),
        "edited after staging\n"
    );
}
