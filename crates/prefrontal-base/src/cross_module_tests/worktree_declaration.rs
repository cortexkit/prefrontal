use crate::worktree::fixture::*;
use crate::worktree::*;
use std::path::Path;

/// A declared file inside a wholly untracked directory must be visible to
/// the finalization contract's declared-dirt check. Git's default status
/// collapses the directory to one `?? dir/` line, which the contract's
/// equality match cannot pair with the declared leaf, so completion accepted
/// a delivery whose declared implementation was never committed.
#[test]
fn dirty_status_lists_untracked_leaves_so_declared_files_in_new_dirs_are_seen() {
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-status-leaves");
    init_repo(&repo);
    std::fs::create_dir_all(repo.join("new-module")).unwrap();
    std::fs::write(repo.join("new-module/implementation.txt"), "x\n").unwrap();
    let path = repo.to_string_lossy().into_owned();
    let status = read_worktree_dirty_status(&path).unwrap();
    assert!(
        status.contains("new-module/implementation.txt"),
        "status must name the leaf, not the collapsed directory: {status:?}"
    );
    let declared = vec!["new-module/implementation.txt".to_string()];
    let (declared_dirt, stray) =
        crate::finalization_contract::classify_declared_set_dirtiness(&status, &declared);
    assert!(
        declared_dirt.contains("new-module/implementation.txt"),
        "the declared leaf must count as declared dirt: declared={declared_dirt:?} stray={stray:?}"
    );
    assert!(stray.is_empty(), "nothing else is dirty: {stray:?}");
    let _ = std::fs::remove_dir_all(&repo);
}

// The whole path, not just the decoder: the shipped status reader, Git's own
// quoting, and the real completion decision. A declared non-ASCII file left
// uncommitted must refuse completion exactly as an ASCII one does; before the
// escapes were decoded it was classified as unrelated dirt and the contract
// certified a delivery whose declared implementation was never committed
// .
#[test]
fn a_declared_non_ascii_file_left_uncommitted_refuses_completion() {
    use crate::finalization_contract::{
        check_mason_contract, MasonContractFailure, MasonResult, WorktreeObservation,
    };
    if !git_available() {
        return;
    }
    let repo = unique_tmp("wt-quoted-declaration");
    let base_sha = init_repo(&repo);
    let path = repo.to_string_lossy().into_owned();
    // Git's default, stated here so the test does not inherit operator config.
    git(&path, &["config", "core.quotePath", "true"]).unwrap();
    std::fs::write(repo.join("report.md"), "committed report\n").unwrap();
    git(&path, &["add", "report.md"]).unwrap();
    fixture_git(Path::new(&path), &["commit", "-m", "report"]);
    let head = read_worktree_head_sha(&path).unwrap();
    let worktree = TaskWorktree {
        path: path.clone(),
        branch: "unused".into(),
        base_sha,
        repo_root: path.clone(),
        hydrated_paths: vec![],
        hydration_errors: vec![],
        launch_hydration_omissions: Vec::new(),
        hydration_pending: false,
        pending_create: false,
        project_id_hint: None,
        execution_binding: None,
        uncommitted_parent_entries: Vec::new(),
        build_output_removed: None,
        checkout_sha: None,
        git_admin_id: None,
    };
    let check = |filename: &str| {
        std::fs::write(repo.join(filename), "uncommitted implementation\n").unwrap();
        let status = read_worktree_dirty_status(&path).unwrap();
        let result = MasonResult {
            status: "completed".into(),
            changed_files: vec!["report.md".into(), filename.into()],
            commit_sha: Some(head.clone()),
            mutation_evidence: None,
            confidence: None,
            least_confident: None,
            repair: None,
        };
        let outcome =
            check_mason_contract(Some(&result), Some(&worktree), || WorktreeObservation {
                dirty_status: Some(status.clone()),
                head_sha: Some(head.clone()),
                tracked_tree_paths: Some(Vec::new()),
                directory_missing: false,
            });
        std::fs::remove_file(repo.join(filename)).unwrap();
        outcome
    };
    let ascii = check("implementation.rs");
    assert!(
        matches!(ascii, Err(MasonContractFailure::WorktreeDirty { .. })),
        "ASCII control must refuse: {ascii:?}"
    );
    let unicode = check("実装.rs");
    let _ = std::fs::remove_dir_all(&repo);
    assert!(
        matches!(unicode, Err(MasonContractFailure::WorktreeDirty { .. })),
        "a declared non-ASCII implementation must not be certified complete: {unicode:?}"
    );
}
