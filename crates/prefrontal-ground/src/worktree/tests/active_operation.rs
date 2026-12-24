use super::{
    active_operation_marker_paths, active_worktree_operation, git, ACTIVE_OPERATION_MARKERS,
};

#[test]
fn active_operation_is_read_with_one_git_call_and_finds_later_markers() {
    // One `git rev-parse --git-path` call answers every marker; the gate must
    // still see a marker that is not first in the list (cherry-pick is fourth).
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let base = prefrontal_test_support::scratch_root()
        .join(format!("wt-active-op-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&base).unwrap();
    let repo = base.to_string_lossy().to_string();
    git(&repo, &["init", "-q"]).unwrap();
    assert_eq!(active_worktree_operation(&repo).unwrap(), None);
    let paths = active_operation_marker_paths(&repo).unwrap();
    assert_eq!(paths.len(), ACTIVE_OPERATION_MARKERS.len());
    std::fs::write(&paths[3], "deadbeef\n").unwrap();
    assert_eq!(
        active_worktree_operation(&repo).unwrap(),
        Some("cherry-pick")
    );
    std::fs::write(&paths[2], "deadbeef\n").unwrap();
    assert_eq!(
        active_worktree_operation(&repo).unwrap(),
        Some("merge"),
        "earlier marker wins when several are present"
    );
    let _ = std::fs::remove_dir_all(&base);
}
