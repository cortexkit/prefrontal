use super::*;

#[test]
fn a_file_turned_into_a_symlink_keeps_the_delivery_diff() {
    let worktree = delivery_history_fixture("delivery-typechange", "main");
    let src = Path::new(&worktree.path).join("src");
    let worker = src.join("worker.rs");
    std::fs::write(src.join("lib.rs"), "fn lib() -> u8 { 2 }\n").unwrap();
    std::fs::remove_file(&worker).unwrap();
    std::os::unix::fs::symlink("lib.rs", &worker).unwrap();
    let link = budget_fixture_commit(&worktree.path, "worker.rs becomes a link to lib.rs");
    let forward = git_review(Some(&worktree));

    std::fs::remove_file(&worker).unwrap();
    std::fs::write(&worker, "fn worker() {}\n").unwrap();
    let file = budget_fixture_commit(&worktree.path, "worker.rs is a regular file again");
    let backward = git_review_for_range_with_git(
        Some(&worktree),
        Some(&format!("{link}..{file}")),
        git_bytes_with_input,
    );
    std::fs::remove_dir_all(&worktree.repo_root).unwrap();

    let forward = forward.unwrap();
    let paths: Vec<_> = forward
        .files
        .iter()
        .map(|file| file.path.as_str())
        .collect();
    assert_eq!(paths, ["src/lib.rs", "src/worker.rs"]);
    assert_eq!(forward.files[1].hunks.matches("@@ -").count(), 2);
    assert!(forward.files[1].hunks.contains("+lib.rs"));

    let backward = backward.unwrap();
    assert_eq!(backward.files.len(), 1);
    let worker = &backward.files[0];
    assert_eq!(worker.path, "src/worker.rs");
    assert!(worker.hunks.contains("-lib.rs"));
    assert!(worker.hunks.contains("+fn worker() {}"));
}

#[test]
fn a_range_with_a_symlink_type_change_keeps_each_files_hunks() {
    let repo = budget_fixture_repo("range-typechange");
    let root = Path::new(&repo);
    let name = "link\tname";
    std::fs::write(root.join(name), "x\n").unwrap();
    std::fs::write(root.join("z.txt"), "z\n").unwrap();
    let base = budget_fixture_commit(&repo, "one");
    std::fs::remove_file(root.join(name)).unwrap();
    std::os::unix::fs::symlink("z.txt", root.join(name)).unwrap();
    std::fs::write(root.join("z.txt"), "zz\n").unwrap();
    let head = budget_fixture_commit(&repo, "two");
    let forward = range_snapshot::read_commit_range(root, &base, &head);
    let backward = range_snapshot::read_commit_range(root, &head, &base);
    std::fs::remove_dir_all(&repo).unwrap();

    for (range, link_lines, z_lines) in [
        (forward, ["-x", "+z.txt"], ["-z", "+zz"]),
        (backward, ["-z.txt", "+x"], ["-zz", "+z"]),
    ] {
        let range = range.unwrap();
        assert_eq!(range.files.len(), 2);
        let link = range.files.iter().find(|file| file.path == name).unwrap();
        assert_eq!(link.status, "type_changed");
        assert!(link_lines
            .iter()
            .all(|line| link.hunks.lines().any(|hunk| hunk == *line)));
        assert!(!link.hunks.contains("new file mode"));
        assert!(!link.hunks.contains("diff --git"));
        let z = range
            .files
            .iter()
            .find(|file| file.path == "z.txt")
            .unwrap();
        assert!(
            z_lines
                .iter()
                .all(|line| z.hunks.lines().any(|hunk| hunk == *line)),
            "z.txt carries another file's hunks: {:?}",
            z.hunks
        );
    }
}
