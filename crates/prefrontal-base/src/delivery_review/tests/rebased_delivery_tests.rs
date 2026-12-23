use super::*;

fn rewritten_worker(label: &str) -> TaskWorktree {
    let mut worktree = delivery_history_fixture(label, "release");
    std::fs::write(format!("{}/dispatch-only.txt", worktree.path), "dispatch\n").unwrap();
    worktree.base_sha = budget_fixture_commit(&worktree.path, "old dispatch history");
    // Rewrite the candidate onto release, dropping the old dispatch commit entirely.
    git_text(&worktree.path, &["reset", "--hard", "release"]).unwrap();
    worktree
}

#[test]
fn delivery_with_nonancestor_recorded_base_uses_the_named_integration_merge_base() {
    let worktree = rewritten_worker("nonancestor-history");
    commit_worker_change(&worktree);
    assert!(!git_success(
        &worktree.path,
        &["merge-base", "--is-ancestor", &worktree.base_sha, "HEAD"]
    ));
    let integration = git_text(&worktree.repo_root, &["rev-parse", "release"]).unwrap();
    let rendered = render_review_package("wi_nonancestor", None, Some(&worktree));
    assert!(
        rendered.contains(&format!(
            "base {} (merge base with release; recorded dispatch base {} is not an ancestor (rebased delivery))",
            short_sha(&integration),
            short_sha(&worktree.base_sha)
        )),
        "{rendered}"
    );
    assert!(rendered.contains("1 files · +1/-1"), "{rendered}");
    assert!(rendered.contains("+fn worker() -> u8 { 1 }"), "{rendered}");
    assert!(!rendered.contains("dispatch-only.txt"), "{rendered}");
    std::fs::remove_dir_all(&worktree.repo_root).unwrap();
}

#[test]
fn files_mode_keeps_rebased_delivery_small_without_hiding_selected_diff_only_paths() {
    let worktree = rewritten_worker("rebased-files-inventory");
    let checkout = Path::new(&worktree.path);
    let probe_path = |index: usize| format!("upstream/probe/file-{index:02}.rs");
    let root_path = |index: usize| format!("upstream-{index:03}-{}.rs", "x".repeat(220));
    let result = format!(
        "<alfonso_background_result>{}</alfonso_background_result>",
        json!({
            "status": "completed",
            "summary": "Updated worker logic",
            "changed_files": ["src/worker.rs", "src/already_integrated.rs"],
        })
    );
    let show = |params| {
        render_selected_review_package("wi_rebased", Some(&result), Some(&worktree), &params)
    };

    std::fs::create_dir_all(checkout.join("upstream/probe")).unwrap();
    for index in 0..20 {
        std::fs::write(checkout.join(probe_path(index)), "// upstream\n").unwrap();
    }
    commit_worker_change(&worktree);
    let short = show(json!({"delivery": "files"}));
    assert!(short.contains("20 branch-diff-only paths"), "{short}");
    for index in 0..20 {
        assert!(short.contains(&probe_path(index)), "{short}");
    }

    for index in 20..25 {
        std::fs::write(checkout.join(probe_path(index)), "// upstream\n").unwrap();
    }
    // Root-level paths cannot be grouped under a directory, so these long names would fill the reply.
    for index in 0..520 {
        std::fs::write(checkout.join(root_path(index)), "// upstream\n").unwrap();
    }
    budget_fixture_commit(&worktree.path, "carry hundreds of upstream paths");

    let compact = show(json!({"delivery": "files"}));
    assert!(compact.contains("is not an ancestor (rebased delivery)"));
    assert!(compact.contains("545 branch-diff-only paths are not settled"));
    assert!(compact.contains("summary: Updated worker logic"));
    assert!(compact.contains("src/worker.rs  +1/-1"));
    assert!(compact.contains("src/already_integrated.rs  +0/-0 (declared; not in branch diff)"));
    assert!(!compact.contains("upstream"));
    assert!(!compact.contains("FILES MODE CUT"));
    assert!(estimated_tokens(compact.len()) < 2_000, "{compact}");

    // The work tool passes its `paths` argument to the inventory as `files`.
    let selected = show(json!({"delivery": "files", "files": ["upstream/probe/", root_path(0)]}));
    assert!(selected.contains("[DIFF-ONLY PATHS]"), "{selected}");
    assert!(selected.contains(&root_path(0)), "{selected}");
    assert!(!selected.contains(&root_path(1)), "{selected}");
    for index in 0..25 {
        assert!(selected.contains(&probe_path(index)), "{selected}");
    }
    std::fs::remove_dir_all(&worktree.repo_root).unwrap();
}
