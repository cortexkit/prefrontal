use super::*;

/// The review as a caller gets it after selecting `requested`, and what it was told about
/// names that select nothing. With `narrow`, Git is asked only for the requested files.
fn selected_review(
    worktree: &TaskWorktree,
    requested: &Value,
    narrow: bool,
    git: impl Fn(&str, &[&str], &[u8]) -> Result<Vec<u8>, String>,
) -> (GitReview, Vec<String>) {
    let requested = requested.as_array().unwrap();
    let mut review =
        git_review_at(Some(worktree), None, None, narrow.then_some(requested), git).unwrap();
    let notices = select_review_files(&mut review, Some(requested), Some(worktree), None);
    (review, notices)
}

#[test]
fn requested_paths_load_only_their_patches_and_give_the_whole_reads_review() {
    let repo = budget_fixture_repo("requested-paths");
    let root = Path::new(&repo);
    for directory in ["src", "wide", "generated"] {
        std::fs::create_dir(root.join(directory)).unwrap();
    }
    let source: String = (0..20)
        .map(|line| format!("// line {line}\n"))
        .chain(["#[cfg(test)]\nmod tests {\n    fn check() {}\n}\n".into()])
        .collect();
    std::fs::write(root.join("src/old.rs"), &source).unwrap();
    std::fs::write(root.join("src/gone.rs"), "fn gone() -> u8 { 7 }\n").unwrap();
    let wide = |index: usize| root.join(format!("wide/{index:02}.txt"));
    for index in 0..60 {
        std::fs::write(wide(index), "before\n").unwrap();
    }
    let base = budget_fixture_commit(&repo, "base");
    std::fs::remove_file(root.join("src/old.rs")).unwrap();
    std::fs::write(
        root.join("src/new.rs"),
        format!("fn added() {{}}\n{source}"),
    )
    .unwrap();
    std::fs::remove_file(root.join("src/gone.rs")).unwrap();
    for index in 0..60 {
        std::fs::write(wide(index), "after\n").unwrap();
    }
    let unrelated: String = (0..20_000).map(|row| format!("// row {row}\n")).collect();
    std::fs::write(root.join("generated/table.rs"), &unrelated).unwrap();
    budget_fixture_commit(&repo, "candidate");
    let worktree = budget_fixture_worktree(&repo, base);

    // What a reader sees is rendered from the selected review, so equal reviews give equal
    // text, offsets, marks and counts.
    for (requested, files, line) in [
        (json!(["src/new.rs"]), 1, "+fn added() {}"),
        (json!(["src/old.rs -> src/new.rs"]), 1, "+fn added() {}"),
        (json!(["src/gone.rs"]), 1, "-fn gone() -> u8 { 7 }"),
        (json!(["src/", "absent.rs"]), 2, "+fn added() {}"),
        (json!(["wide/"]), 60, "+after"),
    ] {
        let read = std::cell::Cell::new(0);
        let loaded = selected_review(&worktree, &requested, true, |repo, args, input| {
            let output = git_bytes_with_input(repo, args, input)?;
            read.set(read.get() + output.len());
            Ok(output)
        });
        let whole = selected_review(&worktree, &requested, false, git_bytes_with_input);
        assert_eq!(format!("{loaded:?}"), format!("{whole:?}"), "{requested}");
        assert_eq!(loaded.0.files.len(), files, "{requested}");
        assert!(
            loaded.0.files.iter().any(|file| file.hunks.contains(line)),
            "{requested}"
        );
        assert!(
            read.get() < unrelated.len(),
            "{requested} read {} bytes, so it read the unrelated file too",
            read.get()
        );
        if let Some(renamed) = loaded.0.files.iter().find(|file| file.path == "src/new.rs") {
            assert_eq!(renamed.rename_from.as_deref(), Some("src/old.rs"));
            assert_eq!(renamed.cfg_test_regions.len(), 1);
        }
    }
    std::fs::remove_dir_all(&repo).unwrap();
}

#[test]
fn requested_paths_that_git_would_pair_as_a_new_rename_come_from_the_whole_diff() {
    let repo = budget_fixture_repo("requested-rename-limit");
    let root = Path::new(&repo);
    let lines = |from: usize| -> String {
        (from..from + 30)
            .map(|line| format!("line {line}\n"))
            .collect()
    };
    std::fs::write(root.join("a.txt"), lines(0)).unwrap();
    std::fs::write(root.join("b.txt"), lines(100)).unwrap();
    let base = budget_fixture_commit(&repo, "base");
    for (from, to, start) in [("a.txt", "c.txt", 0), ("b.txt", "d.txt", 100)] {
        std::fs::remove_file(root.join(from)).unwrap();
        std::fs::write(root.join(to), format!("{}tail\n", lines(start))).unwrap();
    }
    budget_fixture_commit(&repo, "candidate");
    // Two deleted and two added files exceed this limit, so the whole range has no renames.
    // One of each stays below it, and Git would call that pair a rename.
    git_text(&repo, &["config", "diff.renameLimit", "1"]).unwrap();
    let worktree = budget_fixture_worktree(&repo, base);

    let requested = json!(["a.txt", "c.txt"]);
    let loaded = selected_review(&worktree, &requested, true, git_bytes_with_input);
    let whole = selected_review(&worktree, &requested, false, git_bytes_with_input);
    std::fs::remove_dir_all(&repo).unwrap();
    assert_eq!(format!("{loaded:?}"), format!("{whole:?}"));
    let files = &loaded.0.files;
    assert_eq!(files.len(), 2);
    assert!(files.iter().all(|file| file.rename_from.is_none()));
    assert!(files.iter().all(|file| !file.hunks.is_empty()));
}

#[test]
fn a_claims_page_needs_the_delivered_commit_but_not_its_diff() {
    let repo = budget_fixture_repo("claims-without-diff");
    let root = Path::new(&repo);
    std::fs::write(root.join("logic.rs"), "fn before() {}\n").unwrap();
    let base = budget_fixture_commit(&repo, "base");
    std::fs::write(root.join("logic.rs"), "fn after() {}\n").unwrap();
    budget_fixture_commit(&repo, "candidate");
    // Git reads this file for every diff, and for no commit lookup.
    git_text(&repo, &["config", "diff.orderFile", "absent-order"]).unwrap();
    let worktree = budget_fixture_worktree(&repo, base);
    assert!(git_review(Some(&worktree)).is_err());

    let result = format!(
        "<alfonso_background_result>{}</alfonso_background_result>",
        json!({
            "status": "completed",
            "mutation_evidence": [{
                "control": "break the logic",
                "expected_red": "logic_runs",
                "captured_output": "",
                "applied_evidence": "src/absent.rs:1: fn broken() {}",
                "outcome": "not_reached",
            }],
        })
    );
    let page = render_selected_review_package(
        "wi_claims_page",
        Some(&result),
        Some(&worktree),
        &json!({"delivery": "full", "offset": 0}),
    );
    std::fs::remove_dir_all(&repo).unwrap();
    assert!(page.starts_with("[4 WORKER CLAIMS]"), "{page}");
    // Only a look into the delivered commit shows that it has no such file.
    assert!(
        page.contains("applied evidence doesn't name a delivered file and line"),
        "{page}"
    );
}
