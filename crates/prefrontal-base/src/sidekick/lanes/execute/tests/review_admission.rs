use super::*;

fn tracked_changes(repo: &Repo) {
    for path in [
        "w-deleted.rs",
        "x-original.rs",
        "y-staged.rs",
        "z-modified.rs",
    ] {
        let name = path.trim_end_matches(".rs").replace('-', "_");
        repo.write(
            path,
            &format!("// Before.\nfn {name}() {{ let unchanged_body = true; }}\n"),
        );
    }
    repo.git(&["add", "."]);
    repo.git(&["commit", "-qm", "tracked baseline"]);
    repo.git(&["rm", "w-deleted.rs"]);
    repo.git(&["mv", "x-original.rs", "x-renamed.rs"]);
    repo.write(
        "x-renamed.rs",
        "// Renamed.\nfn x_original() { let unchanged_body = true; }\n",
    );
    repo.write(
        "y-staged.rs",
        "// Staged.\nfn y_staged() { let unchanged_body = true; }\n",
    );
    repo.git(&["add", "x-renamed.rs", "y-staged.rs"]);
    repo.write(
        "z-modified.rs",
        "// Modified.\nfn z_modified() { let unchanged_body = true; }\n",
    );
}

fn scratch_files(repo: &Repo, count: usize) {
    for index in 0..count {
        repo.write(&format!("red-scratch/{index:03}.rs"), "// Scratch.\n");
    }
}

fn reviewer() -> Backend {
    Backend {
        reply: Some(r#"{"flags":[]}"#.into()),
        ..Backend::default()
    }
}

#[tokio::test(start_paused = true)]
async fn review_whose_routes_run_out_names_the_runners_retry_time() {
    let repo = Repo::new();
    repo.write("comment.rs", "// Changed comment.\n");
    // Every run on every route fails with a transient error asking for 30 s.
    // (A refusal before any run starts no longer runs a slot out of routes: the
    // lane waits it out on the same session.)
    let refused = StageError {
        detail: None,
        code: "provider_overloaded".into(),
        message: "the provider is overloaded; retry after 30 s".into(),
        transient: Some(Transient {
            retry_after: Some(Duration::from_secs(30)),
            same_route: true,
            ..Default::default()
        }),
    };
    let backend = Backend {
        part_replies: [(1, Err(refused))].into(),
        ..Backend::default()
    };
    let before = crate::routing_wait::now_ms() as u64;
    let result = review(&repo, &backend, "uncommitted", &[], limits()).await;
    let after = crate::routing_wait::now_ms() as u64;
    assert!(!result.answered, "{}", result.text);
    let CoverageState::Incomplete(Incomplete::RoutesExhausted(exhaustion)) =
        &result.report.coverage[0].state
    else {
        panic!("{}", result.text);
    };
    let at = exhaustion.retry_at_ms.expect(&result.text);
    assert!(
        (before + 30_000..=after + 30_000).contains(&at),
        "{at} not 30 s after the failure ({before}..={after}): {}",
        result.text
    );
    let named = chrono::DateTime::from_timestamp_millis(at as i64)
        .unwrap()
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    assert!(
        result.text.starts_with(&format!("Refused (review_routes_exhausted): No file was checked: every model attempt failed, so this is not a pass. Retry the review after {named}, the earliest time routing named.")),
        "{}",
        result.text
    );
    assert!(result.text.contains("retry after 30 s"), "{}", result.text);
}

fn change_heredoc_line(repo: &Repo, line: &str) {
    repo.write("fixture.sh", "cat <<'FIXTURE'\nFIXTURE\n");
    repo.git(&["add", "fixture.sh"]);
    repo.git(&["commit", "-qm", "shell fixture"]);
    repo.write("fixture.sh", &format!("cat <<'FIXTURE'\n{line}\nFIXTURE\n"));
}

#[tokio::test]
async fn review_checks_the_changed_comment_inside_a_shell_heredoc() {
    let repo = Repo::new();
    let comment = "# Write directly to stderr to bypass capture.";
    change_heredoc_line(&repo, &format!("  {comment}"));
    let backend = Backend {
        reply: Some(
            serde_json::json!({"flags": [{
                "path": "fixture.sh", "line": 2, "quote": comment, "reason": "Name what captures stderr."
            }]})
            .to_string(),
        ),
        ..Backend::default()
    };
    let result = review(&repo, &backend, "uncommitted", &[], limits()).await;
    assert!(result.answered, "{}", result.text);
    assert_eq!(result.report.groups, [["fixture.sh"]], "{}", result.text);
    assert_eq!(result.report.coverage[0].state, CoverageState::Reviewed);
    assert!(
        result.text.contains("1 file reviewed, 1 flagged"),
        "{}",
        result.text
    );
    assert!(result.text.contains(comment), "{}", result.text);
}

#[tokio::test]
async fn review_skips_a_non_comment_heredoc_line_with_its_own_reason() {
    let repo = Repo::new();
    change_heredoc_line(&repo, "echo '# This is an argument'");
    let result = review(&repo, &Backend::default(), "uncommitted", &[], limits()).await;
    assert!(result.answered, "{}", result.text);
    assert!(result.report.groups.is_empty());
    assert!(
        result
            .text
            .contains("1 file (changed lines are only inside strings or heredocs)"),
        "{}",
        result.text
    );
}

#[tokio::test]
async fn review_skips_a_shebang_inside_a_shell_heredoc() {
    let repo = Repo::new();
    change_heredoc_line(&repo, "  #!/bin/bash");
    let result = review(
        &repo,
        &Backend::default(),
        "uncommitted",
        &["fixture.sh"],
        limits(),
    )
    .await;
    assert!(result.answered, "{}", result.text);
    assert!(result.report.groups.is_empty());
    assert!(
        result.text.contains(
            "Not reviewed: fixture.sh: changed lines are only inside strings or heredocs"
        ),
        "{}",
        result.text
    );
}

#[tokio::test]
async fn review_distinguishes_body_only_changes_from_mixed_code_changes() {
    let repo = Repo::new();
    repo.write("quoted.sh", "value='first\n# Old text\nlast'\n");
    repo.write(
        "raw.rs",
        "const TEXT: &str = r#\"first\n// Old text\nlast\"#;\n",
    );
    repo.write("mixed.sh", "cat <<'EOF'\nold body\nEOF\necho old\n");
    repo.git(&["add", "."]);
    repo.git(&["commit", "-qm", "string fixtures"]);
    repo.write("quoted.sh", "value='first\n# New text\nlast'\n");
    repo.write(
        "raw.rs",
        "const TEXT: &str = r#\"first\n// New text\nlast\"#;\n",
    );
    repo.write("mixed.sh", "cat <<'EOF'\nnew body\nEOF\necho new\n");

    let result = review(&repo, &Backend::default(), "uncommitted", &[], limits()).await;
    assert!(result.answered, "{}", result.text);
    assert!(result.report.groups.is_empty());
    for (entry, (path, reason)) in result.report.coverage.iter().zip([
        ("mixed.sh", Disposition::NoCommentOrProseChange),
        ("quoted.sh", Disposition::StringOrHeredocBodyOnly),
        ("raw.rs", Disposition::StringOrHeredocBodyOnly),
    ]) {
        assert_eq!(entry.path, path);
        assert_eq!(entry.state, CoverageState::NotReviewed(reason));
    }
    assert_eq!(result.report.coverage.len(), 3);
}

#[tokio::test]
async fn staged_review_capture_excludes_data_and_summarizes_it_for_both_audiences() {
    let repo = Repo::new();
    let data = [
        ("fixtures/ui.json", format!("[\"{}\"]\n", "x".repeat(128))),
        ("fixtures/render.snap", "snapshot output\n".repeat(8)),
        ("fixtures/image.png", "textual image fixture".into()),
        ("fixtures/binary", "data\0".into()),
        (
            "fixtures/generated.rs",
            "// @generated\n// output comment\n".into(),
        ),
        ("fixtures/opaque.fixture", "opaque data\n".repeat(32)),
    ];
    for (path, contents) in &data {
        repo.write(path, contents);
    }
    repo.write("z-source.md", "Review this prose.\n");
    repo.git(&["add", "."]);
    let mut caps = limits();
    caps.capture.per_file_bytes = 256;
    caps.capture.total_bytes = 32;
    let backend = reviewer();
    let result = review(
        &repo,
        &backend,
        "staged",
        &["fixtures", "z-source.md"],
        caps,
    )
    .await;
    assert!(result.answered, "{}", result.text);
    assert_eq!(result.report.groups, [["z-source.md"]]);
    let bytes = data
        .iter()
        .map(|(_, contents)| contents.len())
        .sum::<usize>();
    let messages = backend.messages.lock().unwrap();
    assert_eq!(messages.len(), 1);
    assert!(messages[0].contains("Review this prose."));
    for text in [&messages[0], &result.text] {
        assert!(
            text.contains(&format!(
                "Not reviewed: 6 generated or data files, 0.001 MB ({bytes} bytes)"
            )),
            "{text}"
        );
        assert!(!text.contains("fixtures/"), "{text}");
    }
    assert_eq!(result.report.coverage.len(), 7);
    assert!(result
        .report
        .coverage
        .iter()
        .filter(|entry| entry.path.starts_with("fixtures/"))
        .all(|entry| matches!(entry.state, CoverageState::NotReviewed(_))));
}

#[tokio::test]
async fn staged_review_capture_overflow_refuses_with_part_count_and_largest_twenty() {
    let repo = Repo::new();
    for index in 0..23 {
        repo.write(
            &format!("file-{index:02}.md"),
            &format!("{}\n", "x".repeat(index + 1)),
        );
    }
    repo.write("z-largest.md", &format!("{}\n", "z".repeat(49)));
    repo.git(&["add", "."]);
    let mut caps = limits();
    caps.capture.total_bytes = 40;
    let backend = reviewer();
    let result = review(&repo, &backend, "staged", &[], caps).await;
    assert!(!result.answered);
    assert!(result
        .text
        .contains("Refused (total_capture_limit): the changed files add up to 349 bytes, over the 40-byte review limit."));
    let rows = result
        .text
        .lines()
        .filter(|line| line.starts_with('"'))
        .collect::<Vec<_>>();
    let expected = std::iter::once("\"z-largest.md\": 50 bytes".to_owned())
        .chain(
            (4..23)
                .rev()
                .map(|index| format!("\"file-{index:02}.md\": {} bytes", index + 2)),
        )
        .collect::<Vec<_>>();
    assert_eq!(rows, expected);
    assert!(result.text.contains("\nand 4 more.\n"));
    assert!(result
        .text
        .contains("Narrow the review with `files: [...]`, or send one review per directory."));
    assert!(result.text.contains("needs 11 parts"), "{}", result.text);
    assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
}

fn split_fixture(repo: &Repo) -> LeadLimits {
    for (path, prose) in [
        ("a/one.md", "First finding.\n"),
        ("a/two.md", "First companion.\n"),
        ("b/nested/one.md", "Second finding.\n"),
        ("b/nested/two.md", "Second companion.\n"),
        ("b/other/one.md", "Third finding.\n"),
        ("b/other/two.md", "Third companion.\n"),
        ("c/data.json", "{}\n"),
    ] {
        repo.write(path, prose);
    }
    repo.git(&["add", "."]);
    let mut caps = limits();
    caps.capture.total_bytes = 40;
    caps
}

fn finding(path: &str, quote: &str) -> String {
    serde_json::json!({"flags": [{"path": path, "line": 1, "quote": quote, "reason": "Reason"}]})
        .to_string()
}

#[tokio::test]
async fn over_cap_staged_review_runs_directory_parts_concurrently_and_merges_findings_once() {
    let repo = Repo::new();
    let caps = split_fixture(&repo);
    let backend = Backend {
        barrier: Some(std::sync::Arc::new(tokio::sync::Barrier::new(3))),
        part_replies: [
            (1, Ok(finding("a/one.md", "First finding."))),
            (2, Ok(finding("b/nested/one.md", "Second finding."))),
            (3, Ok(finding("b/other/one.md", "Third finding."))),
        ]
        .into(),
        ..Backend::default()
    };
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        review(&repo, &backend, "staged", &[], caps),
    )
    .await
    .unwrap();
    assert!(result.answered, "{}", result.text);
    assert_eq!(
        result.report.groups,
        [
            ["a/one.md", "a/two.md"],
            ["b/nested/one.md", "b/nested/two.md"],
            ["b/other/one.md", "b/other/two.md"],
        ]
    );
    assert_eq!(result.report.flags.len(), 3, "{}", result.text);
    for (path, quote) in [
        ("a/one.md", "First finding."),
        ("b/nested/one.md", "Second finding."),
        ("b/other/one.md", "Third finding."),
    ] {
        assert!(
            result
                .text
                .lines()
                .any(|line| line.contains(path) && line.contains(quote)),
            "{}",
            result.text
        );
    }
    assert_eq!(result.text.matches("Comment review of").count(), 1);
    assert_eq!(
        result
            .text
            .matches("Not reviewed: 1 generated or data")
            .count(),
        1
    );
    assert_eq!(result.text.matches("\nPart ").count(), 3);
}

#[tokio::test]
async fn split_review_preserves_findings_and_lists_all_failed_part_paths() {
    let repo = Repo::new();
    let caps = split_fixture(&repo);
    let backend = Backend {
        part_replies: [
            (1, Ok(finding("a/one.md", "First finding."))),
            (2, Ok("not a review reply".into())),
            (3, Ok(finding("b/other/one.md", "Third finding."))),
        ]
        .into(),
        ..Backend::default()
    };
    let result = review(&repo, &backend, "staged", &[], caps).await;
    assert_eq!(result.report.flags.len(), 2);
    assert!(
        result
            .text
            .contains("Not reviewed: b/nested/one.md, b/nested/two.md."),
        "{}",
        result.text
    );
    assert!(result
        .report
        .coverage
        .iter()
        .filter(|entry| entry.path.starts_with("b/nested/"))
        .all(|entry| matches!(entry.state, CoverageState::Incomplete(_))));
}

#[tokio::test]
async fn split_reviews_share_the_calls_remaining_task_slots() {
    let repo = Repo::new();
    let caps = split_fixture(&repo);
    let backend = reviewer();
    let outcome = run_lanes(
        &backend,
        LaneRequest {
            tasks: ["staged", "uncommitted", "missing-revision"]
                .into_iter()
                .map(|target| Task::Review {
                    review: target.into(),
                    files: None,
                    root: None,
                })
                .collect(),
            caller_directory: repo.path().into(),
            today: String::new(),
        },
        caps,
    )
    .await;
    let split_reviews = &outcome.report().lanes[..2];
    assert_eq!(
        split_reviews
            .iter()
            .filter(|result| result.answered)
            .count(),
        1,
        "{}",
        outcome.text()
    );
    let refused = split_reviews
        .iter()
        .find(|result| !result.answered)
        .unwrap();
    assert_eq!(refused.refusal_code(), Some("total_capture_limit"));
    assert!(refused.text.contains("needs 3 parts"));
    assert_eq!(backend.calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn a_single_file_over_the_review_capture_cap_stays_in_its_own_part() {
    let repo = Repo::new();
    repo.write("a/large.md", &"Large prose.\n".repeat(10));
    repo.write("a/small.md", "Small prose.\n");
    repo.git(&["add", "."]);
    let mut caps = limits();
    caps.capture.total_bytes = 40;
    let backend = reviewer();
    let result = review(&repo, &backend, "staged", &[], caps).await;
    assert_eq!(
        result.report.capture_parts,
        [["a/large.md"], ["a/small.md"]]
    );
    assert_eq!(result.report.groups, [["a/large.md"], ["a/small.md"]]);
    assert_eq!(result.report.coverage[0].state, CoverageState::Reviewed);
    assert_eq!(result.report.coverage[1].state, CoverageState::Reviewed);
    assert_eq!(backend.calls.load(Ordering::SeqCst), 2);

    caps.capture.per_file_bytes = 70;
    let result = review(&repo, &reviewer(), "staged", &[], caps).await;
    assert_eq!(result.report.groups, [["a/small.md"]]);
    assert_eq!(
        result.report.coverage[0].state,
        CoverageState::Incomplete(Incomplete::CaptureLimit)
    );
}

#[tokio::test]
async fn uncommitted_workflow_and_powershell_comments_are_reviewed() {
    let repo = Repo::new();
    let workflow = ".github/workflows/tests.yml";
    let script = "crates/cerebellum-native-host/tests/real_browser_ci/windows.ps1";
    let workflow_before = "name: Tests\non: push\njobs:\n  browser:\n    runs-on: windows-latest\n    steps:\n      - name: Test the ` escape character\n        run: ./windows.ps1\n";
    repo.write(workflow, workflow_before);
    repo.write(script, "Write-Output 'Testing the installed browser.'\n");
    repo.git(&["add", "."]);
    repo.git(&["commit", "-qm", "workflow and script"]);
    repo.write(
        workflow,
        &workflow_before.replace(
            "        run:",
            "        # Use the installed browser.\n        run:",
        ),
    );
    repo.write(
        script,
        "# Reuse the runner's browser installation.\nWrite-Output 'Testing the installed browser.'\n",
    );

    let result = review(&repo, &reviewer(), "uncommitted", &[], limits()).await;
    let coverage = result
        .report
        .coverage
        .iter()
        .map(|entry| (entry.path.as_str(), entry.state.clone()))
        .collect::<Vec<_>>();
    assert_eq!(
        coverage,
        [
            (workflow, CoverageState::Reviewed),
            (script, CoverageState::Reviewed),
        ]
    );
}

#[tokio::test]
async fn tracked_changes_precede_untracked_files_in_reviewer_dispatch() {
    let repo = Repo::new();
    tracked_changes(&repo);
    scratch_files(&repo, 90);
    let backend = reviewer();
    let result = review(&repo, &backend, "uncommitted", &[], limits()).await;
    assert!(result.answered, "{}", result.text);
    let coverage = result
        .report
        .coverage
        .iter()
        .map(|entry| entry.path.as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        &coverage[..4],
        [
            "w-deleted.rs",
            "x-renamed.rs",
            "y-staged.rs",
            "z-modified.rs"
        ]
    );
    let expected = ["x-renamed.rs", "y-staged.rs", "z-modified.rs"]
        .into_iter()
        .map(str::to_owned)
        .chain((0..90).map(|index| format!("red-scratch/{index:03}.rs")))
        .collect::<Vec<_>>();
    assert_eq!(
        result
            .report
            .groups
            .iter()
            .flatten()
            .cloned()
            .collect::<Vec<_>>(),
        expected
    );
    let prompts = backend.messages.lock().unwrap().join("\n");
    let positions = expected
        .iter()
        .map(|path| prompts.find(&format!("{path}\n")).unwrap())
        .collect::<Vec<_>>();
    assert!(positions.windows(2).all(|pair| pair[0] < pair[1]));
}

#[tokio::test]
async fn oversized_uncommitted_review_refuses_in_full_call_and_names_untracked_majority() {
    let repo = Repo::new();
    tracked_changes(&repo);
    scratch_files(&repo, 101);
    let backend = Backend::default();
    let task = Task::Review {
        review: "uncommitted".into(),
        files: None,
        root: None,
    };
    let tasks = std::iter::once(task)
        .chain((1..MAX_TASKS).map(|index| Task::Review {
            review: format!("missing-revision-{index}"),
            files: None,
            root: None,
        }))
        .collect();
    let outcome = run_lanes(
        &backend,
        LaneRequest {
            tasks,
            caller_directory: repo.path().into(),
            today: String::new(),
        },
        limits(),
    )
    .await;
    let result = &outcome.report().lanes[0];
    assert_eq!(
        result.text,
        "Refused (review_too_many_files): Nothing was reviewed: 104 files in this subject have comment or prose changes, more than the 100 one review takes. 101 of the 104 are under `red-scratch/`, all untracked. Name the files you want checked with `files`.\nSplit into parts under the size limit, this review needs 2 parts, more than the six one sidekick call can run. Send fewer tasks in the call, or narrow the review with `files`."
    );
    assert!(!result.answered);
    assert!(!result.timed_out);
    assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
    assert_eq!(result.report.sessions_opened, 0);
    assert!(backend.messages.lock().unwrap().is_empty());

    let narrowed = reviewer();
    let result = review(
        &repo,
        &narrowed,
        "uncommitted",
        &["z-modified.rs"],
        limits(),
    )
    .await;
    assert!(result.answered, "{}", result.text);
    assert_eq!(narrowed.calls.load(Ordering::SeqCst), 1);
    assert_eq!(result.report.groups, [vec!["z-modified.rs".to_owned()]]);
}

#[tokio::test]
async fn file_limit_counts_only_reviewer_eligible_files_and_accepts_one_hundred() {
    let repo = Repo::new();
    tracked_changes(&repo);
    scratch_files(&repo, 97);
    for index in 0..120 {
        repo.write(&format!("code/{index:03}.rs"), "fn code_only() {}\n");
    }
    let backend = reviewer();
    let result = review(&repo, &backend, "uncommitted", &[], limits()).await;
    assert!(result.answered, "{}", result.text);
    assert_eq!(
        result.report.groups.iter().map(Vec::len).sum::<usize>(),
        100
    );
    assert!(backend.calls.load(Ordering::SeqCst) > 0);
    assert_eq!(
        result
            .report
            .coverage
            .iter()
            .filter(|entry| {
                entry.state == CoverageState::NotReviewed(Disposition::NoCommentOrProseChange)
            })
            .count(),
        120
    );
}

#[tokio::test]
async fn staged_commit_and_range_reviews_split_work_at_the_file_limit() {
    let repo = Repo::new();
    let start = repo.git(&["rev-parse", "HEAD"]);
    repo.write("first.rs", "// First.\n");
    repo.git(&["add", "."]);
    repo.git(&["commit", "-qm", "first"]);
    // Each commit fits individually; together the range needs 101 file reviews.
    scratch_files(&repo, 100);
    repo.git(&["add", "."]);
    repo.git(&["commit", "-qm", "hundred files"]);
    let backend = reviewer();
    let result = review(&repo, &backend, &format!("{start}..HEAD"), &[], limits()).await;
    assert!(result.answered, "{}", result.text);
    assert_eq!(result.report.review_extra_parts, 1);
    assert!(result.text.contains("Reviewed 2 of 2 commits"));
    assert_eq!(result.report.coverage.len(), 101);

    repo.write("red-scratch/extra.rs", "// Extra.\n");
    for index in 0..100 {
        repo.write(&format!("red-scratch/{index:03}.rs"), "// Updated.\n");
    }
    repo.git(&["add", "."]);
    let staged = review(&repo, &backend, "staged", &[], limits()).await;
    assert!(staged.answered, "{}", staged.text);
    assert_eq!(
        staged
            .report
            .capture_parts
            .iter()
            .map(Vec::len)
            .collect::<Vec<_>>(),
        [100, 1]
    );
    repo.git(&["commit", "-qm", "101 files"]);
    let commit = review(&repo, &backend, "HEAD", &[], limits()).await;
    assert!(commit.answered, "{}", commit.text);
    assert!(commit.text.contains("Reviewed 1 of 1 commits"));
    assert_eq!(commit.report.coverage.len(), 101);
}
