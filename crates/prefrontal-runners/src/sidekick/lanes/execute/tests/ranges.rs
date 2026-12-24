use super::*;

fn commit(repo: &Repo, path: &str, text: &str) -> String {
    repo.write(path, text);
    repo.git(&["add", path]);
    repo.git(&["commit", "-qm", path]);
    repo.git(&["rev-parse", "HEAD"])
}

fn backend() -> Backend {
    Backend {
        reply: Some(r#"{"flags":[]}"#.into()),
        ..Backend::default()
    }
}

fn assert_coverage(result: &TaskResult, expected: &[&str], excluded: &[&str]) {
    assert!(result.answered, "{}", result.text);
    assert!(
        result.text.contains(&format!(
            "Reviewed {} of {} commits",
            expected.len(),
            expected.len()
        )),
        "{}",
        result.text
    );
    // One commit keeps its full section; a longer range lists its clean
    // commits by short id on one line.
    let named = |revision: &str| {
        if expected.len() == 1 {
            format!("Reviewed: commit {revision}")
        } else {
            revision[..9].to_owned()
        }
    };
    let actual = result
        .report
        .commits
        .iter()
        .map(|entry| {
            assert!(entry.reviewed, "{}", entry.revision);
            assert!(
                result.text.contains(&named(&entry.revision)),
                "{}",
                result.text
            );
            entry.revision.as_str()
        })
        .collect::<Vec<_>>();
    assert_eq!(actual.len(), expected.len());
    for revision in expected {
        assert!(actual.contains(revision), "{actual:?}");
    }
    // The first line repeats the range the caller named, which may start at an
    // excluded commit; no excluded commit may appear after it.
    let body = result.text.split_once('\n').map_or("", |(_, rest)| rest);
    for revision in excluded {
        assert!(!actual.contains(revision), "{actual:?}");
        assert!(!body.contains(&revision[..9]), "{}", result.text);
    }
}

#[tokio::test]
async fn two_commit_range_reviews_both_commits_and_excludes_the_base() {
    let repo = Repo::new();
    let base = commit(&repo, "base.md", "Already landed base prose.\n");
    let first = commit(&repo, "change.md", "Intermediate prose requiring review.\n");
    let second = commit(&repo, "change.md", "Final prose requiring review.\n");
    let backend = backend();
    let result = review(&repo, &backend, &format!("{base}..{second}"), &[], limits()).await;
    assert_coverage(&result, &[&first, &second], &[&base]);
    let messages = backend.messages.lock().unwrap();
    assert_eq!(messages.len(), 2);
    for message in messages.iter() {
        assert!(!message.contains(&base));
        assert!(!message.contains("Already landed base prose."));
    }
    assert!(messages[0].contains(&format!("Reviewing commit {first},")));
    assert!(!messages[0].contains(&second));
    assert!(messages[0].contains("Intermediate prose requiring review."));
    assert!(messages[1].contains(&format!("Reviewing commit {second},")));
    assert!(!messages[1].contains(&first));
    assert!(messages[1].contains("Final prose requiring review."));
}

#[tokio::test]
async fn three_dot_range_reviews_the_symmetric_difference_on_both_branches() {
    let repo = Repo::new();
    let base = repo.git(&["rev-parse", "HEAD"]);
    let left = commit(&repo, "left.md", "Left branch prose.\n");
    repo.git(&["checkout", "-qb", "right", &base]);
    let right_first = commit(&repo, "right.md", "Right branch intermediate prose.\n");
    let right_tip = commit(&repo, "right.md", "Right branch final prose.\n");
    let backend = backend();
    let result = review(&repo, &backend, "main...right", &[], limits()).await;
    assert_coverage(&result, &[&left, &right_first, &right_tip], &[&base]);
    assert!(result.text.starts_with(&format!(
        "Comment review of main...right ({}...{}) in {}:",
        &left[..9],
        &right_tip[..9],
        repo.path().display()
    )));
    let messages = backend.messages.lock().unwrap();
    assert_eq!(messages.len(), 3);
    for (revision, prose) in [
        (&left, "Left branch prose."),
        (&right_first, "Right branch intermediate prose."),
        (&right_tip, "Right branch final prose."),
    ] {
        assert!(messages.iter().any(|message| {
            message.contains(&format!("Reviewing commit {revision},")) && message.contains(prose)
        }));
    }
}

#[tokio::test]
async fn empty_ranges_are_named_empty_and_never_review_an_endpoint() {
    let repo = Repo::new();
    let base = commit(&repo, "base.md", "Base prose must not be reviewed.\n");
    let tip = commit(&repo, "tip.md", "Tip prose must not be reviewed.\n");
    let backend = Backend::default();
    for range in ["HEAD..HEAD", "HEAD...HEAD", "HEAD..HEAD~1"] {
        let result = review(&repo, &backend, range, &[], limits()).await;
        assert!(result.answered, "{}", result.text);
        assert!(
            result.text.starts_with("Nothing reviewed: the range ")
                && result.text.contains("holds no commits")
                && result.text.contains("full commit SHAs"),
            "{}",
            result.text
        );
        assert!(result.report.commits.is_empty());
        let separator = if range.contains("...") { "..." } else { ".." };
        let to = if range.ends_with("~1") { &base } else { &tip };
        assert!(result.text.starts_with(&format!(
            "Nothing reviewed: the range {range} ({}{separator}{}) in {} holds no commits.",
            &tip[..9],
            &to[..9],
            repo.path().display()
        )));
        assert!(!result.text.contains(&tip));
    }
    assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn single_commit_reviews_only_that_commit_even_when_not_head() {
    let repo = Repo::new();
    let base = commit(&repo, "base.md", "Base prose.\n");
    let chosen = commit(&repo, "chosen.md", "Chosen prose.\n");
    let tip = commit(&repo, "tip.md", "Later prose.\n");
    repo.git(&["tag", "-am", "review tag", "chosen", &chosen]);
    let backend = backend();
    let result = review(&repo, &backend, "chosen", &[], limits()).await;
    assert_coverage(&result, &[&chosen], &[&base, &tip]);
    let messages = backend.messages.lock().unwrap();
    assert_eq!(messages.len(), 1);
    assert!(messages[0].contains("Chosen prose."));
    assert!(!messages[0].contains("Base prose."));
    assert!(!messages[0].contains("Later prose."));
}

#[tokio::test]
async fn range_coverage_keeps_unfinished_commits_in_the_denominator() {
    let repo = Repo::new();
    let base = repo.git(&["rev-parse", "HEAD"]);
    let first = commit(&repo, "first.md", "First prose.\n");
    let second = commit(&repo, "second.md", &"Oversized prose.\n".repeat(100));
    let backend = backend();
    let mut caps = limits();
    caps.hunk_budget_tokens = 200;
    let result = review(&repo, &backend, &format!("{base}..{second}"), &[], caps).await;
    assert!(
        result.text.contains("Reviewed 1 of 2 commits"),
        "{}",
        result.text
    );
    assert!(result
        .text
        .contains(&format!("Reviewed, nothing flagged: {}", &first[..9])));
    assert!(result
        .text
        .contains(&format!("Not finished: commit {}", &second[..9])));
    assert!(result.text.contains("review too large"));
    assert_eq!(result.report.commits.len(), 2);
    assert!(result.report.commits[0].reviewed);
    assert!(!result.report.commits[1].reviewed);
    assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn range_budget_reviews_every_small_commit_with_or_without_named_files() {
    let repo = Repo::new();
    let base = repo.git(&["rev-parse", "HEAD"]);
    let mut revisions = Vec::new();
    for i in 0..6 {
        revisions.push(commit(
            &repo,
            "small.md",
            &format!("Small prose revision {i}.\n"),
        ));
    }
    let expected = revisions.iter().map(String::as_str).collect::<Vec<_>>();
    for files in [vec![], vec!["small.md"]] {
        let backend = backend();
        let mut caps = limits();
        caps.max_groups = 1;
        let result = review(
            &repo,
            &backend,
            &format!("{base}..{}", revisions.last().unwrap()),
            &files,
            caps,
        )
        .await;
        assert_coverage(&result, &expected, &[&base]);
        assert!(!result.text.contains("too large"), "{}", result.text);
        assert_eq!(backend.calls.load(Ordering::SeqCst), 6);
        assert_eq!(result.report.groups.len(), 6);
        assert_eq!(result.report.sessions_opened, 6);
        assert!(result.text.contains("No findings."), "{}", result.text);
    }
}

#[tokio::test]
async fn range_marks_only_the_individually_oversized_file_too_large() {
    let repo = Repo::new();
    let base = repo.git(&["rev-parse", "HEAD"]);
    for i in 0..6 {
        repo.write(&format!("small{i}.md"), &"Small prose.\n".repeat(12));
    }
    let tip = commit(&repo, "large.md", &"Large prose.\n".repeat(200));
    repo.git(&["add", "."]);
    repo.git(&["commit", "-qm", "small files"]);
    let last = repo.git(&["rev-parse", "HEAD"]);
    let backend = backend();
    let mut caps = limits();
    caps.max_groups = 1;
    caps.hunk_budget_tokens = 250;
    let result = review(&repo, &backend, &format!("{base}..{last}"), &[], caps).await;
    assert_eq!(result.report.commits.len(), 2);
    assert_eq!(result.report.commits[0].revision, tip);
    assert!(!result.report.commits[0].reviewed);
    assert!(result.report.commits[1].reviewed, "{}", result.text);
    let oversized = result
        .report
        .coverage
        .iter()
        .filter(|entry| entry.state == CoverageState::Incomplete(Incomplete::ReviewTooLarge))
        .map(|entry| entry.path.as_str())
        .collect::<Vec<_>>();
    assert_eq!(oversized, ["large.md"]);
    assert_eq!(backend.calls.load(Ordering::SeqCst), 6);
}

#[tokio::test]
async fn named_file_added_later_is_not_changed_in_earlier_commit_and_unrelated_commits_are_skipped()
{
    let repo = Repo::new();
    let base = repo.git(&["rev-parse", "HEAD"]);
    let first = commit(&repo, "first.md", "First named prose.\n");
    let unrelated = commit(&repo, "other.md", "Unrelated prose.\n");
    let later = commit(&repo, "later.md", "Later named prose.\n");
    let backend = backend();
    let result = review(
        &repo,
        &backend,
        &format!("{base}..{later}"),
        &["first.md", "later.md"],
        limits(),
    )
    .await;
    // A range doesn't repeat, per commit, the named files that commit leaves
    // alone, and an unchanged file is never called unreadable.
    assert!(!result.text.contains("not changed"), "{}", result.text);
    assert!(!result.text.contains("unmatched"), "{}", result.text);
    assert!(!result.text.contains("unreadable"), "{}", result.text);
    assert_coverage(&result, &[&first, &later], &[&base, &unrelated]);
    assert!(result
        .text
        .contains("1 other commit in the range touches none of the named files"));
    assert_eq!(backend.calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn range_file_group_budget_does_not_charge_commit_metadata_to_small_files() {
    let repo = Repo::new();
    let base = repo.git(&["rev-parse", "HEAD"]);
    repo.write("a.rs", "// A.\n");
    repo.write("b.rs", "// B.\n");
    repo.git(&["add", "."]);
    repo.git(&["commit", "-qm", "two small files"]);
    let tip = repo.git(&["rev-parse", "HEAD"]);
    let backend = backend();
    let mut caps = limits();
    caps.hunk_budget_tokens = 20;
    let result = review(&repo, &backend, &format!("{base}..{tip}"), &[], caps).await;
    assert_coverage(&result, &[&tip], &[&base]);
    assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
    assert_eq!(result.report.groups, [vec!["a.rs", "b.rs"]]);
}

#[tokio::test]
async fn range_reply_bounds_each_commit_detail_without_losing_report_findings_or_totals() {
    let repo = Repo::new();
    let base = repo.git(&["rev-parse", "HEAD"]);
    let mut revisions = Vec::new();
    for i in 0..3 {
        revisions.push(commit(&repo, "a.rs", &format!("// A. Revision {i}.\n")));
    }
    let reason = "é".repeat(5000);
    let backend = Backend {
        reply: Some(
            serde_json::json!({"flags": [
                {"path": "a.rs", "line": 1, "quote": "A.", "reason": reason}
            ]})
            .to_string(),
        ),
        ..Backend::default()
    };
    let tip = revisions.last().unwrap();
    let result = review(&repo, &backend, &format!("{base}..{tip}"), &[], limits()).await;
    let expected = revisions.iter().map(String::as_str).collect::<Vec<_>>();
    assert_coverage(&result, &expected, &[&base]);
    assert!(result.text.len() < 16_000, "{} bytes", result.text.len());
    assert_eq!(
        result
            .text
            .matches("This commit's detail is shortened from")
            .count(),
        3
    );
    assert!(
        result.text.contains("Reviewed 3 of 3 commits, 3 flagged."),
        "{}",
        result.text
    );
    assert_eq!(result.report.flags.len(), 3);
    assert!(result.report.flags.iter().all(|flag| flag.reason == reason));
    assert!(!result.text.contains("No findings."));
}

#[tokio::test]
async fn root_and_empty_commits_have_exact_coverage_without_model_calls() {
    let repo = Repo::new();
    let root = repo.git(&["rev-parse", "HEAD"]);
    repo.git(&["commit", "--allow-empty", "-qm", "empty"]);
    let empty = repo.git(&["rev-parse", "HEAD"]);
    let backend = Backend::default();
    let result = review(&repo, &backend, &root, &[], limits()).await;
    assert_coverage(&result, &[&root], &[&empty]);
    let result = review(&repo, &backend, &empty, &[], limits()).await;
    assert_coverage(&result, &[&empty], &[&root]);
    assert!(result.text.contains("no changed files"));
    assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn named_files_review_only_the_commits_that_change_them() {
    let repo = Repo::new();
    let base = repo.git(&["rev-parse", "HEAD"]);
    let unrelated = commit(&repo, "other.md", "Unrelated prose.\n");
    let named = commit(&repo, "named.md", "Named prose requiring review.\n");
    let tip = commit(&repo, "other.md", "More unrelated prose.\n");
    let backend = backend();
    let result = review(
        &repo,
        &backend,
        &format!("{base}..{tip}"),
        &["named.md"],
        limits(),
    )
    .await;
    assert_coverage(&result, &[&named], &[&unrelated, &tip]);
    assert!(
        result
            .text
            .contains("2 other commits in the range touch none of the named files"),
        "{}",
        result.text
    );
    // The left-out commits get no section of their own, so a long range stays short.
    assert!(!result.text.contains(&unrelated), "{}", result.text);
    assert_eq!(backend.messages.lock().unwrap().len(), 1);

    let result = review(
        &repo,
        &backend,
        &format!("{named}..{tip}"),
        &["named.md"],
        limits(),
    )
    .await;
    assert!(
        result
            .text
            .contains("Nothing reviewed: none of the 1 commits in"),
        "{}",
        result.text
    );
    assert!(result.report.commits.is_empty());
}

#[tokio::test]
async fn a_range_with_a_merge_says_it_covers_the_merged_commits() {
    let repo = Repo::new();
    let base = repo.git(&["rev-parse", "HEAD"]);
    repo.git(&["checkout", "-qb", "side", &base]);
    commit(&repo, "side.md", "Side branch prose.\n");
    repo.git(&["checkout", "-q", "main"]);
    commit(&repo, "main.md", "Main branch prose.\n");
    repo.git(&["merge", "-q", "--no-edit", "side"]);
    let tip = repo.git(&["rev-parse", "HEAD"]);
    let result = review(&repo, &backend(), &format!("{base}..{tip}"), &[], limits()).await;
    assert!(
        result
            .text
            .contains("The range includes 1 merge commit, so it also covers the commits merged in"),
        "{}",
        result.text
    );
}
