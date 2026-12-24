use super::*;
use crate::changed_text::{Disposition, Head, Pins, Repository};

fn capture(subject: Subject) -> Capture {
    Capture {
        repository: Repository {
            toplevel: "/work/repo".into(),
            linked_worktree: true,
            head: Head {
                id: Some("eb75d2fe".into()),
                branch: "main".into(),
            },
            normalization: None,
        },
        subject,
        pins: Pins {
            base: None,
            tip: None,
            index: Default::default(),
        },
        files: Vec::new(),
        named_paths: Vec::new(),
        unmatched_paths: Vec::new(),
        notes: Vec::new(),
        skipped_untracked: Vec::new(),
        unstaged_files: 0,
        untracked_files: 0,
        staged_files: 0,
        staged_differs: Vec::new(),
        kept_bytes: 0,
    }
}

fn entries(states: &[CoverageState]) -> Vec<CoverageEntry> {
    states
        .iter()
        .enumerate()
        .map(|(i, state)| CoverageEntry {
            path: format!("file{i}.rs"),
            state: state.clone(),
        })
        .collect()
}

fn flag(path: &str) -> Flag {
    Flag {
        path: path.into(),
        line: 1,
        quote: "Old prose.".into(),
        reason: "Unclear.".into(),
        suggestion: "New prose.".into(),
    }
}

fn summary(subject: Subject) -> String {
    summary_line(Some(&capture(subject)), &[], &[], 0)
}

#[test]
fn range_review_names_repository_and_summarizes_skipped_files() {
    let mut capture = capture(Subject::Range {
        from: "8e896a9af0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5".into(),
        to: "203d8a102bcd".into(),
        merge_base: false,
    });
    capture.repository.toplevel = "/work/thalamus-rebuild".into();
    let mut states = vec![CoverageState::Reviewed; 7];
    states.push(CoverageState::NotReviewed(Disposition::OutsidePathsLimit));
    states.extend([const { CoverageState::NotReviewed(Disposition::NoCommentOrProseChange) }; 3]);
    let output = render_review(&RenderInput {
        capture: Some(&capture),
        coverage: &entries(&states),
        flags: &[],
        incomplete: &[],
        subject_drift: &[],
        unmatched: &[],
        dropped_flags: 0,
        unverified_flags: &[],
        budget: None,
    });
    assert_eq!(
        output,
        "Comment review of range 8e896a9af..203d8a102 in /work/thalamus-rebuild: 7 files reviewed, nothing flagged.\n\
Not reviewed: 1 file outside the files you named and 3 files with no comment or prose change.\n\
No findings."
    );
}

#[test]
fn short_or_symbolic_revisions_are_kept_whole() {
    for merge_base in [false, true] {
        assert_eq!(
            summary(Subject::Range {
                from: "4a4f1bfb".into(),
                to: "main".into(),
                merge_base,
            }),
            "Comment review of range 4a4f1bfb..main in /work/repo: 0 files reviewed, nothing flagged."
        );
    }
    // Eleven hex characters is under the cut threshold.
    assert_eq!(
        summary(Subject::Commit {
            revision: "eb75d2fe012".into(),
            parent: Some(2),
        }),
        "Comment review of commit eb75d2fe012 in /work/repo: 0 files reviewed, nothing flagged."
    );
    // Twelve characters that are not all hex is a name, not an id.
    assert_eq!(
        summary(Subject::Commit {
            revision: "release-2024".into(),
            parent: None,
        }),
        "Comment review of commit release-2024 in /work/repo: 0 files reviewed, nothing flagged."
    );
}

#[test]
fn long_commit_id_is_cut_to_nine_characters() {
    assert_eq!(
        summary(Subject::Commit {
            revision: "eb75d2fe0123".into(),
            parent: Some(2),
        }),
        "Comment review of commit eb75d2fe0 in /work/repo: 0 files reviewed, nothing flagged."
    );
}

#[test]
fn other_subject_kinds_keep_their_wording() {
    assert_eq!(
        summary(Subject::Uncommitted),
        "Comment review of the uncommitted changes in /work/repo: 0 files reviewed, nothing flagged."
    );
    assert_eq!(
        summary(Subject::Staged),
        "Comment review of the staged changes in /work/repo: 0 files reviewed, nothing flagged."
    );
    assert_eq!(
        summary(Subject::Files { revision: None }),
        "Comment review of the named files in /work/repo: 0 files reviewed, nothing flagged."
    );
    assert_eq!(
        summary(Subject::Files {
            revision: Some("eb75d2fe0123456".into()),
        }),
        "Comment review of the named files at eb75d2fe0123456 in /work/repo: 0 files reviewed, nothing flagged."
    );
}

#[test]
fn summary_pluralizes_files_and_counts_flags() {
    let capture = capture(Subject::Staged);
    assert_eq!(
        summary_line(
            Some(&capture),
            &entries(&[CoverageState::Reviewed]),
            &[flag("file0.rs")],
            0
        ),
        "Comment review of the staged changes in /work/repo: 1 file reviewed, 1 flagged."
    );
    assert_eq!(
        summary_line(
            Some(&capture),
            &entries(&[const { CoverageState::Reviewed }; 2]),
            &[flag("file0.rs"), flag("file1.rs"), flag("file1.rs")],
            0
        ),
        "Comment review of the staged changes in /work/repo: 2 files reviewed, 3 flagged."
    );
}

#[test]
fn missing_capture_keeps_its_line() {
    assert_eq!(
        summary_line(None, &[], &[], 0),
        "Comment review: no changes were captured."
    );
}

#[test]
fn summary_with_no_file_reviewed_and_files_unfinished_says_nothing_was_checked() {
    let capture = capture(Subject::Uncommitted);
    assert_eq!(
        summary_line(
            Some(&capture),
            &entries(&[walled(None), walled(None)]),
            &[],
            0
        ),
        "Comment review of the uncommitted changes in /work/repo: 0 files reviewed, so nothing was checked."
    );
    // Files the review skips on purpose are not unfinished, so that stays clean.
    assert_eq!(
        summary_line(
            Some(&capture),
            &entries(&[CoverageState::NotReviewed(
                Disposition::NoCommentOrProseChange
            )]),
            &[],
            0
        ),
        "Comment review of the uncommitted changes in /work/repo: 0 files reviewed, nothing flagged."
    );
}

#[test]
fn coverage_lines_summarize_dispositions_and_preserve_incomplete_reasons() {
    let states = [
        CoverageState::Reviewed,
        CoverageState::NotReviewed(Disposition::OutsidePathsLimit),
        CoverageState::NotReviewed(Disposition::NoCommentOrProseChange),
        CoverageState::NotReviewed(Disposition::Binary),
        CoverageState::NotReviewed(Disposition::Deleted),
        CoverageState::NotReviewed(Disposition::Generated),
        CoverageState::NotReviewed(Disposition::LockOrData),
        CoverageState::NotReviewed(Disposition::UnsupportedType),
        CoverageState::Incomplete(Incomplete::CaptureLimit),
        CoverageState::Incomplete(Incomplete::Deadline),
        walled(None),
        CoverageState::Incomplete(Incomplete::CheckFailed {
            routes_tried: 3,
            last_reply: Some(crate::sidekick::lanes::InvalidReviewReply {
                model: "fixture/route-2".into(),
                opening: "I declined.".into(),
            }),
        }),
        CoverageState::Incomplete(Incomplete::ReviewTooLarge),
        CoverageState::Incomplete(Incomplete::RoutesExhausted(RouteExhaustion {
            retry_at_ms: Some(1_800_000_000_000),
            last_attempt_failure: Some("no_output: no assistant text".into()),
            routing_reason: None,
        })),
    ];
    let mut unfinished = Vec::new();
    assert!(coverage_lines(std::iter::empty(), &mut unfinished).is_empty());
    let mut lines = coverage_lines(entries(&states).iter(), &mut unfinished);
    lines.extend(unfinished);
    assert_eq!(
        lines,
        [
            "Not reviewed: 1 file outside the files you named, 1 file with no comment or prose change, 1 binary or unreadable file, 1 deleted file, 2 generated, lock or data files, and 1 file in a language whose comments the review can't find (read it yourself).",
            "Not finished: file8.rs: the file is too large to review in one pass; ask for it on its own",
            "Not finished: file9.rs: the review ran out of time",
            "Not finished: file10.rs: not reached: no model could take the review; this file was not checked, so retry the review later",
            "Not finished: file11.rs: no model returned a review (3 tried); the last, fixture/route-2, replied: \"I declined.\"",
            "Not finished: file12.rs: review too large; narrow the review with files",
            "Not finished: file13.rs: failed: every model attempt failed; this file was not checked, so retry the review after 2027-01-15T08:00:00Z Last model failure: no_output: no assistant text",
        ]
    );
}

#[test]
fn golden_body_keeps_sorted_flags_and_unverified_flags_ahead_of_unfinished_coverage() {
    let capture = capture(Subject::Staged);
    let coverage = entries(&[
        CoverageState::Reviewed,
        CoverageState::Reviewed,
        CoverageState::Incomplete(Incomplete::ReviewTooLarge),
    ]);
    let output = render_review(&RenderInput {
        capture: Some(&capture),
        coverage: &coverage,
        flags: &[flag("file1.rs"), flag("file0.rs")],
        unmatched: &[UnmatchedPath {
            path: "missing.rs".into(),
            exists_at_tip: false,
            candidates: vec![],
        }],
        incomplete: &["a group did not finish".into()],
        subject_drift: &["file0.rs".into()],
        dropped_flags: 2,
        unverified_flags: &[flag("file1.rs"), flag("file0.rs")],
        budget: None,
    });
    assert_eq!(
        output,
        "Comment review of the staged changes in /work/repo: 2 files reviewed, 2 flagged, 2 unverified.\n\
unmatched: missing.rs\n\
incomplete: a group did not finish; review too large; narrow the review with files\n\
subject_drift: file0.rs; the review used the captured bytes\n\
flags (2):\n\
- file0.rs:1: \"Old prose.\" - Unclear. Suggestion: New prose.\n\
- file1.rs:1: \"Old prose.\" - Unclear. Suggestion: New prose.\n\
Unverified flags (the reviewer's quote doesn't match the changed comment text, so check the location yourself):\n\
- file0.rs:1: \"Old prose.\" - Unclear. Suggestion: New prose.\n\
- file1.rs:1: \"Old prose.\" - Unclear. Suggestion: New prose.\n\
Not finished: file2.rs: review too large; narrow the review with files"
    );
}

#[test]
fn expanded_directory_counts_unchanged_files_without_burying_a_real_gap() {
    let mut capture = capture(Subject::Uncommitted);
    let mut states = vec![CoverageState::Reviewed; 8];
    states.extend(vec![CoverageState::NoChangesInRange; 159]);
    states.push(CoverageState::Incomplete(Incomplete::Unreadable));
    let coverage = entries(&states);
    capture.named_paths = coverage.iter().map(|row| row.path.clone()).collect();
    let text = render_review(&RenderInput {
        capture: Some(&capture),
        incomplete: &[],
        subject_drift: &[],
        coverage: &coverage,
        flags: &[],
        unmatched: &[],
        dropped_flags: 0,
        unverified_flags: &[],
        budget: None,
    });
    assert!(text.contains("Reviewed 8 of 168 named files"), "{text}");
    assert!(
        text.contains("Not reviewed: file167.rs: unreadable:"),
        "{text}"
    );
    assert!(text.contains("159 unchanged files"), "{text}");
    assert_eq!(text.matches(".rs").count(), 1, "{text}");
    assert!(text.len() < 400, "{text}");
}

#[test]
fn named_files_list_every_unreviewed_path_and_only_one_total() {
    let mut capture = capture(Subject::Range {
        from: "base".into(),
        to: "tip".into(),
        merge_base: false,
    });
    capture.named_paths = (0..12).map(|i| format!("file{i}.rs")).collect();
    let mut coverage = entries(&[
        CoverageState::Reviewed,
        CoverageState::Reviewed,
        CoverageState::NoChangesInRange,
        CoverageState::Incomplete(Incomplete::Unreadable),
        CoverageState::Incomplete(Incomplete::CaptureLimit),
        CoverageState::Incomplete(Incomplete::NotReached),
        CoverageState::NotReviewed(Disposition::NoCommentOrProseChange),
        CoverageState::NotReviewed(Disposition::Binary),
        CoverageState::NotReviewed(Disposition::Generated),
        CoverageState::NotReviewed(Disposition::Deleted),
        CoverageState::NotReviewed(Disposition::LockOrData),
        CoverageState::NotReviewed(Disposition::UnsupportedType),
    ]);
    coverage.extend((0..34).map(|i| CoverageEntry {
        path: format!("outside{i}.rs"),
        state: CoverageState::NotReviewed(Disposition::OutsidePathsLimit),
    }));
    let text = render_review(&RenderInput {
        capture: Some(&capture),
        incomplete: &[],
        subject_drift: &[],
        coverage: &coverage,
        flags: &[],
        unmatched: &[],
        dropped_flags: 0,
        unverified_flags: &[],
        budget: None,
    });
    assert!(text.contains("Reviewed 2 of 12 named files"), "{text}");
    assert_eq!(text.matches("Comment review of").count(), 1, "{text}");
    // Unchanged named files share one line; every other file has its own.
    assert_eq!(text.matches("Not reviewed").count(), 10, "{text}");
    for i in 2..12 {
        assert_eq!(text.matches(&format!("file{i}.rs")).count(), 1, "{text}");
    }
    for reason in [
        "no changes in the range",
        "unreadable:",
        "over budget:",
        "not reached:",
        "incomplete:",
    ] {
        assert!(text.contains(reason), "{text}");
    }
    assert!(!text.contains("outside the files you named"), "{text}");
    assert!(!text.contains("0 files reviewed"), "{text}");
    assert!(!text.contains("2 files reviewed"), "{text}");
}

fn walled(retry_at_ms: Option<u64>) -> CoverageState {
    CoverageState::Incomplete(Incomplete::RoutesExhausted(RouteExhaustion {
        retry_at_ms,
        ..RouteExhaustion::default()
    }))
}

#[test]
fn a_review_no_model_could_take_is_a_refusal_naming_routings_earliest_retry_time() {
    // 1_800_000_000_000 ms is 2027-01-15T08:00:00Z; the later time must not be named.
    let coverage = entries(&[
        walled(Some(1_800_000_060_000)),
        walled(Some(1_800_000_000_000)),
        CoverageState::Incomplete(Incomplete::RoutesExhausted(RouteExhaustion {
            routing_reason: Some("routing said no".into()),
            ..RouteExhaustion::default()
        })),
        CoverageState::NotReviewed(Disposition::NoCommentOrProseChange),
    ]);
    let reason = routes_exhausted_refusal(&coverage, None).unwrap();
    assert_eq!(
        reason,
        "No file was checked: no model could take this review, so this is not a pass. Retry the review after 2027-01-15T08:00:00Z, the earliest time routing named. Files not checked: file0.rs, file1.rs, file2.rs. Routing's reason: routing said no"
    );
    assert_eq!(ROUTES_EXHAUSTED_CODE, "review_routes_exhausted");
    // Without a time from routing, the refusal says none was given.
    let untimed = routes_exhausted_refusal(&entries(&[walled(None)]), None).unwrap();
    assert_eq!(
        untimed,
        "No file was checked: no model could take this review, so this is not a pass. Routing named no retry time, so retry the review later. Files not checked: file0.rs."
    );
}

#[test]
fn a_partly_reviewed_or_otherwise_unfinished_review_is_no_refusal() {
    let timed = walled(Some(1_800_000_000_000));
    for states in [
        vec![CoverageState::Reviewed, timed.clone()],
        vec![
            timed.clone(),
            CoverageState::Incomplete(Incomplete::Deadline),
        ],
        vec![CoverageState::NotReviewed(Disposition::Binary)],
        vec![],
    ] {
        assert_eq!(
            routes_exhausted_refusal(&entries(&states), None),
            None,
            "{states:?}"
        );
    }
    // The partly reviewed answer names routing's time on the file's own line.
    let mut capture = capture(Subject::Uncommitted);
    capture.named_paths = vec!["file0.rs".into(), "file1.rs".into()];
    let text = render_review(&RenderInput {
        capture: Some(&capture),
        incomplete: &[],
        subject_drift: &[],
        coverage: &entries(&[CoverageState::Reviewed, timed]),
        flags: &[],
        unmatched: &[],
        dropped_flags: 0,
        unverified_flags: &[],
        budget: None,
    });
    assert!(text.contains("Reviewed 1 of 2 named files"), "{text}");
    assert!(
        text.contains("Not reviewed: file1.rs: not reached: no model could take the review; this file was not checked, so retry the review after 2027-01-15T08:00:00Z"),
        "{text}"
    );
}
