use super::*;
use crate::sidekick::lanes::{
    LaneBackend, LaneSession, LeadLimits, RouteChoice, SessionSpec, Slot, StageError, Task,
    TaskContext, TaskResult,
};
use async_trait::async_trait;
use prefrontal_test_support::ScratchDir;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

fn scratch() -> ScratchDir {
    ScratchDir::new("sidekick-map")
}

fn write_lines(path: &Path, lines: &[&str], crlf: bool, trailing_newline: bool) {
    let mut bytes = Vec::new();
    for (index, line) in lines.iter().enumerate() {
        bytes.extend_from_slice(line.as_bytes());
        let last = index + 1 == lines.len();
        if !last || trailing_newline {
            if crlf {
                bytes.extend_from_slice(b"\r\n");
            } else {
                bytes.extend_from_slice(b"\n");
            }
        }
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(path, bytes).unwrap();
}

fn numbered(count: usize) -> Vec<String> {
    (1..=count).map(|n| format!("line {n}")).collect()
}

fn write_numbered(root: &Path, name: &str, count: usize) {
    let lines: Vec<String> = numbered(count);
    let refs: Vec<&str> = lines.iter().map(String::as_str).collect();
    write_lines(&root.join(name), &refs, false, true);
}

#[test]
fn submit_preserves_exact_mixed_line_endings_and_budget_trailer() {
    let temp = scratch();
    let root = temp.path();
    std::fs::write(root.join("mixed.rs"), b"one\r\ntwo\nthree\r\nfour\r").unwrap();
    let items = [
        item("mixed.rs", 1, 2, "head"),
        item("mixed.rs", 4, 9, "tail"),
    ];
    let SubmitOutcome::Accepted {
        answer, range_ends, ..
    } = handle_first_submit(root, &items, 7)
    else {
        panic!("expected a valid submit");
    };
    let excerpt = "mixed.rs:1-2\none\r\ntwo\nhead\n\n";
    let trailer = "mixed.rs:4-4: tail; cited lines 4-9 were clamped to 4-4\n";
    assert_eq!(answer.as_bytes(), format!("{excerpt}{trailer}").as_bytes());
    assert_eq!(range_ends, [excerpt.len(), excerpt.len() + trailer.len()]);

    let (answer, rejected) = handle_second_submit(root, &items, u64::MAX);
    assert!(rejected.is_empty());
    assert_eq!(answer.as_bytes(), b"mixed.rs:1-2\none\r\ntwo\nhead\n\nmixed.rs:4-4\nfour\ntail; cited lines 4-9 were clamped to 4-4\n\n");
}

#[test]
fn thirty_disjoint_ranges_read_the_canonical_file_once() {
    let temp = scratch();
    let root = temp.path();
    write_numbered(root, "file.rs", 90);
    let absolute = root.join("file.rs");
    let items: Vec<_> = (0..30)
        .map(|n| {
            let path = if n % 2 == 0 {
                "file.rs"
            } else {
                absolute.to_str().unwrap()
            };
            item(path, 3 * n + 1, 3 * n + 1, "why")
        })
        .collect();
    files::CONTENT_READS.set(0);
    let SubmitOutcome::Accepted { range_ends, .. } = handle_first_submit(root, &items, u64::MAX)
    else {
        panic!("expected a valid submit");
    };
    assert_eq!(range_ends.len(), 30);
    assert_eq!(files::CONTENT_READS.get(), 1);
}

/// Lines cost what they cost before, but an excerpt that doesn't fit isn't copied to find out.
#[test]
fn an_excerpt_over_the_budget_is_refused_before_its_lines_are_copied() {
    let temp = scratch();
    let root = temp.path();
    std::fs::write(root.join("large.txt"), "a line of text\n".repeat(200_000)).unwrap();
    std::fs::write(root.join("ends.txt"), "one\r\ntwo\r").unwrap();
    let items = [
        item("ends.txt", 1, 2, "small"),
        item("large.txt", 1, 200_000, "large"),
        item("large.txt", 5, 5, "inside"),
    ];
    let small = "ends.txt:1-2\none\r\ntwo\nsmall\n\n";
    let listed = "large.txt:1-200000: large; inside\n";
    let tokens = small.len().div_ceil(4) as u64;
    files::BYTES_COPIED.set(0);
    let (answer, _) = handle_second_submit(root, &items, tokens + 1_000);
    assert_eq!(answer, format!("{small}{listed}"));
    assert_eq!(files::BYTES_COPIED.replace(0), "one\r\ntwo\r".len());
    let (answer, _) = handle_second_submit(root, &items, tokens - 1);
    assert_eq!(
        answer,
        format!("ends.txt:1-2: small\n{listed}"),
        "one token less"
    );
    assert_eq!(files::BYTES_COPIED.replace(0), 0);
}

/// The check that answers a tool call finds what the answer itself would refuse, and copies
/// nothing for it.
#[test]
fn checking_ranges_finds_the_same_mistakes_without_an_answer() {
    let temp = scratch();
    let root = temp.path();
    write_numbered(root, "good.txt", 5);
    std::fs::write(root.join("open.txt"), "no line break").unwrap();
    std::fs::write(root.join("empty.txt"), "").unwrap();
    std::fs::write(root.join("binary.bin"), "\0").unwrap();
    let good = [
        item("good.txt", 1, 9, "clamped"),
        item("open.txt", 1, 1, "why"),
    ];
    files::BYTES_COPIED.set(0);
    assert!(check_ranges(root, &good).is_empty());
    let mixed = [
        good[0].clone(),
        item("missing.txt", 1, 1, "why"),
        item("empty.txt", 1, 1, "why"),
        item("binary.bin", 1, 1, "why"),
        item("good.txt", 0, 1, "why"),
    ];
    let invalid = check_ranges(root, &mixed);
    assert_eq!(invalid.len(), 4);
    assert_eq!(files::BYTES_COPIED.get(), 0);
    let SubmitOutcome::Rejected { errors } = handle_first_submit(root, &mixed, 10_000) else {
        panic!("a submit with mistakes was accepted");
    };
    assert_eq!(invalid, errors);
}

fn item(path: &str, start: i64, end: i64, why: &str) -> SubmitItem {
    SubmitItem {
        path: path.into(),
        start_line: start,
        end_line: end,
        why: why.into(),
    }
}

#[test]
fn merged_union_takes_earliest_position_and_joins_whys() {
    let scratch = scratch();
    let root = scratch.path();
    write_numbered(root, "A.txt", 40);
    write_numbered(root, "B.txt", 10);
    let items = vec![
        item("A.txt", 10, 20, "first"),
        item("B.txt", 1, 5, "second"),
        item("A.txt", 15, 30, "third"),
    ];
    let (valid, invalid) = validate_ranges(root, &items);
    assert!(invalid.is_empty(), "{invalid:?}");
    let merged = merge_ranges(&valid);
    assert_eq!(merged.len(), 2, "{merged:?}");
    // A merged first: earliest position 0, union 10-30, whys joined in order.
    assert_eq!(merged[0].relative, "A.txt");
    assert_eq!((merged[0].start, merged[0].end), (10, 30));
    assert_eq!(
        merged[0].whys,
        vec!["first".to_string(), "third".to_string()]
    );
    assert_eq!(merged[0].position, 0);
    assert_eq!(merged[1].relative, "B.txt");
    assert_eq!((merged[1].start, merged[1].end), (1, 5));
    let answer = render_answer(root, &merged, 10_000);
    // Merged order: A then B.
    let a_at = answer.find("A.txt:10-30").unwrap();
    let b_at = answer.find("B.txt:1-5").unwrap();
    assert!(a_at < b_at, "{answer}");
    assert!(answer.contains("first; third"), "{answer}");
    assert!(answer.contains("line 10"), "{answer}");
    assert!(answer.contains("line 30"), "{answer}");
}

#[test]
fn relative_and_absolute_spellings_of_one_file_merge_as_one() {
    let scratch = scratch();
    let root = scratch.path();
    write_numbered(root, "same.txt", 10);
    let absolute = root.join("same.txt").display().to_string();
    let items = vec![
        item("same.txt", 1, 3, "relative"),
        item(&absolute, 2, 5, "absolute"),
    ];
    let (valid, invalid) = validate_ranges(root, &items);
    assert!(invalid.is_empty(), "{invalid:?}");
    assert_eq!(valid.len(), 2);
    assert_eq!(valid[0].canonical, valid[1].canonical);
    let merged = merge_ranges(&valid);
    assert_eq!(merged.len(), 1, "{merged:?}");
    assert_eq!((merged[0].start, merged[0].end), (1, 5));
    assert_eq!(
        merged[0].whys,
        vec!["relative".to_string(), "absolute".to_string()]
    );
}

#[test]
fn adjacent_ranges_merge_and_exact_duplicates_keep_one_why() {
    let scratch = scratch();
    let root = scratch.path();
    write_numbered(root, "adj.txt", 10);
    let items = vec![
        item("adj.txt", 1, 3, "same"),
        item("adj.txt", 4, 6, "same"),
        item("adj.txt", 8, 9, "other"),
    ];
    let (valid, invalid) = validate_ranges(root, &items);
    assert!(invalid.is_empty(), "{invalid:?}");
    let merged = merge_ranges(&valid);
    assert_eq!(merged.len(), 2, "{merged:?}");
    assert_eq!((merged[0].start, merged[0].end), (1, 6));
    assert_eq!(merged[0].whys, vec!["same".to_string()]);
    assert_eq!((merged[1].start, merged[1].end), (8, 9));
}

#[test]
fn exact_budget_fit_inlines_and_next_excerpt_lists_as_remaining() {
    let scratch = scratch();
    let root = scratch.path();
    write_numbered(root, "fit.txt", 10);
    let items = vec![item("fit.txt", 1, 2, "why one")];
    let (valid, invalid) = validate_ranges(root, &items);
    assert!(invalid.is_empty());
    let merged = merge_ranges(&valid);
    assert_eq!(merged.len(), 1);
    let full = render_answer(root, &merged, 10_000);
    assert!(!full.contains("fit.txt:1-2: "), "{full}");
    let cost = full.len().div_ceil(4) as u64;
    // An exact fit inlines the excerpt.
    let exact = render_answer(root, &merged, cost);
    assert_eq!(exact, full, "{exact}");
    // One token less lists the range instead.
    let short = render_answer(root, &merged, cost - 1);
    assert!(!short.contains("line 1"), "{short}");
    assert!(short.contains("fit.txt:1-2: why one"), "{short}");
}

#[test]
fn oversized_first_excerpt_inlines_nothing_and_lists_everything() {
    let scratch = scratch();
    let root = scratch.path();
    write_numbered(root, "big.txt", 50);
    write_numbered(root, "small.txt", 3);
    let items = vec![
        item("big.txt", 1, 50, "big why"),
        item("small.txt", 1, 2, "small why"),
    ];
    let (valid, invalid) = validate_ranges(root, &items);
    assert!(invalid.is_empty());
    let merged = merge_ranges(&valid);
    assert_eq!(merged.len(), 2);
    // Budget smaller than the first excerpt inlines nothing.
    let tiny = render_answer(root, &merged, 1);
    assert!(!tiny.contains("line 1"), "{tiny}");
    assert!(tiny.contains("big.txt:1-50: big why"), "{tiny}");
    assert!(tiny.contains("small.txt:1-2: small why"), "{tiny}");
    // A budget that fits the first excerpt but not the second inlines one.
    let first_rendered = {
        let single = render_answer(root, &merged[..1], 10_000);
        single.len().div_ceil(4) as u64
    };
    let partial = render_answer(root, &merged, first_rendered);
    assert!(partial.contains("big.txt:1-50"), "{partial}");
    assert!(partial.contains("small.txt:1-2: small why"), "{partial}");
    assert!(!partial.contains("small why\n\n"), "{partial}");
}

#[test]
fn outside_root_items_are_invalid_before_any_content_read() {
    let scratch = scratch();
    let root = scratch.path();
    write_numbered(root, "inside.txt", 5);
    // An absolute path outside the root that would be binary when read must
    // still be reported as outside, proving authorization precedes content.
    let outside = ScratchDir::new("sidekick-map-outside");
    let outside_file = outside.path().join("evil.bin");
    std::fs::write(&outside_file, [0xff, 0xfe, 0x00]).unwrap();
    let items = vec![item(outside_file.to_str().unwrap(), 1, 1, "why")];
    let (valid, invalid) = validate_ranges(root, &items);
    assert!(valid.is_empty());
    assert_eq!(invalid.len(), 1);
    assert!(
        invalid[0].reason.contains("outside root"),
        "{}",
        invalid[0].reason
    );
    assert!(
        !invalid[0].reason.contains("binary"),
        "{}",
        invalid[0].reason
    );
}

#[test]
fn symlink_pointing_outside_is_outside_without_reading_target() {
    let scratch = scratch();
    let root = scratch.path();
    let outside = ScratchDir::new("sidekick-map-symlink-outside");
    let target = outside.path().join("target.txt");
    std::fs::write(&target, "secret bytes\n").unwrap();
    let link = root.join("link");
    #[cfg(unix)]
    std::os::unix::fs::symlink(outside.path(), &link).unwrap();
    #[cfg(windows)]
    crate::worktree::hydration_fs::windows::junction_for_test(outside.path(), &link);
    let items = vec![item("link/target.txt", 1, 1, "why")];
    let (valid, invalid) = validate_ranges(root, &items);
    assert!(valid.is_empty(), "{valid:?}");
    assert_eq!(invalid.len(), 1);
    assert!(
        invalid[0].reason.contains("outside root"),
        "{}",
        invalid[0].reason
    );
}

#[test]
fn missing_binary_and_line_errors_are_invalid_with_no_excerpt() {
    let scratch = scratch();
    let root = scratch.path();
    write_numbered(root, "ok.txt", 5);
    std::fs::write(root.join("contains-nul.bin"), b"good\x00bad\n").unwrap();
    std::fs::write(root.join("latin.bin"), [0xff, 0xfe, b'\n']).unwrap();
    write_lines(&root.join("empty.txt"), &[], false, false);
    let items = vec![
        item("missing.txt", 1, 2, "why"),
        item("contains-nul.bin", 1, 1, "why"),
        item("latin.bin", 1, 1, "why"),
        item("ok.txt", 0, 2, "why"),
        item("ok.txt", 1, -1, "why"),
        item("empty.txt", 1, 2, "why"),
    ];
    let (valid, invalid) = validate_ranges(root, &items);
    assert!(valid.is_empty(), "{valid:?}");
    assert_eq!(invalid.len(), 6, "{invalid:?}");
    assert!(
        invalid[0].reason.contains("missing"),
        "{}",
        invalid[0].reason
    );
    assert!(
        invalid[1].reason.contains("binary"),
        "{}",
        invalid[1].reason
    );
    assert!(invalid[1].reason.contains("NUL"), "{}", invalid[1].reason);
    assert!(
        invalid[2].reason.contains("binary"),
        "{}",
        invalid[2].reason
    );
    assert!(invalid[2].reason.contains("UTF-8"), "{}", invalid[2].reason);
    assert!(
        invalid[3].reason.contains("invalid lines"),
        "{}",
        invalid[3].reason
    );
    assert!(
        invalid[4].reason.contains("invalid lines"),
        "{}",
        invalid[4].reason
    );
    assert!(
        invalid[5].reason.contains("the file is empty"),
        "{}",
        invalid[5].reason
    );
    // No excerpt for any invalid item: rendering the empty valid set is empty.
    let merged = merge_ranges(&valid);
    let answer = render_answer(root, &merged, 10_000);
    assert!(answer.is_empty(), "{answer}");
}

#[test]
fn a_reversed_range_keeps_the_excerpt_and_reports_the_correction() {
    let scratch = scratch();
    let root = scratch.path();
    write_numbered(root, "api.rs", 6);
    let items = [item("api.rs", 5, 3, "API wrappers")];

    let (second, invalid) = handle_second_submit(root, &items, 10_000);
    assert!(
        second.contains("api.rs:3-5\nline 3\nline 4\nline 5\n"),
        "{second}"
    );
    assert!(invalid.is_empty(), "{invalid:?}");
    assert!(
        second.contains("cited lines 5-3 were reordered to 3-5"),
        "{second}"
    );
    let SubmitOutcome::Accepted { answer: first, .. } = handle_first_submit(root, &items, 10_000)
    else {
        panic!("a positive reversed range should not require a retry");
    };
    assert_eq!(first, second);
}

#[test]
fn clamping_preserves_available_lines_and_notes_in_excerpts_and_listings() {
    let scratch = scratch();
    let root = scratch.path();
    write_lines(
        &root.join("api.rs"),
        &["first", "second", "last"],
        true,
        false,
    );
    for (requested, header, source, note) in [
        ((2, 99), "2-3", "second\r\nlast\n", "clamped"),
        ((99, i64::MAX), "3-3", "last\n", "clamped"),
        ((99, 2), "2-3", "second\r\nlast\n", "reordered and clamped"),
    ] {
        let items = [item("api.rs", requested.0, requested.1, "why")];
        let (excerpt, errors) = handle_second_submit(root, &items, 10_000);
        assert!(errors.is_empty(), "{errors:?}");
        let corrected = format!(
            "cited lines {}-{} were {note} to {header}",
            requested.0, requested.1
        );
        assert_eq!(
            excerpt,
            format!("api.rs:{header}\n{source}why; {corrected}\n\n")
        );
        let (listing, _) = handle_second_submit(root, &items, 0);
        assert_eq!(listing, format!("api.rs:{header}: why; {corrected}\n"));
    }
}

#[test]
fn only_missing_files_are_dropped_from_a_followup_submit() {
    let scratch = scratch();
    let root = scratch.path();
    write_numbered(root, "api.rs", 4);
    std::fs::write(root.join("empty.rs"), "").unwrap();
    std::fs::write(root.join("binary.rs"), "\0binary").unwrap();
    let items = [
        item("api.rs", 3, 1, "API"),
        item("missing.rs", 1, 1, "missing"),
        item("binary.rs", 1, 1, "binary"),
        item("api.rs", 0, 1, "zero"),
        item("../outside.rs", 1, 1, "unauthorized"),
        item("empty.rs", 1, 1, "empty"),
    ];

    let (answer, invalid) = handle_second_submit(root, &items, 10_000);
    assert_eq!(invalid.len(), 5, "{invalid:?}");
    assert!(
        answer.starts_with("api.rs:1-3\nline 1\nline 2\nline 3\n"),
        "{answer}"
    );
    assert_eq!(
        answer.lines().find(|line| line.starts_with("dropped:")),
        Some("dropped: missing.rs: missing: file does not exist")
    );
    let refused = answer
        .lines()
        .find(|line| line.starts_with("refused:"))
        .unwrap();
    assert!(refused.contains("binary.rs: binary:"), "{answer}");
    assert!(refused.contains("api.rs: invalid lines:"), "{answer}");
    assert!(refused.contains("../outside.rs: outside root:"), "{answer}");
    assert!(
        answer.contains("unavailable: empty.rs: the file is empty"),
        "{answer}"
    );
}

#[test]
#[cfg(unix)]
fn a_missing_file_below_an_outside_symlink_is_refused() {
    let scratch = scratch();
    let outside = ScratchDir::new("sidekick-map-symlink-parent");
    std::os::unix::fs::symlink(outside.path(), scratch.path().join("link")).unwrap();
    let (answer, invalid) = handle_second_submit(
        scratch.path(),
        &[item("link/missing.rs", 1, 1, "why")],
        10_000,
    );
    assert_eq!(invalid[0].kind, InvalidKind::Refused);
    assert!(answer.starts_with("refused:"), "{answer}");
}

#[test]
fn no_invalid_bytes_reach_the_answer() {
    let scratch = scratch();
    let root = scratch.path();
    write_numbered(root, "good.txt", 5);
    let marker = "UNIQUE_INVALID_MARKER_9f84e55b";
    std::fs::write(root.join("bad.bin"), format!("{marker}\x00tail\n")).unwrap();
    let items = vec![
        item("good.txt", 1, 2, "good why"),
        item("bad.bin", 1, 1, "bad why"),
    ];
    let (valid, invalid) = validate_ranges(root, &items);
    assert_eq!(valid.len(), 1, "{valid:?}");
    assert_eq!(invalid.len(), 1, "{invalid:?}");
    let merged = merge_ranges(&valid);
    let answer = render_answer(root, &merged, 10_000);
    assert!(answer.contains("good.txt:1-2"), "{answer}");
    assert!(!answer.contains(marker), "{answer}");
    // A mutation that rendered the invalid item's bytes would fail this test.
    assert!(!answer.contains("bad.bin"), "{answer}");
}

#[test]
fn first_submit_rejects_and_second_accepts_with_dropped_line() {
    let scratch = scratch();
    let root = scratch.path();
    write_numbered(root, "good.txt", 5);
    let items = vec![
        item("good.txt", 1, 2, "good why"),
        item("missing.txt", 1, 1, "bad why"),
    ];
    match handle_first_submit(root, &items, 10_000) {
        SubmitOutcome::Rejected { errors } => {
            assert_eq!(errors.len(), 1, "{errors:?}");
            assert!(
                errors[0].to_string().contains("missing.txt"),
                "{}",
                errors[0]
            );
        }
        SubmitOutcome::Accepted { .. } => {
            panic!("first submit with invalid items must be rejected")
        }
    }
    let (answer, dropped) = handle_second_submit(root, &items, 10_000);
    assert_eq!(dropped.len(), 1, "{dropped:?}");
    assert!(answer.contains("good.txt:1-2"), "{answer}");
    assert!(answer.contains("dropped:"), "{answer}");
    assert!(answer.contains("missing.txt"), "{answer}");
    assert!(
        !answer.contains("missing: file does not exist\n\n"),
        "{answer}"
    );
}

#[test]
fn all_valid_first_submit_is_accepted() {
    let scratch = scratch();
    let root = scratch.path();
    write_numbered(root, "good.txt", 5);
    let items = vec![item("good.txt", 1, 2, "why")];
    match handle_first_submit(root, &items, 10_000) {
        SubmitOutcome::Accepted {
            answer, dropped, ..
        } => {
            assert!(dropped.is_empty());
            assert!(answer.contains("good.txt:1-2"), "{answer}");
        }
        SubmitOutcome::Rejected { errors } => panic!("valid submit must be accepted: {errors:?}"),
    }
}

#[test]
fn crlf_is_kept_and_missing_trailing_newline_is_added() {
    let scratch = scratch();
    let root = scratch.path();
    write_lines(&root.join("crlf.txt"), &["first", "second"], true, true);
    write_lines(&root.join("noeol.txt"), &["one", "two"], false, false);
    let items = vec![
        item("crlf.txt", 1, 2, "crlf why"),
        item("noeol.txt", 1, 2, "noeol why"),
    ];
    let (valid, invalid) = validate_ranges(root, &items);
    assert!(invalid.is_empty(), "{invalid:?}");
    let merged = merge_ranges(&valid);
    let answer = render_answer(root, &merged, 10_000);
    assert!(answer.contains("first\r\nsecond\r\n"), "{answer:?}");
    assert!(answer.contains("one\ntwo\n"), "{answer:?}");
}

#[test]
fn map_role_is_written_from_gather_and_gather_is_unchanged() {
    let map =
        include_str!("../../../../../prefrontal-core-module/role_base/sidekick.map/PERSONA.md");
    let gather =
        include_str!("../../../../../prefrontal-core-module/role_base/sidekick.gather/PERSONA.md");
    // The map role walks code for excerpts, not prose, and ends with submit.
    assert!(map.contains("code walker"), "{map}");
    assert!(map.contains("`submit`"), "{map}");
    // It declares no web search or code search.
    assert!(!map.contains("web_search"), "{map}");
    assert!(!map.contains("code_search"), "{map}");
    assert!(map.contains("no web search"), "{map}");
    // Gather stays the pinned evidence-IR reader it was.
    assert!(gather.contains("Evidence IR"), "{gather}");
    assert!(gather.contains("{{ contract }}"), "{gather}");
}

#[test]
fn two_tasks_each_inline_up_to_their_own_budget() {
    let scratch = scratch();
    let root = scratch.path();
    // Each task's excerpt costs about 9k tokens; together they exceed 10k.
    let lines: Vec<String> = (1..=1500)
        .map(|n| format!("line {n:04} padding to twenty!!"))
        .collect();
    let refs: Vec<&str> = lines.iter().map(String::as_str).collect();
    write_lines(&root.join("a.txt"), &refs, false, true);
    write_lines(&root.join("b.txt"), &refs, false, true);
    let budget = 10_000;
    let first = vec![item("a.txt", 1, 1200, "first")];
    let second = vec![item("b.txt", 1, 1200, "second")];
    let (valid_first, _) = validate_ranges(root, &first);
    let (valid_second, _) = validate_ranges(root, &second);
    let merged_first = merge_ranges(&valid_first);
    let merged_second = merge_ranges(&valid_second);
    let answer_first = render_answer(root, &merged_first, budget);
    let answer_second = render_answer(root, &merged_second, budget);
    // Each task inlines its own excerpt when budgeted separately.
    assert!(answer_first.contains("a.txt:1-1200"), "{answer_first}");
    assert!(!answer_first.contains("a.txt:1-1200: "), "{answer_first}");
    assert!(answer_second.contains("b.txt:1-1200"), "{answer_second}");
    // Together under one budget the second would list as remaining.
    let mut combined = merged_first.clone();
    combined.extend(merged_second.clone());
    combined.sort_by_key(|range| (range.position, range.relative.clone()));
    let combined_answer = render_answer(root, &combined, budget);
    assert!(
        combined_answer.contains("b.txt:1-1200: second"),
        "{combined_answer}"
    );
}

struct MapScriptBackend {
    replies: Mutex<Vec<String>>,
    sessions: AtomicUsize,
    budgets: Mutex<Vec<u64>>,
}

struct MapScriptSession {
    replies: Mutex<Vec<String>>,
    sends: AtomicUsize,
}

#[async_trait]
impl LaneSession for MapScriptSession {
    async fn send(&mut self, _: String) -> Result<String, StageError> {
        self.sends.fetch_add(1, Ordering::SeqCst);
        let mut replies = self.replies.lock().unwrap();
        if replies.is_empty() {
            return Err(StageError {
                detail: None,
                code: "max_steps".into(),
                message: "the turn stopped at its step limit while still calling tools".into(),
                transient: None,
            });
        }
        Ok(replies.remove(0))
    }
}

#[async_trait]
impl LaneBackend for MapScriptBackend {
    async fn select_route(&self, _slot: Slot, _: Vec<String>) -> Result<RouteChoice, String> {
        Ok(RouteChoice {
            spend: Default::default(),
            decision_expires_at_ms: None,
            runner: None,
            account_route: None,
            service_tier: None,
            model: crate::sidekick::lanes::ResearchModel {
                provider: "test".into(),
                model: "map".into(),
                variant: None,
            },
            family: None,
            decision_id: None,
        })
    }
    async fn open_session(&self, _: SessionSpec) -> Result<Box<dyn LaneSession>, StageError> {
        self.sessions.fetch_add(1, Ordering::SeqCst);
        let replies = self.replies.lock().unwrap().clone();
        Ok(Box::new(MapScriptSession {
            replies: Mutex::new(replies),
            sends: AtomicUsize::new(0),
        }))
    }
    async fn reads(&self, _: usize) -> Vec<crate::sidekick::lanes::SourceRead> {
        Vec::new()
    }
    async fn run_task(&self, context: TaskContext) -> TaskResult {
        self.budgets
            .lock()
            .unwrap()
            .push(context.limits.map_inline_tokens.unwrap());
        crate::sidekick::lanes::execute_task(self, context).await
    }
}

fn map_limits() -> LeadLimits {
    LeadLimits {
        capture: crate::changed_text::CaptureLimits {
            per_file_bytes: 1024 * 1024,
            total_bytes: 8 * 1024 * 1024,
        },
        hunk_budget_tokens: 60_000,
        max_groups: 4,
        map_inline_tokens: Some(10_000),
    }
}

fn submit_json(items: &[SubmitItem]) -> String {
    let ranges: Vec<serde_json::Value> = items
        .iter()
        .map(|item| {
            serde_json::json!({
                "path": item.path,
                "start_line": item.start_line,
                "end_line": item.end_line,
                "why": item.why,
            })
        })
        .collect();
    serde_json::json!({"ranges": ranges}).to_string()
}

#[tokio::test]
async fn three_default_map_tasks_share_the_inline_reply_budget() {
    use crate::sidekick::lanes::{run_lanes, LaneRequest, LeadOutcome};
    use crate::sidekick::SIDEKICK_MAX_INLINE_TOKENS;

    let scratch = scratch();
    let root = scratch.path();
    for name in ["a.txt", "b.txt"] {
        std::fs::write(root.join(name), "sample code line!\n".repeat(500)).unwrap();
    }
    let backend = MapScriptBackend {
        replies: Mutex::new(vec![submit_json(&[
            item("a.txt", 1, 500, "first"),
            item("b.txt", 1, 500, "second"),
        ])]),
        sessions: AtomicUsize::new(0),
        budgets: Mutex::default(),
    };
    let request = || LaneRequest {
        tasks: vec![
            Task::Map {
                map: "map".into(),
                root: None
            };
            3
        ],
        caller_directory: root.to_path_buf(),
        today: "2026-10-25".into(),
    };
    let outcome = run_lanes(
        &backend,
        request(),
        LeadLimits {
            map_inline_tokens: None,
            ..map_limits()
        },
    )
    .await;
    assert!(matches!(outcome, LeadOutcome::Completed { .. }));
    let budgets = std::mem::take(&mut *backend.budgets.lock().unwrap());
    let framing = "## 1. map\n\n\n\n## 2. map\n\n\n\n## 3. map\n\n"
        .len()
        .div_ceil(4);
    assert_eq!(budgets.len(), 3);
    assert!(budgets
        .iter()
        .all(|&budget| budget == budgets[0] && budget >= MIN_MAP_INLINE_TOKENS));
    assert!(
        budgets.iter().sum::<u64>() as usize <= SIDEKICK_MAX_INLINE_TOKENS - framing,
        "{budgets:?}"
    );
    assert!(outcome.text().len().div_ceil(4) <= SIDEKICK_MAX_INLINE_TOKENS);
    assert_eq!(outcome.text().matches("sample code line!").count(), 1_500);
    assert_eq!(outcome.text().matches("b.txt:1-500: second").count(), 3);

    let explicit = 10_000;
    let outcome = run_lanes(
        &backend,
        request(),
        LeadLimits {
            map_inline_tokens: Some(explicit),
            ..map_limits()
        },
    )
    .await;
    assert_eq!(*backend.budgets.lock().unwrap(), vec![explicit; 3]);
    assert_eq!(outcome.text().matches("sample code line!").count(), 3_000);
    assert!(outcome.text().len().div_ceil(4) > SIDEKICK_MAX_INLINE_TOKENS);
}

#[tokio::test]
async fn default_map_omits_whole_range_listings_and_saves_the_full_rendering() {
    use crate::sidekick::lanes::{run_lanes, LaneRequest};
    use crate::sidekick_answers::bounded_map_answer;

    let scratch = scratch();
    let root = scratch.path();
    write_numbered(root, "a.txt", 3);
    write_numbered(root, "b.txt", 3);
    let why = "long évidence ".repeat(3_000);
    let submission = submit_json(&[
        item("a.txt", 1, 3, "keep this excerpt"),
        item("b.txt", 1, 3, why.trim_end()),
        item("missing.txt", 1, 3, "report the invalid range"),
    ]);
    let backend = MapScriptBackend {
        replies: Mutex::new(vec![submission.clone(), submission]),
        sessions: AtomicUsize::new(0),
        budgets: Mutex::default(),
    };
    let outcome = run_lanes(
        &backend,
        LaneRequest {
            tasks: vec![Task::Map {
                map: "map".into(),
                root: None,
            }],
            caller_directory: root.to_path_buf(),
            today: "2026-10-25".into(),
        },
        LeadLimits {
            map_inline_tokens: None,
            ..map_limits()
        },
    )
    .await;
    let full = outcome.report().full_map_answer.as_deref().unwrap();
    assert!(full.contains(&format!("b.txt:1-3: {}", why.trim_end())));
    assert!(full.contains("dropped: missing.txt"));
    assert!(outcome
        .text()
        .contains("keep this excerpt\n\n[1 more range(s) didn't fit here."));
    assert!(!outcome.text().contains("b.txt:"));
    assert!(!outcome.text().contains("dropped:"));

    let directory = root.join("saved");
    let reply = bounded_map_answer(
        None,
        crate::sidekick_answers::WorkShowCopy::Readable(&directory),
        "sk_map",
        outcome.text(),
        full,
        false,
    )
    .unwrap();
    assert!(reply.len().div_ceil(4) <= crate::sidekick::SIDEKICK_MAX_INLINE_TOKENS);
    assert!(reply.contains("Full answer saved at"));
    assert_eq!(
        std::fs::read_to_string(directory.join("sk_map.md")).unwrap(),
        full
    );
}

#[tokio::test]
async fn map_first_valid_submit_is_answered_in_one_send() {
    let scratch = scratch();
    let root = scratch.path();
    write_numbered(root, "a.txt", 10);
    let backend = MapScriptBackend {
        replies: Mutex::new(vec![submit_json(&[item("a.txt", 1, 3, "why")])]),
        sessions: AtomicUsize::new(0),
        budgets: Mutex::default(),
    };
    let result = crate::sidekick::lanes::execute_task(
        &backend,
        TaskContext {
            position: 1,
            task: Task::Map {
                map: "map".into(),
                root: None,
            },
            binding: root.to_path_buf(),
            limits: map_limits(),
        },
    )
    .await;
    assert!(result.answered, "{}", result.text);
    assert!(result.text.contains("a.txt:1-3"), "{}", result.text);
    assert_eq!(backend.sessions.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn map_first_invalid_gets_error_in_same_session_and_next_is_accepted() {
    let scratch = scratch();
    let root = scratch.path();
    write_numbered(root, "a.txt", 10);
    let backend = MapScriptBackend {
        replies: Mutex::new(vec![
            submit_json(&[
                item("missing.txt", 1, 2, "bad"),
                item("a.txt", 1, 2, "good"),
            ]),
            submit_json(&[
                item("missing.txt", 1, 2, "bad"),
                item("a.txt", 1, 2, "good"),
            ]),
        ]),
        sessions: AtomicUsize::new(0),
        budgets: Mutex::default(),
    };
    let result = crate::sidekick::lanes::execute_task(
        &backend,
        TaskContext {
            position: 1,
            task: Task::Map {
                map: "map".into(),
                root: None,
            },
            binding: root.to_path_buf(),
            limits: map_limits(),
        },
    )
    .await;
    // The second submit is accepted with the still-invalid item dropped.
    assert!(result.answered, "{}", result.text);
    assert!(result.text.contains("a.txt:1-2"), "{}", result.text);
    assert!(result.text.contains("dropped:"), "{}", result.text);
    assert!(result.text.contains("missing.txt"), "{}", result.text);
    // No new session for the retry: one session, two sends in the same run.
    assert_eq!(backend.sessions.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn map_without_accepted_submit_is_no_submit() {
    let scratch = scratch();
    let root = scratch.path();
    let backend = MapScriptBackend {
        replies: Mutex::new(vec!["not a submit".to_string(), "still not".to_string()]),
        sessions: AtomicUsize::new(0),
        budgets: Mutex::default(),
    };
    let result = crate::sidekick::lanes::execute_task(
        &backend,
        TaskContext {
            position: 1,
            task: Task::Map {
                map: "map".into(),
                root: None,
            },
            binding: root.to_path_buf(),
            limits: map_limits(),
        },
    )
    .await;
    assert!(!result.answered, "{}", result.text);
    assert!(result.text.contains("no_submit"), "{}", result.text);
    assert_eq!(backend.sessions.load(Ordering::SeqCst), 1);
}
