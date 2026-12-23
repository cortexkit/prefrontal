use super::{
    git, validate, validate_dispatch, validate_spec_dispatch, BriefRefusal,
    DispatchReferenceContext,
};
use serde_json::{json, Value};
use std::{cell::Cell, collections::BTreeSet, fs, path::Path};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct TreeWork {
    reads: usize,
    indexed_paths: usize,
    exact_lookups: usize,
}

#[derive(Clone, Copy, Debug, Default)]
struct GitWork {
    total: usize,
    cat_file: usize,
    grep: usize,
    show: usize,
}

thread_local! {
    static TREE_WORK: Cell<TreeWork> = Cell::new(TreeWork::default());
    static GIT_WORK: Cell<GitWork> = Cell::new(GitWork::default());
}

pub(super) fn record_git_call(args: &[&str]) {
    GIT_WORK.with(|work| {
        work.update(|mut count| {
            count.total += 1;
            match args.first().copied() {
                Some("cat-file") => count.cat_file += 1,
                Some("grep") => count.grep += 1,
                Some("show") => count.show += 1,
                _ => {}
            }
            count
        })
    });
    if args.first() == Some(&"ls-tree") && args.contains(&"-r") {
        TREE_WORK.with(|work| {
            work.update(|mut count| {
                count.reads += 1;
                count
            })
        });
    }
}

pub(super) fn record_indexed_path() {
    TREE_WORK.with(|work| {
        work.update(|mut count| {
            count.indexed_paths += 1;
            count
        })
    });
}

pub(super) fn record_exact_lookup() {
    TREE_WORK.with(|work| {
        work.update(|mut count| {
            count.exact_lookups += 1;
            count
        })
    });
}

fn write(root: &Path, path: &str, content: &str) {
    let path = root.join(path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, content).unwrap();
}

fn commit_fixture(root: &Path) {
    git(root, &["add", "--", "."]).unwrap();
    git(
        root,
        &[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "-qm",
            "fixture",
        ],
    )
    .unwrap();
}

fn fixture() -> tempfile::TempDir {
    let checkout = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let root = &checkout.path().join("checkout");
    fs::create_dir(root).unwrap();
    git(root, &["init", "-q"]).unwrap();
    write(
        root,
        "Cargo.toml",
        "[workspace]\nmembers = ['crates/*']\nexclude = ['crates/excluded']\n",
    );
    for path in [
        "README.md",
        "crates/alpha/docs/base.md",
        "crates/alpha/src/detail/common.rs",
        "crates/alpha/src/gate.sh",
        "crates/alpha/src/launch-001.rs",
        "crates/alpha/src/launch2.rs",
        "crates/alpha/src/outline.md",
        "crates/alpha/tests/fixtures/case.json",
        "crates/beta/src/common.rs",
        "crates/beta/tests/contract-01.txt",
        "crates/beta/tests/contract-02.txt",
        "crates/excluded/docs/another.md",
        "notes/crates/alpha/src/gate.sh",
        "old/support/multi/level/guide.md",
        "scripts/check-a.sh",
        "scripts/check-b.sh",
    ] {
        write(root, path, "fixture\n");
    }
    commit_fixture(root);
    write(root, "crates/alpha/src/untracked.rs", "not committed\n");
    write(root, ".cortexkit/internal-docs/carried.md", "carried\n");
    checkout
}

#[test]
fn slice_context_pins_do_not_waive_the_same_standalone_ref() {
    let checkout = fixture();
    let root = checkout.path().join("checkout");
    let context = DispatchReferenceContext {
        named_repository_roots: vec![("sibling".into(), checkout.path().join("sibling"))],
        ..Default::default()
    };
    let fence = ["src/shape.rs".to_owned()];
    let reads = BTreeSet::new();
    let revision = "85c51d2";
    for (citation, expected_path) in [
        (
            format!("See `sibling@{revision}:src/shape.rs`."),
            "src/shape.rs",
        ),
        (
            format!("Quoted from `src/shape.rs`\r\n at sibling commit `{revision}`."),
            "src/shape.rs",
        ),
        (
            format!("Pinned at sibling commit `{revision}`:\n- `src/shape.rs`"),
            "src/shape.rs",
        ),
        (
            "Historical copy: `git show refs/heads/historical:src/example.rs`.".to_owned(),
            "src/example.rs",
        ),
    ] {
        let (result, notes) =
            validate_spec_dispatch(&root, "HEAD", &citation, &fence, &reads, &context);
        assert!(result.is_ok(), "{citation}: {result:?}");
        assert_eq!(notes, BTreeSet::from([expected_path.to_owned()]));
    }

    let brief =
        format!("See `src/shape.rs` at sibling commit `{revision}`.\nUse commit `{revision}`.");
    let (result, notes) = validate_spec_dispatch(&root, "HEAD", &brief, &fence, &reads, &context);
    assert_eq!(notes, BTreeSet::from(["src/shape.rs".into()]));
    let refusal = result.unwrap_err();
    assert_eq!(refusal.refs, [revision]);
    assert!(refusal.paths.is_empty());
}

fn verdict(root: &Path, result: Result<Vec<String>, BriefRefusal>) -> Value {
    match result {
        Ok(notes) => json!({"notes": notes}),
        Err(mut refusal) => {
            let root = root.canonicalize().unwrap();
            for check in &mut refusal.checks {
                *check = check.replace(root.to_str().unwrap(), "$CHECKOUT");
            }
            serde_json::to_value(refusal).unwrap()
        }
    }
}

#[test]
fn verdicts_match_scan_based_validation() {
    let checkout = fixture();
    let root = &checkout.path().join("checkout");
    let fence = vec!["crates/alpha/src/**".into()];
    let context = DispatchReferenceContext {
        campaign_paths: [("followup".into(), vec!["new/followup.md".into()])].into(),
        ..Default::default()
    };
    let cases = [
        ("prose", "Plan and review the current approach. Read and discuss."),
        ("literal", "Read `README.md`, `./crates/alpha/src/` and `support/multi/level/`."),
        ("suffixes", "Inspect `common.rs`, `detail/common.rs`, and `src/common.rs`."),
        ("crate_roots", "Read `docs/`, `docs/base.md`, and `tests/fixtures/`."),
        ("globs", "Inspect `scripts/check-*.sh`, `src/*.rs` and `tests/contract-0?.txt`."),
        ("prefixes", "Inspect `crates/alpha/src/out`, `crates/alpha/src/launch` and `crates/beta/tests/contract`."),
        ("working_copy", "Read `.cortexkit/internal-docs/carried.md` and `crates/alpha/src/untracked.rs`."),
        ("planned", "Read `src/future.rs`, `new/followup.md` and `new/unknown.md`."),
        ("commands", "Run `bash src/gate.sh` then `bash scripts/missing.sh`."),
        ("git_paths", "Use `git diff HEAD README.md` and `git log HEAD support/multi/level`."),
        ("refs", "Check branch `missing-branch` and tag `support/multi/level`."),
    ];
    // Recorded against the scan-based validator; only the scratch path is normalized.
    let expected: Value = serde_json::from_str(include_str!("scan_based_verdicts.json")).unwrap();
    assert_eq!(expected.as_object().unwrap().len(), cases.len());
    for (name, brief) in cases {
        let advisory = verdict(root, validate(root, "HEAD", brief));
        let strict = verdict(
            root,
            validate_dispatch(root, "HEAD", brief, &fence, &context),
        );
        assert_eq!(advisory, expected[name]["advisory"], "{name}: {brief}");
        assert_eq!(strict, expected[name]["strict"], "{name}: {brief}");
    }
}

#[test]
fn extra_prose_neither_rereads_the_tree_nor_checks_more_exact_paths() {
    let checkout = fixture();
    let root = &checkout.path().join("checkout");
    let paths =
        "Use `git diff HEAD README.md`. Read `crates/alpha/docs/base.md` and `detail/common.rs`.";
    let longer = format!("{}{paths}", "Review the current plan.\n".repeat(500));
    for strict in [false, true] {
        let run = |brief| {
            TREE_WORK.take();
            let result = if strict {
                validate_dispatch(root, "HEAD", brief, &[], &Default::default())
            } else {
                validate(root, "HEAD", brief)
            };
            (verdict(root, result), TREE_WORK.take())
        };
        let (short_verdict, short_work) = run(paths);
        assert_eq!(short_work.reads, 1);
        assert_eq!(short_work.indexed_paths, 17);
        assert!(short_work.exact_lookups > 0);
        assert_eq!(run(&longer), (short_verdict, short_work), "strict={strict}");
    }
}

const FINGERPRINT: &str = "ab12cd34";
const OVERLAP: &str = "12cd34ef";
const OTHER_FINGERPRINT: &str = "34ef567a";
const PINS: [&str; 3] = ["d15ea5e0000", "d15ea5e0001", "d15ea5e0002"];

fn hex_fixture(root: &Path) {
    write(root, "Cargo.toml", "# git = d15ea5e0000\n");
    write(
        root,
        "Cargo.lock",
        "# git+https://example.invalid/repo#d15ea5e0001\n",
    );
    write(
        root,
        "package.json",
        r#"{"test": "git+https://example.invalid/repo#d15ea5e0002"}"#,
    );
    fs::write(root.join("fingerprints.bin"), b"\x00\xffxab12cd34ef567ay\n").unwrap();
    commit_fixture(root);
    write(root, "fingerprints.bin", "d15ea5e0063\n");
}

fn repeated_commit_brief(root: &Path) -> String {
    let head = git(root, &["rev-parse", "HEAD"]).unwrap();
    format!("Commits:\n{}", format!("- {head} again\n").repeat(300))
}

fn missing_ref_note(reference: &str) -> String {
    format!("Brief ref note: {reference} does not resolve in this repository at the worker base HEAD; if it names another repository, the worker needs that repository's path.")
}

#[test]
fn batched_hex_briefs_preserve_verdicts_and_note_order() {
    let checkout = fixture();
    let root = &checkout.path().join("checkout");
    hex_fixture(root);
    let blob = git(root, &["rev-parse", "HEAD:fingerprints.bin"]).unwrap();
    let parent = git(root, &["rev-parse", "HEAD^"]).unwrap();
    let repeated = repeated_commit_brief(root);
    let brief = format!("{repeated}{}", "- c0ffee00 absent\n".repeat(50));
    assert_eq!(
        validate(root, "HEAD", &brief).unwrap(),
        [missing_ref_note("c0ffee00")]
    );

    // Include reversed input order, a non-commit object, a case-sensitive miss,
    // and overlapping substrings of one committed binary line.
    let mut brief = format!("{repeated}commit {blob}\ncommit {parent}\n- AB12CD34\ntag `{FINGERPRINT}`\ntag `{OVERLAP}`\ntag `{OTHER_FINGERPRINT}`\ncommit {FINGERPRINT}\n");
    let mut missing = vec!["AB12CD34".to_owned(), blob.clone()];
    for index in (0..100).rev() {
        let word = format!("d15ea5e{index:04x}");
        brief.push_str(&format!("- {word} entry\n"));
        if !PINS.contains(&word.as_str()) {
            missing.push(word);
        }
    }
    missing.sort_unstable();
    assert_eq!(
        validate(root, "HEAD", &brief).unwrap(),
        missing
            .iter()
            .map(|word| missing_ref_note(word))
            .collect::<Vec<_>>()
    );

    let mut refs = vec![blob.as_str(), FINGERPRINT];
    refs.extend(PINS);
    refs.sort_unstable();
    let checks: Vec<_> = refs.iter().map(|word| format!("commit {word}: tried 1 repositories [git cat-file -e <ref>^{{commit}} in worker, registered project roots, workspace siblings and brief/dependency URL repositories: $CHECKOUT]; committed-tree fingerprint search")).collect();
    assert_eq!(
        verdict(
            root,
            validate_dispatch(root, "HEAD", &brief, &[], &Default::default())
        ),
        json!({
            "code": "brief_references_missing", "paths": [], "gates": [], "refs": refs,
            "symbols": [], "wire_ops": [], "checks": checks,
            "warnings": refs.iter().map(|word| missing_ref_note(word)).collect::<Vec<_>>(),
            "suggestion": "Dispatch only with an explicit acceptance of the named drift, or cancel the slice."
        })
    );
}

#[test]
fn git_children_are_bounded_for_repeated_and_distinct_hex_words() {
    let checkout = fixture();
    let root = &checkout.path().join("checkout");
    hex_fixture(root);
    let repeated = repeated_commit_brief(root);
    let few = format!("{repeated}{}", "tag `c0ffee00`\n".repeat(50));
    let mut many = repeated;
    for index in 0..100 {
        many.push_str(&format!("tag `d15ea5e{index:04x}`\n"));
    }
    for brief in [&few, &many] {
        GIT_WORK.take();
        assert!(!validate(root, "HEAD", brief).unwrap().is_empty());
        let work = GIT_WORK.take();
        assert_eq!((work.cat_file, work.grep, work.show), (1, 1, 0), "{work:?}");
        assert!(work.total <= 5, "{work:?}");

        assert!(validate_dispatch(root, "HEAD", brief, &[], &Default::default()).is_err());
        let work = GIT_WORK.take();
        assert_eq!((work.cat_file, work.grep, work.show), (1, 1, 3), "{work:?}");
        assert!(work.total <= 9, "{work:?}");
    }
}

#[test]
fn markdown_wrapped_placeholder_tokens_shed_surrounding_punctuation() {
    // A placeholder written as Markdown code keeps its angle brackets
    // through `tokens`, but the surrounding backticks and parentheses are
    // prose punctuation, not part of the ref. The separated-backtick form
    // already passed; the attached wrapping below kept a leading backtick
    // in the ref note before the fix.
    let reported = super::tokens("(`` `r<N>-<lane>-<model>.md`, ``");
    assert_eq!(reported, vec!["", "r<N>-<lane>-<model>.md", ""]);
    let wrapped = super::tokens("(``r<N>-<lane>-<model>.md`, ``)");
    assert_eq!(wrapped, vec!["r<N>-<lane>-<model>.md", ""]);
    for token in reported
        .into_iter()
        .chain(wrapped)
        .filter(|token| !token.is_empty())
    {
        assert_eq!(
            super::bare_reference(token.trim_end_matches('.')),
            "r<N>-<lane>-<model>.md",
            "{token:?}"
        );
    }
    assert_eq!(
        super::bare_reference("``r<N>-<lane>-<model>.md"),
        "r<N>-<lane>-<model>.md"
    );
}

#[test]
fn markdown_wrapped_placeholder_ref_note_names_bare_reference() {
    let checkout = fixture();
    let root = &checkout.path().join("checkout");
    let brief = "Plan and review the current approach. Name the template (``r<N>-<lane>-<model>.md`, ``) for the follow-up.";
    let notes = validate(root, "HEAD", brief).unwrap();
    assert!(
        notes.contains(
            &"Brief ref note: r<N>-<lane>-<model>.md is a placeholder, not a Git ref".to_string()
        ),
        "{notes:?}"
    );
    assert!(!notes.iter().any(|note| note.contains("``")), "{notes:?}");
}

#[test]
fn brief_shell_chars_are_not_path_candidates() {
    let top_level = BTreeSet::from(["src", "docs"]);
    for token in [
        "a=b.md",
        "a$b.md",
        "a|b.md",
        "a;b.md",
        "a'b.md",
        "a\"b.md",
        "README.md,'docs/a.md",
        "docs/a.md,README.md",
    ] {
        assert!(
            !super::is_path(token, &top_level, false),
            "{token} must not be a path candidate"
        );
        assert!(
            !super::is_path(token, &top_level, true),
            "{token} must not be a path candidate even when crate-relative"
        );
    }
    assert!(super::is_path("docs/a.md", &top_level, false));
    assert!(
        super::is_path("README.md", &top_level, true)
            || !super::is_path("README.md", &top_level, false)
    );
}
