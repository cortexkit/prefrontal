use super::super::git::{PathQuery, AFTER_INDEX_LISTING, OBJECT_READS, PATH_QUERIES};
use super::*;
use prefrontal_test_support::ScratchDir;
use std::cell::Cell;

thread_local! {
    pub(super) static GLOB_COMPILATIONS: Cell<usize> = const { Cell::new(0) };
}

const LIMITS: CaptureLimits = CaptureLimits {
    per_file_bytes: 1024 * 1024,
    total_bytes: 8 * 1024 * 1024,
};

struct Repo(ScratchDir);

impl Repo {
    fn new() -> Self {
        let repo = Self(ScratchDir::new("capture-path-filters"));
        repo.git(&["init", "-q", "-b", "main"]);
        repo.write(".gitignore", "node_modules/\nartifacts/\nquirks/\n");
        for path in ["src/clean.rs", "src/changed.rs", "other/changed.rs"] {
            repo.write(path, "// Original comment.\nfn f() {}\n");
        }
        repo.git(&["add", "."]);
        repo.git(&["commit", "-qm", "tracked files"]);
        repo
    }

    fn git(&self, args: &[&str]) {
        let mut command = std::process::Command::new("git");
        command.current_dir(self.0.path()).args([
            "-c",
            "user.name=Capture Test",
            "-c",
            "user.email=test@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
        ]);
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("GIT_CONFIG") {
                command.env_remove(key);
            }
        }
        let output = command.args(args).output().unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn write(&self, path: &str, text: &str) {
        let path = self.0.path().join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    fn capture(&self, subject: Subject, paths: &[&str]) -> Capture {
        PATH_QUERIES.with(|queries| queries.borrow_mut().clear());
        GLOB_COMPILATIONS.with(|count| count.set(0));
        capture(
            &Request {
                repo: self.0.path().to_str().unwrap().into(),
                subject,
                paths: paths.iter().map(|p| (*p).into()).collect(),
                expect: None,
                include_strings: false,
            },
            LIMITS,
        )
        .unwrap()
    }
}

fn files(capture: &Capture) -> Vec<(&str, Status, CaptureState)> {
    capture
        .files
        .iter()
        .map(|file| (file.path.as_str(), file.status, file.capture))
        .collect()
}

#[test]
fn filtered_worktree_capture_scopes_git_and_compiles_each_entry_once() {
    let repo = Repo::new();
    for package in 0..24 {
        for file in 0..32 {
            repo.write(
                &format!("node_modules/p{package}/f{file}.js"),
                "// Ignored\n",
            );
        }
    }
    let ignored = [
        "artifacts/note.md",
        "artifacts/pinned/deep/details.md",
        "artifacts/src/deep/detail.rs",
        "artifacts/src/top.rs",
    ];
    for path in ignored {
        repo.write(path, "// A named ignored file.\n");
    }
    repo.write("artifacts/src/deep/skip.md", "Not a Rust file.\n");
    for path in ["src/changed.rs", "other/changed.rs"] {
        repo.write(path, "// Updated comment.\nfn f() {}\n");
    }

    let paths = [
        "./artifacts/note.md",
        "./artifacts/pinned/",
        "artifacts/src/**/*.rs",
        "other/missing.rs",
        "src/",
    ];
    let captured = repo.capture(Subject::Uncommitted, &paths);
    let mut expected = ignored
        .map(|path| (path, Status::IgnoredNamed, CaptureState::Kept))
        .to_vec();
    expected.extend([
        ("other/changed.rs", Status::M, CaptureState::IdOnly),
        ("src/changed.rs", Status::M, CaptureState::Kept),
    ]);
    assert_eq!(files(&captured), expected);
    assert_eq!(
        captured.named_paths,
        [
            ignored[0],
            ignored[1],
            ignored[2],
            ignored[3],
            "other/missing.rs",
            "src/changed.rs",
            "src/clean.rs",
        ]
    );
    let [missing] = captured.unmatched_paths.as_slice() else {
        panic!(
            "expected only the missing file: {:?}",
            captured.unmatched_paths
        );
    };
    assert_eq!(missing.path, "other/missing.rs");
    assert!(!missing.exists_at_tip);
    assert!(missing.candidates.is_empty());
    GLOB_COMPILATIONS.with(|count| assert_eq!(count.get(), paths.len()));

    PATH_QUERIES.with(|queries| {
        let queries = queries.borrow();
        let ignored_query = queries
            .iter()
            .filter(|query| query.args.iter().any(|arg| arg == "--ignored"))
            .collect::<Vec<_>>();
        let [PathQuery { args, entries }] = ignored_query.as_slice() else {
            panic!("expected exactly one ignored listing");
        };
        assert_eq!(
            *entries,
            ignored.len(),
            "Git must not list unrelated ignored files"
        );
        assert_eq!(args[5], "--");
        for pathspec in [
            ":(literal)artifacts/note.md",
            ":(literal)artifacts/pinned",
            ":(glob)artifacts/src/**/*.rs",
        ] {
            assert!(args.iter().any(|arg| arg == pathspec), "{args:?}");
        }
    });
}

#[test]
fn whole_file_capture_preserves_rust_globs_and_literal_glob_spellings() {
    let repo = Repo::new();
    let selected = [
        "quirks/classes/é.md",
        "quirks/invalid/[invalid/deep.md",
        #[cfg(unix)]
        "quirks/literal/*.txt/deep.md",
        "quirks/literal/[a].txt/deep.md",
        "quirks/unicode/é.md",
    ];
    for path in selected.into_iter().chain([
        "quirks/classes/a.md",
        "quirks/literal/a.txt/decoy.md",
        "quirks/unicode/long.md",
        "quirks/unicode/ab/a.md",
    ]) {
        repo.write(path, "Ignored prose.\n");
    }
    let captured = repo.capture(
        Subject::Files { revision: None },
        &[
            "quirks/classes/[é].md",
            "quirks/invalid/[invalid",
            "quirks/literal/[a].txt",
            #[cfg(unix)]
            "quirks/literal/*.txt",
            "quirks/unicode/?.md",
        ],
    );
    assert_eq!(captured.named_paths, selected);
    assert!(captured.unmatched_paths.is_empty());
    assert_eq!(
        files(&captured),
        selected.map(|path| (path, Status::IgnoredNamed, CaptureState::Kept))
    );
}

#[test]
fn unfiltered_uncommitted_skips_cached_listing_but_explicit_dot_includes_ignored() {
    let repo = Repo::new();
    repo.write("artifacts/note.md", "Ignored prose.\n");
    let captured = repo.capture(Subject::Uncommitted, &[]);
    assert!(captured.files.is_empty());
    PATH_QUERIES.with(|queries| {
        assert!(queries.borrow().iter().all(|query| {
            !query
                .args
                .iter()
                .any(|arg| arg == "--cached" || arg == "--ignored")
        }));
    });

    let captured = repo.capture(Subject::Uncommitted, &["./"]);
    assert_eq!(
        files(&captured),
        [(
            "artifacts/note.md",
            Status::IgnoredNamed,
            CaptureState::Kept
        )]
    );
    assert!(captured
        .named_paths
        .iter()
        .any(|path| path == "src/clean.rs"));
}

#[test]
fn review_capture_preserves_results_and_reuses_adjacent_tree() {
    let repo = Repo::new();
    repo.write(
        "src/changed.rs",
        "// Distinct original comment.\nfn f() {}\n",
    );
    repo.git(&["add", "."]);
    repo.git(&["commit", "--amend", "-qm", "tracked files"]);
    repo.write("src/changed.rs", "// Updated comment.\nfn f() {}\n");
    repo.write(
        "other/changed.rs",
        "// Original comment.\nfn f() { let x = 1; }\n",
    );
    repo.git(&["mv", "src/clean.rs", "src/renamed.rs"]);
    repo.git(&["add", "."]);
    repo.git(&["commit", "-qm", "first change"]);
    repo.git(&["rm", "src/renamed.rs"]);
    repo.write("src/changed.rs", "// Another comment.\nfn f() {}\n");
    repo.git(&["add", "."]);
    repo.git(&["commit", "-qm", "second change"]);

    let requests: Vec<_> = ["HEAD~1", "HEAD"]
        .into_iter()
        .map(|revision| Request {
            repo: repo.0.path().to_str().unwrap().into(),
            subject: Subject::Commit {
                revision: revision.into(),
                parent: None,
            },
            paths: Vec::new(),
            expect: None,
            include_strings: false,
        })
        .collect();
    for limits in [
        LIMITS,
        CaptureLimits {
            per_file_bytes: 45,
            total_bytes: 70,
        },
    ] {
        let expected: Vec<_> = requests
            .iter()
            .map(|request| capture(request, limits))
            .collect();
        let cache = Mutex::new(ReviewCaptureCache::default());
        OBJECT_READS.with(|reads| reads.borrow_mut().clear());
        let actual: Vec<_> = requests
            .iter()
            .map(|request| {
                capture_for_review(
                    request,
                    limits,
                    &cache,
                    ReviewPartLimits {
                        files: 100,
                        parts: 6,
                    },
                )
                .map(|review| review.capture)
            })
            .collect();
        OBJECT_READS.with(|reads| {
            let reads = reads.borrow();
            assert_eq!(reads.iter().filter(|args| args[0] == "ls-tree").count(), 3);
            if limits.per_file_bytes == LIMITS.per_file_bytes {
                let tips: BTreeSet<_> = actual
                    .iter()
                    .filter_map(|result| result.as_ref().ok())
                    .flat_map(|capture| {
                        capture
                            .files
                            .iter()
                            .filter_map(|file| file.tip.as_ref().map(|tip| &tip.id))
                    })
                    .collect();
                let mut checked = 0;
                for result in actual.iter().filter_map(|result| result.as_ref().ok()) {
                    for file in &result.files {
                        if let Some(base) = &file.base {
                            if tips.contains(&base.id) {
                                continue;
                            }
                            checked += 1;
                            assert!(
                                !reads.iter().any(|args| args.len() == 3
                                    && args[0] == "cat-file"
                                    && args[1] == "blob"
                                    && args[2] == base.id),
                                "read old blob for {}",
                                file.path
                            );
                        }
                    }
                }
                assert!(checked > 0);
            }
        });
        for (expected, actual) in expected.into_iter().zip(actual) {
            match (expected, actual) {
                (Ok(expected), Ok(actual)) => {
                    assert_eq!(
                        serde_json::to_value(&expected).unwrap(),
                        serde_json::to_value(&actual).unwrap()
                    );
                    for (left, right) in expected.files.iter().zip(&actual.files) {
                        for index in 0..left.hunks.len() {
                            assert_eq!(
                                serde_json::to_value(left.review_targets(index)).unwrap(),
                                serde_json::to_value(right.review_targets(index)).unwrap()
                            );
                        }
                    }
                }
                (Err(expected), Err(actual)) => assert_eq!(
                    (expected.code, expected.message),
                    (actual.code, actual.message)
                ),
                other => panic!("capture mismatch: {other:?}"),
            }
        }
    }
}

#[test]
fn untracked_review_does_not_hash_or_diff_binary_and_unsupported_files() {
    let repo = Repo::new();
    let binary = "image.png";
    let attributed = "archive.md";
    let unsupported = "record.blob";
    repo.write(binary, "header\0binary bytes");
    std::fs::OpenOptions::new()
        .write(true)
        .open(repo.0.path().join(binary))
        .unwrap()
        .set_len(64 * 1024 * 1024)
        .unwrap();
    repo.write(".gitattributes", "archive.md -diff\n");
    repo.git(&["add", ".gitattributes"]);
    repo.git(&["commit", "-qm", "binary attributes"]);
    repo.write(
        attributed,
        "This path is marked binary even without a NUL.\n",
    );
    repo.write(unsupported, "Not a supported text type.\n");
    OBJECT_READS.with(|reads| reads.borrow_mut().clear());
    let captured = capture_for_review(
        &Request {
            repo: repo.0.path().to_str().unwrap().into(),
            subject: Subject::Uncommitted,
            paths: Vec::new(),
            expect: None,
            include_strings: false,
        },
        LIMITS,
        &Mutex::new(ReviewCaptureCache::default()),
        ReviewPartLimits {
            files: 100,
            parts: 6,
        },
    )
    .unwrap()
    .capture;
    assert_eq!(
        captured
            .files
            .iter()
            .map(|f| (f.path.as_str(), f.disposition))
            .collect::<Vec<_>>(),
        [
            (attributed, Disposition::Binary),
            (binary, Disposition::Binary),
            (unsupported, Disposition::UnsupportedType)
        ]
    );
    OBJECT_READS.with(|reads| {
        assert!(
            reads.borrow().iter().all(|args| !args
                .iter()
                .any(|arg| arg == binary || arg == attributed || arg == unsupported)),
            "read file contents through Git: {:?}",
            reads.borrow()
        );
    });
}

#[test]
fn the_raw_rows_end_where_the_counts_begin() {
    let raw = b":100644 100644 1a 2b M\0:odd name\0:100644 100644 1a 1a R100\0old\0new\0:000000 100644 00 3c A\0added\0";
    let counts = b"1\t1\t:odd name\0000\t0\t\0old\0new\0001\t0\tadded\0";
    let both = [&raw[..], &counts[..]].concat();
    assert_eq!(raw_length(&both), raw.len());
    assert_eq!(raw_length(raw), raw.len());
    assert_eq!(raw_length(b""), 0);
    let paths = crate::git_numstat::parse(counts).unwrap();
    assert_eq!(
        paths
            .iter()
            .map(|row| row.path.as_str())
            .collect::<Vec<_>>(),
        [":odd name", "new", "added"]
    );
}

#[test]
fn a_rename_a_change_and_a_staged_new_file_keep_their_counts() {
    let repo = Repo::new();
    repo.write("src/changed.rs", "// Changed comment.\nfn f() {}\n");
    repo.git(&["mv", "other/changed.rs", "other/moved.rs"]);
    repo.write("src/new.rs", "// One.\n// Two.\n");
    repo.git(&["add", "src/new.rs"]);
    let captured = repo.capture(Subject::Uncommitted, &[]);
    assert_eq!(
        captured
            .files
            .iter()
            .map(|file| (
                file.path.as_str(),
                file.status,
                file.additions,
                file.deletions
            ))
            .collect::<Vec<_>>(),
        [
            ("other/moved.rs", Status::R, 0, 0),
            ("src/changed.rs", Status::M, 1, 1),
            ("src/new.rs", Status::A, 2, 0),
        ]
    );
}

#[test]
fn a_file_staged_between_the_listings_is_captured_once() {
    let staged = |after_index: bool, paths: &[&str]| {
        let repo = std::rc::Rc::new(Repo::new());
        repo.write("src/new.rs", "// A new comment.\nfn g() {}\n");
        if after_index {
            let stage = repo.clone();
            AFTER_INDEX_LISTING.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || stage.git(&["add", "src/new.rs"])));
            });
        } else {
            let root = repo.0.path().to_owned();
            crate::changed_text::after_untracked_listing(repo.0.path(), move |_| {
                let added = std::process::Command::new("git")
                    .current_dir(root)
                    .args(["-c", "core.hooksPath=/dev/null", "add", "src/new.rs"])
                    .status()
                    .unwrap();
                assert!(added.success());
            });
        }
        let capture = repo.capture(Subject::Uncommitted, paths);
        assert!(
            capture.unmatched_paths.is_empty(),
            "{:?}",
            capture.unmatched_paths
        );
        assert_eq!(
            capture
                .files
                .iter()
                .map(|file| file.path.as_str())
                .collect::<Vec<_>>(),
            ["src/new.rs"]
        );
    };
    for after_index in [true, false] {
        staged(after_index, &["src/new.rs"]);
        staged(after_index, &["src/"]);
        staged(after_index, &[]);
    }
}
