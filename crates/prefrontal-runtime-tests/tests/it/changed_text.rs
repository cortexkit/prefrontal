use prefrontal_core_module::changed_text::*;
use prefrontal_test_support::ScratchDir;
use std::path::Path;
use std::process::Command;

const LIMITS: CaptureLimits = CaptureLimits {
    per_file_bytes: 1024 * 1024,
    total_bytes: 8 * 1024 * 1024,
};

struct Repo {
    scratch: ScratchDir,
}
impl Repo {
    fn new() -> Self {
        let repo = Self {
            scratch: ScratchDir::new("changed-text"),
        };
        repo.git(&["init", "-q", "-b", "main"]);
        repo.git(&["config", "user.email", "test@example.invalid"]);
        repo.git(&["config", "user.name", "Changed Text Test"]);
        repo.write("seed.txt", "seed\n");
        repo.commit("seed");
        repo
    }
    fn path(&self) -> &Path {
        self.scratch.path()
    }
    fn git(&self, args: &[&str]) -> String {
        run_git(self.path(), args)
    }
    fn write(&self, path: &str, text: &str) {
        let full = self.path().join(path);
        std::fs::create_dir_all(full.parent().unwrap()).unwrap();
        std::fs::write(full, text).unwrap();
    }
    fn commit(&self, title: &str) -> String {
        self.git(&["add", "."]);
        self.git(&["commit", "-qm", title]);
        self.git(&["rev-parse", "HEAD"])
    }
    fn request(&self, subject: Subject) -> Request {
        Request {
            repo: self.path().to_string_lossy().into_owned(),
            subject,
            paths: Vec::new(),
            expect: None,
            include_strings: false,
        }
    }
    fn capture(&self, subject: Subject) -> Capture {
        capture(&self.request(subject), LIMITS).unwrap()
    }
}

fn run_git(path: &Path, args: &[&str]) -> String {
    let mut cmd = Command::new("git");
    cmd.current_dir(path).args([
        "--no-optional-locks",
        "-c",
        "core.hooksPath=/dev/null",
        "-c",
        "core.fsmonitor=false",
    ]);
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("GIT_CONFIG") {
            cmd.env_remove(key);
        }
    }
    let result = cmd.args(args).output().unwrap();
    assert!(
        result.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    String::from_utf8(result.stdout).unwrap().trim().to_owned()
}

fn list(c: &Capture) -> Vec<(&str, Status, Disposition, CaptureState)> {
    c.files
        .iter()
        .map(|f| (f.path.as_str(), f.status, f.disposition, f.capture))
        .collect()
}

fn commit_subject(revision: &str) -> Subject {
    Subject::Commit {
        revision: revision.into(),
        parent: None,
    }
}
fn range(from: &str, to: &str) -> Subject {
    Subject::Range {
        from: from.into(),
        to: to.into(),
        merge_base: false,
    }
}
fn files() -> Subject {
    Subject::Files { revision: None }
}

#[test]
fn sidekick_answers_are_never_captured_even_when_named_or_globbed() {
    let repo = Repo::new();
    let answer = ".cortexkit/sidekick-answers/request.md";
    repo.write(".cortexkit/sidekick-answers/.gitignore", "*\n");
    repo.write(answer, "Saved answer prose.\n");
    repo.write("review.md", "Review this prose.\n");
    for paths in [
        vec![],
        vec![answer.into(), "review.md".into()],
        vec!["**/*.md".into()],
        vec![".cortexkit".into(), "review.md".into()],
    ] {
        let mut request = repo.request(Subject::Uncommitted);
        request.paths = paths;
        let captured = capture(&request, LIMITS).unwrap();
        assert_eq!(
            captured
                .files
                .iter()
                .map(|f| f.path.as_str())
                .collect::<Vec<_>>(),
            ["review.md"]
        );
    }

    repo.git(&["add", "-f", answer]);
    assert!(repo.capture(Subject::Staged).files.is_empty());
    let before = repo.git(&["rev-parse", "HEAD"]);
    let revision = repo.commit("saved answer and review input");
    for subject in [
        commit_subject(&revision),
        range(&before, &revision),
        files(),
    ] {
        let mut request = repo.request(subject);
        request.paths = vec![answer.into()];
        let captured = capture(&request, LIMITS).unwrap();
        assert!(captured.files.iter().all(|f| f.path != answer));
        assert_eq!(captured.unmatched_paths[0].path, answer);
    }
}

#[test]
fn staged_pins_index_bytes_and_counts_other_legs() {
    let repo = Repo::new();
    repo.write("a.rs", "// staged\nfn a() {}\n");
    repo.git(&["add", "a.rs"]);
    repo.write("seed.txt", "unstaged\n");
    repo.write("a.rs", "// worktree\nfn a() {}\n");
    repo.write("untracked.md", "Untracked prose\n");
    let c = repo.capture(Subject::Staged);
    assert_eq!(
        list(&c),
        vec![(
            "a.rs",
            Status::A,
            Disposition::HasCommentOrProseHunks,
            CaptureState::Kept,
        )]
    );
    assert_eq!(c.unstaged_files, 2);
    assert_eq!(c.untracked_files, 1);
    assert_eq!(c.staged_files, 1);
    assert_eq!(
        c.pins.base.as_ref().unwrap().id,
        repo.git(&["rev-parse", "HEAD"])
    );
    assert_eq!(c.pins.index["a.rs"], repo.git(&["rev-parse", ":a.rs"]));
    assert_eq!(
        c.files[0].bytes.as_deref(),
        Some(b"// staged\nfn a() {}\n".as_slice())
    );
    repo.git(&["add", "a.rs"]);
    assert_eq!(
        c.files[0].bytes.as_deref(),
        Some(b"// staged\nfn a() {}\n".as_slice())
    );
}

#[test]
fn uncommitted_lists_untracked_and_staged_differs_without_substitution() {
    let repo = Repo::new();
    repo.write("a.rs", "// base\n");
    repo.commit("base");
    repo.write("a.rs", "// index only\n");
    repo.git(&["add", "a.rs"]);
    repo.write("a.rs", "// base\n");
    repo.write("new.md", "New prose\n");
    let c = repo.capture(Subject::Uncommitted);
    assert_eq!(
        list(&c),
        vec![(
            "new.md",
            Status::Untracked,
            Disposition::HasCommentOrProseHunks,
            CaptureState::Kept,
        )]
    );
    assert_eq!(c.staged_files, 1);
    assert_eq!(c.staged_differs, ["a.rs"]);
    assert_eq!(c.files[0].tip.as_ref().unwrap().size, 10);
    assert!(c.files[0].tip.as_ref().unwrap().id.starts_with("blake3:"));
}

#[test]
fn empty_staged_is_explained() {
    let repo = Repo::new();
    repo.write("seed.txt", "edited\n");
    let c = repo.capture(Subject::Staged);
    assert!(c.files.is_empty());
    assert!(c.notes.iter().any(|n| n.contains("index empty")));
}

#[test]
fn conflicted_index_refuses_and_names_path() {
    let repo = Repo::new();
    repo.write("a.rs", "// base\n");
    let base = repo.commit("base");
    repo.git(&["checkout", "-qb", "other"]);
    repo.write("a.rs", "// other\n");
    repo.commit("other");
    repo.git(&["checkout", "-q", "main"]);
    repo.write("a.rs", "// main\n");
    repo.commit("main");
    let out = Command::new("git")
        .current_dir(repo.path())
        .args([
            "--no-optional-locks",
            "-c",
            "core.hooksPath=/dev/null",
            "merge",
            "other",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success(), "fixture must conflict from {base}");
    let e = capture(&repo.request(Subject::Staged), LIMITS).unwrap_err();
    assert_eq!(e.code, "unmerged_index");
    assert!(e.message.contains("a.rs"));
    assert!(e.files.is_empty());
}

#[test]
fn commit_and_root_commit_pin_parent_and_tip() {
    let repo = Repo::new();
    let root = repo.git(&["rev-parse", "HEAD"]);
    let c = repo.capture(commit_subject(&root));
    assert_eq!(
        c.pins.base.as_ref().unwrap(),
        &ObjectPin {
            id: "4b825dc642cb6eb9a060e54bf8d69288fbee4904".into(),
            kind: ObjectKind::Tree,
        }
    );
    assert_eq!(c.pins.tip.as_ref().unwrap().id, root);
    assert_eq!(
        list(&c),
        vec![(
            "seed.txt",
            Status::A,
            Disposition::HasCommentOrProseHunks,
            CaptureState::Kept,
        )]
    );
    repo.write("a.rs", "// new comment\n");
    let tip = repo.commit("new comment");
    repo.write("a.rs", "// not committed\n");
    let c = repo.capture(commit_subject(&tip));
    assert_eq!(c.pins.base.as_ref().unwrap().id, root);
    assert_eq!(c.pins.tip.as_ref().unwrap().kind, ObjectKind::Commit);
    assert_eq!(
        c.files[0].bytes.as_deref(),
        Some(b"// new comment\n".as_slice())
    );
}

#[test]
fn merge_commit_respects_first_and_numbered_parent() {
    let repo = Repo::new();
    repo.git(&["checkout", "-qb", "side"]);
    repo.write("side.md", "Side\n");
    let side = repo.commit("side");
    repo.git(&["checkout", "-q", "main"]);
    repo.write("main.md", "Main\n");
    let first = repo.commit("main");
    repo.git(&["merge", "--no-ff", "-qm", "merge", "side"]);
    let c = repo.capture(commit_subject("HEAD"));
    assert_eq!(c.pins.base.as_ref().unwrap().id, first);
    assert_eq!(c.files[0].path, "side.md");
    let c = repo.capture(Subject::Commit {
        revision: "HEAD".into(),
        parent: Some(2),
    });
    assert_eq!(c.pins.base.as_ref().unwrap().id, side);
    assert_eq!(c.files[0].path, "main.md");
    let e = capture(
        &repo.request(Subject::Commit {
            revision: "HEAD".into(),
            parent: Some(3),
        }),
        LIMITS,
    )
    .unwrap_err();
    assert_eq!(e.code, "parent");
}

#[test]
fn rename_without_comment_change_is_not_review_eligible() {
    let repo = Repo::new();
    repo.write("a.rs", "// stable\nfn a() {}\n");
    repo.commit("base");
    repo.git(&["mv", "a.rs", "b.rs"]);
    repo.commit("rename");
    let c = repo.capture(commit_subject("HEAD"));
    assert_eq!(
        list(&c),
        vec![(
            "b.rs",
            Status::R,
            Disposition::NoCommentOrProseChange,
            CaptureState::Kept,
        )]
    );
    assert_eq!(c.files[0].old_path.as_deref(), Some("a.rs"));
}

#[test]
fn rename_with_comment_edit_uses_new_path_key() {
    let repo = Repo::new();
    repo.write("a.rs", "// old\nfn a() {}\nfn b() {}\nfn c() {}\n");
    repo.commit("base");
    repo.git(&["mv", "a.rs", "b.rs"]);
    repo.write("b.rs", "// new\nfn a() {}\nfn b() {}\nfn c() {}\n");
    repo.commit("rename and edit");
    let c = repo.capture(commit_subject("HEAD"));
    assert_eq!(c.files[0].path, "b.rs");
    assert_eq!(c.files[0].old_path.as_deref(), Some("a.rs"));
    assert_eq!(c.files[0].disposition, Disposition::HasCommentOrProseHunks);
    assert_eq!(c.files[0].hunks[0].spans[0].line, 1);
}

#[test]
fn range_pins_two_dot_endpoints_and_warns_on_non_ancestor() {
    let repo = Repo::new();
    let base = repo.git(&["rev-parse", "HEAD"]);
    repo.write("main.md", "Main\n");
    let main = repo.commit("main");
    repo.git(&["checkout", "-qb", "other", &base]);
    repo.write("other.md", "Other\n");
    let other = repo.commit("other");
    let c = repo.capture(range(&other, &main));
    assert_eq!(
        c.files.iter().map(|f| f.path.as_str()).collect::<Vec<_>>(),
        ["main.md", "other.md"]
    );
    assert_eq!(c.pins.base.as_ref().unwrap().id, other);
    assert_eq!(c.pins.tip.as_ref().unwrap().id, main);
    assert!(c
        .notes
        .iter()
        .any(|n| n.contains("not an ancestor") && n.contains(&base)));
}

#[test]
fn merge_base_range_against_remote_branch() {
    let repo = Repo::new();
    let base = repo.git(&["rev-parse", "HEAD"]);
    repo.git(&["update-ref", "refs/remotes/origin/main", &base]);
    repo.write("a.md", "Added\n");
    let tip = repo.commit("tip");
    let c = repo.capture(Subject::Range {
        from: "origin/main".into(),
        to: "HEAD".into(),
        merge_base: true,
    });
    assert_eq!(c.files[0].path, "a.md");
    assert_eq!(c.pins.base.as_ref().unwrap().id, base);
    assert_eq!(c.pins.tip.as_ref().unwrap().id, tip);
}

#[test]
fn tree_endpoints_read_object_bytes_not_worktree_or_index() {
    let repo = Repo::new();
    let base = repo.git(&["rev-parse", "HEAD"]);
    repo.write("a.rs", "// tree subject\n");
    let tip = repo.commit("tip");
    let base_tree = repo.git(&["rev-parse", &format!("{base}^{{tree}}")]);
    let tip_tree = repo.git(&["rev-parse", "HEAD^{tree}"]);
    repo.write("a.rs", "// index\n");
    repo.git(&["add", "a.rs"]);
    repo.write("a.rs", "// worktree\n");
    for (from, to, base_kind, tip_kind) in [
        (&base, &tip_tree, ObjectKind::Commit, ObjectKind::Tree),
        (&base_tree, &tip, ObjectKind::Tree, ObjectKind::Commit),
    ] {
        let c = repo.capture(range(from, to));
        assert_eq!(
            list(&c),
            vec![(
                "a.rs",
                Status::A,
                Disposition::HasCommentOrProseHunks,
                CaptureState::Kept,
            )]
        );
        assert_eq!(c.pins.base.as_ref().unwrap().kind, base_kind);
        assert_eq!(c.pins.tip.as_ref().unwrap().kind, tip_kind);
        assert_eq!(
            c.files[0].bytes.as_deref(),
            Some(b"// tree subject\n".as_slice())
        );
    }
}

#[test]
fn annotated_tree_tag_is_allowed_for_files_but_tree_is_not_a_commit() {
    let repo = Repo::new();
    repo.write("a.rs", "// tree\n");
    repo.commit("tree");
    let tree = repo.git(&["rev-parse", "HEAD^{tree}"]);
    repo.git(&["tag", "-a", "tree-tag", &tree, "-m", "tree tag"]);
    let mut request = repo.request(Subject::Files {
        revision: Some("tree-tag".into()),
    });
    request.paths = vec!["a.rs".into()];
    let c = capture(&request, LIMITS).unwrap();
    assert_eq!(c.pins.tip.as_ref().unwrap().id, tree);
    assert_eq!(c.files[0].bytes.as_deref(), Some(b"// tree\n".as_slice()));
    let e = capture(&repo.request(commit_subject(&tree)), LIMITS).unwrap_err();
    assert_eq!(e.code, "commit_requires_commit");
    assert!(e.message.contains(&tree));
    let e = capture(
        &repo.request(Subject::Range {
            from: tree.clone(),
            to: "HEAD".into(),
            merge_base: true,
        }),
        LIMITS,
    )
    .unwrap_err();
    assert_eq!(e.code, "merge_base_requires_commits");
    assert!(e.message.contains(&tree));
    request.expect = Some(Expect {
        subject_line: "anything".into(),
    });
    assert_eq!(
        capture(&request, LIMITS).unwrap_err().code,
        "expect_requires_commit"
    );
}

#[test]
fn missing_path_and_non_checkout_are_named_refusals() {
    let repo = Repo::new();
    let outside = ScratchDir::new("not-a-checkout");
    for (path, code) in [
        (repo.path().join("missing"), "missing_path"),
        (outside.path().to_owned(), "non_checkout"),
    ] {
        let mut request = repo.request(Subject::Staged);
        request.repo = path.to_string_lossy().into();
        let e = capture(&request, LIMITS).unwrap_err();
        assert_eq!(e.code, code);
        assert!(e.message.contains(&format!("{:?}", request.repo)));
        assert!(e.files.is_empty());
    }
}

#[test]
fn missing_repo_names_existing_directories_it_is_a_prefix_of() {
    let parent = ScratchDir::new("changed-text-prefix");
    let full = parent.path().join("cingulate-v2stmt");
    std::fs::create_dir(&full).unwrap();
    std::fs::create_dir(parent.path().join("other")).unwrap();
    // A file with the matching prefix is not a repository candidate.
    std::fs::write(parent.path().join("cingulate-v2.txt"), "").unwrap();
    let repo = Repo::new();
    let mut request = repo.request(Subject::Staged);
    let truncated = parent.path().join("cingulate-v2");
    request.repo = truncated.to_string_lossy().into();
    let e = capture(&request, LIMITS).unwrap_err();
    assert_eq!(e.code, "missing_path");
    assert_eq!(
        e.message,
        format!(
            "{:?} doesn't exist: existing directories that start with it: {}. \
             Give the repository's full path in `root`.",
            truncated.to_str().unwrap(),
            full.display()
        )
    );
    assert!(e.files.is_empty());
}

#[test]
fn missing_repo_without_prefix_match_says_none_exists() {
    let parent = ScratchDir::new("changed-text-prefix");
    std::fs::create_dir(parent.path().join("other")).unwrap();
    let repo = Repo::new();
    let mut request = repo.request(Subject::Staged);
    // Two missing components: the nearest existing ancestor is `parent`.
    let missing = parent.path().join("cingulate").join("deeper");
    request.repo = missing.to_string_lossy().into();
    let e = capture(&request, LIMITS).unwrap_err();
    assert_eq!(e.code, "missing_path");
    assert_eq!(
        e.message,
        format!(
            "{:?} doesn't exist: no directory there starts with it. \
             Give the repository's full path in `root`.",
            missing.to_str().unwrap()
        )
    );
}

#[test]
fn existing_repo_with_prefix_siblings_is_captured_as_named() {
    let parent = ScratchDir::new("changed-text-prefix");
    let path = parent.path().join("repo");
    std::fs::create_dir(&path).unwrap();
    std::fs::create_dir(parent.path().join("repo-longer")).unwrap();
    run_git(&path, &["init", "-q", "-b", "main"]);
    std::fs::write(path.join("seed.txt"), "seed\n").unwrap();
    run_git(&path, &["add", "."]);
    run_git(
        &path,
        &[
            "-c",
            "user.email=test@example.invalid",
            "-c",
            "user.name=Changed Text Test",
            "commit",
            "-qm",
            "seed",
        ],
    );
    let request = Request {
        repo: path.to_string_lossy().into_owned(),
        subject: Subject::Staged,
        paths: Vec::new(),
        expect: None,
        include_strings: false,
    };
    let captured = capture(&request, LIMITS).unwrap();
    assert_eq!(captured.repository.toplevel, path.canonicalize().unwrap());
    assert_eq!(captured.repository.normalization, None);
}

#[test]
fn unresolvable_revision_names_the_requested_revision() {
    let repo = Repo::new();
    let e = capture(&repo.request(commit_subject("missing-revision")), LIMITS).unwrap_err();
    assert_eq!(e.code, "revision");
    assert!(e.message.contains("missing-revision"));
    assert!(e.files.is_empty());
}

#[test]
fn expect_mismatch_reports_both_titles_and_zero_files() {
    let repo = Repo::new();
    let mut request = repo.request(commit_subject("HEAD"));
    request.expect = Some(Expect {
        subject_line: "wrong title".into(),
    });
    let e = capture(&request, LIMITS).unwrap_err();
    assert_eq!(e.code, "subject_line_mismatch");
    assert!(e.message.contains("wrong title") && e.message.contains("seed"));
    assert!(e.files.is_empty());
}

#[test]
fn files_requires_paths_and_can_name_ignored_whole_file() {
    let repo = Repo::new();
    repo.write(".gitignore", "ignored.md\n");
    repo.commit("ignore");
    repo.write("ignored.md", "Ignored prose\n");
    assert_eq!(
        capture(&repo.request(files()), LIMITS).unwrap_err().code,
        "paths_required"
    );
    let mut request = repo.request(files());
    request.paths = vec!["ignored.md".into()];
    let c = capture(&request, LIMITS).unwrap();
    assert_eq!(
        list(&c),
        vec![(
            "ignored.md",
            Status::IgnoredNamed,
            Disposition::HasCommentOrProseHunks,
            CaptureState::Kept,
        )]
    );
    assert_eq!(c.files[0].additions, 1);
    assert!(repo.capture(Subject::Uncommitted).files.is_empty());
}

#[test]
fn repo_file_and_subdirectory_resolve_toplevel() {
    let repo = Repo::new();
    repo.write("src/a.rs", "// staged\n");
    repo.git(&["add", "."]);
    for path in [repo.path().join("src/a.rs"), repo.path().join("src")] {
        let mut request = repo.request(Subject::Staged);
        request.repo = path.to_string_lossy().into();
        let c = capture(&request, LIMITS).unwrap();
        assert_eq!(c.repository.toplevel, repo.path().canonicalize().unwrap());
        assert!(!c.repository.linked_worktree);
        assert_eq!(c.repository.head.branch, "main");
    }
}

#[test]
fn literal_trailing_punctuation_checkout_wins_then_retry_trims_one() {
    let scratch = ScratchDir::new("changed-text-punctuation");
    let a = scratch.path().join("repo");
    let b = scratch.path().join("repo)");
    for path in [&a, &b] {
        std::fs::create_dir(path).unwrap();
        run_git(path, &["init", "-q"]);
    }
    let request = Request {
        repo: b.to_string_lossy().into(),
        subject: Subject::Staged,
        paths: Vec::new(),
        expect: None,
        include_strings: false,
    };
    let c = capture(&request, LIMITS).unwrap();
    assert_eq!(c.repository.toplevel, b.canonicalize().unwrap());
    assert!(c.repository.normalization.is_none());
    let mut request = request;
    // Win32 resolves a trailing dot to the original directory even before the retry.
    let punctuation = if cfg!(windows) { ',' } else { '.' };
    request.repo = format!("{}{punctuation}", a.display());
    let c = capture(&request, LIMITS).unwrap();
    assert_eq!(c.repository.toplevel, a.canonicalize().unwrap());
    assert!(c
        .repository
        .normalization
        .as_ref()
        .unwrap()
        .contains("normalized"));
}

#[test]
fn linked_detached_worker_worktree_range_lists_only_range_files() {
    let repo = Repo::new();
    let base = repo.git(&["rev-parse", "HEAD"]);
    repo.write("range.md", "Range prose\n");
    let tip = repo.commit("range");
    let worker = repo.path().join("worker-checkout");
    repo.git(&[
        "worktree",
        "add",
        "--detach",
        worker.to_str().unwrap(),
        &tip,
    ]);
    std::fs::write(worker.join("not-in-range.md"), "Untracked\n").unwrap();
    let mut request = repo.request(range(&base, &tip));
    request.repo = worker.to_string_lossy().into();
    let c = capture(&request, LIMITS).unwrap();
    assert!(c.repository.linked_worktree);
    assert_eq!(c.repository.head.branch, "detached");
    assert_eq!(c.repository.head.id.as_deref(), Some(tip.as_str()));
    assert_eq!(c.repository.toplevel, worker.canonicalize().unwrap());
    assert_eq!(
        c.files.iter().map(|f| f.path.as_str()).collect::<Vec<_>>(),
        ["range.md"]
    );
}

#[test]
fn paths_readme_exact_candidate_and_absent_never_substitute() {
    for exact in [true, false] {
        let repo = Repo::new();
        repo.write(if exact { "README" } else { "docs/README" }, "Prose\n");
        let mut request = repo.request(Subject::Uncommitted);
        request.paths = vec!["README".into()];
        let c = capture(&request, LIMITS).unwrap();
        assert_eq!(c.files.len(), 1);
        if exact {
            assert!(c.unmatched_paths.is_empty());
            assert!(c.files[0].review_eligible());
        } else {
            assert_eq!(c.unmatched_paths[0].candidates, ["docs/README"]);
            assert!(!c.unmatched_paths[0].exists_at_tip);
            assert_eq!(c.files[0].disposition, Disposition::OutsidePathsLimit);
            assert_eq!(c.files[0].capture, CaptureState::IdOnly);
        }
    }
    let repo = Repo::new();
    let mut request = repo.request(Subject::Uncommitted);
    request.paths = vec!["README".into()];
    let c = capture(&request, LIMITS).unwrap();
    assert!(c.files.is_empty());
    assert!(c.unmatched_paths[0].candidates.is_empty());
    assert!(!c.unmatched_paths[0].exists_at_tip);
}

fn detect_one(path: &str, text: &str, expected: Disposition) -> Capture {
    let repo = Repo::new();
    repo.write(path, text);
    let c = repo.capture(Subject::Uncommitted);
    assert_eq!(
        list(&c),
        vec![(path, Status::Untracked, expected, CaptureState::Kept,)]
    );
    c
}

#[test]
fn disposition_deleted_preserves_base_pin() {
    let repo = Repo::new();
    repo.write("a.md", "Deleted prose\n");
    repo.commit("base");
    std::fs::remove_file(repo.path().join("a.md")).unwrap();
    let c = repo.capture(Subject::Uncommitted);
    assert_eq!(
        list(&c),
        vec![("a.md", Status::D, Disposition::Deleted, CaptureState::Kept,)]
    );
    assert!(c.files[0].tip.is_none());
    assert_eq!(
        c.files[0].base_bytes.as_deref(),
        Some(b"Deleted prose\n".as_slice())
    );
}
#[test]
fn disposition_binary_is_id_only() {
    let repo = Repo::new();
    std::fs::write(repo.path().join("binary.md"), b"\0binary").unwrap();
    let c = repo.capture(Subject::Uncommitted);
    assert_eq!(
        list(&c),
        vec![(
            "binary.md",
            Status::Untracked,
            Disposition::Binary,
            CaptureState::IdOnly,
        )]
    );
    assert!(c.files[0].bytes.is_none());
    assert_eq!(c.files[0].tip.as_ref().unwrap().size, 7);
}
#[test]
fn disposition_generated_marker_in_first_five_lines() {
    detect_one("a.rs", "// @generated\n// text\n", Disposition::Generated);
}
#[test]
fn disposition_lockfile() {
    detect_one("Cargo.lock", "# lockfile\n", Disposition::LockOrData);
}
#[test]
fn disposition_csv_data() {
    detect_one("data.csv", "a,b\n", Disposition::LockOrData);
}
#[test]
fn disposition_json_without_comments_ignores_markers_inside_strings() {
    detect_one(
        "a.json",
        "{\"url\":\"https://example.invalid/*text*/\"}\n",
        Disposition::LockOrData,
    );
}
#[test]
fn disposition_unsupported_type() {
    detect_one(
        "a.example",
        "// not a supported type\n",
        Disposition::UnsupportedType,
    );
}
#[test]
fn disposition_no_comment_or_prose_change() {
    detect_one("a.rs", "fn a() {}\n", Disposition::NoCommentOrProseChange);
}
#[test]
fn detection_sql_and_jsonc() {
    for (path, text) in [
        ("a.sql", "SELECT 1; -- trailing\n"),
        ("a.jsonc", "{\n// comment\n}\n"),
    ] {
        let c = detect_one(path, text, Disposition::HasCommentOrProseHunks);
        assert_eq!(c.files[0].comment_lines, 1);
    }
}
#[test]
fn detection_json_with_real_comment() {
    detect_one(
        "a.json",
        "{\"url\":\"https://example.invalid\"} // comment\n",
        Disposition::HasCommentOrProseHunks,
    );
}
#[test]
fn detection_yaml_and_toml_are_not_data() {
    for path in ["a.yaml", "a.yml", "a.toml"] {
        detect_one(
            path,
            "value = 'https://example.com/#not-comment' # actual comment\n",
            Disposition::HasCommentOrProseHunks,
        );
    }
}

#[test]
fn an_unchanged_multiline_shell_string_hides_none_of_the_eight_added_comments() {
    let repo = Repo::new();
    let path = "scripts/pack-recipes.sh";
    // Both fixtures are whole scripts, not excerpts: the string that starts above
    // the changed lines and doesn't change itself holds escaped backticks. A scanner
    // that ends a string at its line break reads the first of them as an open quote
    // and misses every comment after it.
    let before = include_str!(
        "../../../prefrontal-core-module/tests/fixtures/changed_text/recipe-book/before.sh"
    );
    let after = include_str!(
        "../../../prefrontal-core-module/tests/fixtures/changed_text/recipe-book/after.sh"
    );
    repo.write(path, before);
    repo.commit("before the print failure is explained");
    repo.write(path, after);
    let mut request = repo.request(Subject::Uncommitted);
    request.paths = vec![path.into()];
    let captured = capture(&request, LIMITS).unwrap();
    let file = &captured.files[0];
    assert_eq!(file.comment_lines, 8);
    assert_eq!(file.disposition, Disposition::HasCommentOrProseHunks);
    assert_eq!(
        file.hunks
            .iter()
            .flat_map(|hunk| &hunk.spans)
            .map(|span| {
                let line = after.lines().nth(span.line - 1).unwrap();
                (span.line, &line[span.start..span.end])
            })
            .collect::<Vec<_>>(),
        [
            (20, "# EXPLAIN A FAILED PRINT by what the page printer wrote, read from its own error log."),
            (21, "# Only the printer's \"unknown ingredient\" message means that the pantry list is short."),
            (22, "# Any other failure (a full disk, or a printer that's switched off) gets a different"),
            (23, "# answer: adding to the pantry list wouldn't help, and would leave an ingredient there"),
            (24, "# that no recipe uses."),
            (44, "# END EXPLAIN A FAILED PRINT"),
            (46, "# The printer's errors go to the terminal as they happen and to PRINT_LOG, so the failure"),
            (47, "# can be explained from what was actually written."),
        ]
    );
}

#[test]
fn detection_all_supported_slash_languages_and_hash_scripts() {
    for ext in [
        "rs", "swift", "ts", "tsx", "js", "jsx", "go", "c", "h", "kt", "java",
    ] {
        detect_one(
            &format!("a.{ext}"),
            "value = \"https://example.com/*string*/\"; // actual comment\n",
            Disposition::HasCommentOrProseHunks,
        );
    }
    for path in ["a.sh", "a.py", "Dockerfile", "custom-script"] {
        detect_one(
            path,
            "#!/usr/bin/env sh\necho '#string' # actual comment\n",
            Disposition::HasCommentOrProseHunks,
        );
    }
}
#[test]
fn detection_comment_markers_inside_strings_are_not_comments() {
    for (path, text) in [
        ("a.rs", "let s = \"https://example.com/*x*/\";\n"),
        ("a.ts", "const s = 'https://example.com/*x*/';\n"),
        ("a.py", "s = '# not comment'\n"),
        ("a.sql", "SELECT '-- not comment';\n"),
    ] {
        detect_one(path, text, Disposition::NoCommentOrProseChange);
    }
}
#[test]
fn detection_multiline_strings_and_block_comment_state() {
    let c = detect_one(
        "a.rs",
        "let s = r###\"\n// string\n\"###;\n/* block\ncontinued */\n",
        Disposition::HasCommentOrProseHunks,
    );
    assert_eq!(c.files[0].comment_lines, 2);
    assert_eq!(
        c.files[0].hunks[0]
            .spans
            .iter()
            .map(|s| s.line)
            .collect::<Vec<_>>(),
        [4, 5]
    );
}
#[test]
fn detection_trailing_span_starts_at_marker_not_code() {
    let c = detect_one(
        "a.rs",
        "fn a() {} // trailing\n",
        Disposition::HasCommentOrProseHunks,
    );
    assert_eq!(
        c.files[0].hunks[0].spans,
        [Span {
            line: 1,
            start: 10,
            end: 21
        }]
    );
}
#[test]
fn python_function_module_and_class_docstrings_are_kept() {
    let c = detect_one("a.py", "\"\"\"Module docs.\"\"\"\nclass A:\n    \"\"\"Class docs.\"\"\"\n    def f(self):\n        \"\"\"Function docs.\n        More docs.\n        \"\"\"\n        return '# string'\n", Disposition::HasCommentOrProseHunks);
    assert_eq!(
        c.files[0].hunks[0]
            .spans
            .iter()
            .map(|s| s.line)
            .collect::<Vec<_>>(),
        [1, 3, 5, 6, 7]
    );
}
#[test]
fn python_assigned_triple_string_requires_include_strings() {
    let repo = Repo::new();
    repo.write("a.py", "s = \"\"\"Assigned prose\n# still string\n\"\"\"\n");
    let mut request = repo.request(Subject::Uncommitted);
    assert_eq!(
        capture(&request, LIMITS).unwrap().files[0].disposition,
        Disposition::NoCommentOrProseChange
    );
    request.include_strings = true;
    let c = capture(&request, LIMITS).unwrap();
    assert_eq!(c.files[0].disposition, Disposition::HasCommentOrProseHunks);
    assert_eq!(c.files[0].comment_lines, 3);
}
#[test]
fn markdown_fenced_code_uses_fence_language() {
    let c = detect_one(
        "a.md",
        "# Heading\nProse\n```rust\nlet x = 1;\nlet s = \"// string\";\n// actual comment\n```\n",
        Disposition::HasCommentOrProseHunks,
    );
    assert_eq!(
        c.files[0].hunks[0]
            .spans
            .iter()
            .map(|s| s.line)
            .collect::<Vec<_>>(),
        [1, 2, 6]
    );
}

fn subject_attributes(subject: Subject, at_tip: bool) {
    let repo = Repo::new();
    repo.write("a.rs", "// base\n");
    repo.commit("base");
    repo.write("a.rs", "// tip\n");
    repo.write(
        ".gitattributes",
        if at_tip {
            "a.rs linguist-generated\n"
        } else {
            "a.rs -linguist-generated\n"
        },
    );
    repo.commit("tip");
    repo.write(
        ".gitattributes",
        if at_tip {
            "a.rs -linguist-generated\n"
        } else {
            "a.rs linguist-generated\n"
        },
    );
    repo.write("a.rs", "// worktree\n");
    let commit = matches!(subject, Subject::Commit { .. });
    let c = repo.capture(subject);
    let f = c.files.iter().find(|f| f.path == "a.rs").unwrap();
    let generated = if commit { at_tip } else { !at_tip };
    assert_eq!(
        f.disposition,
        if generated {
            Disposition::Generated
        } else {
            Disposition::HasCommentOrProseHunks
        }
    );
    assert_eq!(f.capture, CaptureState::Kept);
    assert_eq!(
        f.bytes.as_deref(),
        Some(if commit {
            b"// tip\n".as_slice()
        } else {
            b"// worktree\n".as_slice()
        })
    );
}
#[test]
fn commit_ignores_generated_attribute_only_in_worktree() {
    subject_attributes(commit_subject("HEAD"), false);
}
#[test]
fn commit_uses_generated_attribute_at_tip() {
    subject_attributes(commit_subject("HEAD"), true);
}
#[test]
fn uncommitted_uses_generated_attribute_only_in_worktree() {
    subject_attributes(Subject::Uncommitted, false);
}
#[test]
fn uncommitted_ignores_generated_attribute_only_at_head() {
    subject_attributes(Subject::Uncommitted, true);
}
#[test]
fn staged_attributes_come_from_index() {
    let repo = Repo::new();
    repo.write("a.rs", "// comment\n");
    repo.write(".gitattributes", "a.rs linguist-generated\n");
    repo.git(&["add", "."]);
    repo.write(".gitattributes", "a.rs -linguist-generated\n");
    let c = repo.capture(Subject::Staged);
    assert_eq!(
        c.files
            .iter()
            .find(|f| f.path == "a.rs")
            .unwrap()
            .disposition,
        Disposition::Generated
    );
}
#[test]
fn named_files_skip_generated_and_data_rules() {
    let repo = Repo::new();
    repo.write("Cargo.lock", "# @generated\n# prose\n");
    let mut request = repo.request(files());
    request.paths = vec!["Cargo.lock".into()];
    // The lockfile exception bypasses data rules, not the language table.
    let c = capture(&request, LIMITS).unwrap();
    assert_eq!(c.files[0].disposition, Disposition::UnsupportedType);
    repo.write("a.rs", "// @generated\n");
    request.paths = vec!["a.rs".into()];
    assert!(capture(&request, LIMITS).unwrap().files[0].review_eligible());
}

#[test]
fn capture_caps_keep_binary_and_oversized_lockfile_identity_only() {
    let repo = Repo::new();
    let base = repo.git(&["rev-parse", "HEAD"]);
    std::fs::write(repo.path().join("large.bin"), vec![0; 4096]).unwrap();
    repo.write("Cargo.lock", &"# lock\n".repeat(1024));
    repo.write("a.md", "Small\n");
    let tip = repo.commit("large data");
    let c = capture(
        &repo.request(range(&base, &tip)),
        CaptureLimits {
            per_file_bytes: 64,
            total_bytes: 64,
        },
    )
    .unwrap();
    assert_eq!(
        list(&c),
        vec![
            (
                "Cargo.lock",
                Status::A,
                Disposition::LockOrData,
                CaptureState::IdOnly,
            ),
            (
                "a.md",
                Status::A,
                Disposition::HasCommentOrProseHunks,
                CaptureState::Kept,
            ),
            (
                "large.bin",
                Status::A,
                Disposition::Binary,
                CaptureState::IdOnly,
            )
        ]
    );
    assert_eq!(c.kept_bytes, 6);
    assert_eq!(c.files[0].tip.as_ref().unwrap().size, 7168);
    assert_eq!(c.files[2].tip.as_ref().unwrap().size, 4096);
    assert!(c.files[0].bytes.is_none() && c.files[2].bytes.is_none());
}
#[test]
fn eligible_file_over_per_file_cap_is_not_review_eligible() {
    let repo = Repo::new();
    repo.write("a.rs", &"// comment\n".repeat(30));
    let c = capture(
        &repo.request(Subject::Uncommitted),
        CaptureLimits {
            per_file_bytes: 64,
            total_bytes: 64,
        },
    )
    .unwrap();
    assert_eq!(c.files[0].disposition, Disposition::HasCommentOrProseHunks);
    assert_eq!(c.files[0].capture, CaptureState::IdOnly);
    assert!(!c.files[0].review_eligible());
    assert!(c.files[0].bytes.is_none());
    assert_eq!(c.files[0].est_tokens, 0);
    assert_eq!(c.kept_bytes, 0);
    assert!(c.files[0].hunks.is_empty());
}
#[test]
fn total_capture_cap_refuses_and_paths_retry_keeps_complete_list() {
    let repo = Repo::new();
    repo.write("a.md", "First prose\n");
    repo.write("b.md", "Second prose\n");
    let limits = CaptureLimits {
        per_file_bytes: 32,
        total_bytes: 16,
    };
    let mut request = repo.request(Subject::Uncommitted);
    let e = capture(&request, limits).unwrap_err();
    assert_eq!(e.code, "total_capture_limit");
    assert!(e.message.contains("25") && e.message.contains("a.md") && e.message.contains("b.md"));
    assert!(e.files.is_empty());
    request.paths = vec!["a.md".into()];
    let c = capture(&request, limits).unwrap();
    assert_eq!(
        list(&c),
        vec![
            (
                "a.md",
                Status::Untracked,
                Disposition::HasCommentOrProseHunks,
                CaptureState::Kept,
            ),
            (
                "b.md",
                Status::Untracked,
                Disposition::OutsidePathsLimit,
                CaptureState::IdOnly,
            )
        ]
    );
    assert_eq!(c.kept_bytes, 12);
    assert!(c.files[1].bytes.is_none());
}
#[test]
fn thirty_nine_file_inventory_is_complete_and_path_ordered() {
    let repo = Repo::new();
    for i in 0..39 {
        repo.write(&format!("file-{i:02}.md"), "Prose\n");
    }
    let c = repo.capture(Subject::Uncommitted);
    assert_eq!(c.files.len(), 39);
    assert_eq!(
        c.files.iter().map(|f| f.path.clone()).collect::<Vec<_>>(),
        (0..39)
            .map(|i| format!("file-{i:02}.md"))
            .collect::<Vec<_>>()
    );
    assert!(c.files.iter().all(|f| f.review_eligible()));
}

// A Git path backed by a Unix symlink must not expose its target.
#[cfg(unix)]
#[test]
fn symlinks_are_unsupported_and_never_followed() {
    let repo = Repo::new();
    let foreign = Repo::new();
    foreign.write("secret.md", "Do not read\n");
    std::os::unix::fs::symlink(foreign.path().join("secret.md"), repo.path().join("a.md")).unwrap();
    let c = repo.capture(Subject::Uncommitted);
    assert_eq!(c.files[0].disposition, Disposition::UnsupportedType);
    assert!(c.files[0].bytes.is_none());
}

#[test]
fn uncommitted_capture_leaves_index_and_object_store_bytes_and_mtime_untouched() {
    fn snapshot(root: &Path) -> Vec<(std::path::PathBuf, Vec<u8>, std::time::SystemTime)> {
        fn walk(
            root: &Path,
            path: &Path,
            result: &mut Vec<(std::path::PathBuf, Vec<u8>, std::time::SystemTime)>,
        ) {
            for entry in std::fs::read_dir(path).unwrap() {
                let entry = entry.unwrap();
                let p = entry.path();
                if p.is_dir() {
                    walk(root, &p, result);
                } else {
                    result.push((
                        p.strip_prefix(root).unwrap().to_owned(),
                        std::fs::read(&p).unwrap(),
                        entry.metadata().unwrap().modified().unwrap(),
                    ));
                }
            }
        }
        let mut result = Vec::new();
        walk(root, root, &mut result);
        result.sort_by(|a, b| a.0.cmp(&b.0));
        result
    }
    let repo = Repo::new();
    repo.write("a.rs", "// base\n");
    repo.commit("base");
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(repo.path().join("a.rs"))
        .unwrap();
    file.set_times(
        std::fs::FileTimes::new()
            .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1000)),
    )
    .unwrap();
    let index = repo.path().join(".git/index");
    let index_bytes = std::fs::read(&index).unwrap();
    let index_mtime = std::fs::metadata(&index).unwrap().modified().unwrap();
    let objects = snapshot(&repo.path().join(".git/objects"));
    let c = repo.capture(Subject::Uncommitted);
    assert!(c.files.is_empty());
    assert_eq!(
        std::fs::read(&index).unwrap(),
        index_bytes,
        "index bytes changed"
    );
    assert_eq!(
        std::fs::metadata(&index).unwrap().modified().unwrap(),
        index_mtime,
        "index mtime changed"
    );
    assert_eq!(
        snapshot(&repo.path().join(".git/objects")),
        objects,
        "object database changed"
    );
}

#[test]
fn every_capture_git_invocation_disables_optional_locks() {
    const CHILD: &str = "PREFRONTAL_CHANGED_TEXT_TRACE_TEST";
    if std::env::var_os(CHILD).is_none() {
        let home = prefrontal_test_support::ScratchDir::new("changed-text-trace-home");
        let test = concat!(
            module_path!(),
            "::every_capture_git_invocation_disables_optional_locks"
        )
        .split_once("::")
        .unwrap()
        .1;
        let output =
            std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
                .args(["--exact", test, "--nocapture"])
                .env(CHILD, "1")
                .env("HOME", home.path())
                .env_remove("GIT_CONFIG_GLOBAL")
                .output()
                .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed; 0 failed"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let repo = Repo::new();
    let trace = repo.path().join("git-trace.jsonl");
    let status = Command::new("git")
        .args(["config", "--global", "trace2.eventTarget"])
        .arg(&trace)
        .status()
        .unwrap();
    assert!(status.success());
    let c = repo.capture(commit_subject("HEAD"));
    assert_eq!(c.files.len(), 1);
    let starts = std::fs::read_to_string(trace)
        .unwrap()
        .lines()
        .filter_map(|l| {
            let event: serde_json::Value = serde_json::from_str(l).unwrap();
            (event["event"] == "start").then_some(event)
        })
        .collect::<Vec<_>>();
    assert!(
        starts.len() >= 10,
        "must observe the plumbing, not just a fixture command"
    );
    for event in starts {
        assert!(
            event["argv"]
                .as_array()
                .unwrap()
                .iter()
                .any(|arg| arg == "--no-optional-locks"),
            "missing read-only flag: {event}"
        );
    }
}

#[test]
fn unborn_index_and_net_uncommitted_capture_whole_additions() {
    let repo = Repo::new();
    repo.git(&["checkout", "--orphan", "unborn"]);
    repo.git(&["rm", "-rf", "."]);
    repo.write("a.rs", "// new\n");
    repo.git(&["add", "a.rs"]);
    for subject in [Subject::Staged, Subject::Uncommitted] {
        let c = repo.capture(subject);
        assert!(c.repository.head.id.is_none());
        assert_eq!(c.pins.base.as_ref().unwrap().kind, ObjectKind::Tree);
        assert_eq!(
            c.pins.base.as_ref().unwrap().id,
            "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
        );
        assert_eq!(c.files[0].path, "a.rs");
        assert!(c.files[0].review_eligible());
    }
}

// Checks realpath handling for the macOS /tmp symlink.
#[cfg(unix)]
#[test]
fn linked_worktree_named_through_tmp_alias_reports_realpath() {
    let repo = Repo::new();
    let base = repo.git(&["rev-parse", "HEAD"]);
    repo.write("range.md", "Range\n");
    let tip = repo.commit("tip");
    let worker = repo.path().join("worker");
    repo.git(&[
        "worktree",
        "add",
        "--detach",
        worker.to_str().unwrap(),
        &tip,
    ]);
    let input = worker
        .to_string_lossy()
        .replacen("/private/tmp/", "/tmp/", 1);
    let mut request = repo.request(range(&base, &tip));
    request.repo = input;
    let c = capture(&request, LIMITS).unwrap();
    assert!(c.repository.linked_worktree);
    assert_eq!(c.repository.toplevel, worker.canonicalize().unwrap());
    assert_eq!(c.files[0].path, "range.md");
}

// Changes Git's Unix executable bit without modifying the file contents.
#[cfg(unix)]
#[test]
fn mode_only_changes_have_no_comment_hunks() {
    use std::os::unix::fs::PermissionsExt;
    let repo = Repo::new();
    repo.write("a.rs", "// same comment\n");
    repo.commit("base");
    repo.git(&["config", "core.filemode", "true"]);
    std::fs::set_permissions(
        repo.path().join("a.rs"),
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    let c = repo.capture(Subject::Uncommitted);
    assert_eq!(c.files.len(), 1);
    assert_eq!(c.files[0].disposition, Disposition::NoCommentOrProseChange);
    assert_eq!(c.files[0].kept_hunks, 0);
    assert_eq!(c.files[0].tip.as_ref().unwrap().mode, "100755");
}

#[test]
fn jsonc_catalog_hunk_keeps_line_and_block_comments_but_not_url_strings() {
    let repo = Repo::new();
    let path = "catalog/github_rest.jsonc";
    repo.write(path, "{\n  \"url\": \"http://old.example.invalid\"\n}\n");
    let base = repo.commit("base catalog");
    let subject = "{\n  // Explain the endpoint's purpose.\n  /* Keep the request shape documented\n     beside its parameters. */\n  \"url\": \"http://example.invalid/api//items\"\n}\n";
    repo.write(path, subject);
    let tip = repo.commit("document catalog");
    let c = repo.capture(range(&base, &tip));
    assert_eq!(
        list(&c),
        vec![(
            path,
            Status::M,
            Disposition::HasCommentOrProseHunks,
            CaptureState::Kept,
        )]
    );
    assert_eq!(c.pins.base.as_ref().unwrap().id, base);
    assert_eq!(c.pins.tip.as_ref().unwrap().id, tip);
    let file = &c.files[0];
    assert_eq!(file.bytes.as_deref(), Some(subject.as_bytes()));
    assert_eq!(file.comment_lines, 3);
    assert_eq!(
        file.hunks[0]
            .spans
            .iter()
            .map(|s| s.line)
            .collect::<Vec<_>>(),
        [2, 3, 4]
    );
    assert!(file.hunks[0]
        .spans
        .iter()
        .all(|s| s.start == 0 || s.start == 2));
    for span in &file.hunks[0].spans {
        let line = subject.lines().nth(span.line - 1).unwrap();
        assert!(!line[span.start..span.end].contains("http://"));
    }
}

#[test]
fn quoted_git_patch_paths_preserve_comment_detection() {
    let repo = Repo::new();
    repo.git(&["config", "core.quotePath", "true"]);
    let paths = [
        "space name.rs",
        "apostrophe's name.rs",
        "ünicode.rs",
        "é and space.rs",
        "日本語.rs",
    ];
    for path in paths {
        repo.write(path, "// base\n");
    }
    repo.commit("base");
    for path in paths {
        repo.write(path, "// changed\n");
    }
    repo.commit("comments");
    let c = repo.capture(commit_subject("HEAD"));
    assert_eq!(c.files.len(), paths.len());
    for file in &c.files {
        assert!(
            file.review_eligible() && file.comment_lines == 1,
            "{}: {:?}",
            file.path,
            file.disposition
        );
    }
}

// Review targets: the changed comments and prose a reviewer is shown.

/// Every review target of the capture, as (path, first line, last line, text).
fn targets(c: &Capture) -> Vec<(&str, usize, usize, String)> {
    c.files
        .iter()
        .flat_map(|f| {
            (0..f.hunks.len())
                .flat_map(|hunk| f.review_targets(hunk))
                .map(|t| (f.path.as_str(), t.start, t.end, t.text))
        })
        .collect()
}

#[test]
fn review_targets_are_numbered_within_their_hunk() {
    let repo = Repo::new();
    repo.write("a.rs", "// A comment.\n// Its continuation.\nfn a() {}\n");
    repo.write("b.md", "First sentence. Second sentence.\n");
    repo.commit("targets");
    let c = repo.capture(commit_subject("HEAD"));
    let ids = |file: usize| {
        c.files[file]
            .review_targets(0)
            .into_iter()
            .map(|t| t.id)
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(0), ["0:1:0"]);
    assert_eq!(ids(1), ["0:1:0", "0:1:1"]);
    assert!(c.files[0].review_targets(1).is_empty());
}

#[test]
fn review_targets_separate_changed_comment_blocks_from_code_and_unchanged_context() {
    let repo = Repo::new();
    repo.write(
        "Sender.swift",
        "// Established context.\nstruct Sender {\n    var cached = 0\n}\n",
    );
    repo.commit("base");
    repo.write("Sender.swift", "// Established context.\nstruct Sender {\n    /// Builds a sender for the conversation\n    /// when no screen supplied one.\n    var cached = 1\n    var pending = 2 // Retry after the next poll.\n}\n");
    repo.commit("comments");
    assert_eq!(
        targets(&repo.capture(commit_subject("HEAD"))),
        [
            (
                "Sender.swift",
                3,
                4,
                "/// Builds a sender for the conversation\n/// when no screen supplied one."
                    .to_owned()
            ),
            (
                "Sender.swift",
                6,
                6,
                "// Retry after the next poll.".to_owned()
            ),
        ]
    );
}

#[test]
fn review_targets_isolate_same_line_prose_sentences_beside_paragraph_context() {
    let repo = Repo::new();
    repo.write(
        "doc.md",
        "# Delivery\n\nOld sentence.\nUnchanged definition.\n",
    );
    repo.commit("base");
    repo.write(
        "doc.md",
        "# Delivery\n\nA message is refused. Edit or delete it.\nUnchanged definition.\n",
    );
    repo.commit("edit");
    let c = repo.capture(commit_subject("HEAD"));
    assert_eq!(
        targets(&c),
        [
            ("doc.md", 3, 3, "A message is refused.".to_owned()),
            ("doc.md", 3, 3, "Edit or delete it.".to_owned())
        ]
    );
    let hunk = c.files[0].review_targets(0);
    assert_ne!(hunk[0].id, hunk[1].id);
}

#[test]
fn code_context_is_function_clamped_with_elision_marker() {
    let repo = Repo::new();
    let mut lines = vec!["fn long() {".to_owned()];
    lines.extend((0..100).map(|_| "    step();".to_owned()));
    lines.extend([
        "}".into(),
        "fn short() {".into(),
        "    one();".into(),
        "}".into(),
    ]);
    repo.write("a.rs", &(lines.join("\n") + "\n"));
    repo.write("b.rs", "fn a() {}\nfn b() {\n    body();\n}\nfn c() {}\n");
    repo.commit("base");
    lines[50] = "    // explain step".into();
    lines[103] = "    one(); // trailing note".into();
    repo.write("a.rs", &(lines.join("\n") + "\n"));
    repo.write(
        "b.rs",
        "fn a() {}\n/// Documents b.\nfn b() {\n    body();\n}\nfn c() {}\n",
    );
    repo.commit("comments");
    let c = repo.capture(commit_subject("HEAD"));
    let a = &c.files[0];
    let shape = a
        .hunks
        .iter()
        .map(|h| (h.start, h.end, h.elided_before, h.elided_after))
        .collect::<Vec<_>>();
    // Line 51 sits in a 102-line function: 40 lines either side, the rest
    // elided. Line 104 sits in a three-line function: all of it, no elision.
    assert_eq!(shape, [(11, 91, 10, 11), (103, 105, 0, 0)]);
    // A doc comment directly above a function takes that function as context.
    let b = &c.files[1];
    assert_eq!((b.hunks[0].start, b.hunks[0].end), (2, 5));
    assert_eq!(
        targets(&c),
        [
            ("a.rs", 51, 51, "// explain step".to_owned()),
            ("a.rs", 104, 104, "// trailing note".to_owned()),
            ("b.rs", 2, 2, "/// Documents b.".to_owned())
        ]
    );
}

#[test]
fn prose_context_is_enclosing_heading_plus_paragraph() {
    let repo = Repo::new();
    let base = "# Title\n\nIntro para.\n\n## Section\n\nOld target.\nSecond line.\n\nTail para.\n";
    repo.write("doc.md", base);
    repo.commit("base");
    repo.write("doc.md", &base.replace("Old target.", "New target."));
    repo.commit("edit");
    let c = repo.capture(commit_subject("HEAD"));
    let hunk = &c.files[0].hunks[0];
    assert_eq!((hunk.start, hunk.end, hunk.heading), (7, 8, Some(5)));
    assert_eq!(targets(&c), [("doc.md", 7, 7, "New target.".to_owned())]);
}

#[test]
fn code_hunks_with_overlapping_context_merge_and_keep_both_comments() {
    let repo = Repo::new();
    let mut lines = vec!["fn f() {".to_owned()];
    lines.extend((0..118).map(|_| "    x();".to_owned()));
    lines.push("}".into());
    repo.write("a.rs", &(lines.join("\n") + "\n"));
    repo.commit("base");
    lines[39] = "    // first".into();
    lines[59] = "    // second".into();
    repo.write("a.rs", &(lines.join("\n") + "\n"));
    let c = repo.capture(Subject::Uncommitted);
    assert_eq!(c.files[0].hunks.len(), 1);
    assert_eq!(
        (c.files[0].hunks[0].start, c.files[0].hunks[0].end),
        (1, 100)
    );
    assert_eq!(
        targets(&c),
        [
            ("a.rs", 40, 40, "// first".to_owned()),
            ("a.rs", 60, 60, "// second".to_owned())
        ]
    );
}

#[test]
fn paths_unmatched_entry_reported_once_and_never_substituted() {
    let repo = Repo::new();
    repo.write("docs/README", "Prose\n");
    let mut request = repo.request(Subject::Uncommitted);
    request.paths = vec!["README".into(), "README".into()];
    let c = capture(&request, LIMITS).unwrap();
    assert_eq!(c.unmatched_paths.len(), 1);
    assert_eq!(c.unmatched_paths[0].path, "README");
    assert_eq!(c.unmatched_paths[0].candidates, ["docs/README"]);
    assert!(!c.unmatched_paths[0].exists_at_tip);
    assert_eq!(c.files[0].disposition, Disposition::OutsidePathsLimit);
    assert!(targets(&c).is_empty());
}

#[test]
fn acceptance_large_hunks_keep_immutable_context_for_every_comment() {
    let repo = Repo::new();
    let padding = "fn padding() {}\n".repeat(100_000);
    repo.write("large.rs", &format!("{padding}fn changed() {{}}\n"));
    repo.commit("large base");
    let comments =
        "    // The captured explanation stays pinned while the worktree moves.\n".repeat(3_000);
    repo.write(
        "large.rs",
        &format!("{padding}fn changed() {{\n{comments}}}\n"),
    );
    let c = capture(
        &repo.request(Subject::Uncommitted),
        CaptureLimits {
            per_file_bytes: 512 * 1024,
            total_bytes: 16 * 1024 * 1024,
        },
    )
    .unwrap();
    assert_eq!(c.files[0].capture, CaptureState::Kept);
    assert!(c.files[0].bytes.is_none());
    assert!(c.files[0].base_bytes.is_none());
    assert!(c.kept_bytes < 512 * 1024);
    assert_eq!(
        c.files[0].line(100_002).unwrap(),
        b"    // The captured explanation stays pinned while the worktree moves.\n"
    );
    assert!(c.files[0].line(1).is_none());
    repo.write("large.rs", "// MOVING WORKTREE MUST NOT LEAK\n");
    let text = targets(&c)
        .into_iter()
        .map(|(_, _, _, text)| text)
        .collect::<String>();
    assert_eq!(text.matches("The captured explanation").count(), 3_000);
    assert!(!text.contains("MOVING WORKTREE"));
}

#[test]
fn acceptance_overlong_changed_line_has_an_explicit_capture_limit() {
    let repo = Repo::new();
    repo.write(
        "large.rs",
        &format!("// {}\n", "x".repeat(MAX_CAPTURE_LINE_BYTES)),
    );
    let c = repo.capture(Subject::Uncommitted);
    assert_eq!(c.files[0].capture, CaptureState::IdOnly);
    assert_eq!(c.files[0].disposition, Disposition::HasCommentOrProseHunks);
    assert!(targets(&c).is_empty());
    assert!(c
        .notes
        .iter()
        .any(|n| n.contains("32768-byte single-line limit")));
    assert_eq!(c.kept_bytes, 0);
}

#[test]
fn total_budget_prefers_hunk_context_over_optional_complete_versions() {
    let repo = Repo::new();
    let padding = "fn padding() {}\n".repeat(5_000);
    for path in ["a.rs", "b.rs"] {
        repo.write(path, &format!("{padding}fn f() {{}}\n"));
    }
    repo.commit("base");
    for path in ["a.rs", "b.rs"] {
        repo.write(path, &format!("{padding}// Explanation.\nfn f() {{}}\n"));
    }
    let captured = capture(
        &repo.request(Subject::Uncommitted),
        CaptureLimits {
            per_file_bytes: 512 * 1024,
            total_bytes: 1_024,
        },
    )
    .unwrap();
    assert!(captured.files.iter().all(CapturedFile::review_eligible));
    assert!(captured.files.iter().all(|f| f.bytes.is_none()));
    assert!(captured.kept_bytes < 1_024);
    let refusal = capture(
        &repo.request(Subject::Uncommitted),
        CaptureLimits {
            per_file_bytes: 512 * 1024,
            total_bytes: 1,
        },
    )
    .unwrap_err();
    assert_eq!(refusal.code, "total_capture_limit");
}

#[test]
fn acceptance_whole_ignored_file_refuses_the_outer_or_wrong_repository() {
    let outer = Repo::new();
    let inner_path = outer.path().join("nested");
    std::fs::create_dir_all(&inner_path).unwrap();
    let canonical_inner_path = inner_path.canonicalize().unwrap();
    run_git(&inner_path, &["init", "-q"]);
    std::fs::write(inner_path.join(".gitignore"), "draft.md\n").unwrap();
    std::fs::write(inner_path.join("draft.md"), "Draft prose.\n").unwrap();
    let absolute = inner_path.join("draft.md").to_string_lossy().into_owned();
    for path in ["nested/draft.md".into(), absolute.clone()] {
        let mut request = outer.request(files());
        request.paths = vec![path];
        let refusal = capture(&request, LIMITS).unwrap_err();
        assert_eq!(refusal.code, "path_repository_mismatch");
        assert!(refusal
            .message
            .contains(&canonical_inner_path.to_string_lossy().to_string()));
        assert!(refusal.message.contains("draft.md"));
    }
    let elsewhere = Repo::new();
    let mut request = elsewhere.request(files());
    request.paths = vec![absolute.clone()];
    assert_eq!(
        capture(&request, LIMITS).unwrap_err().code,
        "path_repository_mismatch"
    );
    request.repo = absolute;
    request.paths = vec!["draft.md".into()];
    let captured = capture(&request, LIMITS).unwrap();
    assert_eq!(captured.repository.toplevel, canonical_inner_path);
    assert_eq!(captured.files.len(), 1);
    assert_eq!(captured.files[0].status, Status::IgnoredNamed);
    assert!(captured.files[0].review_eligible());
}
