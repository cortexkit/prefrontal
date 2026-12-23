//! Quote anchoring still checks the immutable captured bytes after the lane cutover.

use prefrontal_core_module::changed_text::*;
use prefrontal_core_module::sidekick::lanes::*;
use prefrontal_test_support::ScratchDir;
use std::path::PathBuf;
use std::process::Command;

struct Repo {
    scratch: ScratchDir,
}

impl Repo {
    fn new() -> Self {
        let repo = Self {
            scratch: ScratchDir::new("sidekick-lead"),
        };
        repo.git(&["init", "-q", "-b", "main"]);
        repo.git(&["config", "user.email", "test@example.invalid"]);
        repo.git(&["config", "user.name", "Lead Test"]);
        repo.write("seed.txt", "seed\n");
        repo.commit("seed");
        repo
    }
    fn path(&self) -> PathBuf {
        self.scratch.path().canonicalize().unwrap()
    }
    fn git(&self, args: &[&str]) -> String {
        let mut cmd = Command::new("git");
        cmd.current_dir(self.scratch.path()).args([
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
        let out = cmd.args(args).output().unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap().trim().to_owned()
    }
    fn write(&self, path: &str, text: &str) {
        let full = self.scratch.path().join(path);
        std::fs::create_dir_all(full.parent().unwrap()).unwrap();
        std::fs::write(full, text).unwrap();
    }
    fn commit(&self, title: &str) -> String {
        self.git(&["add", "."]);
        self.git(&["commit", "-qm", title]);
        self.git(&["rev-parse", "HEAD"])
    }
    fn stage(&self, path: &str, text: &str) {
        self.write(path, text);
        self.git(&["add", path]);
    }
    fn repo_arg(&self) -> String {
        self.path().to_string_lossy().into_owned()
    }
}

fn limits() -> LeadLimits {
    LeadLimits {
        capture: CaptureLimits {
            per_file_bytes: 1024 * 1024,
            total_bytes: 8 * 1024 * 1024,
        },
        pages: PageLimits {
            per_file_bytes: 64 * 1024,
            per_call_bytes: 128 * 1024,
        },
        hunk_budget_tokens: 60_000,
        max_groups: 4,
        map_inline_tokens: None,
    }
}

const RECTANGLE_COMMENT: &str = "mod canvas {\n    /// A rectangle drawing is limited to, in canvas coordinates (inclusive start,\n    /// exclusive end).\n    fn draw() {}\n}\n";

/// The quote rules, checked directly against a capture.
#[test]
fn the_check_refuses_wrong_lines_context_code_before_a_trailing_comment_and_unreviewed_files() {
    let repo = Repo::new();
    repo.write("b.rs", "fn keep() {}\nfn b() {}\n");
    repo.commit("b");
    repo.stage(
        "b.rs",
        "fn keep() {}\nlet x = compute(); // TODO from the review\nfn b() {}\n",
    );
    let capture = capture(
        &Request {
            repo: repo.repo_arg(),
            subject: Subject::Staged,
            paths: Vec::new(),
            expect: None,
            include_strings: false,
        },
        limits().capture,
    )
    .unwrap();
    let delivered = [("b.rs".to_string(), Delivery::Delivered)]
        .into_iter()
        .collect();
    let pending = [("b.rs".to_string(), Delivery::Pending)]
        .into_iter()
        .collect();
    let scope = |delivery| CheckScope {
        capture: &capture,
        delivery,
    };
    let flag = |line: usize, quote: &str| ReviewReply {
        flags: vec![Flag {
            path: "b.rs".into(),
            line,
            quote: quote.into(),
            reason: "r".into(),
            suggestion: String::new(),
        }],
        notes: Vec::new(),
    };
    assert!(check_review(&flag(2, "TODO from the review"), &scope(&delivered)).is_empty());
    let problems = |reply: &ReviewReply, delivery| {
        check_review(reply, &scope(delivery))
            .into_iter()
            .map(|f| f.problem)
            .collect::<Vec<_>>()
            .join("\n")
    };
    // A correct quote at the wrong line.
    assert!(problems(&flag(3, "TODO from the review"), &delivered).contains("at line 3"));
    // The code part of a line with a trailing comment.
    assert!(problems(&flag(2, "compute()"), &delivered).contains("does not occur"));
    // A context line.
    assert!(problems(&flag(1, "fn keep()"), &delivered).contains("does not occur"));
    // A file with an unread page fails even with no flags: its comments were
    // never seen.
    let clear = ReviewReply::default();
    assert!(check_review(&clear, &scope(&delivered)).is_empty());
    assert!(problems(&clear, &pending).contains("not every page of this file was read"));
}

fn multiline_quote_problems(before: &str, quote: &str) -> Vec<CheckFailure> {
    let repo = Repo::new();
    repo.write("a.rs", before);
    repo.commit("canvas");
    repo.stage("a.rs", RECTANGLE_COMMENT);
    let capture = capture(
        &Request {
            repo: repo.repo_arg(),
            subject: Subject::Staged,
            paths: Vec::new(),
            expect: None,
            include_strings: false,
        },
        limits().capture,
    )
    .unwrap();
    let delivery = [("a.rs".to_owned(), Delivery::Delivered)].into();
    check_review(
        &ReviewReply {
            flags: vec![Flag {
                path: "a.rs".into(),
                line: 2,
                quote: quote.into(),
                reason: "Name the clipping boundary.".into(),
                suggestion: String::new(),
            }],
            notes: Vec::new(),
        },
        &CheckScope {
            capture: &capture,
            delivery: &delivery,
        },
    )
}

#[test]
fn the_check_accepts_multiline_quotes_across_a_changed_block() {
    for indent in ["    ", "", "        ", "\t"] {
        let quote = format!("/// A rectangle drawing is limited to, in canvas coordinates (inclusive start,\n{indent}/// exclusive end).");
        let problems = multiline_quote_problems("mod canvas {\n    fn draw() {}\n}\n", &quote);
        assert!(problems.is_empty(), "{problems:?}");
    }
}

#[test]
fn the_check_rejects_multiline_quotes_crossing_unchanged_lines() {
    let problems = multiline_quote_problems(
        "mod canvas {\n    /// Old clipping description.\n    /// exclusive end).\n    fn draw() {}\n}\n",
        "/// A rectangle drawing is limited to, in canvas coordinates (inclusive start,\n/// exclusive end).",
    );
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(problems[0].problem.contains("does not occur"));
}

#[test]
fn the_check_rejects_multiline_quotes_with_invented_text() {
    for quote in [
        "/// Invented first line.\n/// exclusive end).",
        "/// A rectangle drawing is limited to, in canvas coordinates (inclusive start,\n/// invented end).",
        "/// A rectangle drawing is limited to, in canvas coordinates (inclusive start,\n/// exclusive end).\n    fn draw() {}",
    ] {
        let problems = multiline_quote_problems("mod canvas {\n    fn draw() {}\n}\n", quote);
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].problem.contains("does not occur"));
    }
}

#[test]
fn explicit_root_admission_keeps_checkouts_distinct_and_rejects_subdirectories() {
    let caller = Repo::new();
    let sibling = Repo::new();
    let admission = Admission::new(&caller.path(), &[], None);
    assert_eq!(admission.admit(None), Ok(caller.path()));
    for repo in [&caller, &sibling] {
        let result = admission.admit(Some(&repo.repo_arg()));
        let Err(AdmissionRefusal::NotInRoster { checkout, primary }) = result else {
            panic!("expected NotInRoster, got {result:?}");
        };
        assert!(
            prefrontal_process::paths_equal(&checkout, &repo.path()),
            "{checkout:?}"
        );
        assert!(
            prefrontal_process::paths_equal(&primary, &repo.path()),
            "{primary:?}"
        );
    }
    let admission = Admission::new(
        &caller.path(),
        &[RosterEntry {
            name: "sibling".into(),
            root: sibling.path(),
        }],
        None,
    );
    assert_eq!(
        admission.admit(Some(&sibling.repo_arg())),
        Ok(sibling.path())
    );
    sibling.write("sub/file.txt", "text\n");
    assert_eq!(
        admission.admit(Some(sibling.path().join("sub").to_str().unwrap())),
        Err(AdmissionRefusal::Subdirectory {
            checkout: sibling.path()
        })
    );
    assert_eq!(
        admission.admit(Some("relative")),
        Err(AdmissionRefusal::InvalidDirectory)
    );
    assert_eq!(
        admission.admit(Some("")),
        Err(AdmissionRefusal::InvalidDirectory)
    );
    assert_eq!(
        admission.admit(sibling.path().join("missing").to_str()),
        Err(AdmissionRefusal::InvalidDirectory)
    );
    assert_eq!(
        admission.admit(Some(&format!(
            "{}{}",
            sibling.repo_arg(),
            std::path::MAIN_SEPARATOR
        ))),
        Ok(sibling.path())
    );
}

#[test]
fn registered_primary_admits_a_linked_worktree_without_rebinding_to_the_primary() {
    let caller = Repo::new();
    let registered = Repo::new();
    let scratch = ScratchDir::new("sidekick-admitted-linked-root");
    let linked = scratch.path().join("linked");
    registered.git(&[
        "worktree",
        "add",
        "-qb",
        "lane-test",
        linked.to_str().unwrap(),
    ]);
    let linked = linked.canonicalize().unwrap();
    let admission = Admission::new(
        &caller.path(),
        &[RosterEntry {
            name: "registered".into(),
            root: registered.path(),
        }],
        None,
    );
    assert_eq!(admission.admit(linked.to_str()), Ok(linked.clone()));
    assert_ne!(linked, registered.path());

    std::fs::create_dir(linked.join("sub")).unwrap();
    let admission = Admission::new(
        &linked.join("sub"),
        &[RosterEntry {
            name: "registered".into(),
            root: registered.path(),
        }],
        None,
    );
    assert_eq!(admission.admit(None), Ok(linked.clone()));
    assert_eq!(admission.admit(linked.to_str()), Ok(linked));
}

#[test]
fn default_binding_from_a_subdirectory_is_the_checkout() {
    let caller = Repo::new();
    caller.write("sub/file.txt", "inside caller\n");
    let admission = Admission::new(&caller.path().join("sub"), &[], None);
    assert_eq!(admission.admit(None), Ok(caller.path()));
}

// A Unix directory symlink supplies an alias for the registered root.
#[cfg(unix)]
#[test]
fn explicit_roots_are_canonicalized_before_registration_and_toplevel_checks() {
    let caller = Repo::new();
    let registered = Repo::new();
    registered.write("sub/file.txt", "inside registered\n");
    let scratch = ScratchDir::new("sidekick-root-aliases");
    let alias = scratch.path().join("registered");
    std::os::unix::fs::symlink(registered.path(), &alias).unwrap();
    let admission = Admission::new(
        &caller.path(),
        &[RosterEntry {
            name: "registered".into(),
            root: alias.clone(),
        }],
        None,
    );
    assert_eq!(admission.admit(alias.to_str()), Ok(registered.path()));
    assert_eq!(
        admission.admit(alias.join("sub").to_str()),
        Err(AdmissionRefusal::Subdirectory {
            checkout: registered.path()
        })
    );
}
