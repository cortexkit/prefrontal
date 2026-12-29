use super::*;
use crate::sidekick::lanes::*;
use async_trait::async_trait;
use prefrontal_test_support::ScratchDir;
use std::path::Path;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

mod admission_wait;
mod groups;
mod ranges;
mod recovery;
mod retry;
mod review_admission;
mod worktree_capture;

struct Repo(ScratchDir);

impl Repo {
    fn new() -> Self {
        let repo = Self(ScratchDir::new("review-capture-render"));
        repo.git(&["init", "-q", "-b", "main"]);
        repo.git(&["config", "user.email", "test@example.invalid"]);
        repo.git(&["config", "user.name", "Review Test"]);
        repo.write("seed.rs", "fn seed() {}\n");
        repo.git(&["add", "."]);
        repo.git(&["commit", "-qm", "seed"]);
        repo
    }

    fn path(&self) -> &Path {
        self.0.path()
    }

    fn write(&self, path: &str, text: &str) {
        let path = self.path().join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    fn git(&self, args: &[&str]) -> String {
        let output = self.git_output(args);
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    }

    fn git_output(&self, args: &[&str]) -> Output {
        let mut command = Command::new("git");
        command.current_dir(self.path()).args([
            "--no-optional-locks",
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
        command.args(args).output().unwrap()
    }

    fn summary(&self, subject: &str, count: usize, flags: &str) -> String {
        let checkout = self.path().canonicalize().unwrap();
        format!(
            "Comment review of the {subject} changes in {}: {count} {} reviewed, {flags}.",
            checkout.display(),
            if count == 1 { "file" } else { "files" }
        )
    }
}

#[derive(Default)]
struct Backend {
    reply: Option<String>,
    part_replies: std::collections::BTreeMap<usize, Result<String, StageError>>,
    barrier: Option<std::sync::Arc<tokio::sync::Barrier>>,
    calls: AtomicUsize,
    messages: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    on_open: Option<Box<dyn Fn() + Send + Sync>>,
}

struct Session {
    reply: Result<String, StageError>,
    messages: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    barrier: Option<std::sync::Arc<tokio::sync::Barrier>>,
}

#[async_trait]
impl LaneSession for Session {
    async fn send(&mut self, message: String) -> Result<String, StageError> {
        self.messages.lock().unwrap().push(message);
        if let Some(barrier) = &self.barrier {
            barrier.wait().await;
        }
        self.reply.clone()
    }
}

#[async_trait]
impl LaneBackend for Backend {
    async fn select_route(&self, _: Slot, _: Vec<String>) -> Result<RouteChoice, String> {
        assert!(
            self.reply.is_some() || !self.part_replies.is_empty(),
            "capture-only outcomes must not select a model route"
        );
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(RouteChoice {
            spend: Default::default(),
            decision_expires_at_ms: None,
            runner: None,
            account_route: None,
            service_tier: None,
            model: ResearchModel {
                provider: "fixture".into(),
                model: "review".into(),
                variant: None,
            },
            family: None,
            decision_id: None,
        })
    }

    async fn open_session(&self, spec: SessionSpec) -> Result<Box<dyn LaneSession>, StageError> {
        if let Some(on_open) = &self.on_open {
            on_open();
        }
        Ok(Box::new(Session {
            reply: spec
                .slot
                .group
                .and_then(|group| self.part_replies.get(&group).cloned())
                .unwrap_or_else(|| Ok(self.reply.clone().unwrap())),
            messages: self.messages.clone(),
            barrier: self.barrier.clone(),
        }))
    }
    async fn reads(&self, _: usize) -> Vec<SourceRead> {
        vec![]
    }
    async fn run_task(&self, context: TaskContext) -> TaskResult {
        execute_task(self, context).await
    }
}

fn limits() -> LeadLimits {
    LeadLimits {
        capture: changed_text::CaptureLimits {
            per_file_bytes: 1024 * 1024,
            total_bytes: 8 * 1024 * 1024,
        },
        hunk_budget_tokens: 60_000,
        max_groups: 4,
        map_inline_tokens: Some(10_000),
    }
}

async fn review(
    repo: &Repo,
    backend: &(impl LaneBackend + ?Sized),
    target: &str,
    files: &[&str],
    limits: LeadLimits,
) -> TaskResult {
    review_at(repo.path(), backend, target, files, limits).await
}

async fn review_at(
    root: &Path,
    backend: &(impl LaneBackend + ?Sized),
    target: &str,
    files: &[&str],
    limits: LeadLimits,
) -> TaskResult {
    execute_task(
        backend,
        TaskContext {
            position: 1,
            task: Task::Review {
                review: target.into(),
                root: None,
                files: if files.is_empty() {
                    None
                } else {
                    Some(files.iter().map(|p| (*p).into()).collect())
                },
            },
            binding: root.into(),
            limits,
        },
    )
    .await
}

#[tokio::test]
async fn invalid_review_targets_and_paths_are_classified() {
    let repo = Repo::new();
    let backend = Backend::default();
    let missing = review(&repo, &backend, "not-a-revision", &[], limits()).await;
    assert!(
        missing
            .text
            .starts_with("Refused (review_target_unresolved): revision: "),
        "{}",
        missing.text
    );
    assert!(!missing.answered);
    let bad_path = review(&repo, &backend, "staged", &["../escape"], limits()).await;
    assert_eq!(bad_path.text, "Failed (review_capture_failed): paths: paths entry must be toplevel-relative: \"../escape\"");
    assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn empty_capture_names_unmatched_entries_without_calling_a_model() {
    let repo = Repo::new();
    let backend = Backend::default();
    let result = review(
        &repo,
        &backend,
        "uncommitted",
        &["missing.rs", "absent/*.md"],
        limits(),
    )
    .await;
    assert!(
        result.text.contains("Reviewed 0 of 2 named files"),
        "{}",
        result.text
    );
    for path in ["missing.rs", "absent/*.md"] {
        assert!(
            result
                .text
                .contains(&format!("Not reviewed: {path}: unreadable:")),
            "{}",
            result.text
        );
    }
    assert!(!result.answered);
    assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn code_only_capture_is_answered_with_optional_unmatched_entries_and_no_model() {
    let repo = Repo::new();
    let backend = Backend::default();
    repo.write("seed.rs", "fn seed() { let n = 1; }\n");
    for files in [vec![], vec!["seed.rs", "missing.rs"]] {
        let result = review(&repo, &backend, "uncommitted", &files, limits()).await;
        if files.is_empty() {
            assert_eq!(
                result.text,
                format!(
                    "{}\nNot reviewed: 1 file with no comment or prose change.\nNo findings.",
                    repo.summary("uncommitted", 0, "nothing flagged")
                )
            );
            assert!(result.answered);
        } else {
            assert!(result.text.contains("Reviewed 0 of 2 named files"));
            assert!(result
                .text
                .contains("Not reviewed: seed.rs: no changed comments or prose in the range"));
            assert!(result
                .text
                .contains("Not reviewed: missing.rs: unreadable:"));
            assert!(!result.answered);
        }
    }
    assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
}

/// A backend whose routing refuses the slots `walls` picks with `cause`, and
/// whose reviewer finds nothing in every other slot.
struct NoRoutes {
    cause: String,
    walls: fn(Slot) -> bool,
}

impl NoRoutes {
    fn everywhere(cause: String) -> Self {
        Self {
            cause,
            walls: |_| true,
        }
    }
}

/// A routing/v1 `no_route` refusal as the lane receives it, timed when
/// `reset_at_ms` is given.
fn no_route(reset_at_ms: Option<u64>) -> String {
    use cortexkit_role_routing::errors::{NoRouteReason, Refusal};
    crate::routing_cooldown::v1_select_refusal_error(&Refusal::no_route(
        NoRouteReason::QuotaOrCooldown,
        reset_at_ms,
    ))
}

/// 2027-01-15T08:00:00Z in Unix milliseconds.
const RESET_AT_MS: u64 = 1_800_000_000_000;

#[async_trait]
impl LaneBackend for NoRoutes {
    async fn select_route(&self, slot: Slot, _: Vec<String>) -> Result<RouteChoice, String> {
        if (self.walls)(slot) {
            return Err(self.cause.clone());
        }
        Ok(RouteChoice {
            spend: Default::default(),
            decision_expires_at_ms: None,
            runner: None,
            account_route: None,
            service_tier: None,
            model: ResearchModel {
                provider: "fixture".into(),
                model: "review".into(),
                variant: None,
            },
            family: None,
            decision_id: None,
        })
    }
    async fn open_session(&self, _: SessionSpec) -> Result<Box<dyn LaneSession>, StageError> {
        Ok(Box::new(Session {
            reply: Ok(r#"{"flags":[]}"#.into()),
            messages: std::sync::Arc::default(),
            barrier: None,
        }))
    }
    async fn reads(&self, _: usize) -> Vec<SourceRead> {
        vec![]
    }
    async fn run_task(&self, context: TaskContext) -> TaskResult {
        execute_task(self, context).await
    }
}

#[tokio::test]
async fn a_review_no_model_could_take_says_why_and_to_retry() {
    let repo = Repo::new();
    repo.write("comment.rs", "// Changed comment.\n");
    // Nothing was checked, so the task is a refusal with its own code, naming
    // routing's retry time and keeping routing's own reason.
    let result = review(
        &repo,
        &NoRoutes::everywhere(no_route(Some(RESET_AT_MS))),
        "uncommitted",
        &[],
        limits(),
    )
    .await;
    assert!(!result.answered, "{}", result.text);
    assert!(
        result.text.starts_with("Refused (review_routes_exhausted): No file was checked: no model could take this review, so this is not a pass. Retry the review after 2027-01-15T08:00:00Z, the earliest time routing named. Files not checked: comment.rs."),
        "{}",
        result.text
    );
    // Routing's reason follows in its one-line form, never the raw refusal body.
    assert!(
        result.text.contains("Routing's reason: ")
            && result.text.contains("no model route was available"),
        "{}",
        result.text
    );
    assert!(
        !result.text.contains("route.select handler error"),
        "{}",
        result.text
    );
    assert!(
        !result.text.contains("Comment review of"),
        "{}",
        result.text
    );
    assert!(matches!(
        &result.report.coverage[0].state,
        CoverageState::Incomplete(Incomplete::RoutesExhausted(RouteExhaustion {
            retry_at_ms: Some(RESET_AT_MS),
            last_attempt_failure: None,
            routing_reason: Some(why),
        })) if why.contains("no model route was available")
    ));
    // A refusal that names no time, or an error that is no routing refusal at
    // all, says routing gave none.
    for cause in [
        no_route(None),
        "routing found no model for this review: every candidate is walled".to_owned(),
    ] {
        let result = review(
            &repo,
            &NoRoutes::everywhere(cause),
            "uncommitted",
            &[],
            limits(),
        )
        .await;
        assert!(
            result.text.starts_with("Refused (review_routes_exhausted): No file was checked: no model could take this review, so this is not a pass. Routing named no retry time, so retry the review later. Files not checked: comment.rs."),
            "{}",
            result.text
        );
        assert!(matches!(
            result.report.coverage[0].state,
            CoverageState::Incomplete(Incomplete::RoutesExhausted(RouteExhaustion {
                retry_at_ms: None,
                last_attempt_failure: None,
                routing_reason: Some(_),
            }))
        ));
    }
}

#[tokio::test]
async fn a_partly_reviewed_review_stays_an_answer_naming_the_retry_time_per_file() {
    let repo = Repo::new();
    repo.write("a.rs", "// A.\n");
    repo.write("b.rs", "// B.\n");
    let mut caps = limits();
    // Each file gets its own group; routing refuses only the second.
    caps.hunk_budget_tokens = 10;
    let backend = NoRoutes {
        cause: no_route(Some(RESET_AT_MS)),
        walls: |slot| slot.group == Some(2),
    };
    let result = review(&repo, &backend, "uncommitted", &[], caps).await;
    assert!(result.answered, "{}", result.text);
    assert!(
        result
            .text
            .starts_with(&repo.summary("uncommitted", 1, "nothing flagged")),
        "{}",
        result.text
    );
    assert!(
        result.text.contains("Not finished: b.rs: not reached: no model could take the review; this file was not checked, so retry the review after 2027-01-15T08:00:00Z"),
        "{}",
        result.text
    );
    assert!(result.text.contains("Routing's reason: "));
    assert!(!result.text.contains("Refused"), "{}", result.text);
}

#[tokio::test]
async fn a_refused_review_task_leaves_the_other_tasks_answers_in_the_call() {
    let repo = Repo::new();
    repo.write("a.rs", "// A.\n");
    repo.write("b.rs", "// B.\n");
    let backend = NoRoutes {
        cause: no_route(Some(RESET_AT_MS)),
        walls: |slot| slot.task == 1,
    };
    let task = |file: &str| Task::Review {
        review: "uncommitted".into(),
        files: Some(vec![file.into()]),
        root: None,
    };
    let outcome = run_lanes(
        &backend,
        LaneRequest {
            tasks: vec![task("a.rs"), task("b.rs")],
            caller_directory: repo.path().into(),
            today: "2026-10-25".into(),
        },
        limits(),
    )
    .await;
    // The call is no error: only the refused task is unanswered.
    assert!(matches!(outcome, LeadOutcome::Partial { .. }));
    assert_eq!(outcome.report().status(), "answered");
    let lanes = &outcome.report().lanes;
    assert!(!lanes[0].answered);
    assert!(
        lanes[0]
            .text
            .starts_with("Refused (review_routes_exhausted): "),
        "{}",
        lanes[0].text
    );
    assert!(
        lanes[0].text.contains("2027-01-15T08:00:00Z"),
        "{}",
        lanes[0].text
    );
    assert!(lanes[1].answered, "{}", lanes[1].text);
    assert!(
        lanes[1]
            .text
            .contains("Reviewed 1 of 1 named files, nothing flagged."),
        "{}",
        lanes[1].text
    );
    let text = outcome.text();
    assert!(
        text.contains("## 1. review\n\nRefused (review_routes_exhausted): "),
        "{text}"
    );
    assert!(
        text.contains(&format!("## 2. review\n\n{}", lanes[1].text)),
        "{text}"
    );
}

#[tokio::test]
async fn oversized_only_comment_is_incomplete_unanswered_and_never_sent() {
    let repo = Repo::new();
    let backend = Backend::default();
    repo.write("comment.rs", "// Changed comment.\n");
    let mut caps = limits();
    caps.capture.per_file_bytes = 1;
    let result = review(&repo, &backend, "uncommitted", &[], caps).await;
    assert_eq!(
        result.text,
        format!(
            "{}\nNot finished: comment.rs: the file is too large to review in one pass; ask for it on its own\nincomplete: some requested files were not reviewed.",
            repo.summary("uncommitted", 0, "so nothing was checked")
        )
    );
    assert!(!result.answered);
    assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn named_review_coverage_includes_unchanged_and_missing_paths_after_glob_expansion() {
    let repo = Repo::new();
    repo.write("a.rs", "// Changed prose.\n");
    let backend = Backend {
        reply: Some(r#"{"flags":[],"notes":["Reviewed all files."]}"#.into()),
        ..Backend::default()
    };
    let result = review(
        &repo,
        &backend,
        "uncommitted",
        &["*.rs", "missing.rs"],
        limits(),
    )
    .await;
    assert!(
        result.text.contains("Reviewed 1 of 3 named files"),
        "{}",
        result.text
    );
    assert!(
        result
            .text
            .contains("Not reviewed, no changes in the range: seed.rs"),
        "{}",
        result.text
    );
    assert!(
        result
            .text
            .contains("Not reviewed: missing.rs: unreadable:"),
        "{}",
        result.text
    );
    assert!(!result.text.contains("Reviewed all files."));
    assert_eq!(result.report.notes, ["Reviewed all files."]);
    assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn staged_comment_golden_keeps_verified_flags_and_notes_only_in_the_report() {
    let repo = Repo::new();
    repo.write("a.rs", "// Old prose.\nfn a() {}\n");
    repo.git(&["add", "a.rs"]);
    let backend = Backend {
        reply: Some(serde_json::json!({
            "flags": [
                {"path": "a.rs", "line": 1, "quote": "Old prose.", "reason": "Unclear.", "suggestion": "New prose."},
                {"path": "not-captured.rs", "line": 1, "quote": "Old prose.", "reason": "Unclear.", "suggestion": "New prose."}
            ],
            "notes": ["Check the rationale."]
        }).to_string()),
        ..Backend::default()
    };
    let result = review(&repo, &backend, "staged", &[], limits()).await;
    assert_eq!(result.text, format!("{}\nflags (1):\n- a.rs:1: \"Old prose.\" - Unclear. Suggestion: New prose.\nUnverified flags (the reviewer's quote doesn't match the changed comment text, so check the location yourself):\n- not-captured.rs:1: \"Old prose.\" - Unclear. Suggestion: New prose.", repo.summary("staged", 1, "1 flagged, 1 unverified")));
    assert_eq!(result.report.notes, ["Check the rationale."]);
    assert!(result.answered);
    assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn staged_review_uses_the_main_checkout_index() {
    check_staged_review_index(false).await;
}

#[tokio::test]
async fn staged_review_uses_the_explicit_linked_worktree_index() {
    check_staged_review_index(true).await;
}

async fn check_staged_review_index(linked: bool) {
    let repo = Repo::new();
    let added = "design/parts/ask-card.js";
    let renamed = "renamed.rs";
    let preimage =
        "// An existing explanation stays in place when the file moves.\nfn original() {}\n";
    repo.write("original.rs", preimage);
    repo.write("deleted.rs", "// Only the base contains this comment.\n");
    repo.git(&["add", "."]);
    repo.git(&["commit", "-qm", "rename and deletion preimages"]);

    let scratch = ScratchDir::new("review-linked-index");
    let root = if linked {
        let checkout = scratch.path().join("linked");
        repo.git(&["worktree", "add", "--detach", checkout.to_str().unwrap()]);
        checkout
    } else {
        repo.path().to_path_buf()
    }
    .canonicalize()
    .unwrap();
    let admission = Admission::new(
        repo.path(),
        &[RosterEntry {
            name: "registered".into(),
            root: repo.path().into(),
        }],
        None,
    );
    let binding = admission.admit(root.to_str()).unwrap();
    assert_eq!(binding, root);

    let git = |args: &[&str]| {
        let mut command = vec!["-C", root.to_str().unwrap()];
        command.extend_from_slice(args);
        repo.git(&command)
    };
    let write = |path: &str, text: &str| {
        let path = root.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    };
    write(added, "// New comment from the index.\n");
    write(
        "seed.rs",
        "// Modified comment from the index.\nfn seed() {}\n",
    );
    git(&["mv", "original.rs", renamed]);
    write(
        renamed,
        &format!("{preimage}// Renamed comment from the index.\n"),
    );
    git(&["rm", "deleted.rs"]);
    git(&["add", "--", added, "seed.rs", renamed]);

    let statuses = git(&["diff", "-M", "--cached", "--name-status"]);
    assert!(statuses.contains(&format!("A\t{added}")), "{statuses}");
    assert!(statuses.contains("M\tseed.rs"), "{statuses}");
    assert!(statuses.contains("\toriginal.rs\trenamed.rs"), "{statuses}");
    assert!(statuses.contains("D\tdeleted.rs"), "{statuses}");
    write(added, "// New comment from the working tree.\n");
    write(
        "seed.rs",
        "// Modified comment from the working tree.\nfn seed() {}\n",
    );
    write("deleted.rs", "// Recreated in the working tree.\n");

    let backend = Backend {
        reply: Some(r#"{"flags":[],"notes":[]}"#.into()),
        ..Backend::default()
    };
    let result = review_at(
        &binding,
        &backend,
        "staged",
        &[added, "seed.rs", renamed, "deleted.rs"],
        limits(),
    )
    .await;
    assert!(result.answered, "{}", result.text);
    assert_eq!(
        result
            .report
            .coverage
            .iter()
            .map(|entry| (entry.path.as_str(), &entry.state))
            .collect::<Vec<_>>(),
        [
            (
                "deleted.rs",
                &CoverageState::NotReviewed(changed_text::Disposition::Deleted)
            ),
            (added, &CoverageState::Reviewed),
            (renamed, &CoverageState::Reviewed),
            ("seed.rs", &CoverageState::Reviewed),
        ],
        "{}",
        result.text,
    );
    assert!(
        result.text.contains(
            "Not reviewed: deleted.rs: deleted in the range; no readable comments remain"
        ),
        "{}",
        result.text,
    );
    let prompt = backend.messages.lock().unwrap().join("\n");
    for change in ["New", "Modified", "Renamed"] {
        assert!(
            prompt.contains(&format!("{change} comment from the index.")),
            "{prompt}"
        );
    }
    assert!(!prompt.contains("from the working tree"), "{prompt}");
    assert!(!prompt.contains("Only the base"), "{prompt}");
    assert!(
        !prompt.contains("Recreated in the working tree"),
        "{prompt}"
    );
}

#[tokio::test]
async fn uncommitted_linked_review_ignores_existing_index_differences() {
    check_uncommitted_linked_review_drift(false).await;
}

#[tokio::test]
async fn uncommitted_linked_review_reports_content_changed_after_capture() {
    check_uncommitted_linked_review_drift(true).await;
}

async fn check_uncommitted_linked_review_drift(change_after_capture: bool) {
    let repo = Repo::new();
    repo.write("other.rs", "fn other() {}\n");
    repo.git(&["add", "other.rs"]);
    repo.git(&["commit", "-qm", "second tracked file"]);

    let scratch = ScratchDir::new("review-linked-drift");
    let root = scratch.path().join(".cortexkit/alfonso/linked");
    repo.git(&["worktree", "add", "--detach", root.to_str().unwrap()]);
    let files = ["other.rs", "seed.rs"];
    let git = |args: &[&str]| {
        let mut command = vec!["-C", root.to_str().unwrap()];
        command.extend_from_slice(args);
        repo.git(&command)
    };
    for path in files {
        std::fs::write(root.join(path), "// Comment staged before review.\n").unwrap();
    }
    git(&["add", "--", "other.rs", "seed.rs"]);
    for path in files {
        std::fs::write(
            root.join(path),
            format!("// Captured comment for {path}.\n"),
        )
        .unwrap();
    }
    assert_eq!(git(&["status", "--porcelain"]), "MM other.rs\nMM seed.rs");

    let edited = root.join("seed.rs");
    let backend = Backend {
        reply: Some(r#"{"flags":[],"notes":[]}"#.into()),
        on_open: change_after_capture.then(|| {
            Box::new(move || {
                std::fs::write(&edited, "// Modified comment for seed.rs.\n").unwrap();
            }) as Box<dyn Fn() + Send + Sync>
        }),
        ..Backend::default()
    };
    let result = review_at(&root, &backend, "uncommitted", &files, limits()).await;
    assert!(result.answered, "{}", result.text);
    assert_eq!(result.report.coverage.len(), files.len());
    assert!(result
        .report
        .coverage
        .iter()
        .all(|entry| entry.state == CoverageState::Reviewed));
    let prompt = backend.messages.lock().unwrap().join("\n");
    for path in files {
        assert!(
            prompt.contains(&format!("Captured comment for {path}.")),
            "{prompt}"
        );
    }
    assert!(!prompt.contains("Modified comment"), "{prompt}");
    if change_after_capture {
        assert_eq!(result.report.subject_drift, ["seed.rs"], "{}", result.text);
        assert!(result
            .text
            .contains("subject_drift: seed.rs; the review used the captured bytes"));
    } else {
        assert!(result.report.subject_drift.is_empty(), "{}", result.text);
        assert!(!result.text.contains("subject_drift:"), "{}", result.text);
    }
}

#[tokio::test]
async fn mixed_coverage_golden_uses_capture_order_and_unmatched() {
    let repo = Repo::new();
    repo.write("a.rs", "// Staged comment.\n");
    repo.git(&["add", "a.rs"]);
    repo.write("a.rs", "// Worktree comment.\n");
    repo.write("b.rs", "fn b() {}\n");
    repo.write("c.rs", &format!("// {}\n", "large ".repeat(100)));
    let backend = Backend {
        reply: Some("{\"flags\":[],\"notes\":[\"Group note.\"]}".into()),
        ..Backend::default()
    };
    let mut caps = limits();
    caps.capture.per_file_bytes = 100;
    let result = review(
        &repo,
        &backend,
        "uncommitted",
        &["a.rs", "b.rs", "c.rs", "missing.rs"],
        caps,
    )
    .await;
    assert!(result.report.subject_drift.is_empty());
    let summary = repo
        .summary("uncommitted", 1, "nothing flagged")
        .replace("1 file reviewed", "Reviewed 1 of 4 named files");
    assert_eq!(result.text, format!("{summary}\nNot reviewed: b.rs: no changed comments or prose in the range\nNot reviewed: c.rs: over budget: the file is too large to review in one pass; ask for it on its own\nNot reviewed: missing.rs: unreadable: the path was not present in the captured subject\nunmatched: missing.rs\nincomplete: some requested files were not reviewed.\nNo findings."));
    assert!(result.answered);
    assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn undated_concurrency_full_still_refuses_a_review_without_opening_a_model() {
    let repo = Repo::new();
    repo.write("comment.rs", "// Review me.\n");
    let refusal =
        crate::routing_cooldown::concurrency_full_tests::selection_error_resetting_at(1000);
    let mut refusal = crate::routing_cooldown::v1_select_refusal(&refusal).unwrap();
    refusal.detail.remove("reset_at_ms");
    let result = review(
        &repo,
        &NoRoutes::everywhere(crate::routing_cooldown::v1_select_refusal_error(&refusal)),
        "uncommitted",
        &[],
        limits(),
    )
    .await;
    assert!(!result.answered);
    assert!(
        result
            .text
            .starts_with("Refused (review_routes_exhausted): No file was checked"),
        "{}",
        result.text
    );
    assert_eq!(result.report.sessions_opened, 0);
    assert!(result.text.contains("concurrency full"));
    assert!(matches!(
        &result.report.coverage[0].state,
        CoverageState::Incomplete(Incomplete::RoutesExhausted(RouteExhaustion {
            retry_at_ms: None,
            last_attempt_failure: None,
            routing_reason: Some(why),
        })) if why.contains("concurrency full")
    ));
}

/// Routing refuses the first selection because every account is at its
/// concurrency cap, naming a reset `reset_in` from now; later selections route.
struct CapacityThenRoute {
    reset_in: Duration,
    selects: AtomicUsize,
}

#[async_trait]
impl LaneBackend for CapacityThenRoute {
    async fn select_route(&self, slot: Slot, excluded: Vec<String>) -> Result<RouteChoice, String> {
        if self.selects.fetch_add(1, Ordering::SeqCst) == 0 {
            let reset = crate::routing_wait::now_ms() + self.reset_in.as_millis() as i64;
            return Err(
                crate::routing_cooldown::concurrency_full_tests::selection_error_resetting_at(
                    reset,
                ),
            );
        }
        NoRoutes {
            cause: String::new(),
            walls: |_| false,
        }
        .select_route(slot, excluded)
        .await
    }
    async fn open_session(&self, spec: SessionSpec) -> Result<Box<dyn LaneSession>, StageError> {
        NoRoutes::everywhere(String::new()).open_session(spec).await
    }
    async fn reads(&self, _: usize) -> Vec<SourceRead> {
        vec![]
    }
    async fn run_task(&self, context: TaskContext) -> TaskResult {
        execute_task(self, context).await
    }
}

#[tokio::test(start_paused = true)]
async fn concurrency_full_sidekick_review_waits_for_a_reset_past_the_old_ceiling() {
    let repo = Repo::new();
    repo.write("comment.rs", "// Review me.\n");
    let backend = CapacityThenRoute {
        reset_in: Duration::from_secs(3600),
        selects: AtomicUsize::new(0),
    };
    let started = tokio::time::Instant::now();
    let result = review(&repo, &backend, "uncommitted", &[], limits()).await;
    assert!(result.answered, "{}", result.text);
    assert!(
        !result.text.contains("review_routes_exhausted"),
        "{}",
        result.text
    );
    assert_eq!(backend.selects.load(Ordering::SeqCst), 2);
    assert!(started.elapsed() >= Duration::from_secs(3599));
}
