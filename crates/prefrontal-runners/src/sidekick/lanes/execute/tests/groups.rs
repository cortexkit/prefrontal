use super::*;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

type Turn = Result<String, StageError>;

struct ScriptBackend {
    plans: Mutex<VecDeque<VecDeque<Turn>>>,
    opened: Mutex<Vec<(Slot, usize)>>,
    settlements: Mutex<Vec<(String, RouteSettlement)>>,
    messages: Arc<Mutex<Vec<(usize, String)>>>,
}

impl ScriptBackend {
    fn new(plans: Vec<Vec<Turn>>) -> Self {
        Self {
            plans: Mutex::new(plans.into_iter().map(VecDeque::from).collect()),
            opened: Mutex::default(),
            settlements: Mutex::default(),
            messages: Arc::default(),
        }
    }
}

struct ScriptSession {
    id: usize,
    turns: VecDeque<Turn>,
    messages: Arc<Mutex<Vec<(usize, String)>>>,
}

#[async_trait]
impl LaneSession for ScriptSession {
    async fn send(&mut self, message: String) -> Turn {
        self.messages.lock().unwrap().push((self.id, message));
        match self.turns.pop_front() {
            Some(reply) => reply,
            None => {
                tokio::time::sleep(std::time::Duration::from_secs(31 * 60)).await;
                clear()
            }
        }
    }
}

#[async_trait]
impl LaneBackend for ScriptBackend {
    async fn select_route(&self, _: Slot, excluded: Vec<String>) -> Result<RouteChoice, String> {
        if self.plans.lock().unwrap().is_empty() {
            return Err("no scripted route left".into());
        }
        Ok(RouteChoice {
            spend: Default::default(),
            decision_expires_at_ms: None,
            runner: None,
            account_route: None,
            service_tier: None,
            model: ResearchModel {
                provider: "fixture".into(),
                model: format!("route-{}", excluded.len()),
                variant: None,
            },
            family: None,
            decision_id: None,
        })
    }
    fn settle_route(&self, choice: &RouteChoice, settlement: RouteSettlement) {
        self.settlements
            .lock()
            .unwrap()
            .push((choice.model.route_key(), settlement));
    }
    async fn open_session(&self, spec: SessionSpec) -> Result<Box<dyn LaneSession>, StageError> {
        let mut opened = self.opened.lock().unwrap();
        let id = opened.len();
        opened.push((spec.slot, spec.attempt));
        let turns = self
            .plans
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected session");
        Ok(Box::new(ScriptSession {
            id,
            turns,
            messages: self.messages.clone(),
        }))
    }
    async fn reads(&self, _: usize) -> Vec<SourceRead> {
        vec![]
    }
    async fn run_task(&self, context: TaskContext) -> TaskResult {
        execute_task(self, context).await
    }
}

fn clear() -> Turn {
    Ok(r#"{"flags":[]}"#.into())
}
fn failed() -> Turn {
    Err(StageError {
        detail: None,
        code: "provider_size_refusal".into(),
        message: "route failed".into(),
        transient: None,
    })
}

fn captured(repo: &Repo) -> Capture {
    changed_text::capture(
        &changed_text::Request {
            repo: repo.path().to_string_lossy().into_owned(),
            subject: Subject::Uncommitted,
            paths: vec![],
            expect: None,
            include_strings: false,
        },
        limits().capture,
    )
    .unwrap()
}

fn staged_merge() -> Repo {
    let repo = Repo::new();
    repo.git(&["switch", "-c", "incoming"]);
    repo.write("seed.rs", "fn incoming() {}\n");
    repo.git(&["commit", "-qam", "incoming edit"]);

    repo.git(&["switch", "main"]);
    repo.write("seed.rs", "fn main_edit() {}\n");
    repo.write("moved.rs", "// Existing block.\nfn moved() {}\n");
    repo.write(
        "notes.rs",
        "fn notes() {\n    // Existing comment line one.\n    // Existing comment line two.\n}\n",
    );
    repo.git(&["add", "."]);
    repo.git(&["commit", "-qm", "first-parent edit"]);
    assert_eq!(
        repo.git_output(&["merge", "incoming"]).status.code(),
        Some(1)
    );
    assert!(!repo.git(&["ls-files", "--unmerged"]).is_empty());

    repo.write("seed.rs", "fn resolved() {}\n");
    repo.write(
        "moved.rs",
        "fn inserted() {}\n// Existing block.\nfn moved() {}\n",
    );
    repo.write(
        "notes.rs",
        "fn notes() {\n    let _value = 1;\n    // Existing comment line one.\n    // Existing comment line two.\n    // Genuinely new comment.\n}\n",
    );
    repo.git(&["add", "."]);
    assert!(repo.git(&["ls-files", "--unmerged"]).is_empty());
    assert_eq!(
        repo.git(&["rev-parse", "MERGE_HEAD"]),
        repo.git(&["rev-parse", "incoming"])
    );
    assert!(repo.git(&["diff", "--name-only"]).is_empty());
    repo
}

#[tokio::test]
async fn resolved_merge_reviews_only_new_text_relative_to_head() {
    let repo = staged_merge();
    let capture = captured(&repo);
    assert_eq!(
        capture.pins.base.unwrap().id,
        repo.git(&["rev-parse", "HEAD"])
    );
    let moved = capture.files.iter().find(|f| f.path == "moved.rs").unwrap();
    assert!(moved.hunks.is_empty());
    assert_eq!(
        moved.disposition,
        changed_text::Disposition::NoCommentOrProseChange
    );
    let notes = capture.files.iter().find(|f| f.path == "notes.rs").unwrap();
    let targets = notes.review_targets(0);
    assert_eq!(targets.len(), 1);
    assert_eq!(
        (targets[0].start, targets[0].text.as_str()),
        (5, "// Genuinely new comment.")
    );

    let backend = Backend {
        reply: Some(r#"{"flags":[]}"#.into()),
        ..Default::default()
    };
    let result = review(
        &repo,
        &backend,
        "uncommitted",
        &["moved.rs", "notes.rs"],
        limits(),
    )
    .await;
    assert!(result.answered, "{}", result.text);
    let messages = backend.messages.lock().unwrap();
    assert_eq!(messages.len(), 1);
    let input = &messages[0];
    assert!(!input.contains("Existing block."));
    assert!(input.contains("0:1:0 lines 5-5: // Genuinely new comment."));
    assert!(
        input.contains("[context] 3:     // Existing comment line one."),
        "{input}"
    );
}

#[tokio::test]
async fn resolved_merge_discards_findings_quoting_only_unchanged_context() {
    let repo = staged_merge();
    let reply = serde_json::json!({"flags": [
        {"path":"notes.rs","line":5,"quote":"Genuinely new comment.","reason":"Changed finding"},
        {"path":"notes.rs","line":3,"quote":"// Existing comment line one.\n// Existing comment line two.","reason":"Context finding"},
        {"path":"extra/notes.rs","line":4,"quote":"Existing comment line two.","reason":"Second context finding"}
    ]});
    let backend = ScriptBackend::new(vec![vec![Ok(reply.to_string())]]);
    let result = review(&repo, &backend, "uncommitted", &["notes.rs"], limits()).await;
    assert!(result.answered, "{}", result.text);
    assert_eq!(result.report.flags.len(), 1);
    assert_eq!(result.report.flags[0].reason, "Changed finding");
    assert_eq!(result.report.dropped_flags, 0, "{}", result.text);
    assert!(result.report.unverified_flags.is_empty());
    assert!(!result.text.contains("Existing comment"));
    assert!(!result.text.contains("unverified"));
}

#[tokio::test]
async fn prompt_lists_source_then_targets_per_hunk_and_file_in_capture_order() {
    let repo = Repo::new();
    repo.write("a.rs", "// First.\nfn a() {}\n");
    repo.write("b.md", "One sentence. Another sentence.\n");
    let backend = ScriptBackend::new(vec![vec![clear()]]);
    let result = review(&repo, &backend, "uncommitted", &[], limits()).await;
    assert!(result.answered);
    assert_eq!(backend.messages.lock().unwrap()[0].1,
        "a.rs\n1: // First.\n2: fn a() {}\n0:1:0 lines 1-1: // First.\n\nb.md\n1: One sentence. Another sentence.\n0:1:0 lines 1-1: One sentence.\n0:1:1 lines 1-1: Another sentence.\n\n");
}

#[tokio::test]
async fn six_31000_token_files_each_get_their_own_group_budget() {
    let repo = Repo::new();
    let text = format!(
        "// {}\n{}",
        "x".repeat(15_492),
        format!("// {}\n", "x".repeat(15_491)).repeat(3)
    );
    for path in ["a.rs", "b.rs", "c.rs", "d.rs", "e.rs", "f.rs"] {
        repo.write(path, &text);
    }
    let backend = ScriptBackend::new(vec![vec![clear()]; 6]);
    let result = review(&repo, &backend, "uncommitted", &[], limits()).await;
    assert_eq!(backend.opened.lock().unwrap().len(), 6);
    let messages = backend.messages.lock().unwrap();
    assert_eq!(messages.len(), 6);
    for (_, prompt) in messages.iter() {
        assert_eq!(prompt.len(), 123_997);
        assert_eq!(prompt.len().div_ceil(4), 31_000);
    }
    assert_eq!(
        result
            .report
            .coverage
            .iter()
            .map(|entry| (entry.path.as_str(), entry.state.clone()))
            .collect::<Vec<_>>(),
        vec![
            ("a.rs", CoverageState::Reviewed),
            ("b.rs", CoverageState::Reviewed),
            ("c.rs", CoverageState::Reviewed),
            ("d.rs", CoverageState::Reviewed),
            ("e.rs", CoverageState::Reviewed),
            ("f.rs", CoverageState::Reviewed),
        ]
    );
    assert!(!result.text.contains("too large"));
}

#[tokio::test]
async fn a_single_over_budget_file_never_selects_a_route() {
    let repo = Repo::new();
    repo.write("a.rs", &format!("// {}\n", "x".repeat(31_000)).repeat(4));
    let backend = Backend::default();
    let result = review(&repo, &backend, "uncommitted", &[], limits()).await;
    assert_eq!(
        result.report.coverage[0].state,
        CoverageState::Incomplete(Incomplete::ReviewTooLarge)
    );
    assert!(!result.answered);
    assert!(!result.text.contains("No findings."));
    assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
}

#[test]
fn exact_rendered_budget_fits_but_one_less_splits_without_balancing() {
    let repo = Repo::new();
    repo.write("a.rs", "// A.\n");
    repo.write("b.rs", "// B.\n");
    let capture = captured(&repo);
    assert_eq!(review_groups(capture.files.iter(), 20).len(), 1);
    assert_eq!(review_groups(capture.files.iter(), 19).len(), 2);
}

#[tokio::test]
async fn invalid_reply_reasks_once_in_the_same_session_then_marks_check_failed() {
    for (second, expected) in [
        (clear(), CoverageState::Reviewed),
        (
            Ok("{}".into()),
            CoverageState::Incomplete(Incomplete::CheckFailed {
                routes_tried: 1,
                last_reply: Some(InvalidReviewReply {
                    model: "fixture/route-0".into(),
                    opening: "{}".into(),
                }),
            }),
        ),
    ] {
        let repo = Repo::new();
        repo.write("a.rs", "// A.\n");
        let backend = ScriptBackend::new(vec![vec![Ok(r#"{"unknown":[]}"#.into()), second]]);
        let result = review(&repo, &backend, "uncommitted", &[], limits()).await;
        assert_eq!(backend.opened.lock().unwrap().len(), 1);
        let messages = backend.messages.lock().unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].0, messages[1].0);
        assert!(messages[1].1.contains("required flags array"));
        assert_eq!(result.report.coverage[0].state, expected);
        assert_eq!(result.answered, expected == CoverageState::Reviewed);
    }
}

#[tokio::test]
async fn review_tries_another_route_after_two_invalid_replies() {
    let repo = Repo::new();
    repo.write("a.rs", "// A.\n");
    let backend = ScriptBackend::new(vec![
        vec![Ok("I cannot review this.".into()); 2],
        vec![clear()],
    ]);

    let result = review(&repo, &backend, "uncommitted", &[], limits()).await;

    assert_eq!(result.report.coverage[0].state, CoverageState::Reviewed);
    assert!(result.answered);
    assert_eq!(result.report.sessions_opened, 2);
    assert!(matches!(
        backend.settlements.lock().unwrap().as_slice(),
        [(first, RouteSettlement::ModelFailed(error)), (second, RouteSettlement::Answered)]
            if first == "fixture/route-0" && error.code == "check_failed" && second == "fixture/route-1"
    ));
}

#[tokio::test]
async fn review_exhausts_invalid_routes_and_shows_the_last_reply() {
    let repo = Repo::new();
    repo.write("a.rs", "// A.\n");
    let last_reply = format!(
        "I declined.\nPlease\ttry again. <note> {} tail",
        "x".repeat(200)
    );
    let backend = ScriptBackend::new(vec![
        vec![Ok("First route declined.".into()); 2],
        vec![Ok("Second route declined.".into()); 2],
        vec![Ok("Last route initial reply.".into()), Ok(last_reply)],
    ]);

    let result = review(&repo, &backend, "uncommitted", &[], limits()).await;

    assert!(!result.answered);
    assert_eq!(result.report.sessions_opened, 3);
    let CoverageState::Incomplete(Incomplete::CheckFailed {
        routes_tried: 3,
        last_reply: Some(reply),
    }) = &result.report.coverage[0].state
    else {
        panic!(
            "expected exhausted check failure: {:?}",
            result.report.coverage
        );
    };
    assert_eq!(reply.model, "fixture/route-2");
    assert_eq!(
        reply.opening,
        format!("I declined. Please try again. ‹note> {}…", "x".repeat(163))
    );
    assert!(
        result.text.lines().any(|line| {
            line.starts_with("Not finished: a.rs:")
                && line.contains("3")
                && line.contains(&reply.model)
                && line.contains(&reply.opening)
        }),
        "{}",
        result.text
    );
}

#[tokio::test]
async fn route_failures_and_reasks_share_the_three_session_two_turn_limits() {
    let repo = Repo::new();
    repo.write("a.rs", "// A.\n");
    let backend = ScriptBackend::new(vec![
        vec![Ok("{}".into()), failed()],
        vec![failed()],
        vec![Ok("{}".into()), clear()],
    ]);
    let result = review(&repo, &backend, "uncommitted", &[], limits()).await;
    assert!(result.answered);
    assert_eq!(result.report.sessions_opened, 3);
    assert_eq!(result.report.failures.len(), 2);
    let opened = backend.opened.lock().unwrap();
    assert_eq!(
        opened
            .iter()
            .map(|(_, attempt)| *attempt)
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert!(opened
        .iter()
        .all(|(slot, _)| slot.task == 1 && slot.group == Some(1) && slot.lane == Lane::Review));
    let messages = backend.messages.lock().unwrap();
    assert_eq!(
        messages.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        [0, 0, 1, 2, 2]
    );
}

async fn run_review(repo: &Repo, backend: &ScriptBackend, budget: u64) -> LeadOutcome {
    let mut caps = limits();
    caps.hunk_budget_tokens = budget;
    run_lanes(
        backend,
        LaneRequest {
            tasks: vec![Task::Review {
                review: "uncommitted".into(),
                files: None,
                root: None,
            }],
            caller_directory: repo.path().into(),
            today: "2026-10-25".into(),
        },
        caps,
    )
    .await
}

#[tokio::test]
async fn exhausted_groups_keep_coverage_and_only_a_reviewed_group_makes_an_answer() {
    for any_reviewed in [false, true] {
        let repo = Repo::new();
        repo.write("a.rs", "// A.\n");
        repo.write("b.rs", "// B.\n");
        let mut plans = if any_reviewed {
            vec![vec![clear()]]
        } else {
            vec![vec![failed()]; 3]
        };
        plans.extend(vec![vec![failed()]; 3]);
        let backend = ScriptBackend::new(plans);
        let outcome = run_review(&repo, &backend, 10).await;
        assert_eq!(
            matches!(outcome, LeadOutcome::Completed { .. }),
            any_reviewed
        );
        assert_eq!(
            matches!(outcome, LeadOutcome::Partial { .. }),
            !any_reviewed
        );
        assert_eq!(
            outcome.report().status(),
            if any_reviewed { "answered" } else { "failed" }
        );
        assert_eq!(outcome.report().lanes[0].answered, any_reviewed);
        // A review that checked no file is a refusal; one that checked a file
        // stays an answer that lists the failure on the unfinished file.
        if any_reviewed {
            assert!(outcome
                .text()
                .contains("Not finished: b.rs: failed: every model attempt failed"));
        } else {
            assert!(outcome
                .text()
                .contains("Refused (review_routes_exhausted): "));
            assert!(outcome.text().contains("Files not checked: a.rs, b.rs."));
        }
        assert!(outcome
            .text()
            .contains("provider_size_refusal: route failed"));
        assert!(!outcome.text().contains("Failed (routes_exhausted)"));
        assert_eq!(outcome.text().contains("No findings."), any_reviewed);
        assert_eq!(
            backend.opened.lock().unwrap().len(),
            if any_reviewed { 4 } else { 6 }
        );
    }
}

#[tokio::test]
async fn exhausted_review_group_names_the_last_no_output() {
    let repo = Repo::new();
    repo.write("a.rs", "// A.\n");
    repo.write("b.rs", "// B.\n");
    let message = "provider opencode-go: the model call finished without assistant text";
    let backend = ScriptBackend::new(vec![
        vec![clear()],
        vec![failed()],
        vec![Err(StageError {
            detail: None,
            code: "no_output".into(),
            message: message.into(),
            transient: None,
        })],
    ]);
    let mut caps = limits();
    caps.hunk_budget_tokens = 10;

    let result = review(&repo, &backend, "uncommitted", &[], caps).await;

    assert!(result.answered, "{}", result.text);
    let failure = format!("no_output: {message}");
    assert!(
        result
            .text
            .lines()
            .any(|line| line.starts_with("Not finished: b.rs:")
                && line.contains(&failure)
                && line.contains("retry the review later")),
        "{}",
        result.text
    );
    assert!(!result.text.contains("provider_size_refusal"));
    assert!(!result.text.contains("no model could take"));
    assert!(matches!(
        &result.report.coverage[1].state,
        CoverageState::Incomplete(Incomplete::RoutesExhausted(RouteExhaustion {
            retry_at_ms: None,
            last_attempt_failure: Some(last_failure),
            routing_reason: None,
        })) if last_failure == &failure
    ));
}

/// A reviewer that cites a reviewed file with an extra leading folder still gets
/// its remark checked against that file; a path that is no reviewed file's
/// suffix stays unverified.
#[tokio::test]
async fn a_flag_citing_a_reviewed_file_under_a_longer_path_is_verified_on_that_file() {
    let repo = Repo::new();
    repo.write(
        "src/panes/search_page.rs",
        "// Whether the window may ask.\nfn a() {}\n",
    );
    repo.write("b.rs", "// Beta.\nfn b() {}\n");
    let reply = serde_json::json!({"flags": [
        {"path":"crates/core/src/panes/search_page.rs","line":1,"quote":"Whether the window may ask.","reason":"Prefixed"},
        {"path":"other/search_page2.rs","line":1,"quote":"Whether the window may ask.","reason":"Not a suffix"}
    ]});
    let backend = ScriptBackend::new(vec![vec![Ok(reply.to_string())]]);
    let result = review(&repo, &backend, "uncommitted", &[], limits()).await;
    assert_eq!(result.report.flags.len(), 1, "{}", result.text);
    assert_eq!(result.report.flags[0].path, "src/panes/search_page.rs");
    assert_eq!(result.report.unverified_flags.len(), 1);
    assert_eq!(
        result.report.unverified_flags[0].path,
        "other/search_page2.rs"
    );
}

#[tokio::test]
async fn review_moves_a_flag_to_the_unique_changed_comment_in_another_file() {
    let repo = Repo::new();
    repo.write(
        "crates/core/src/magic_context/place.rs",
        "// A different comment.\n",
    );
    repo.write(
        "src/magic_context/place.rs",
        "fn place() {}\n// There are several groups.\n// Receipts can reorder the groups while the menu is open. Do not lose the selection.\n",
    );
    let reply = serde_json::json!({"flags": [{
        "path": "crates/core/src/magic_context/place.rs",
        "line": 1,
        "quote": "Receipts can reorder the groups while the menu is open. Do not",
        "reason": "Split the sentence"
    }]});
    let backend = ScriptBackend::new(vec![vec![Ok(reply.to_string())]]);

    let result = review(&repo, &backend, "uncommitted", &[], limits()).await;

    assert_eq!(result.report.flags.len(), 1, "{}", result.text);
    assert_eq!(result.report.flags[0].path, "src/magic_context/place.rs");
    assert_eq!(result.report.flags[0].line, 3);
    assert!(result.report.unverified_flags.is_empty(), "{}", result.text);
    assert!(result.text.contains("- src/magic_context/place.rs:3: "));
}

#[tokio::test]
async fn review_moves_a_flag_cited_under_other_leading_folders_to_the_same_file() {
    let repo = Repo::new();
    repo.write("src/source/other.rs", "// Unrelated.\n");
    repo.write(
        "src/source/catalog_reads.rs",
        "fn read() {}\n// Catalog reads keep the installed order.\nfn more() {}\n",
    );
    let reply = serde_json::json!({"flags": [{
        "path": "crates/source/catalog_reads.rs",
        "line": 777,
        "quote": "Catalog reads keep the installed order.",
        "reason": "Say which order"
    }]});
    let backend = ScriptBackend::new(vec![vec![Ok(reply.to_string())]]);

    let result = review(&repo, &backend, "uncommitted", &[], limits()).await;

    assert_eq!(result.report.flags.len(), 1, "{}", result.text);
    assert_eq!(result.report.flags[0].path, "src/source/catalog_reads.rs");
    assert_eq!(result.report.flags[0].line, 2);
    assert!(result.report.unverified_flags.is_empty(), "{}", result.text);
}

#[tokio::test]
async fn review_moves_a_flag_cited_without_a_middle_folder_to_the_same_file() {
    let repo = Repo::new();
    repo.write("src/wire/consent/other.rs", "// Unrelated.\n");
    repo.write("src/wire/consent/observation/mod.rs", "// Observations.\n");
    repo.write(
        "src/wire/consent/observation/timeline.rs",
        "fn read() {}\n// A lost write can finish late.\nfn more() {}\n",
    );
    let reply = serde_json::json!({"flags": [{
        "path": "src/wire/consent/timeline.rs",
        "line": 5,
        "quote": "A lost write can finish late.",
        "reason": "Say when"
    }]});
    let backend = ScriptBackend::new(vec![vec![Ok(reply.to_string())]]);

    let result = review(&repo, &backend, "uncommitted", &[], limits()).await;

    assert_eq!(result.report.flags.len(), 1, "{}", result.text);
    assert_eq!(
        result.report.flags[0].path,
        "src/wire/consent/observation/timeline.rs"
    );
    assert_eq!(result.report.flags[0].line, 2);
    assert!(result.report.unverified_flags.is_empty(), "{}", result.text);
}

#[tokio::test]
async fn review_leaves_ambiguous_and_inexact_quotes_unverified() {
    let repo = Repo::new();
    repo.write("a.rs", "// Original anchor.\n");
    repo.write(
        "b.rs",
        "// Shared phrase.\n// Repeated phrase.\n// Repeated phrase.\n// First line.\n// Actual second line.\n",
    );
    repo.write("c.rs", "// Shared phrase.\n");
    let flags = [
        "Shared phrase.",
        "Repeated phrase.",
        "First line.\n// Different second line.",
    ]
    .map(|quote| serde_json::json!({"path":"a.rs","line":1,"quote":quote,"reason":"Ambiguous or stale"}));
    let reply = serde_json::json!({"flags": flags});
    let backend = ScriptBackend::new(vec![vec![Ok(reply.to_string())]]);

    let result = review(&repo, &backend, "uncommitted", &[], limits()).await;

    assert!(result.report.flags.is_empty(), "{}", result.text);
    assert_eq!(result.report.dropped_flags, flags.len());
    assert_eq!(result.report.unverified_flags.len(), flags.len());
    assert!(result
        .report
        .unverified_flags
        .iter()
        .all(|flag| flag.path == "a.rs" && flag.line == 1));
}

#[tokio::test]
async fn flags_with_shared_target_ids_stay_on_their_file_and_bad_anchors_are_dropped() {
    let repo = Repo::new();
    repo.write("a.rs", "// Alpha.\nfn a() {}\n");
    repo.write("b.rs", "// Beta.\nfn b() {}\n");
    let capture = captured(&repo);
    assert_eq!(
        capture.files[0].review_targets(0)[0].id,
        capture.files[1].review_targets(0)[0].id
    );
    let reply = serde_json::json!({"flags": [
        {"path":"b.rs","line":1,"quote":"Beta.","reason":"B"},
        {"path":"a.rs","line":1,"quote":"Alpha.","reason":"A"},
        {"path":"b.rs","line":1,"quote":"Alpha.","reason":"Wrong file"},
        {"path":"a.rs","line":2,"quote":"fn a() {}","reason":"Context only"},
        {"path":"missing.rs","line":1,"quote":"Alpha.","reason":"Outside group"}
    ]});
    let backend = ScriptBackend::new(vec![vec![Ok(reply.to_string())]]);
    let result = review(&repo, &backend, "uncommitted", &[], limits()).await;
    assert_eq!(result.report.dropped_flags, 2);
    assert_eq!(result.report.flags.len(), 3);
    assert_eq!(result.report.flags[2].path, "a.rs");
    assert_eq!(result.report.flags[2].reason, "Wrong file");
    assert_eq!(result.report.unverified_flags.len(), 2);
    assert!(result.text.contains("Unverified flags (the reviewer's quote doesn't match the changed comment text, so check the location yourself):\n- a.rs:2: \"fn a() {}\" - Context only\n- missing.rs:1: \"Alpha.\" - Outside group"));
    assert!(
        result.text.find("- a.rs:1: \"Alpha.\"").unwrap()
            < result.text.find("- b.rs:1: \"Beta.\"").unwrap()
    );
}

#[tokio::test]
async fn multi_group_notes_and_coverage_merge_in_capture_order_and_foreign_flags_are_dropped() {
    let repo = Repo::new();
    repo.write("a.rs", "// A.\n");
    repo.write("b.rs", "// B.\n");
    let backend = ScriptBackend::new(vec![
        vec![Ok(r#"{"flags":[{"path":"b.rs","line":1,"quote":"B.","reason":"Not in this group"}],"notes":["First group"]}"#.into())],
        vec![Ok(r#"{"flags":[],"notes":["Second group"]}"#.into())],
    ]);
    let outcome = run_review(&repo, &backend, 10).await;
    let report = &outcome.report().lanes[0].report;
    assert_eq!(
        report
            .coverage
            .iter()
            .map(|entry| entry.path.as_str())
            .collect::<Vec<_>>(),
        ["a.rs", "b.rs"]
    );
    assert!(report
        .coverage
        .iter()
        .all(|entry| entry.state == CoverageState::Reviewed));
    assert_eq!(report.notes, ["First group", "Second group"]);
    assert!(!outcome.text().contains("First group"));
    assert!(!outcome.text().contains("Second group"));
    assert_eq!(outcome.report().lanes[0].report.dropped_flags, 1);
    assert_eq!(report.unverified_flags[0].reason, "Not in this group");
}

#[tokio::test]
async fn review_does_not_move_a_flag_to_a_file_in_another_group() {
    let repo = Repo::new();
    repo.write("a.rs", "// A.\n");
    repo.write("b.rs", "// B.\n");
    let reply = serde_json::json!({"flags": [
        {"path":"a.rs","line":1,"quote":"B.","reason":"Not shown to this reviewer"}
    ]});
    let backend = ScriptBackend::new(vec![vec![Ok(reply.to_string())], vec![clear()]]);
    let outcome = run_review(&repo, &backend, 10).await;
    let report = &outcome.report().lanes[0].report;

    assert_eq!(report.groups, [["a.rs"], ["b.rs"]]);
    assert!(report.flags.is_empty(), "{}", outcome.text());
    assert_eq!(report.unverified_flags.len(), 1);
    assert_eq!(report.unverified_flags[0].path, "a.rs");
}

#[tokio::test]
async fn single_commit_shows_anchored_and_unverified_flags_in_separate_blocks() {
    let repo = Repo::new();
    repo.write("a.rs", "// Alpha.\nfn a() {}\n");
    repo.git(&["add", "."]);
    repo.git(&["commit", "-qm", "add comment"]);
    let reply = serde_json::json!({"flags": [
        {"path":"a.rs","line":1,"quote":"Alpha.","reason":"Anchored reason"},
        {"path":"a.rs","line":1,"quote":"Stale quote.","reason":"Unverified reason","suggestion":"Replacement prose."}
    ]});
    let backend = ScriptBackend::new(vec![vec![Ok(reply.to_string())]]);
    let result = review(&repo, &backend, "HEAD", &[], limits()).await;
    assert_eq!(result.report.flags.len(), 1);
    assert_eq!(result.report.dropped_flags, 1);
    assert_eq!(
        result.report.unverified_flags,
        [Flag {
            path: "a.rs".into(),
            line: 1,
            quote: "Stale quote.".into(),
            reason: "Unverified reason".into(),
            suggestion: "Replacement prose.".into(),
        }]
    );
    assert!(result.text.ends_with("flags (1):\n- a.rs:1: \"Alpha.\" - Anchored reason\nUnverified flags (the reviewer's quote doesn't match the changed comment text, so check the location yourself):\n- a.rs:1: \"Stale quote.\" - Unverified reason Suggestion: Replacement prose."));
    assert!(!result.text.contains("dropped flags:"));
}

#[tokio::test]
async fn only_unverified_flags_are_not_clean_and_long_quotes_are_shortened() {
    let repo = Repo::new();
    repo.write("a.rs", "// Alpha.\n");
    let quote = "é".repeat(161);
    let reply = serde_json::json!({"flags": [
        {"path":"a.rs","line":1,"quote":quote,"reason":"Check this wording"}
    ]});
    let backend = ScriptBackend::new(vec![vec![Ok(reply.to_string())]]);
    let result = review(&repo, &backend, "uncommitted", &[], limits()).await;
    assert!(result.report.flags.is_empty());
    assert_eq!(result.report.unverified_flags[0].quote, quote);
    assert!(result.text.contains(&format!(
        "- a.rs:1: \"{}…\" - Check this wording",
        "é".repeat(160)
    )));
    assert!(!result.text.contains(&quote));
    assert!(!result.text.contains("nothing flagged"));
    assert!(!result.text.contains("No findings"));
    assert!(!result.text.contains("Suggestion:"));
}

#[tokio::test]
async fn range_lists_a_commit_with_only_unverified_flags_as_flagged() {
    let repo = Repo::new();
    let start = repo.git(&["rev-parse", "HEAD"]);
    repo.write("a.rs", "// Alpha.\n");
    repo.git(&["add", "."]);
    repo.git(&["commit", "-qm", "alpha"]);
    let clean = repo.git(&["rev-parse", "HEAD"]);
    repo.write("b.rs", "// Beta.\n");
    repo.git(&["add", "."]);
    repo.git(&["commit", "-qm", "beta"]);
    let flagged = repo.git(&["rev-parse", "HEAD"]);
    let backend = ScriptBackend::new(vec![
        vec![clear()],
        vec![Ok(serde_json::json!({"flags": [
            {"path":"b.rs","line":1,"quote":"Stale Beta.","reason":"Check Beta"}
        ]})
        .to_string())],
    ]);
    let result = review(&repo, &backend, &format!("{start}..HEAD"), &[], limits()).await;
    assert_eq!(result.report.unverified_flags.len(), 1);
    assert!(result.text.contains(&format!("Flagged in commit {}:\nUnverified flags (the reviewer's quote doesn't match the changed comment text, so check the location yourself):\n- b.rs:1: \"Stale Beta.\" - Check Beta", &flagged[..9])));
    let clean_line = result
        .text
        .lines()
        .find(|line| line.starts_with("Reviewed, nothing flagged:"))
        .unwrap();
    assert_eq!(
        clean_line,
        format!("Reviewed, nothing flagged: {}", &clean[..9])
    );
    assert!(!result.text.contains("No findings"));
}

fn unverified_reply(path: &str, count: usize) -> Turn {
    let flags = (0..count)
        .map(|i| {
            serde_json::json!({
                "path":path,"line":1,"quote":format!("Missing {i}."),"reason":"Check wording"
            })
        })
        .collect::<Vec<_>>();
    Ok(serde_json::json!({"flags":flags}).to_string())
}

#[tokio::test]
async fn unverified_flags_keep_twenty_payloads_and_count_the_rest() {
    let repo = Repo::new();
    repo.write("a.rs", "// Alpha.\n");
    let backend = ScriptBackend::new(vec![vec![unverified_reply("a.rs", 23)]]);
    let result = review(&repo, &backend, "uncommitted", &[], limits()).await;
    assert_eq!(result.report.dropped_flags, 23);
    assert_eq!(result.report.unverified_flags.len(), 20);
    assert_eq!(result.report.unverified_flags[19].quote, "Missing 19.");
    assert_eq!(
        result
            .text
            .lines()
            .filter(|line| line.starts_with("- a.rs:"))
            .count(),
        20
    );
    assert!(!result.text.contains("Missing 20."));
    assert!(result
        .text
        .ends_with("… and 3 more unverified flags not shown."));
    assert!(!result.text.contains("nothing flagged"));
    assert!(!result.text.contains("No findings"));
}

#[tokio::test]
async fn unverified_flag_cap_is_shared_by_range_commits() {
    let repo = Repo::new();
    let start = repo.git(&["rev-parse", "HEAD"]);
    for path in ["a.rs", "b.rs"] {
        repo.write(path, "// Comment.\n");
        repo.git(&["add", "."]);
        repo.git(&["commit", "-qm", path]);
    }
    let backend = ScriptBackend::new(vec![
        vec![unverified_reply("a.rs", 12)],
        vec![unverified_reply("b.rs", 12)],
    ]);
    let result = review(&repo, &backend, &format!("{start}..HEAD"), &[], limits()).await;
    assert_eq!(result.report.dropped_flags, 24);
    assert_eq!(result.report.unverified_flags.len(), 20);
    assert_eq!(
        result
            .text
            .lines()
            .filter(|line| line.starts_with("- a.rs:"))
            .count(),
        12
    );
    assert_eq!(
        result
            .text
            .lines()
            .filter(|line| line.starts_with("- b.rs:"))
            .count(),
        8
    );
    assert!(result
        .text
        .ends_with("… and 4 more unverified flags not shown."));
    assert!(!result.text.contains("nothing flagged"));
    assert!(!result.text.contains("No findings"));
}

#[tokio::test(start_paused = true)]
async fn review_keeps_its_completed_group_while_another_group_runs_past_thirty_minutes() {
    let repo = Repo::new();
    repo.write("a.rs", "// A.\n");
    repo.write("b.rs", "// B.\n");
    let backend = ScriptBackend::new(vec![vec![clear()], vec![]]);
    let outcome = run_review(&repo, &backend, 10).await;
    assert!(matches!(outcome, LeadOutcome::Completed { .. }));
    assert!(outcome.report().lanes[0].answered);
    assert_eq!(outcome.report().status(), "answered");
    assert!(outcome.report().lanes[0]
        .report
        .coverage
        .iter()
        .all(|entry| entry.state == CoverageState::Reviewed));
}

fn partly_reviewed(reply: serde_json::Value, files: usize) -> ScriptBackend {
    let mut plans = vec![vec![Ok(reply.to_string())]];
    plans.extend((0..files * 3).map(|_| vec![Ok("not JSON".into()), Ok("also not JSON".into())]));
    ScriptBackend::new(plans)
}

#[tokio::test]
async fn partial_review_keeps_findings_and_unverified_flags_before_a_bounded_path_sample() {
    for named in [false, true] {
        let repo = Repo::new();
        repo.write("z-tracked.rs", "// Before.\n");
        repo.git(&["add", "."]);
        repo.git(&["commit", "-qm", "tracked baseline"]);
        repo.write("z-tracked.rs", "// After.\n");
        for index in 0..40 {
            repo.write(&format!("red-scratch/{index:03}.rs"), "// Scratch.\n");
        }
        let reply = serde_json::json!({"flags": [
            {"path":"z-tracked.rs","line":1,"quote":"After.","reason":"Anchored finding"},
            {"path":"z-tracked.rs","line":1,"quote":"Wrong.","reason":"Unverified finding"}
        ]});
        let backend = partly_reviewed(reply, 40);
        let mut caps = limits();
        caps.hunk_budget_tokens = 20;
        let outcome = run_lanes(
            &backend,
            LaneRequest {
                tasks: vec![Task::Review {
                    review: "uncommitted".into(),
                    files: named.then(|| vec!["z-tracked.rs".into(), "red-scratch/".into()]),
                    root: None,
                }],
                caller_directory: repo.path().into(),
                today: "2026-11-12".into(),
            },
            caps,
        )
        .await;
        let lane = &outcome.report().lanes[0];
        assert_eq!(lane.report.flags.len(), 1);
        assert_eq!(lane.report.unverified_flags.len(), 1);
        assert_eq!(
            lane.report
                .coverage
                .iter()
                .filter(|entry| {
                    matches!(
                        entry.state,
                        CoverageState::Incomplete(Incomplete::CheckFailed { .. })
                    )
                })
                .count(),
            40
        );
        let text = outcome.text();
        let flagged = text.find("flags (1):").unwrap();
        let unverified = text.find("Unverified flags (").unwrap();
        let unfinished = text
            .find("40 files were not finished. The first 5:")
            .unwrap();
        assert!(flagged < unverified && unverified < unfinished);
        assert!(text.contains("Anchored finding"));
        assert!(text.contains("Unverified finding"));
        let label = if named {
            "Not reviewed"
        } else {
            "Not finished"
        };
        assert_eq!(
            text.lines()
                .filter(|line| line.starts_with(&format!("{label}: red-scratch/")))
                .count(),
            5
        );
        for index in 0..5 {
            assert!(text.contains(&format!("{label}: red-scratch/{index:03}.rs:")));
        }
        assert!(!text.contains("red-scratch/005.rs"));
        assert!(!text.contains("red-scratch/039.rs"));
    }
}

#[tokio::test]
async fn partial_range_keeps_findings_before_compact_unfinished_commit_coverage() {
    let repo = Repo::new();
    repo.write("a-tracked.rs", "// Before.\n");
    repo.git(&["add", "."]);
    repo.git(&["commit", "-qm", "tracked baseline"]);
    let start = repo.git(&["rev-parse", "HEAD"]);
    repo.write("a-tracked.rs", "// After.\n");
    for index in 0..10 {
        repo.write(&format!("red-scratch/{index:03}.rs"), "// Scratch.\n");
    }
    repo.git(&["add", "."]);
    repo.git(&["commit", "-qm", "comments"]);
    repo.write("seed.rs", "fn seed() { let _value = 1; }\n");
    repo.git(&["add", "."]);
    repo.git(&["commit", "-qm", "code only"]);
    let reply = serde_json::json!({"flags": [
        {"path":"a-tracked.rs","line":1,"quote":"After.","reason":"Anchored finding"},
        {"path":"a-tracked.rs","line":1,"quote":"Wrong.","reason":"Unverified finding"}
    ]});
    let backend = partly_reviewed(reply, 10);
    let mut caps = limits();
    caps.hunk_budget_tokens = 20;
    let outcome = run_lanes(
        &backend,
        LaneRequest {
            tasks: vec![Task::Review {
                review: format!("{start}..HEAD"),
                files: None,
                root: None,
            }],
            caller_directory: repo.path().into(),
            today: "2026-11-12".into(),
        },
        caps,
    )
    .await;
    let lane = &outcome.report().lanes[0];
    assert_eq!(lane.report.flags.len(), 1);
    assert_eq!(lane.report.unverified_flags.len(), 1);
    let text = outcome.text();
    assert!(text.find("Anchored finding").unwrap() < text.find("Unverified flags (").unwrap());
    assert!(text.find("Unverified finding").unwrap() < text.find("Not finished: commit").unwrap());
    assert!(text.contains("10 files were not finished. The first 5:"));
    assert_eq!(text.matches("red-scratch/").count(), 5);
    assert!(!text.contains("red-scratch/005.rs"));
}

#[tokio::test]
async fn a_large_file_with_a_small_retained_comment_hunk_is_reviewed() {
    let repo = Repo::new();
    let body = "const VALUE: &str = \"................................\";\n".repeat(30_000);
    repo.write("large.rs", &format!("// Before.\n{body}"));
    repo.git(&["add", "large.rs"]);
    repo.git(&["commit", "-qm", "large file"]);
    repo.write("large.rs", &format!("// After.\n{body}"));
    let backend = ScriptBackend::new(vec![vec![clear()]]);
    let mut caps = limits();
    caps.capture.per_file_bytes = 1024;
    let result = review(&repo, &backend, "uncommitted", &[], caps).await;
    assert!(result.answered);
    assert_eq!(result.report.coverage[0].state, CoverageState::Reviewed);
    let messages = backend.messages.lock().unwrap();
    assert_eq!(messages.len(), 1);
    assert!(messages[0].1.len() < 1024);
    assert!(messages[0].1.contains("0:1:0 lines 1-1: // After."));
}
