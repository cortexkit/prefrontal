use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::json;
use tokio::sync::Barrier;

use super::*;
use crate::sidekick::lanes::*;

struct Backend {
    barrier: Option<Barrier>,
    started: AtomicUsize,
    stopped: Mutex<Vec<usize>>,
    bindings: Mutex<Vec<PathBuf>>,
    ready: bool,
    stall: Option<usize>,
}

impl Backend {
    fn new(count: usize) -> Self {
        Self {
            barrier: Some(Barrier::new(count)),
            started: AtomicUsize::new(0),
            stopped: Mutex::default(),
            bindings: Mutex::default(),
            ready: true,
            stall: None,
        }
    }
}

#[async_trait]
impl LaneBackend for Backend {
    async fn ready(&self) -> Result<(), String> {
        if self.ready {
            Ok(())
        } else {
            Err("runner unavailable".into())
        }
    }
    async fn select_route(&self, _: Slot, _: Vec<String>) -> Result<RouteChoice, String> {
        unreachable!()
    }
    async fn open_session(&self, _: SessionSpec) -> Result<Box<dyn LaneSession>, StageError> {
        unreachable!()
    }
    async fn reads(&self, _: usize) -> Vec<SourceRead> {
        Vec::new()
    }
    async fn run_task(&self, context: TaskContext) -> TaskResult {
        // Every task of one request sends through that request's gate.
        assert!(crate::sidekick::lanes::gate::current().is_some());
        self.started.fetch_add(1, Ordering::SeqCst);
        self.bindings.lock().unwrap().push(context.binding.clone());
        if let Some(barrier) = &self.barrier {
            barrier.wait().await;
        }
        if self.stall == Some(context.position) {
            tokio::time::sleep(Duration::from_secs(31 * 60)).await;
        }
        // Later task positions finish first, but the output must not follow them.
        tokio::time::sleep(Duration::from_millis((7 - context.position) as u64)).await;
        match context.task.text() {
            "refuse" => TaskResult::refused("review_target_unresolved", "missing target"),
            "fail" => TaskResult::failed("routes_exhausted", "no routes answered"),
            text => TaskResult::answered(text),
        }
    }
    fn stop_task(&self, position: usize) {
        self.stopped.lock().unwrap().push(position);
    }
}

fn limits() -> LeadLimits {
    LeadLimits {
        capture: crate::changed_text::CaptureLimits {
            per_file_bytes: 512 * 1024,
            total_bytes: 16 * 1024 * 1024,
        },
        pages: crate::changed_text::PageLimits {
            per_file_bytes: 32 * 1024,
            per_call_bytes: 64 * 1024,
        },
        hunk_budget_tokens: 60_000,
        max_groups: 4,
        map_inline_tokens: None,
    }
}

fn request(tasks: serde_json::Value, directory: &Path) -> LaneRequest {
    LaneRequest {
        tasks: serde_json::from_value(tasks).unwrap(),
        caller_directory: directory.into(),
        today: "2026-10-25".into(),
    }
}

#[tokio::test]
async fn map_and_explore_default_to_the_git_toplevel_even_when_prose_names_another_checkout() {
    let caller = crate::forwarding_provider::reader_tools::TestCheckout::new();
    let sibling = crate::forwarding_provider::reader_tools::TestCheckout::new();
    for root in [caller.path(), sibling.path()] {
        assert!(std::process::Command::new("git")
            .args(["init", "-q"])
            .current_dir(root)
            .status()
            .unwrap()
            .success());
    }
    std::fs::create_dir(caller.path().join("sub")).unwrap();
    let backend = Backend::new(2);
    let text = format!("Read {}", sibling.path().display());
    let outcome = run_lanes(
        &backend,
        request(
            json!([{"map": text}, {"explore": text}]),
            &caller.path().join("sub"),
        ),
        limits(),
    )
    .await;
    assert!(matches!(outcome, LeadOutcome::Completed { .. }));
    assert_eq!(
        *backend.bindings.lock().unwrap(),
        vec![caller.path().canonicalize().unwrap(); 2]
    );
}

#[tokio::test]
async fn one_to_six_tasks_cross_a_barrier_and_render_in_input_order() {
    let scratch = prefrontal_test_support::ScratchDir::new("sidekick-task-order");
    for count in 1..=6 {
        let backend = Backend::new(count);
        let tasks = (1..=count)
            .map(|n| json!({"map": format!("answer {n}")}))
            .collect::<Vec<_>>();
        let outcome = tokio::time::timeout(
            Duration::from_secs(3),
            run_lanes(&backend, request(json!(tasks), scratch.path()), limits()),
        )
        .await
        .expect("tasks must run concurrently to cross their barrier");
        assert!(matches!(outcome, LeadOutcome::Completed { .. }));
        let expected = (1..=count)
            .map(|n| format!("## {n}. map\n\nanswer {n}"))
            .collect::<Vec<_>>()
            .join("\n\n");
        assert_eq!(outcome.text(), expected);
        assert_eq!(outcome.report().status(), "answered");
        assert_eq!(backend.started.load(Ordering::SeqCst), count);
        assert!(backend.stopped.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn failures_fill_their_own_positions_without_becoming_tool_errors() {
    let scratch = prefrontal_test_support::ScratchDir::new("sidekick-task-failures");
    let backend = Backend::new(3);
    let outcome = run_lanes(
        &backend,
        request(
            json!([
                {"map": "map answer"}, {"review": "refuse"}, {"explore": "fail"}
            ]),
            scratch.path(),
        ),
        limits(),
    )
    .await;
    assert!(matches!(outcome, LeadOutcome::Partial { .. }));
    assert_eq!(outcome.text(), "## 1. map\n\nmap answer\n\n## 2. review\n\nRefused (review_target_unresolved): missing target\n\n## 3. explore\n\nFailed (routes_exhausted): no routes answered");
    assert_eq!(outcome.report().status(), "answered");
    let backend = Backend::new(2);
    let outcome = run_lanes(
        &backend,
        request(
            json!([{"review": "refuse"}, {"explore": "fail"}]),
            scratch.path(),
        ),
        limits(),
    )
    .await;
    assert!(matches!(outcome, LeadOutcome::Partial { .. }));
    assert_eq!(outcome.report().status(), "failed");
}

#[tokio::test]
async fn identical_lane_refusals_render_once_with_all_task_numbers() {
    let scratch = prefrontal_test_support::ScratchDir::new("sidekick-grouped-refusals");
    let backend = Backend::new(4);
    let outcome = run_lanes(
        &backend,
        request(
            json!([
                {"review": "refuse"},
                {"map": "x".repeat(32_000)},
                {"explore": "refuse"},
                {"map": "refuse"},
            ]),
            scratch.path(),
        ),
        limits(),
    )
    .await;
    assert!(matches!(outcome, LeadOutcome::Partial { .. }));
    for text in [
        outcome.text(),
        outcome.report().full_map_answer.as_deref().unwrap(),
    ] {
        let refusal = "Refused (review_target_unresolved): missing target";
        assert_eq!(text.matches(refusal).count(), 1);
        assert!(text.starts_with(&format!("Tasks 1, 3, 4: {refusal}\n\n## 2. map\n\n")));
    }
    assert_eq!(
        outcome.report().lanes.len(),
        4,
        "each task keeps its own report"
    );
}

#[tokio::test]
async fn whole_call_validation_precedes_every_task_even_when_the_last_is_bad() {
    let scratch = prefrontal_test_support::ScratchDir::new("sidekick-validation-order");
    let mut backend = Backend::new(2);
    backend.barrier = None;
    let outcome = run_lanes(
        &backend,
        request(json!([{"map": "valid"}, {"review": ""}]), scratch.path()),
        limits(),
    )
    .await;
    assert!(matches!(outcome, LeadOutcome::Error { .. }));
    assert!(outcome.text().starts_with("invalid_tasks: "));
    assert_eq!(
        backend.started.load(Ordering::SeqCst),
        0,
        "validation must finish before routes, captures or sessions can start"
    );
}

#[tokio::test]
async fn readiness_failure_is_a_setup_error_with_no_started_tasks() {
    let scratch = prefrontal_test_support::ScratchDir::new("sidekick-task-readiness");
    let mut backend = Backend::new(1);
    backend.ready = false;
    let outcome = run_lanes(
        &backend,
        request(json!([{"map": "x"}]), scratch.path()),
        limits(),
    )
    .await;
    assert!(matches!(outcome, LeadOutcome::Error { .. }));
    assert_eq!(outcome.text(), "runner unavailable");
    assert_eq!(outcome.report().status(), "failed");
    assert_eq!(backend.started.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn request_past_thirty_minutes_keeps_its_lanes_and_answers_in_order() {
    let checkout = crate::forwarding_provider::reader_tools::TestCheckout::new();
    let mut backend = Backend::new(2);
    backend.stall = Some(2);
    let call = request(
        json!([{"explore":"first answer"},{"explore":"slow answer"}]),
        checkout.path(),
    );
    let started = tokio::time::Instant::now();
    let outcome = run_lanes(&backend, call, limits()).await;
    assert!(started.elapsed() > Duration::from_secs(30 * 60));
    assert!(
        matches!(outcome, LeadOutcome::Completed { .. }),
        "{}",
        outcome.text()
    );
    assert_eq!(outcome.report().lanes[0].text, "first answer");
    assert_eq!(outcome.report().lanes[1].text, "slow answer");
    assert!(backend.stopped.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn dropping_a_request_stops_only_its_unfinished_lanes() {
    let checkout = crate::forwarding_provider::reader_tools::TestCheckout::new();
    let mut backend = Backend::new(2);
    backend.stall = Some(2);
    let call = request(
        json!([{"explore":"first answer"},{"explore":"slow answer"}]),
        checkout.path(),
    );
    assert!(
        tokio::time::timeout(Duration::from_secs(1), run_lanes(&backend, call, limits()))
            .await
            .is_err()
    );
    assert_eq!(*backend.stopped.lock().unwrap(), vec![2]);
}

#[tokio::test]
async fn section_boundaries_have_one_blank_line_even_when_answers_end_in_newlines() {
    let scratch = prefrontal_test_support::ScratchDir::new("sidekick-section-boundaries");
    let backend = Backend::new(2);
    let outcome = run_lanes(
        &backend,
        request(
            json!([{"map": "first\n\n"}, {"explore": "second\r\n"}]),
            scratch.path(),
        ),
        limits(),
    )
    .await;
    assert_eq!(
        outcome.text(),
        "## 1. map\n\nfirst\n\n## 2. explore\n\nsecond"
    );
}
