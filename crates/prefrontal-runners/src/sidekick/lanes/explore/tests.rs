use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use super::*;
use crate::sidekick::lanes::{
    execute_task, LaneBackend, LaneSession, LeadLimits, ResearchModel, RouteChoice, SessionSpec,
    Slot, SourceRead, StageError, Task, TaskContext, TaskResult,
};

fn scratch() -> prefrontal_core_store::ScratchDir {
    prefrontal_core_store::ScratchDir::new("sidekick-explore-submit")
}

fn read(path: &str, ranges: &[(usize, usize)], root: &std::path::Path) -> SourceRead {
    SourceRead {
        path: crate::sidekick::lanes::reads::key_path(root, std::path::Path::new(path)),
        ranges: ranges.to_vec(),
        revision: None,
        text: String::new(),
    }
}

#[tokio::test]
async fn citations_credit_lines_returned_by_every_read_tool_kind() {
    use crate::sidekick::lanes::reads;
    use serde_json::json;
    let hold = scratch();
    let root = hold.path();
    let calls = vec![
        (
            "read",
            json!({"path": root.join("read.rs"), "startLine": 10, "endLine": 12}),
            "10: one\n11: two\n12: three\n",
        ),
        (
            "zoom",
            json!({"batch": [{"target": "zoom.rs", "symbols": "thing"}, {"target": "batch.rs", "symbols": "b"}]}),
            "zoom.rs:20-21 [function thing]\n20: fn thing() {}\n21: // body\n\nbatch.rs:70-71 [function b]\n70: first\n71: second\n",
        ),
        (
            "outline",
            json!({"target": "outline.rs"}),
            "30: fn outlined() {}\n",
        ),
        (
            "grep",
            json!({"pattern": "expiry", "path": "grep.rs"}),
            "40: cookie\n41: expiry\n",
        ),
        (
            "search",
            json!({"pattern": "expiry"}),
            "search.rs:50 [lexical match]\n      let expiry = 1;\n",
        ),
        (
            "git_history",
            json!({"op": "show", "rev": "WORKTREE:history.rs"}),
            "60: past\n61: past\n",
        ),
        ("read_json", json!({"path":"data.json"}), "80: {}\n"),
        // Listings and outline ranges alone do not expose source lines.
        ("glob", json!({"pattern":"*.rs"}), "fabricated.rs\n"),
        ("outline", json!({"target":"unseen.rs"}), "unseen.rs\n  fn unseen() 1:90\n"),
    ];
    let messages: Vec<_> = calls
        .iter()
        .enumerate()
        .flat_map(|(index, (name, input, output))| {
            let id = format!("read-{index}");
            [
                json!({"ordinal":index * 2+1,"mid":format!("call-{index}"),"message":{"role":"assistant","content":[{"type":"tool_call","tool_call_id":id,"tool_name":name,"input":input}]}}),
                json!({"ordinal":index * 2 + 2,"mid":format!("result-{index}"),"message":{"role":"tool","content":[{"type":"tool_result","tool_call_id":id,"output":{"kind":"text","text":output}}]}}),
            ]
        })
        .collect();
    let page = crate::llm_runner_consumer::read_page_from_wire_value(
        json!({"history_version":1,"incarnation":"citation-record","lineage_state":{},"messages":messages}),
    )
    .unwrap();
    let reads = reads::from_transcript(root, &page);
    let answer = "a read.rs:10-12, b zoom.rs:20-21, c outline.rs:30, \
                    d grep.rs:40-41, e search.rs:50, f history.rs:60-61, g batch.rs:70-71, h data.json:80.";
    let failures = crate::sidekick::lanes::citations::check(answer, root, &reads);
    assert!(
        failures.is_empty(),
        "returned lines were lost: {failures:?}"
    );
    let state = Arc::new(ExploreState {
        // A spurious rejection would request an unscripted second response.
        replies: Mutex::new(VecDeque::from([Ok(submit(answer))])),
        reads_fixed: Mutex::new(HashMap::from([(1, reads.clone())])),
        ..Default::default()
    });
    let result = explore(
        &hold,
        &ExploreBackend {
            state: state.clone(),
        },
        1,
    )
    .await;
    assert_eq!(result.text, answer);
    assert!(result.report.citation_failures.is_empty());
    assert_eq!(state.sends.lock().unwrap().len(), 1);

    for fabricated in ["fabricated.rs:1", "grep.rs:42", "zoom.rs:22", "unseen.rs:5"] {
        let answer = format!("{answer} plus {fabricated}.");
        let state = Arc::new(ExploreState {
            replies: Mutex::new(VecDeque::from([Ok(submit(&answer)), Ok(submit(&answer))])),
            reads_fixed: Mutex::new(HashMap::from([(1, reads.clone())])),
            ..Default::default()
        });
        let result = explore(
            &hold,
            &ExploreBackend {
                state: state.clone(),
            },
            1,
        )
        .await;
        assert_eq!(result.report.citation_failures.len(), 2);
        for failures in &result.report.citation_failures {
            assert_eq!(failures.len(), 1);
            assert_eq!(failures[0].citation, fabricated);
        }
        assert_eq!(result.text, format!("{answer}\n\nCitation check: 1 citation points at lines this request did not read: {fabricated}."));
        assert_eq!(state.sends.lock().unwrap().len(), 2);
    }
}
#[test]
fn submit_decode_accepts_only_a_non_blank_answer() {
    assert_eq!(
        decode_submit(&serde_json::json!({"answer": "found at a.rs:1"})),
        Ok("found at a.rs:1".into())
    );
    for arguments in [
        serde_json::json!({}),
        serde_json::json!({"answer": ""}),
        serde_json::json!({"answer": "   "}),
        serde_json::json!({"answer": 1}),
        serde_json::json!({"answer": "x", "ranges": []}),
        serde_json::json!("answer"),
    ] {
        assert!(decode_submit(&arguments).is_err(), "{arguments}");
    }
}

#[test]
fn submit_declaration_names_submit_with_an_answer_schema() {
    let declaration = submit_tool_declaration();
    assert_eq!(declaration["name"], "submit");
    assert_eq!(
        declaration["input_schema"]["required"],
        serde_json::json!(["answer"])
    );
    assert!(declaration["input_schema"]["properties"]["answer"].is_object());
}

#[test]
fn first_submit_passes_clean_answers_and_returns_failures_otherwise() {
    let hold = scratch();
    let root: PathBuf = hold.path().to_path_buf();
    let reads = [read("a.rs", &[(1, 10)], &root)];
    match handle_first_submit(&root, &reads, "declared at a.rs:4") {
        FirstSubmit::Accepted { answer } => assert_eq!(answer, "declared at a.rs:4"),
        FirstSubmit::Rejected { .. } => panic!("a cited line that was read must pass"),
    }
    match handle_first_submit(&root, &reads, "declared at a.rs:40") {
        FirstSubmit::Accepted { .. } => panic!("an unread line must fail"),
        FirstSubmit::Rejected {
            feedback,
            failures,
            answer,
        } => {
            assert_eq!(answer, "declared at a.rs:40");
            assert_eq!(failures.len(), 1);
            assert!(feedback.contains("a.rs:40"), "{feedback}");
        }
    }
}

#[test]
fn second_submit_is_accepted_with_the_caller_note_for_remaining_failures() {
    let hold = scratch();
    let root: PathBuf = hold.path().to_path_buf();
    let reads = [read("a.rs", &[(1, 10)], &root)];
    let (answer, failures) = handle_second_submit(&root, &reads, "declared at a.rs:4");
    assert_eq!(answer, "declared at a.rs:4");
    assert!(failures.is_empty());
    let (answer, failures) = handle_second_submit(&root, &reads, "declared at a.rs:40");
    assert!(answer.starts_with("declared at a.rs:40\n\n"), "{answer}");
    assert!(answer.contains("Citation check:"), "{answer}");
    assert!(answer.contains("a.rs:40"), "{answer}");
    assert_eq!(failures.len(), 1);
}

#[derive(Default)]
struct ExploreState {
    replies: Mutex<VecDeque<Result<String, StageError>>>,
    reads_staged: Mutex<VecDeque<Vec<SourceRead>>>,
    reads_fixed: Mutex<HashMap<usize, Vec<SourceRead>>>,
    sessions_opened: AtomicUsize,
    sends: Mutex<Vec<String>>,
}

struct ExploreBackend {
    state: Arc<ExploreState>,
}

struct ExploreSession {
    state: Arc<ExploreState>,
}

#[async_trait]
impl LaneSession for ExploreSession {
    async fn send(&mut self, message: String) -> Result<String, StageError> {
        self.state.sends.lock().unwrap().push(message);
        self.state
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("scripted explore reply")
    }
}

#[async_trait]
impl LaneBackend for ExploreBackend {
    async fn select_route(&self, _: Slot, _: Vec<String>) -> Result<RouteChoice, String> {
        Ok(RouteChoice {
            runner: None,
            account_route: None,
            service_tier: None,
            model: ResearchModel {
                provider: "fixture".into(),
                model: "explore".into(),
                variant: None,
            },
            family: None,
            decision_id: None,
        })
    }
    async fn open_session(&self, _: SessionSpec) -> Result<Box<dyn LaneSession>, StageError> {
        self.state.sessions_opened.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(ExploreSession {
            state: self.state.clone(),
        }))
    }
    async fn reads(&self, task: usize) -> Vec<SourceRead> {
        if let Some(staged) = self.state.reads_staged.lock().unwrap().pop_front() {
            return staged;
        }
        self.state
            .reads_fixed
            .lock()
            .unwrap()
            .get(&task)
            .cloned()
            .unwrap_or_default()
    }
    async fn run_task(&self, context: TaskContext) -> TaskResult {
        execute_task(self, context).await
    }
}

fn limits() -> LeadLimits {
    LeadLimits {
        capture: crate::changed_text::CaptureLimits {
            per_file_bytes: 1024 * 1024,
            total_bytes: 8 * 1024 * 1024,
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

fn submit(answer: &str) -> String {
    serde_json::json!({"answer": answer}).to_string()
}

fn read_error(code: &str) -> Result<String, StageError> {
    Err(StageError {
        detail: None,
        code: code.into(),
        message: "the run ended".into(),
        transient: None,
    })
}

async fn explore(
    hold: &prefrontal_core_store::ScratchDir,
    backend: &ExploreBackend,
    position: usize,
) -> TaskResult {
    execute_task(
        backend,
        TaskContext {
            position,
            task: Task::Explore {
                explore: "what decides the expiry".into(),
                root: None,
            },
            binding: hold.path().to_path_buf(),
            limits: limits(),
        },
    )
    .await
}

fn answered_with_note(text: &str) -> String {
    format!(
        "{text}\n\nCitation check: 1 citation points at lines this request did not read: a.rs:40."
    )
}

#[tokio::test]
async fn accepted_submit_ends_the_run_without_a_new_session() {
    let hold = scratch();
    let state = Arc::new(ExploreState {
        replies: Mutex::new(VecDeque::from([Ok(submit("declared at a.rs:4"))])),
        reads_fixed: Mutex::new(HashMap::from([(
            1,
            vec![read("a.rs", &[(1, 10)], hold.path())],
        )])),
        ..Default::default()
    });
    let backend = ExploreBackend {
        state: state.clone(),
    };
    let result = explore(&hold, &backend, 1).await;
    assert!(result.answered);
    assert_eq!(result.text, "declared at a.rs:4");
    assert!(result.report.citation_failures.is_empty());
    assert_eq!(state.sessions_opened.load(Ordering::SeqCst), 1);
    assert_eq!(state.sends.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn corrected_submit_after_new_reads_ends_the_run_without_a_new_session() {
    // The second reads call models lines the task's program read through the
    // relay after the first rejection; they count for the same run.
    let hold = scratch();
    let state = Arc::new(ExploreState {
        replies: Mutex::new(VecDeque::from([
            Ok(submit("declared at a.rs:4")),
            Ok(submit("declared at a.rs:4")),
        ])),
        reads_staged: Mutex::new(VecDeque::from([
            Vec::new(),
            vec![read("a.rs", &[(1, 10)], hold.path())],
        ])),
        ..Default::default()
    });
    let backend = ExploreBackend {
        state: state.clone(),
    };
    let result = explore(&hold, &backend, 1).await;
    assert!(result.answered);
    assert_eq!(result.text, "declared at a.rs:4");
    assert_eq!(result.report.citation_failures.len(), 1);
    assert_eq!(state.sessions_opened.load(Ordering::SeqCst), 1);
    assert_eq!(state.sends.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn second_failing_submit_is_accepted_with_the_caller_note() {
    let hold = scratch();
    let state = Arc::new(ExploreState {
        replies: Mutex::new(VecDeque::from([
            Ok(submit("declared at a.rs:40")),
            Ok(submit("still at a.rs:40")),
        ])),
        ..Default::default()
    });
    let backend = ExploreBackend {
        state: state.clone(),
    };
    let result = explore(&hold, &backend, 1).await;
    assert!(result.answered);
    assert!(
        result.text.starts_with("still at a.rs:40\n\n"),
        "{}",
        result.text
    );
    assert!(result.text.contains("Citation check:"), "{}", result.text);
    assert_eq!(result.report.citation_failures.len(), 2);
    assert_eq!(state.sessions_opened.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn final_text_without_submit_is_checked_once_with_no_corrective_send() {
    let hold = scratch();
    let state = Arc::new(ExploreState {
        replies: Mutex::new(VecDeque::from([Ok("The expiry is set at a.rs:40.".into())])),
        ..Default::default()
    });
    let backend = ExploreBackend {
        state: state.clone(),
    };
    let result = explore(&hold, &backend, 1).await;
    assert!(result.answered);
    assert_eq!(
        result.text,
        "The expiry is set at a.rs:40.\n\nCitation check: 1 citation points at lines this request did not read: a.rs:40."
    );
    assert_eq!(result.report.citation_failures.len(), 1);
    assert_eq!(state.sends.lock().unwrap().len(), 1);
    assert_eq!(state.sessions_opened.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn rejected_submit_then_final_text_delivers_the_final_text() {
    let hold = scratch();
    let state = Arc::new(ExploreState {
        replies: Mutex::new(VecDeque::from([
            Ok(submit("declared at a.rs:40")),
            Ok("The expiry is set at b.rs:2.".into()),
        ])),
        ..Default::default()
    });
    let backend = ExploreBackend {
        state: state.clone(),
    };
    let result = explore(&hold, &backend, 1).await;
    assert!(result.answered);
    assert_eq!(
        result.text,
        "The expiry is set at b.rs:2.\n\nCitation check: 1 citation points at lines this request did not read: b.rs:2."
    );
    assert_eq!(state.sends.lock().unwrap().len(), 2);
    assert_eq!(state.sessions_opened.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn rejected_submit_then_silent_end_delivers_the_rejected_answer() {
    for tail in [
        Ok(String::new()),
        read_error("no_output"),
        read_error("max_steps"),
    ] {
        let hold = scratch();
        let state = Arc::new(ExploreState {
            replies: Mutex::new(VecDeque::from([
                Ok(submit("declared at a.rs:40")),
                tail.clone(),
            ])),
            ..Default::default()
        });
        let backend = ExploreBackend {
            state: state.clone(),
        };
        let result = explore(&hold, &backend, 1).await;
        assert!(result.answered, "{tail:?}");
        assert_eq!(
            result.text,
            answered_with_note("declared at a.rs:40"),
            "{tail:?}"
        );
        assert_eq!(state.sessions_opened.load(Ordering::SeqCst), 1, "{tail:?}");
    }
}

#[tokio::test]
async fn sibling_task_reads_do_not_satisfy_the_check() {
    // Only task 2 read the cited lines. Task 1's first submit must fail;
    // counting sibling reads would accept it and end the run after one send.
    let hold = scratch();
    let state = Arc::new(ExploreState {
        replies: Mutex::new(VecDeque::from([
            Ok(submit("declared at a.rs:4")),
            Ok(submit("declared at a.rs:4")),
        ])),
        reads_fixed: Mutex::new(HashMap::from([
            (1, Vec::new()),
            (2, vec![read("a.rs", &[(1, 10)], hold.path())]),
        ])),
        ..Default::default()
    });
    let backend = ExploreBackend {
        state: state.clone(),
    };
    let result = explore(&hold, &backend, 1).await;
    assert!(result.answered);
    assert!(
        result.text.starts_with("declared at a.rs:4\n\n"),
        "{}",
        result.text
    );
    assert!(result.text.contains("Citation check:"), "{}", result.text);
    assert_eq!(state.sends.lock().unwrap().len(), 2);
    assert_eq!(state.sessions_opened.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn run_ended_without_text_or_submit_is_no_submit() {
    let hold = scratch();
    let state = Arc::new(ExploreState {
        replies: Mutex::new(VecDeque::from([
            read_error("no_output"),
            read_error("no_output"),
        ])),
        ..Default::default()
    });
    let backend = ExploreBackend {
        state: state.clone(),
    };
    let result = explore(&hold, &backend, 1).await;
    assert!(!result.answered);
    assert_eq!(
        result.text,
        "Failed (no_submit): The session ended without an answer after 0m 0s."
    );
    assert_eq!(state.sessions_opened.load(Ordering::SeqCst), 1);
    assert_eq!(state.sends.lock().unwrap().len(), 2);
}
