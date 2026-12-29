use super::*;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

struct Script {
    replies: Mutex<VecDeque<Result<String, StageError>>>,
    messages: Mutex<Vec<String>>,
    sessions: AtomicUsize,
    reads: Vec<SourceRead>,
}

struct ScriptSession {
    script: Arc<Script>,
    progress: SessionProgress,
}

#[async_trait]
impl LaneSession for ScriptSession {
    async fn send(&mut self, message: String) -> Result<String, StageError> {
        self.script.messages.lock().unwrap().push(message);
        // Each scripted turn represents two transcript tool calls and 126 seconds.
        tokio::time::advance(Duration::from_secs(126)).await;
        self.progress.tool_calls = Some(self.progress.tool_calls.unwrap_or(0) + 2);
        let reply = self
            .script
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected extra turn");
        self.progress.last_text = reply.as_ref().ok().cloned();
        self.progress.ending = Some(match &reply {
            Err(error) if error.code == "max_steps" => "the turn reached its step limit",
            Err(_) => "it wrote no reply",
            Ok(text) if text.trim().is_empty() => "it wrote no reply",
            Ok(_) => "the model stopped without calling submit",
        });
        reply
    }

    fn progress(&self) -> SessionProgress {
        self.progress.clone()
    }
}

#[async_trait]
impl LaneBackend for Arc<Script> {
    async fn select_route(&self, _: Slot, _: Vec<String>) -> Result<RouteChoice, String> {
        Ok(RouteChoice {
            spend: Default::default(),
            decision_expires_at_ms: None,
            runner: None,
            account_route: None,
            service_tier: None,
            model: ResearchModel {
                provider: "fixture".into(),
                model: "research".into(),
                variant: None,
            },
            family: None,
            decision_id: None,
        })
    }

    async fn open_session(&self, _: SessionSpec) -> Result<Box<dyn LaneSession>, StageError> {
        self.sessions.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(ScriptSession {
            script: self.clone(),
            progress: SessionProgress::default(),
        }))
    }

    async fn reads(&self, _: usize) -> Vec<SourceRead> {
        self.reads.clone()
    }

    async fn run_task(&self, context: TaskContext) -> TaskResult {
        execute_task(self, context).await
    }
}

async fn scripted(
    task: Task,
    replies: Vec<Result<String, StageError>>,
) -> (TaskResult, Arc<Script>) {
    let repo = Repo::new();
    let script = Arc::new(Script {
        replies: Mutex::new(replies.into()),
        messages: Mutex::new(vec![]),
        sessions: AtomicUsize::new(0),
        reads: vec![],
    });
    let result = execute_task(
        &script,
        TaskContext {
            position: 1,
            task,
            binding: repo.path().into(),
            limits: limits(),
        },
    )
    .await;
    (result, script)
}

fn map_task() -> Task {
    Task::Map {
        map: "find seed".into(),
        root: None,
    }
}
fn explore_task() -> Task {
    Task::Explore {
        explore: "explain seed".into(),
        root: None,
    }
}
fn ended(code: &str) -> Result<String, StageError> {
    Err(StageError {
        detail: None,
        code: code.into(),
        message: "ended".into(),
        transient: None,
    })
}

fn assert_recovery(script: &Script, expected: &str) {
    assert_eq!(script.sessions.load(Ordering::SeqCst), 1);
    let messages = script.messages.lock().unwrap();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[1], expected);
}

const MAP_RECOVERY: &str =
    "Your turn ended without calling submit. Call submit now with the ranges you found so far.";
const EXPLORE_RECOVERY: &str =
    "Your turn ended without an answer. Write your answer to the task now, with citations.";
const SUBMIT: &str = r#"{"ranges":[{"path":"seed.rs","start_line":1,"end_line":1,"why":"entry"}]}"#;

#[tokio::test(start_paused = true)]
async fn map_plain_text_recovers_with_submit_in_the_same_session() {
    let (result, script) =
        scripted(map_task(), vec![Ok("found seed".into()), Ok(SUBMIT.into())]).await;
    assert!(result.answered, "{}", result.text);
    assert!(result.text.contains("seed.rs:1"), "{}", result.text);
    assert_recovery(&script, MAP_RECOVERY);
}

#[tokio::test(start_paused = true)]
async fn map_two_plain_replies_fail_with_full_progress_and_last_text() {
    let (result, script) = scripted(
        map_task(),
        vec![Ok("first".into()), Ok("found\nseed".into())],
    )
    .await;
    assert_eq!(result.text, "Failed (no_submit): The session ended without an accepted submit after 4m 12s and 4 tool calls (the model stopped without calling submit). Its last text: \"found seed\"");
    assert_recovery(&script, MAP_RECOVERY);
}

#[tokio::test(start_paused = true)]
async fn map_step_limit_gets_one_recovery_and_reports_the_last_step_limit() {
    let (result, script) = scripted(map_task(), vec![ended("max_steps"), ended("max_steps")]).await;
    assert_eq!(result.text, "Failed (no_submit): The session ended without an accepted submit after 4m 12s and 4 tool calls (the turn reached its step limit).");
    assert_recovery(&script, MAP_RECOVERY);
}

#[tokio::test(start_paused = true)]
async fn map_empty_reply_gets_one_recovery_without_a_last_text_suffix() {
    let (result, script) = scripted(map_task(), vec![ended("no_output"), ended("no_output")]).await;
    assert_eq!(result.text, "Failed (no_submit): The session ended without an accepted submit after 4m 12s and 4 tool calls (it wrote no reply).");
    assert_recovery(&script, MAP_RECOVERY);
}

#[tokio::test(start_paused = true)]
async fn explore_empty_answer_recovers_with_text() {
    let (result, script) = scripted(
        explore_task(),
        vec![ended("no_output"), Ok("No citations found.".into())],
    )
    .await;
    assert!(result.answered, "{}", result.text);
    assert!(
        result.text.contains("No citations found."),
        "{}",
        result.text
    );
    assert_recovery(&script, EXPLORE_RECOVERY);
}

#[tokio::test(start_paused = true)]
async fn explore_recovers_only_once_and_reports_both_turns() {
    let (result, script) =
        scripted(explore_task(), vec![Ok(String::new()), ended("no_output")]).await;
    assert_eq!(result.text, "Failed (no_submit): The session ended without an answer after 4m 12s and 4 tool calls (it wrote no reply).");
    assert_recovery(&script, EXPLORE_RECOVERY);
}

#[test]
fn last_text_is_bounded_by_characters_and_unknown_facts_are_omitted() {
    let progress = SessionProgress {
        last_text: Some("é".repeat(401)),
        ..Default::default()
    };
    let result = no_submit(tokio::time::Instant::now(), &progress, false);
    assert!(result
        .text
        .ends_with(&format!("Its last text: \"{}\"", "é".repeat(400))));
    assert!(!result.text.contains("tool calls"));
    assert!(!result.text.contains("(it wrote"));
}

#[tokio::test(start_paused = true)]
async fn map_failed_recovery_keeps_failure_above_budgeted_raw_tool_excerpts() {
    let repo = Repo::new();
    let read = serde_json::json!({"path":"seed.rs"});
    let search = serde_json::json!({"query":"hit"});
    let reads = crate::sidekick::lanes::reads::from_calls(
        repo.path(),
        [
            (
                "read",
                &read,
                "1: captured seed, not the current disk bytes",
            ),
            ("search", &search, "z.rs:4 [exact]\n    captured search hit"),
            ("search", &search, "z.rs:99 [exact]\n    excluded by budget"),
        ],
    );
    let script = Arc::new(Script {
        replies: Mutex::new(vec![ended("no_output"), ended("no_output")].into()),
        messages: Mutex::new(vec![]),
        sessions: AtomicUsize::new(0),
        reads,
    });
    let mut limits = limits();
    limits.map_inline_tokens = Some(35);
    let result = execute_task(
        &script,
        TaskContext {
            position: 1,
            task: map_task(),
            binding: repo.path().into(),
            limits,
        },
    )
    .await;
    assert!(!result.answered);
    let (failure, raw) = result.text.split_once("\n\n").unwrap();
    assert_eq!(failure, "Failed (no_submit): The session ended without an accepted submit after 4m 12s and 4 tool calls (it wrote no reply).");
    assert!(raw.starts_with("Raw reads, not a submitted answer:"));
    assert!(raw.contains("seed.rs:1-1\n1: captured seed, not the current disk bytes"));
    assert!(raw.contains("z.rs:4-4\n    captured search hit"));
    assert!(!raw.contains("excluded by budget"));
    assert!(!raw.contains("fn seed()"));
    assert!(raw.len().div_ceil(4) as u64 <= limits.map_inline_tokens.unwrap());
    assert_recovery(&script, MAP_RECOVERY);
}
