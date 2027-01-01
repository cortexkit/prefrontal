use super::*;
use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::{
    BrocaHandler, EventBroca, ScriptedBroca,
};
use crate::runtime_tests::runner::thalamus_send_awaits_drain as drain;

#[test]
fn session_retention_heads_preserve_sidekick_window_identity() {
    use crate::llm_runner_consumer::{decode_head_reply, parse_envelope};

    for (bytes, incarnation) in [
        (
            include_bytes!(
                "../../../test-vectors/broca-session-retention-1123/retention.assigned.head.json"
            )
            .as_slice(),
            "5bbffa07f075a89dd9c0f92af31d1d6e",
        ),
        (
            include_bytes!(
                "../../../test-vectors/broca-session-retention-1123/retention.starter.head.json"
            )
            .as_slice(),
            "e7d278c4012e5c91fb6c34d0fb81f60f",
        ),
        (
            include_bytes!(
                "../../../test-vectors/broca-session-retention-1123/retention.released.head.json"
            )
            .as_slice(),
            "6e42337391a9f2e85be752e10d6f1e0a",
        ),
    ] {
        let head = decode_head_reply(parse_envelope("session.head", bytes).unwrap()).unwrap();
        let mut window = SidekickReadWindow {
            first: Some(1),
            next: None,
            incarnation: Some(incarnation.into()),
            history_version: Some(1),
        };
        assert!(window.complete(Some(&head)), "{incarnation}");
        window.first = Some(2);
        assert!(!window.complete(Some(&head)), "a tail page is not complete");
        window.first = Some(1);
        window.history_version = Some(0);
        assert!(
            !window.complete(Some(&head)),
            "a stale head cannot prove completeness"
        );
    }
}

#[tokio::test]
async fn session_retention_deleted_head_cannot_complete_sidekick_window() {
    let refusal: Value = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/broca-session-retention-1123/retention.deleted.head.json"
    ))
    .unwrap();
    let runner = ScriptedBroca::new(Arc::new(move |_, request| {
        let refusal = refusal.clone();
        Box::pin(async move {
            assert_eq!(request, json!({"method":"session.head", "params":{}}));
            Err(refusal)
        })
    }));
    let head = runner
        .consumer()
        .session_head(Path::new("/synthetic"), "sidekick-retention-deleted")
        .await;
    assert!(crate::llm_runner_consumer::session_read_gone(
        head.as_ref().unwrap_err()
    ));
    let window = SidekickReadWindow {
        first: None,
        next: None,
        incarnation: Some("deleted".into()),
        history_version: Some(1),
    };
    assert!(!window.complete(head.ok().as_ref()));
}

#[tokio::test]
async fn broca_notice_keep_sidekick_does_not_count_a_notice_as_a_user_turn() {
    use crate::runtime_tests::runner::llm_runner_consumer_broca_notice_keep::captured_read_consumer;

    let core = captured_read_consumer(true);
    let root = std::path::Path::new("/work/repo");
    let page = core.read_page(root, "sample", None, 100).await.unwrap();
    let run = page.lineage_state.last_run_id.as_deref().unwrap();
    let sent_at = page.messages[1].created_at_ms.unwrap();
    assert!(!recoverable_turn_run(&page, run, sent_at));

    let mut snapshot = core.read_snapshot(root, "sample").await.unwrap();
    // A notice arriving after an answer must not start a new answer window.
    snapshot.messages.swap(1, 2);
    assert_eq!(turn_answer(&snapshot.messages).unwrap(), "answer");
}

#[tokio::test]
async fn broca_persistent_reasoning_sidekick_answer_uses_visible_text() {
    use crate::runtime_tests::runner::llm_runner_consumer_broca_persistent_reasoning::{
        root, API_DEADLINE, CHATGPT, SESSION,
    };

    for capture in [&API_DEADLINE, &CHATGPT] {
        let snapshot = capture
            .consumer()
            .read_snapshot(root(), SESSION)
            .await
            .unwrap();
        assert_eq!(turn_answer(&snapshot.messages).unwrap(), capture.answer);
        // A replay stopped at the tool step has no answer yet.
        assert_eq!(
            turn_answer(&snapshot.messages[..3]).unwrap_err().code,
            "max_steps"
        );
    }
}

#[test]
fn template_datetime_notice_is_not_a_persisted_request() {
    let sample: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/template-datetime-v1/session-read-opencode2.json"
    ))
    .unwrap();
    let mut page = crate::llm_runner_consumer::read_page_from_wire_value(sample).unwrap();
    page.lineage_state.last_run_id = Some("run".into());
    page.lineage_state.state = Some(LlmRunnerLineageRunState::Completed);
    assert!(page.messages[0].notice);
    let sent_at = page.messages[0].created_at_ms.unwrap();
    assert!(!recoverable_turn_run(&page, "run", sent_at));
    page.messages[0].notice = false;
    assert!(recoverable_turn_run(&page, "run", sent_at));
}

#[test]
fn template_datetime_notice_is_not_an_answer_turn_boundary() {
    let sample: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/template-datetime-v1/session-read-opencode2.json"
    ))
    .unwrap();
    let snapshot = crate::llm_runner_consumer::read_snapshot_from_wire_value(sample).unwrap();
    let notice = snapshot.messages[0].clone();
    assert!(notice.notice);
    let mut prompt = notice.clone();
    prompt.notice = false;
    let mut answer = prompt.clone();
    answer.role = "assistant".into();
    answer.parts = vec![CanonicalPart::Text {
        text: "answer".into(),
    }];
    assert_eq!(turn_answer(&[prompt, answer, notice]).unwrap(), "answer");
}

#[test]
fn broca_reply_tags_sidekick_answer_and_read_window() {
    use crate::llm_runner_consumer::broca_reply_tags_tests::{assistant_texts, body};

    for side in ["base", "fix"] {
        let head = body(side, "session-head");
        for mode in ["inline", "blocks", "media_refs", "descriptors"] {
            let raw = body(side, &format!("session-read-{mode}"));
            let page = crate::llm_runner_consumer::read_page_from_wire_value(raw.clone()).unwrap();
            let window = SidekickReadWindow::from_page(&page);
            assert!(window.complete(Some(&head)), "{side}/{mode}");
            let snapshot = crate::llm_runner_consumer::read_snapshot_from_wire_value(raw).unwrap();
            assert_eq!(
                turn_answer(&snapshot.messages).unwrap(),
                assistant_texts(side)[3]
            );
            assert_eq!(
                turn_answer(&snapshot.messages[..4]).unwrap_err().code,
                "max_steps"
            );
            let mut stale_head = head.clone();
            stale_head["history_version"] = json!(u64::from(side != "fix"));
            assert!(!window.complete(Some(&stale_head)));
        }
    }
}

#[path = "sidekick_turn_tests/broca_runaway_loop_tests.rs"]
mod broca_runaway_loop;

#[path = "sidekick_turn_tests/recovery_tests.rs"]
mod recovery;

#[path = "sidekick_turn_tests/restart_tests.rs"]
mod restart;

#[path = "sidekick_turn_tests/provider_retry.rs"]
mod provider_retry;

#[path = "sidekick_turn_tests/silent_run.rs"]
mod silent_run;

const COMPLETED: &str =
    include_str!("../tests/fixtures/sidekick-completed-run-status-0.3.251.json");

#[test]
fn host_parts_0846_pass_sidekick_turn_answers_and_submissions_exclude_host_parts() {
    use crate::runtime_tests::runner::llm_runner_consumer_host_parts_0846 as samples;

    for raw in [samples::page(4), samples::reasoning_page(4)] {
        let snapshot = crate::llm_runner_consumer::read_snapshot_from_wire_value(raw).unwrap();
        let answer = turn_answer(&snapshot.messages).unwrap();
        assert_eq!(answer, "The model's reply.");
        let directory = tempfile::Builder::new()
            .prefix("host-parts-sidekick-")
            .tempdir_in(prefrontal_test_support::scratch_root())
            .unwrap();
        let path = crate::sidekick_answers::save(directory.path(), None, "sk_host_parts", &answer)
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(directory.path().join(path)).unwrap(),
            answer
        );
    }
    for raw in [samples::page(5), samples::reasoning_page(5)] {
        let snapshot = crate::llm_runner_consumer::read_snapshot_from_wire_value(raw).unwrap();
        assert_eq!(
            turn_answer(&snapshot.messages).unwrap_err().code,
            "no_output"
        );
    }
    assert_eq!(
        turn_answer(&samples::snapshot(6).messages).unwrap(),
        "A replacement reply."
    );
    let input = json!({"answer":"submitted answer"});
    assert_eq!(
        crate::sidekick::lanes::explore::decode_submit(&input).unwrap(),
        "submitted answer"
    );
    let input = json!({"ranges":[{"path":"src/lib.rs","start_line":1,"end_line":2,"why":"submitted range"}]});
    let ranges = crate::sidekick::lanes::map::decode_submit(&input).unwrap();
    assert_eq!(ranges.len(), 1);
    assert_eq!(ranges[0].why, "submitted range");
}

#[test]
fn thalamus_server_marker_native_reads_deliver_the_sidekick_answer() {
    const ROOT: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/thalamus-reader-checks/server-marker-display-v1"
    );
    for name in ["opencode-v2-read.json", "pi-read.json"] {
        let bytes = std::fs::read(std::path::Path::new(ROOT).join(name)).unwrap();
        let entry: Value = serde_json::from_slice(&bytes).unwrap();
        let page = crate::llm_runner_consumer::read_page_from_wire_value(json!({
            "messages":[entry], "incarnation":"server-marker", "history_version":0
        }))
        .unwrap_or_else(|error| panic!("{name}: {error}"));
        let reads =
            crate::sidekick::lanes::reads::from_transcript(std::path::Path::new(ROOT), &page);
        assert!(reads.is_empty(), "{name}: no tool reads");
        let snapshot = prefrontal_base::llm_runner_consumer::read_snapshot_from_page(page);
        let answer =
            turn_answer(&snapshot.messages).unwrap_or_else(|error| panic!("{name}: {error:?}"));
        assert_eq!(answer, "Synthetic reply.", "{name}");
    }
}

#[derive(Clone)]
struct Replies {
    progress: bool,
    reader_root: Option<PathBuf>,
    send_error: Option<Value>,
    /// When set, `send_error` answers only this many sends; later sends go
    /// through.
    send_error_times: Option<Arc<std::sync::atomic::AtomicUsize>>,
    /// Sends resent after an admission refusal (their send id carries
    /// `-admission-`) get the default replies, with a review answer.
    admitted_resends: bool,
    send_reply: Option<Value>,
    restart: Option<Arc<restart::State>>,
    follow: Value,
    follow_after: Option<(tokio::time::Instant, Value)>,
    follow_error: Option<Value>,
    unrelated_run_event: bool,
    send_wait_deadline: Option<Arc<AtomicI64>>,
    thalamus_wait_on_send: Option<bool>,
    run_status: Value,
    run_status_after_first: Option<Value>,
    run_status_prefix: Vec<Value>,
    session_state: &'static str,
    page_error: bool,
    status_error: bool,
    hang: Option<&'static str>,
    foreign_run: bool,
    old_prompt: bool,
    live_lineage: bool,
    answer_after_status: bool,
    answer_after_no_output: Option<String>,
    assistant_content: Option<Value>,
}

impl Default for Replies {
    fn default() -> Self {
        Self {
            progress: false,
            reader_root: None,
            send_error: None,
            send_error_times: None,
            admitted_resends: false,
            send_reply: None,
            restart: None,
            // An additive field is harmless; an invalid known field makes the
            // receipt unreadable and used to strand the turn before run.status.
            follow: json!({"state":"pending", "submission_id": {"future":true}}),
            follow_after: None,
            follow_error: None,
            unrelated_run_event: false,
            send_wait_deadline: None,
            thalamus_wait_on_send: None,
            run_status: serde_json::from_str::<Value>(COMPLETED).unwrap()["result"].clone(),
            run_status_after_first: None,
            run_status_prefix: Vec::new(),
            session_state: "idle",
            page_error: false,
            status_error: false,
            hang: None,
            foreign_run: false,
            old_prompt: false,
            live_lineage: false,
            answer_after_status: false,
            answer_after_no_output: None,
            assistant_content: None,
        }
    }
}

struct Probe {
    session: Box<dyn LaneSession>,
    shared: Arc<Shared>,
    calls: Arc<Mutex<Vec<String>>>,
    frames: Arc<Mutex<Vec<Value>>>,
    thalamus_drain: Option<Arc<drain::DrainTransport>>,
    _cancel: tokio::sync::watch::Sender<bool>,
}

async fn probe(replies: Replies) -> Probe {
    probe_with_routing(replies, None).await
}

struct TurnRetryBackend {
    first: Mutex<Option<Box<dyn LaneSession>>>,
    replacement: Mutex<Option<Box<dyn LaneSession>>>,
    selections: Mutex<Vec<Vec<String>>>,
    settlements: Mutex<Vec<RouteSettlement>>,
    replacements: Mutex<Vec<(Slot, usize, Option<String>)>>,
    replacement_questions: Arc<Mutex<Vec<String>>>,
    different_runner_on_reselection: bool,
    no_alternate_route: bool,
}

impl TurnRetryBackend {
    fn new(first: Box<dyn LaneSession>) -> Self {
        Self {
            first: Mutex::new(Some(first)),
            replacement: Mutex::default(),
            selections: Mutex::default(),
            settlements: Mutex::default(),
            replacements: Mutex::default(),
            replacement_questions: Arc::default(),
            different_runner_on_reselection: false,
            no_alternate_route: false,
        }
    }
}

struct AnsweredTurn(Arc<Mutex<Vec<String>>>);

#[async_trait]
impl LaneSession for AnsweredTurn {
    async fn send(&mut self, question: String) -> Result<String, StageError> {
        self.0.lock().unwrap().push(question);
        Ok(r#"{"flags":[]}"#.into())
    }
}

#[async_trait]
impl LaneBackend for TurnRetryBackend {
    async fn select_route(&self, _: Slot, excluded: Vec<String>) -> Result<RouteChoice, String> {
        let model = if excluded.iter().any(|key| key == "openai/gpt-6-luna") {
            "gpt-6.1-sol"
        } else {
            "gpt-6-luna"
        };
        let mut selections = self.selections.lock().unwrap();
        if self.no_alternate_route && !excluded.is_empty() {
            selections.push(excluded);
            return Err("no alternate route".into());
        }
        let runner = (self.different_runner_on_reselection && !selections.is_empty()).then(|| {
            let mut runner = crate::routing_wire::RunnerModel::broca("openai", model, None);
            runner.module = Some("replacement-runner".into());
            runner
        });
        selections.push(excluded);
        Ok(RouteChoice {
            spend: Default::default(),
            decision_expires_at_ms: None,
            model: ResearchModel {
                provider: "openai".into(),
                model: model.into(),
                variant: None,
            },
            family: None,
            runner,
            account_route: None,
            service_tier: None,
            decision_id: None,
        })
    }

    async fn open_session(&self, spec: SessionSpec) -> Result<Box<dyn LaneSession>, StageError> {
        if let Some(first) = self.first.lock().unwrap().take() {
            return Ok(first);
        }
        self.replacements
            .lock()
            .unwrap()
            .push((spec.slot, spec.attempt, spec.route.decision_id));
        if let Some(replacement) = self.replacement.lock().unwrap().take() {
            return Ok(replacement);
        }
        Ok(Box::new(AnsweredTurn(self.replacement_questions.clone())))
    }

    fn settle_route(&self, _: &RouteChoice, settlement: RouteSettlement) {
        self.settlements.lock().unwrap().push(settlement);
    }

    async fn reads(&self, _: usize) -> Vec<SourceRead> {
        Vec::new()
    }

    async fn run_task(&self, _: TaskContext) -> TaskResult {
        unreachable!()
    }
}

async fn retry_failed_turn(
    status: Value,
) -> (TurnRetryBackend, crate::sidekick::lanes::TaskReport) {
    let probe = probe(Replies {
        follow: json!({"state":"active", "run_id":"retry-run"}),
        run_status: status,
        ..Replies::default()
    })
    .await;
    let (backend, report) = run_turn_through_route_plan(probe).await;
    assert_eq!(report.sessions_opened, 2);
    assert_eq!(report.failures.len(), 1);
    (backend, report)
}

async fn run_turn_through_route_plan(
    probe: Probe,
) -> (TurnRetryBackend, crate::sidekick::lanes::TaskReport) {
    let backend = TurnRetryBackend::new(probe.session);
    let (result, report) = run_probe_turn(&backend, &probe.shared).await;
    assert_eq!(result.unwrap(), r#"{"flags":[]}"#);
    (backend, report)
}

async fn run_probe_turn(
    backend: &TurnRetryBackend,
    shared: &Shared,
) -> (
    Result<String, StageError>,
    crate::sidekick::lanes::TaskReport,
) {
    let context = TaskContext {
        position: 1,
        task: crate::sidekick::lanes::Task::Review {
            review: "staged".into(),
            root: None,
            files: None,
        },
        binding: shared.manager.core_ctx.project_root.clone(),
        limits: LEAD_LIMITS,
    };
    let mut report = crate::sidekick::lanes::TaskReport::default();
    let result = crate::sidekick::lanes::run_session(
        backend,
        &context,
        Some(1),
        "Sample review request".into(),
        &mut report,
    )
    .await;
    (result, report)
}

fn account_pause_replies(after_first: Option<Value>) -> Replies {
    let body: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/broca-capacity-refusal-1125b/continuation-paused.run.status.json"
    ))
    .unwrap();
    let mut paused = body["result"].clone();
    let now = now_ms();
    let since = paused["awaits"]["since_ms"].as_i64().unwrap();
    let reset = paused["awaits"]["next_ms"].as_i64().unwrap();
    let wake = now + reset - since;
    paused["awaits"]["since_ms"] = json!(now);
    paused["awaits"]["next_ms"] = json!(wake);
    paused["resume_not_before_ms"] = json!(wake);
    Replies {
        follow: json!({"state":"active", "run_id":"capacity-paused-run"}),
        run_status: paused,
        run_status_after_first: after_first,
        ..Replies::default()
    }
}

const SPEND_PAUSE_RUN: &str = "example-run";

fn spend_pause_status() -> Value {
    let vector: Value = serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("spend-limit-pause.json").unwrap(),
    )
    .unwrap();
    vector["status"].clone()
}

async fn spend_pause_probe(run_status: Value, run_status_prefix: Vec<Value>) -> Probe {
    let probe = probe(Replies {
        follow: json!({"state":"active", "run_id":SPEND_PAUSE_RUN}),
        run_status,
        run_status_prefix,
        live_lineage: true,
        assistant_content: Some(json!([])),
        ..Replies::default()
    })
    .await;
    let store = &probe.shared.manager.store;
    store
        .open_sidekick_item("sk_poll_probe", "poll-probe-caller", None, now_ms())
        .unwrap()
        .unwrap();
    probe
}

fn spend_pause_notices(shared: &Shared) -> Vec<(String, Value)> {
    let db = rusqlite::Connection::open(&shared.manager.core_ctx.sqlite_path).unwrap();
    let mut statement = db.prepare(
        "SELECT target_id,notice_json FROM inbox_item WHERE family='sidekick_spend_pause' ORDER BY rowid",
    ).unwrap();
    statement
        .query_map([], |row| {
            let json: String = row.get(1)?;
            Ok((row.get(0)?, serde_json::from_str(&json).unwrap()))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

async fn observe_spend_status_polls<T>(
    mut turn: std::pin::Pin<&mut impl std::future::Future<Output = T>>,
    frames: &Mutex<Vec<Value>>,
    expected: usize,
) {
    for _ in 0..180 {
        assert!(tokio::time::timeout(Duration::from_secs(1), turn.as_mut())
            .await
            .is_err());
        let observed = frames
            .lock()
            .unwrap()
            .iter()
            .filter(|frame| {
                frame["method"] == "run.status" && frame["params"]["run_id"] == SPEND_PAUSE_RUN
            })
            .count();
        if observed >= expected {
            assert_eq!(observed, expected);
            return;
        }
    }
    panic!("the live sidekick turn did not poll run.status {expected} times");
}

#[tokio::test(start_paused = true)]
async fn spending_wait_sidekick_remains_paused_without_a_spend_limit_notice() {
    for (reason, deadline) in [("spend_check", None), ("spending_unsettled", Some(31_234))] {
        let status = json!({"state":"paused", "run_id":SPEND_PAUSE_RUN, "pause_reason":reason,
        "awaits":{"party":"runner", "reason":reason, "since_ms":1234, "deadline_ms":deadline}});
        let mut probe = spend_pause_probe(status, vec![]).await;
        let turn = probe.session.send("probe".into());
        tokio::pin!(turn);
        observe_spend_status_polls(turn.as_mut(), &probe.frames, 2).await;
        assert!(spend_pause_notices(&probe.shared).is_empty());
        let pauses = probe
            .shared
            .manager
            .store
            .sidekick_pauses("sk_poll_probe")
            .unwrap();
        assert_eq!(pauses.len(), 1);
        assert_eq!(pauses[0]["reason"], reason);
        assert_eq!(pauses[0]["awaits"]["since_ms"], 1234);
        assert_eq!(pauses[0]["awaits"]["deadline_ms"], json!(deadline));
    }
}

#[tokio::test(start_paused = true)]
async fn spending_wait_after_a_sidekick_model_step_does_not_reroute_or_post_a_limit_notice() {
    for code in ["spend_check_unavailable", "spending_unsettled"] {
        let probe = spend_pause_probe(
            json!({
                "state":"error", "run_id":SPEND_PAUSE_RUN, "usage":{"steps":1},
                "error":{"provider_code":code, "message":code},
            }),
            vec![],
        )
        .await;
        let backend = TurnRetryBackend::new(probe.session);
        let (reply, report) = run_probe_turn(&backend, &probe.shared).await;
        assert_eq!(reply.unwrap_err().code, code);
        assert_eq!(report.sessions_opened, 1);
        assert_eq!(backend.selections.lock().unwrap().len(), 1);
        assert!(backend.replacements.lock().unwrap().is_empty());
        assert!(spend_pause_notices(&probe.shared).is_empty());
        assert_eq!(
            probe
                .frames
                .lock()
                .unwrap()
                .iter()
                .filter(|frame| frame["method"] == "session.send")
                .count(),
            1
        );
    }
}

#[tokio::test(start_paused = true)]
async fn sidekick_spend_pause_wakes_the_caller_once_after_two_status_polls() {
    let mut probe = spend_pause_probe(spend_pause_status(), vec![]).await;
    assert!(spend_pause_notices(&probe.shared).is_empty());
    let turn = probe.session.send("probe".into());
    tokio::pin!(turn);
    observe_spend_status_polls(turn.as_mut(), &probe.frames, 2).await;
    let notices = spend_pause_notices(&probe.shared);
    assert_eq!(
        notices.len(),
        1,
        "two spend-pause observations must file one wake"
    );
    assert_eq!(notices[0].0, "poll-agent");
    assert_eq!(notices[0].1["attention"], "wake");
    let text = notices[0].1["content"]["text"].as_str().unwrap();
    for fact in [
        "Your sidekick \"sk_poll_probe\" (\"poll\") is paused: task 1 on \"openai/gpt-6-luna/xhigh\" hit a spend limit at ",
        " UTC.",
        "approval card",
        "limit resets",
        "work(action=\"cancel\", id=\"sk_poll_probe\")",
    ] {
        assert!(text.contains(fact), "missing {fact} in {text}");
    }
    assert!(!text.contains("TODO(ALF)"), "{text}");
}

#[tokio::test(start_paused = true)]
async fn sidekick_spend_pause_resume_clears_the_episode() {
    let mut status = spend_pause_status();
    status["awaits"] = json!({"party":"runner", "reason":"spend_limit", "since_ms":1234});
    let mut probe = spend_pause_probe(
        status.clone(),
        vec![status, json!({"state":"active", "run_id":SPEND_PAUSE_RUN})],
    )
    .await;
    let turn = probe.session.send("probe".into());
    tokio::pin!(turn);
    observe_spend_status_polls(turn.as_mut(), &probe.frames, 1).await;
    let notices = spend_pause_notices(&probe.shared);
    assert_eq!(notices.len(), 1);
    assert!(notices[0].1["content"]["text"]
        .as_str()
        .unwrap()
        .contains("hit a spend limit at 1970-01-01 00:00 UTC."));
    observe_spend_status_polls(turn.as_mut(), &probe.frames, 2).await;
    assert!(probe
        .shared
        .manager
        .store
        .sidekick_pauses("sk_poll_probe")
        .unwrap()
        .is_empty());
    assert_eq!(spend_pause_notices(&probe.shared).len(), 1);
    observe_spend_status_polls(turn.as_mut(), &probe.frames, 4).await;
    assert_eq!(
        spend_pause_notices(&probe.shared).len(),
        2,
        "repause must file a fresh wake"
    );
}

#[tokio::test(start_paused = true)]
async fn sidekick_spend_pause_episode_is_shared_by_the_tasks_review_groups() {
    use prefrontal_core_store::sidekick_progress::{SidekickPause, SidekickSessionProgress};

    let status = spend_pause_status();
    let mut probe = spend_pause_probe(
        status.clone(),
        vec![
            status.clone(),
            json!({"state":"active", "run_id":SPEND_PAUSE_RUN}),
        ],
    )
    .await;
    let store = &probe.shared.manager.store;
    store
        .bind_agent_sidekick_task_session(
            "sk_poll_probe",
            1,
            "another-group",
            r#"{"routeKey":"another/route"}"#,
        )
        .unwrap();

    let turn = probe.session.send("probe".into());
    tokio::pin!(turn);
    observe_spend_status_polls(turn.as_mut(), &probe.frames, 1).await;
    assert_eq!(spend_pause_notices(&probe.shared).len(), 1);
    store
        .save_sidekick_session_progress(
            "sk_poll_probe",
            "another-group",
            &SidekickSessionProgress {
                pause: Some(SidekickPause {
                    reason: "spend_limit".into(),
                    awaits: Some(json!({"since_ms":123})),
                }),
                ..Default::default()
            },
            None,
        )
        .unwrap();
    observe_spend_status_polls(turn.as_mut(), &probe.frames, 2).await;
    let pauses = store.sidekick_pauses("sk_poll_probe").unwrap();
    assert_eq!(pauses.len(), 1);
    assert_eq!(pauses[0]["model"], "another/route");
    observe_spend_status_polls(turn.as_mut(), &probe.frames, 3).await;
    assert_eq!(
        spend_pause_notices(&probe.shared).len(),
        1,
        "another group still owns the pause"
    );
}

#[tokio::test(start_paused = true)]
async fn sidekick_spend_pause_ignores_terminal_tasks_and_other_pause_reasons() {
    let status = spend_pause_status();
    let mut account_pause = account_pause_replies(None).run_status;
    account_pause["run_id"] = json!(SPEND_PAUSE_RUN);
    for (status, finished) in [
        (status.clone(), Some(true)),
        (status, Some(false)),
        (account_pause, None),
    ] {
        let mut probe = spend_pause_probe(status, vec![]).await;
        if let Some(answered) = finished {
            probe
                .shared
                .manager
                .store
                .record_sidekick_lane_answer(
                    "sk_poll_probe",
                    1,
                    &json!({"answered": answered}).to_string(),
                )
                .unwrap();
        }
        let turn = probe.session.send("probe".into());
        tokio::pin!(turn);
        observe_spend_status_polls(turn.as_mut(), &probe.frames, 1).await;
        assert!(spend_pause_notices(&probe.shared).is_empty());
    }

    let mut probe = spend_pause_probe(spend_pause_status(), vec![]).await;
    let (_, changed) = probe
        .shared
        .manager
        .store
        .cancel_owned_sidekick_item("sk_poll_probe", "poll-probe-caller", now_ms())
        .unwrap();
    assert!(changed);
    let turn = probe.session.send("probe".into());
    tokio::pin!(turn);
    observe_spend_status_polls(turn.as_mut(), &probe.frames, 1).await;
    assert!(spend_pause_notices(&probe.shared).is_empty());
}

#[tokio::test(start_paused = true)]
async fn account_capacity_pause_keeps_observing_the_same_admitted_run() {
    let mut probe = probe(account_pause_replies(Some(
        json!({"state":"completed", "run_id":"capacity-paused-run"}),
    )))
    .await;
    assert_eq!(
        probe.session.send("probe".into()).await.unwrap(),
        "the final answer"
    );
    let frames = probe.frames.lock().unwrap();
    assert_eq!(
        frames
            .iter()
            .filter(|frame| frame["method"] == "session.send")
            .count(),
        1
    );
    assert!(!frames.iter().any(|frame| frame["method"] == "run.cancel"));
    let runs = frames
        .iter()
        .filter(|frame| frame["method"] == "run.status")
        .map(|frame| frame["params"]["run_id"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(runs, ["capacity-paused-run", "capacity-paused-run"]);
}

#[tokio::test(start_paused = true)]
async fn account_capacity_pause_past_thirty_minutes_keeps_the_run() {
    let mut probe = probe(account_pause_replies(None)).await;
    let mut answer = Box::pin(probe.session.send("probe".into()));
    assert!(
        tokio::time::timeout(Duration::from_secs(31 * 60), &mut answer)
            .await
            .is_err()
    );
    let frames = probe.frames.lock().unwrap();
    assert_eq!(
        frames
            .iter()
            .filter(|frame| frame["method"] == "session.send")
            .count(),
        1
    );
    assert!(!frames.iter().any(|frame| frame["method"] == "run.cancel"));
    assert!(
        frames
            .iter()
            .filter(|frame| frame["method"] == "run.status")
            .count()
            > 1
    );
}

#[tokio::test(start_paused = true)]
async fn thalamus_capacity_pause_keeps_the_same_run() {
    let status: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/thalamus-routing-capacity-v1/run.status.paused.json"
    ))
    .unwrap();
    let mut probe = probe(Replies {
        follow: json!({"state":"active", "run_id":"routing-paused-run"}),
        run_status: status,
        ..Replies::default()
    })
    .await;
    let mut answer = Box::pin(probe.session.send("probe".into()));
    assert!(
        tokio::time::timeout(Duration::from_secs(20 * 60), &mut answer)
            .await
            .is_err()
    );
    let frames = probe.frames.lock().unwrap();
    assert_eq!(
        frames
            .iter()
            .filter(|frame| frame["method"] == "session.send")
            .count(),
        1
    );
    assert!(!frames.iter().any(|frame| frame["method"] == "run.cancel"));
    let runs: Vec<_> = frames
        .iter()
        .filter(|frame| frame["method"] == "run.status")
        .collect();
    assert!(runs.len() > 1);
    assert!(runs
        .iter()
        .all(|frame| frame["params"]["run_id"] == "routing-paused-run"));
}

#[tokio::test(start_paused = true)]
async fn runner_restart_interruption_retries_without_excluding_the_model() {
    let (backend, report) = retry_failed_turn(json!({
        "state":"interrupted", "run_id":"retry-run",
        "error":{"code":"runner_restarted", "message":"Sample runner restarted"}
    }))
    .await;
    assert_eq!(*backend.selections.lock().unwrap(), [Vec::<String>::new()]);
    assert_eq!(report.routes[0].route, "openai/gpt-6-luna");
    assert_eq!(report.routes[1].route, "openai/gpt-6-luna");
    assert!(matches!(
        backend.settlements.lock().unwrap().as_slice(),
        [RouteSettlement::Answered]
    ));
}

fn restart_wait_sample(bytes: &str, deadline_ms: i64) -> Value {
    let mut reply = serde_json::from_str::<Value>(bytes).unwrap()["result"].clone();
    if let Some(wait) = reply.get_mut("send_awaits") {
        wait["since_ms"] = json!(now_ms());
        wait["deadline_ms"] = json!(deadline_ms);
    }
    reply
}

fn restart_wait_replies(deadline_ms: i64) -> Replies {
    Replies {
        send_reply: Some(restart_wait_sample(
            include_str!("../tests/fixtures/send-awaits-v1/after/drain-send.json"),
            deadline_ms,
        )),
        follow: restart_wait_sample(
            include_str!("../tests/fixtures/send-awaits-v1/after/recovered-send-status.json"),
            deadline_ms,
        ),
        run_status: json!({"state":"future_end_state"}),
        ..Default::default()
    }
}

#[tokio::test(start_paused = true)]
async fn thalamus_send_awaits_drain_sidekick_classifies_either_receipt_as_runner_unavailability() {
    for wait_on_send in [true, false] {
        // The published clock is historical. Keep the receipt unmodified and
        // assert its deadline outcome rather than rebasing it to the test clock.
        let mut probe = probe(Replies {
            thalamus_wait_on_send: Some(wait_on_send),
            ..Replies::default()
        })
        .await;
        let failure = tokio::time::timeout(
            Duration::from_secs(60),
            probe.session.send("Sample review the change".into()),
        )
        .await
        .expect("a runner wait with an elapsed deadline must settle")
        .unwrap_err();
        assert_eq!(failure.code, "runner_unavailable", "{failure:?}");
        assert!(failure.runner_interruption());
        let detail = failure.detail.expect("runner wait detail");
        assert_eq!(detail["send_outcome"], "not_started");
        assert_eq!(detail["send_awaits"], json!(drain::expected_wait()));

        let runner = probe.thalamus_drain.as_ref().unwrap();
        let calls = runner.sends_and_reads.lock().unwrap();
        assert_eq!(calls[0]["method"], "session.send");
        let send_id = &calls[0]["params"]["send_id"];
        assert!(!send_id.as_str().unwrap().is_empty());
        for read in &calls[1..] {
            assert_eq!(read["method"], "session.send_status");
            assert_eq!(&read["params"]["send_id"], send_id);
        }
        if !wait_on_send {
            assert!(
                calls.len() > 1,
                "the sidekick must actually read the status sample"
            );
        }
        assert!(!probe
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|op| op == "run.status" || op == "run.cancel"));
    }
}

#[tokio::test(start_paused = true)]
async fn send_awaits_sidekick_answers_after_the_old_start_timeout() {
    let start = tokio::time::Instant::now();
    let starts_at = start + Duration::from_secs(240);
    let deadline_ms = now_ms() + 275_000;
    let mut replies = restart_wait_replies(deadline_ms);
    replies.follow["send_awaits"]["reason"] = json!("future_runner_reason");
    replies.follow["send_awaits"]["future_field"] = json!(true);
    replies.follow_after = Some((
        starts_at,
        restart_wait_sample(
            include_str!("../tests/fixtures/send-awaits-v1/after/started-send-status.json"),
            deadline_ms,
        ),
    ));
    let mut probe = probe(replies).await;
    let mut turn = Box::pin(probe.session.send("plan".into()));
    assert!(
        tokio::time::timeout(Duration::from_secs(230), &mut turn)
            .await
            .is_err(),
        "the old start timeout must not finish the turn"
    );
    let progress = probe
        .shared
        .manager
        .sidekick_task_progress(
            "sk_poll_probe",
            prefrontal_core_store::awaited_work::sidekick::ItemState::Open,
            now_ms(),
        )
        .unwrap();
    assert!(
        crate::sidekick_task_progress::render(&progress).contains(&format!(
            "the model runner is holding the message (future_runner_reason); waiting until {}",
            crate::clock::iso(deadline_ms)
        ))
    );
    let answer = tokio::time::timeout_at(start + Duration::from_secs(280), turn)
        .await
        .unwrap();
    assert_eq!(answer.unwrap(), "the final answer");
    assert!(start.elapsed() >= Duration::from_secs(240));
    let calls = probe.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|method| *method == "session.send")
            .count(),
        1
    );
}

async fn assert_sidekick_survives_idle_restart(
    hold_on_send: bool,
    follow: Option<Value>,
    unrelated_run_event: bool,
) {
    let start = tokio::time::Instant::now();
    let starts_at = start + Duration::from_secs(600);
    let deadline_ms = now_ms() + 620_000;
    let mut replies = restart_wait_replies(deadline_ms);
    if !hold_on_send {
        replies.send_reply = None;
    }
    if let Some(follow) = follow {
        replies.follow = follow;
    }
    replies.unrelated_run_event = unrelated_run_event;
    replies.follow_after = Some((
        starts_at,
        restart_wait_sample(
            include_str!("../tests/fixtures/send-awaits-v1/after/started-send-status.json"),
            deadline_ms,
        ),
    ));
    let mut probe = probe(replies).await;
    let mut turn = Box::pin(probe.session.send("plan".into()));
    assert!(
        tokio::time::timeout_at(start + Duration::from_secs(590), &mut turn)
            .await
            .is_err(),
        "an idle session must not settle or abandon a send held for restart"
    );
    {
        let calls = probe.calls.lock().unwrap();
        assert!(
            calls
                .iter()
                .filter(|method| *method == "session.send_status")
                .count()
                > 1
        );
        assert!(!calls
            .iter()
            .any(|method| method == "run.status" || method == "run.cancel"));
    }
    let answer = tokio::time::timeout_at(start + Duration::from_secs(625), turn)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(answer, "the final answer");
    assert!(start.elapsed() >= Duration::from_secs(600));
    assert_eq!(
        probe
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|method| *method == "session.send")
            .count(),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn send_awaits_sidekick_survives_idle_restart_drain() {
    assert_sidekick_survives_idle_restart(true, None, false).await;
    assert_sidekick_survives_idle_restart(false, None, false).await;
}

#[tokio::test(start_paused = true)]
async fn send_awaits_sidekick_does_not_adopt_another_run_from_a_session_event() {
    assert_sidekick_survives_idle_restart(true, None, true).await;
}

#[tokio::test(start_paused = true)]
async fn send_awaits_sidekick_keeps_hold_through_inconclusive_status() {
    let plain_pending = restart_wait_sample(
        include_str!("../tests/fixtures/send-awaits-v1/before/drain-send-status.json"),
        0,
    );
    for follow in [plain_pending, json!({"state":"unknown"})] {
        assert_sidekick_survives_idle_restart(true, Some(follow), false).await;
    }
}

#[tokio::test(start_paused = true)]
async fn send_awaits_sidekick_deadline_reroutes_without_a_model_failure() {
    let deadline = Arc::new(AtomicI64::new(0));
    let mut replies = restart_wait_replies(0);
    replies.send_wait_deadline = Some(deadline.clone());
    let probe = probe(replies).await;
    let start = tokio::time::Instant::now();
    deadline.store(now_ms() + 200_000, Ordering::SeqCst);
    let mut backend = TurnRetryBackend::new(probe.session);
    backend.different_runner_on_reselection = true;
    let (result, report) = tokio::time::timeout(
        Duration::from_secs(215),
        run_probe_turn(&backend, &probe.shared),
    )
    .await
    .unwrap();
    assert_eq!(result.unwrap(), r#"{"flags":[]}"#);
    assert_eq!(report.sessions_opened, 2);
    assert_eq!(report.failures.len(), 1);
    assert!(
        report.failures[0].cause.contains("runner_unavailable"),
        "{:?}",
        report.failures
    );
    assert!(start.elapsed() >= Duration::from_secs(200));
    assert_eq!(
        *backend.selections.lock().unwrap(),
        [Vec::<String>::new(), vec!["openai/gpt-6-luna".to_owned()]]
    );
    assert!(
        matches!(backend.settlements.lock().unwrap().as_slice(), [RouteSettlement::NotReached(error), RouteSettlement::Answered] if error.code == "runner_unavailable")
    );
}

#[tokio::test(start_paused = true)]
async fn vault_wait_sidekick_keeps_attempt_until_the_runner_deadline_and_grace() {
    use crate::llm_runner_consumer::send_terminal_0853_tests::vault_wait_v1_tests as vault;
    let [send, follow] = vault::pending();
    let deadline = Arc::new(AtomicI64::new(0));
    let replies = Replies {
        send_reply: Some(send),
        follow,
        send_wait_deadline: Some(deadline.clone()),
        ..Default::default()
    };
    let mut probe = probe(replies).await;
    deadline.store(now_ms() + 300_000, Ordering::SeqCst);
    let mut turn = Box::pin(probe.session.send("plan".into()));
    assert!(
        tokio::time::timeout(Duration::from_millis(301_000), &mut turn)
            .await
            .is_err()
    );
    let error = tokio::time::timeout(Duration::from_secs(5), turn)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, "runner_unavailable");
    assert!(error.runner_interruption());
    assert_eq!(error.detail.unwrap()["send_awaits"]["reason"], vault::CODE);
}

struct PreparingSidekick {
    consumer: Arc<crate::llm_runner_consumer::LlmRunnerConsumer>,
    selections: std::sync::atomic::AtomicUsize,
}

struct PreparingTurn(Arc<crate::llm_runner_consumer::LlmRunnerConsumer>);

#[async_trait]
impl LaneSession for PreparingTurn {
    async fn send(&mut self, message: String) -> Result<String, StageError> {
        let root = std::path::Path::new(".");
        let send = self.0.prepare_short_admission_send_in(
            root, "sidekick-drain", "send-sidekick-drain",
                json!({"prompt":message,"model":{"provider":"openai","model":"gpt-5"},"delivery":"steer"}),
            None, prefrontal_base::short_model_calls::SIDEKICK_READER, None, None,
        ).await.map_err(|error| checked_runner_error(&self.0, error.is_daemon_refusal(), consumer_stage_error("send_failed", error)))?;
        self.0
            .send_short_admission(
                root,
                "sidekick-drain",
                &send,
                prefrontal_base::short_model_calls::SIDEKICK_READER,
            )
            .await
            .map_err(|error| consumer_stage_error("send_failed", error))?;
        Ok(r#"{"flags":[]}"#.into())
    }
}

#[async_trait]
impl LaneBackend for PreparingSidekick {
    async fn select_route(&self, _: Slot, _: Vec<String>) -> Result<RouteChoice, String> {
        self.selections
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(RouteChoice {
            spend: Default::default(),
            decision_expires_at_ms: None,
            model: ResearchModel {
                provider: "openai".into(),
                model: "gpt-5".into(),
                variant: None,
            },
            family: None,
            runner: None,
            account_route: None,
            service_tier: None,
            decision_id: None,
        })
    }

    async fn open_session(&self, _: SessionSpec) -> Result<Box<dyn LaneSession>, StageError> {
        Ok(Box::new(PreparingTurn(self.consumer.clone())))
    }

    async fn reads(&self, _: usize) -> Vec<SourceRead> {
        Vec::new()
    }
    async fn run_task(&self, _: TaskContext) -> TaskResult {
        unreachable!()
    }
}

async fn sidekick_preparation_during_drain(reloads_for: Option<u64>, at_baseline: bool) {
    use crate::runtime_tests::worker_outage_tests::DrainingRunner;
    let first = at_baseline.then_some("session.baseline");
    let wire = reloads_for.map_or_else(
        || DrainingRunner::gone(first),
        |minutes| DrainingRunner::new(minutes, first),
    );
    let started = tokio::time::Instant::now();
    let consumer = Arc::new(wire.consumer());
    let backend = PreparingSidekick {
        consumer,
        selections: Default::default(),
    };
    let context = TaskContext {
        position: 1,
        task: crate::sidekick::lanes::Task::Review {
            review: "staged".into(),
            root: None,
            files: None,
        },
        binding: ".".into(),
        limits: LEAD_LIMITS,
    };
    let mut report = crate::sidekick::lanes::TaskReport::default();
    let result = crate::sidekick::lanes::run_session(
        &backend,
        &context,
        Some(1),
        "review this".into(),
        &mut report,
    )
    .await;
    assert_eq!(
        backend
            .selections
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
    assert!(
        !report.failures.is_empty(),
        "the scripted refusal must reach turn preparation"
    );
    assert_eq!(
        wire.refused.lock().unwrap().first().map(String::as_str),
        Some(if at_baseline {
            "session.baseline"
        } else {
            "role.describe"
        })
    );
    assert!(report
        .routes
        .iter()
        .all(|route| route.route == "openai/gpt-5"));
    if let Some(minutes) = reloads_for {
        assert_eq!(result.unwrap(), r#"{"flags":[]}"#);
        assert_eq!(wire.accepted.lock().unwrap().len(), 1);
        assert!(started.elapsed() >= Duration::from_secs(minutes * 60));
    } else {
        let failure = result.unwrap_err();
        assert_eq!(failure.code, "runner_gone");
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert!(wire.accepted.lock().unwrap().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn worker_outage_sidekick_preparation_survives_twenty_minute_drain() {
    sidekick_preparation_during_drain(Some(20), false).await;
    sidekick_preparation_during_drain(Some(20), true).await;
}

#[tokio::test(start_paused = true)]
async fn worker_outage_sidekick_preparation_fails_at_once_when_daemon_says_gone() {
    sidekick_preparation_during_drain(None, false).await;
    sidekick_preparation_during_drain(None, true).await;
}

/// A lost connection says nothing about the runner's return. The daemon's earlier word
/// that the runner is gone has to end the reader, or it would wait for ever.
#[tokio::test(start_paused = true)]
async fn a_lost_connection_to_a_runner_the_daemon_called_gone_ends_the_wait() {
    use crate::llm_runner_consumer::LlmRunnerConsumerError;
    use crate::runtime_tests::worker_outage_tests::DrainingRunner;
    let lost = |consumer: &crate::llm_runner_consumer::LlmRunnerConsumer| {
        let error = LlmRunnerConsumerError::Unavailable("Sample connection lost".into());
        checked_runner_error(
            consumer,
            error.is_daemon_refusal(),
            consumer_stage_error("send_failed", error),
        )
    };
    let consumer = DrainingRunner::gone(None).consumer();
    assert_eq!(lost(&consumer).code, "runner_unavailable");
    let _ = consumer.submit_tool_advertised().await;
    assert_eq!(lost(&consumer).code, "runner_gone");
}

#[tokio::test(start_paused = true)]
async fn unsealed_runs_and_cut_streams_retry_without_excluding_the_model() {
    for error in [
        json!({"class":"transient", "provider_code":"previous_process_ended_unsealed",
            "message":"Sample previous runner process ended"}),
        json!({"class":"transient", "provider_code":"unexpected_eof",
            "message":"Sample unexpected eof mid-stream"}),
    ] {
        let (backend, report) = retry_failed_turn(json!({
            "state":"error", "run_id":"retry-run", "error":error
        }))
        .await;
        assert_eq!(*backend.selections.lock().unwrap(), [Vec::<String>::new()]);
        assert_eq!(report.routes[1].route, "openai/gpt-6-luna");
        assert!(matches!(
            backend.settlements.lock().unwrap().as_slice(),
            [RouteSettlement::Answered]
        ));
    }
}

#[test]
fn refused_or_lost_runner_routes_keep_the_runner_wait_classification() {
    use crate::llm_runner_consumer::LlmRunnerConsumerError;
    for error in [
        LlmRunnerConsumerError::Unavailable("Sample connection lost".into()),
        LlmRunnerConsumerError::Module {
            method: "session.read".into(),
            code: "module_reloading".into(),
            message: "Sample runner draining".into(),
            detail: None,
        },
        LlmRunnerConsumerError::Module {
            method: "run.status".into(),
            code: "unknown_session".into(),
            message: "Sample session lost".into(),
            detail: None,
        },
    ] {
        // Only a runner that answered can have lost the session.
        let session_gone = matches!(&error,
            LlmRunnerConsumerError::Module { code, .. } if code == "unknown_session");
        let stage = consumer_stage_error("send_failed", error);
        assert!(stage.runner_interruption());
        assert_eq!(stage.run_lost(), session_gone);
    }
    // A runner's `open_failed` is a final refusal of that route whatever its class says:
    // it is named by its code and never waits on the same route as runner downtime.
    for detail in [
        None,
        Some(json!({"class":"transient"})),
        Some(json!({"class":"permanent"})),
    ] {
        let refused = consumer_stage_error(
            "open_failed",
            LlmRunnerConsumerError::Module {
                method: "session.send".into(),
                code: "open_failed".into(),
                message: "Sample route refused".into(),
                detail,
            },
        );
        assert_eq!(refused.code, "open_failed");
        assert!(!refused.runner_interruption());
    }
    let account_refusal = consumer_stage_error(
        "account_selection_refused",
        LlmRunnerConsumerError::Module {
            method: "session.send".into(),
            code: "account_selection_refused".into(),
            message: "Sample account refused".into(),
            detail: None,
        },
    );
    assert!(!account_refusal.runner_interruption());
}

#[tokio::test(start_paused = true)]
async fn model_error_still_excludes_the_model_on_retry() {
    let (backend, report) = retry_failed_turn(json!({
        "state":"error", "run_id":"retry-run",
        "error":{"code":"model_error", "message":"Sample model error"}
    }))
    .await;
    assert_eq!(
        *backend.selections.lock().unwrap(),
        [Vec::<String>::new(), vec!["openai/gpt-6-luna".into()]]
    );
    assert_eq!(report.routes[1].route, "openai/gpt-6.1-sol");
    assert!(matches!(
        backend.settlements.lock().unwrap()[0],
        RouteSettlement::ModelFailed(_)
    ));
}

async fn probe_with_routing(
    replies: Replies,
    routing: Option<Arc<dyn crate::routing_cooldown::RouteCooldownRecorder>>,
) -> Probe {
    probe_with_decision(replies, routing, None).await
}

async fn probe_with_decision(
    replies: Replies,
    routing: Option<Arc<dyn crate::routing_cooldown::RouteCooldownRecorder>>,
    decision: Option<&str>,
) -> Probe {
    let thalamus_wait_on_send = replies.thalamus_wait_on_send;
    let reader_root = replies.reader_root.clone();
    let event_broca = EventBroca::new(Duration::ZERO, Duration::ZERO, "unused");
    let mut manager = event_broca.runtime().as_ref().clone();
    if let Some(routing) = routing {
        manager.use_route_cooldown_recorder_for_test(routing);
    }
    let manager = Arc::new(manager);
    let root = manager.core_ctx.project_root.clone();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let seen = calls.clone();
    let frames = Arc::new(Mutex::new(Vec::new()));
    let seen_frames = frames.clone();
    let active_send = Arc::new(Mutex::new(String::new()));
    let sent_at = Arc::new(AtomicI64::new(0));
    let status_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let saw_run_status = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let run_events = manager.core_ctx.broca_run_events.clone();
    let event_root = root.clone();
    let event_store = manager.store.clone();
    let handler: BrocaHandler = Arc::new(move |session, request| {
        let mut replies = replies.clone();
        let seen = seen.clone();
        let seen_frames = seen_frames.clone();
        let active_send = active_send.clone();
        let sent_at = sent_at.clone();
        let status_reads = status_reads.clone();
        let saw_run_status = saw_run_status.clone();
        let run_events = run_events.clone();
        let event_root = event_root.clone();
        let event_store = event_store.clone();
        Box::pin(async move {
            let method = request["method"].as_str().unwrap();
            seen.lock().unwrap().push(method.into());
            seen_frames.lock().unwrap().push(request.clone());
            if method == "session.send" {
                *active_send.lock().unwrap() =
                    request["params"]["send_id"].as_str().unwrap().into();
            }
            if replies.admitted_resends && active_send.lock().unwrap().contains("-admission-") {
                replies = Replies {
                    answer_after_status: true,
                    ..Replies::default()
                };
            }
            if replies.hang == Some(method) {
                std::future::pending::<()>().await;
            }
            let mut restart_held = false;
            if let Some((at, follow)) = replies.follow_after.take() {
                if tokio::time::Instant::now() >= at {
                    replies.follow = follow;
                    replies.run_status =
                        serde_json::from_str::<Value>(COMPLETED).unwrap()["result"].clone();
                } else {
                    restart_held = true;
                }
            }
            if let Some(deadline) = &replies.send_wait_deadline {
                for reply in std::iter::once(&mut replies.follow).chain(replies.send_reply.as_mut())
                {
                    if let Some(wait) = reply.get_mut("send_awaits") {
                        wait["deadline_ms"] = json!(deadline.load(Ordering::SeqCst));
                    }
                }
            }
            let workdir = event_store
                .list_live_session_scopes()
                .unwrap()
                .into_iter()
                .find(|row| {
                    row.bound_session.as_deref()
                        == Some(crate::llm_runner_consumer::unwrap_broca_session(&session))
                })
                .and_then(|row| event_store.session_scope_workdir(&row.scope_ref).unwrap());
            let expected = crate::llm_runner_consumer::deterministic_run_id_for_send(
                workdir.as_deref().map(Path::new),
                &session,
                &if replies.restart.is_some() {
                    format!(
                        "send-{}",
                        crate::llm_runner_consumer::unwrap_broca_session(&session)
                    )
                } else {
                    active_send.lock().unwrap().clone()
                },
            );
            match method {
                "session.send" => {
                    sent_at.store(now_ms(), Ordering::SeqCst);
                    if replies.unrelated_run_event {
                        use crate::bus::broca_run_events::{
                            session_ref_for, RunEventKind, RunEventNotice,
                        };
                        let send = request["params"]["send_id"].as_str().unwrap();
                        let session_ref =
                            session_ref_for(&event_root, send.strip_prefix("send-").unwrap());
                        let unmatched = run_events.health()["unmatched"].clone();
                        assert!(run_events.apply(&RunEventNotice {
                            kind: RunEventKind::Started,
                            run_id: "another-run".into(),
                            session_ref,
                            epoch: "older-session-event".into(),
                            seq: 1,
                            event_key: format!("{:064x}", 1),
                        }));
                        assert_eq!(run_events.health()["unmatched"], unmatched);
                    }
                    if let Some(error) = replies.send_error {
                        let refuse = replies.send_error_times.as_ref().is_none_or(|left| {
                            left.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                                n.checked_sub(1)
                            })
                            .is_ok()
                        });
                        if refuse {
                            return Err(error);
                        }
                    }
                    if let Some(reply) = replies.send_reply {
                        return Ok(reply);
                    }
                    if replies.restart.is_some() {
                        return Ok(json!({"state":"active", "run_id":expected}));
                    }
                    Ok(json!({"state":"pending", "submission_id":"queued-probe", "extra":42}))
                }
                "session.send_status" => replies.follow_error.map_or(Ok(replies.follow), Err),
                "session.head" => Ok(
                    json!({"history_version":1,"incarnation":"sidekick-record","first_ordinal":1}),
                ),
                "session.read" if restart_held => Ok(json!({
                    "history_version":1,"incarnation":"sidekick-record",
                    "messages":[],"lineage_state":{"state":"idle"}
                })),
                "session.read" if replies.page_error => Ok(json!({"messages":"invalid"})),
                "session.read" if replies.progress => {
                    let at = sent_at.load(Ordering::SeqCst);
                    Ok(json!({
                        "history_version":1,"incarnation":"sidekick-record",
                        "messages":[
                            {"ordinal":1,"mid":"m1","created_at_ms":at,"message":{"role":"user","content":[{"type":"text","text":"plan"}]}},
                            {"ordinal":2,"mid":"m2","created_at_ms":at+1,"completed_at_ms":at+2,"message":{"role":"assistant","content":[{"type":"tool_call","name":"read","input":{}}]}},
                            {"ordinal":3,"mid":"m3","created_at_ms":at+3,"message":{"role":"assistant","content":[{"type":"text","text":"working"}]}}
                        ],
                        "lineage_state":{"state":"active","last_run_id":"run-polled"}
                    }))
                }
                "session.read" => {
                    let run = if replies.foreign_run {
                        "another-run"
                    } else {
                        replies
                            .follow
                            .get("run_id")
                            .and_then(Value::as_str)
                            .unwrap_or(&expected)
                    };
                    let at = if replies.old_prompt {
                        1
                    } else {
                        sent_at.load(Ordering::SeqCst)
                    };
                    let answer = match &replies.answer_after_no_output {
                        Some(answer) if active_send.lock().unwrap().contains("-turn-2") => {
                            answer.as_str()
                        }
                        Some(_) => "",
                        None if replies.answer_after_status => {
                            if saw_run_status.load(Ordering::SeqCst) {
                                r#"{"flags":[]}"#
                            } else {
                                ""
                            }
                        }
                        None if replies.restart.is_some() => "{\"flags\":[]}",
                        None => "the final answer",
                    };
                    let content = replies.assistant_content.unwrap_or_else(|| {
                        json!([
                            {"type":"redacted_reasoning", "data":"private"},
                            {"type":"future_part", "metadata":true},
                            {"type":"text","text":answer}
                        ])
                    });
                    Ok(json!({
                        "history_version":1,"incarnation":"sidekick-record",
                        "messages":[
                                {"ordinal":1,"mid":"m1", "created_at_ms":at, "message":{"role":"user","content":[{"type":"text","text":"plan"}]}},
                                {"ordinal":2,"mid":"m2", "created_at_ms":at+1, "message":{"role":"assistant","content":content}}
                        ],
                        "lineage_state":{"state":if replies.live_lineage || replies.restart.as_ref().is_some_and(|state| state.running.load(Ordering::SeqCst)) { "active" } else { "completed" },"last_run_id":run},
                        "future_page_field":true
                    }))
                }
                "run.status" if replies.status_error => Ok(json!({"state":17})),
                "run.status" if request["params"]["run_id"].is_null() => {
                    Ok(json!({"state":replies.session_state}))
                }
                "run.status" => {
                    saw_run_status.store(true, Ordering::SeqCst);
                    if let Some(state) = &replies.restart {
                        state.status_reads.fetch_add(1, Ordering::SeqCst);
                        if state
                            .gone
                            .lock()
                            .unwrap()
                            .contains(crate::llm_runner_consumer::unwrap_broca_session(&session))
                        {
                            return Ok(json!({"state":"unknown"}));
                        }
                        if state.running.load(Ordering::SeqCst) {
                            return Ok(json!({"state":"active", "run_id":expected}));
                        }
                    }
                    if let Some(after) = replies.run_status_after_first {
                        if status_reads.fetch_add(1, Ordering::SeqCst) > 0 {
                            return Ok(after);
                        }
                    }
                    if !replies.run_status_prefix.is_empty() {
                        if let Some(status) = replies
                            .run_status_prefix
                            .get(status_reads.fetch_add(1, Ordering::SeqCst))
                        {
                            return Ok(status.clone());
                        }
                    }
                    Ok(replies.run_status)
                }
                "session.baseline" => Ok(json!({"state":"ready", "baseline":{}})),
                "run.cancel" => Ok(json!("ack")),
                "session.retract" => Ok(json!("retracted")),
                other => panic!("unexpected probe operation {other}"),
            }
        })
    });
    let transport = ScriptedBroca::new(handler);
    *transport.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1", "ops":["session.baseline", "session.send", "run.cancel", "session.retract", "session.send_status", "send.status"]}],"capabilities":["plans", "service_tier", "delivery_order", "run_cancel", "retract", cortexkit_role_llm_runner::capabilities::SEND_STATUS]});
    let thalamus_drain = thalamus_wait_on_send.map(|wait_on_send| {
        drain::DrainTransport::new(transport.clone(), wait_on_send, !wait_on_send)
    });
    manager
        .store
        .register_inbox_test_head("poll-agent", "opencode", "poll-probe-caller")
        .unwrap();
    manager
        .store
        .register_head_session_scope("poll-agent", now_ms())
        .unwrap();
    let consumer = if let Some(runner) = &thalamus_drain {
        runner.consumer(manager.store.clone())
    } else {
        transport.consumer()
    };
    manager.work.set_llm_runner_consumer_for_test(consumer);
    manager
        .store
        .record_agent_sidekick_work("sk_poll_probe", "poll-agent", "poll", now_ms())
        .unwrap();
    let (cancel, cancellation) = tokio::sync::watch::channel(false);
    let call = SidekickCall {
        progress: SidekickProgress::new("sk_poll_probe", "poll-probe-caller"),
        module: None,
        review_inputs: Default::default(),
        request_id: "sk_poll_probe".into(),
        request: crate::sidekick::lanes::LaneRequest {
            tasks: vec![crate::sidekick::lanes::Task::Review {
                review: "staged".into(),
                files: None,
                root: None,
            }],
            caller_directory: root.clone(),
            today: "2026-10-23".into(),
        },
        caller_session: "poll-probe-caller".into(),
        cancellation,
    };
    let mut backend = BrocaLanesBackend::new(
        manager,
        &call,
        "poll-probe".into(),
        ToolModules::Fixed(vec![
            json!({"module_id":"aft", "roles":[{"role":"tool_provider", "tools":crate::sidekick::lanes::READ_TOOLS.map(|name| json!({"name":name,"schema":{"type":"object"}}))}]}),
        ]),
        Arc::new(cancel.clone()),
    );
    backend.routing_root = reader_root.clone();
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new("poll-probe");
    let session = backend
        .open_session(SessionSpec {
            slot: Slot {
                task: 1,
                lane: Lane::Review,
                group: Some(1),
            },
            attempt: 1,
            route: RouteChoice {
                spend: Default::default(),
                decision_expires_at_ms: None,
                runner: thalamus_drain
                    .as_ref()
                    .map(|_| crate::routing_wire::RunnerModel {
                        module: Some(drain::MODULE.into()),
                        harness: Some(drain::HARNESS.into()),
                        ..crate::routing_wire::RunnerModel::broca(
                            "openai",
                            "gpt-6-luna",
                            Some("xhigh"),
                        )
                    }),
                account_route: None,
                service_tier: Some("fast".into()),
                model: ResearchModel {
                    provider: "openai".into(),
                    model: "gpt-6-luna".into(),
                    variant: Some("xhigh".into()),
                },
                family: None,
                decision_id: decision.map(str::to_owned),
            },
            route_exclusions: Vec::new(),
            binding: reader_root.unwrap_or(root),
        })
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    Probe {
        session,
        shared: backend.shared.clone(),
        calls,
        frames,
        thalamus_drain,
        _cancel: cancel,
    }
}

#[tokio::test]
async fn sidekick_completed_review_recovers_text_from_the_page_after_status() {
    let mut probe = probe(Replies {
        answer_after_status: true,
        ..Replies::default()
    })
    .await;

    let answer = probe
        .session
        .send("review the change".into())
        .await
        .unwrap();

    assert_eq!(answer, r#"{"flags":[]}"#);
    let calls = probe.calls.lock().unwrap();
    let status = calls.iter().rposition(|call| call == "run.status").unwrap();
    assert!(calls[..status].iter().any(|call| call == "session.read"));
    assert!(calls[status + 1..]
        .iter()
        .any(|call| call == "session.read"));
    assert!(!calls.iter().any(|call| call == "run.cancel"));
}

#[tokio::test]
async fn sidekick_completed_review_without_any_answer_reports_contract_error() {
    let mut probe = probe_with_decision(
        Replies {
            answer_after_no_output: Some(String::new()),
            ..Replies::default()
        },
        None,
        Some("D"),
    )
    .await;
    let manager = &probe.shared.manager;
    manager
        .store
        .routing_report_register_decision("D", None, now_ms())
        .unwrap();

    let error = probe
        .session
        .send("review the change".into())
        .await
        .unwrap_err();

    assert_eq!(error.code, "no_output");
    let conn = rusqlite::Connection::open(&manager.core_ctx.sqlite_path).unwrap();
    let (run, end): (String, String) = conn
        .query_row(
            "SELECT run_id,end_json FROM routing_report_run WHERE decision_id='D'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert!(probe.frames.lock().unwrap().iter().any(|frame| {
        frame["method"] == "run.status" && frame["params"]["run_id"].as_str() == Some(&run)
    }));
    assert_eq!(
        serde_json::from_str::<Value>(&end).unwrap()["report"],
        json!({"decision_id":"D", "outcome":"contract_error"})
    );
    assert!(!probe
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|call| call == "run.cancel"));
}

#[tokio::test]
async fn sidekick_permanent_open_refusal_reports_launch_failed_without_usage_wait() {
    let mut probe = probe_with_decision(Replies {
        send_error: Some(json!({"code":"open_failed", "message":"Sample invalid runner configuration", "detail":{"class":"permanent"}})),
        ..Replies::default()
    }, None, Some("D")).await;
    let manager = &probe.shared.manager;
    manager
        .store
        .routing_report_register_decision("D", None, now_ms())
        .unwrap();
    let error = probe
        .session
        .send("Sample review request".into())
        .await
        .unwrap_err();
    let backend = BrocaLanesBackend {
        routing_root: None,
        shared: probe.shared.clone(),
    };
    let choice = RouteChoice {
        spend: Default::default(),
        decision_expires_at_ms: None,
        model: ResearchModel {
            provider: "openai".into(),
            model: "gpt-6-luna".into(),
            variant: None,
        },
        family: None,
        runner: None,
        account_route: None,
        service_tier: None,
        decision_id: Some("D".into()),
    };
    backend.settle_route(&choice, RouteSettlement::NotReached(error));
    let conn = rusqlite::Connection::open(&manager.core_ctx.sqlite_path).unwrap();
    let (end, wait, usage_expected): (String, Option<i64>, bool) = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            use rusqlite::OptionalExtension;
            if let Some(row) = conn.query_row("SELECT end_json,freeze_at_ms-ended_at_ms,usage_expected FROM routing_report_run WHERE decision_id='D'", [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).optional().unwrap() {
                break row;
            }
            tokio::task::yield_now().await;
        }
    }).await.unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&end).unwrap()["report"],
        json!({"decision_id":"D", "outcome":"launch_failed", "runner_code":"open_failed"})
    );
    if let Some(wait) = wait {
        assert_eq!(wait, 0);
    } else {
        assert_eq!(
            conn.query_row(
                "SELECT count(*) FROM routing_report_delivery WHERE decision_id='D'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            1
        );
    }
    assert!(!usage_expected);
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM routing_report_run WHERE decision_id='D'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );
    assert_eq!(
        probe
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| *call == "session.send")
            .count(),
        1
    );
}

/// Broca's exact final resolution refusals on a sidekick lane's first send, each also
/// with its `detail.class` absent, flipped and unknown: the turn ends at once under the
/// runner's own code (never a nested code, never runner downtime that would wait on the
/// same route), the refused bytes are not sent again, and the route's launch failure is
/// recorded with that code.
#[tokio::test]
async fn sidekick_final_send_refusal_samples_end_the_turn_by_their_code() {
    use crate::broca_refusal_class_samples::{cases, FINAL};
    for (label, body) in cases(FINAL) {
        let mut probe = probe_with_decision(
            Replies {
                send_error: Some(body.clone()),
                ..Replies::default()
            },
            None,
            Some("D"),
        )
        .await;
        let error = probe
            .session
            .send("Sample review request".into())
            .await
            .unwrap_err();
        assert_eq!(error.code, body["code"].as_str().unwrap(), "{label}");
        assert!(
            !error.runner_interruption(),
            "{label}: a new route may answer, not a wait"
        );
        assert_eq!(
            probe
                .shared
                .open_refusals
                .lock()
                .unwrap()
                .get("D")
                .map(String::as_str),
            body["code"].as_str(),
            "{label}: the launch failure carries the runner's code"
        );
        assert_eq!(
            probe
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|call| *call == "session.send")
                .count(),
            1,
            "{label}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn sidekick_fetch_unavailable_ends_send_before_the_stall_warning() {
    let mut probe = probe(Replies {
        send_error: Some(json!({
            "code": "fetch_unavailable",
            "message": "test refusal",
            "detail": {"retry_after_s": 120}
        })),
        ..Replies::default()
    })
    .await;

    let start = tokio::time::Instant::now();
    let error = tokio::time::timeout(
        Duration::from_secs(10),
        probe.session.send("read the change".into()),
    )
    .await
    .expect("the attempt must end in seconds, not wait for a retry")
    .unwrap_err();

    assert_eq!(error.code, "fetch_unavailable");
    assert!(!error.runner_interruption(), "routing can try a new route");
    assert!(start.elapsed() < SLOW_SEND_LOG);
    assert_eq!(
        probe
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| *call == "session.send")
            .count(),
        1
    );
}

/// Broca's exact retryable resolution refusals on a sidekick lane's send, each also with
/// its `detail.class` absent, flipped and unknown: the same request is sent again, byte
/// for byte, and no launch failure is recorded for the route.
#[tokio::test(start_paused = true)]
async fn sidekick_retryable_send_refusal_samples_resend_the_same_request() {
    use crate::broca_refusal_class_samples::{cases, RETRYABLE};
    for (label, body) in cases(RETRYABLE) {
        let mut probe = probe_with_decision(
            Replies {
                send_error: Some(body.clone()),
                ..Replies::default()
            },
            None,
            Some("D"),
        )
        .await;
        let _ = probe
            .session
            .send("Sample review request".into())
            .await
            .unwrap_err();
        let frames = probe.frames.lock().unwrap();
        let sends: Vec<&Value> = frames
            .iter()
            .filter(|frame| frame["method"] == "session.send")
            .map(|frame| &frame["params"])
            .collect();
        assert!(sends.len() > 1, "{label}: the refusal is retried");
        assert!(sends.iter().all(|send| *send == sends[0]), "{label}");
        assert!(
            probe.shared.open_refusals.lock().unwrap().is_empty(),
            "{label}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn open_transient_1113_sidekick_send() {
    use crate::broca_open_transient_samples::{value, SEND};
    for pair in SEND {
        for (bytes, retryable) in pair.bodies() {
            let body = value(bytes);
            let mut probe = probe_with_decision(
                Replies {
                    send_error: Some(body.clone()),
                    ..Replies::default()
                },
                None,
                Some("D"),
            )
            .await;
            let error = probe
                .session
                .send("read the change".into())
                .await
                .unwrap_err();
            let frames = probe.frames.lock().unwrap();
            let sends: Vec<_> = frames
                .iter()
                .filter(|frame| frame["method"] == "session.send")
                .map(|frame| &frame["params"])
                .collect();
            if retryable {
                assert!(sends.len() > 1, "{}: retry the refusal", pair.name);
                assert!(sends.iter().all(|send| *send == sends[0]), "{}", pair.name);
                assert!(probe.shared.open_refusals.lock().unwrap().is_empty());
            } else {
                assert_eq!(sends.len(), 1, "{}", pair.name);
                assert_eq!(error.code, "open_failed");
                assert!(!error.runner_interruption());
                assert_eq!(
                    probe
                        .shared
                        .open_refusals
                        .lock()
                        .unwrap()
                        .get("D")
                        .map(String::as_str),
                    Some("open_failed")
                );
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn broca_samples_sidekick_send() {
    for sample in crate::broca_refusal_samples::CONVERTING {
        let body = sample.body();
        let mut probe = probe_with_decision(
            Replies {
                send_error: Some(body.clone()),
                ..Replies::default()
            },
            None,
            Some("D"),
        )
        .await;
        let error = probe
            .session
            .send("read the change".into())
            .await
            .unwrap_err();
        let frames = probe.frames.lock().unwrap();
        let sends: Vec<_> = frames
            .iter()
            .filter(|frame| frame["method"] == "session.send")
            .map(|frame| &frame["params"])
            .collect();
        if sample.retryable {
            assert!(sends.len() > 1, "{}", sample.name);
            assert!(
                sends.iter().all(|send| *send == sends[0]),
                "{}",
                sample.name
            );
            assert!(probe.shared.open_refusals.lock().unwrap().is_empty());
        } else {
            assert_eq!(sends.len(), 1, "{}", sample.name);
            assert_eq!(error.code, body["code"].as_str().unwrap());
            assert!(!error.runner_interruption());
        }
    }
}

fn capacity_admission_replies(ordered: bool) -> Replies {
    fn result(bytes: &str) -> Value {
        serde_json::from_str::<Value>(bytes).unwrap()["result"].clone()
    }
    if ordered {
        Replies {
            send_reply: Some(result(include_str!(
                "../../../test-vectors/broca-capacity-refusal-1125b/admission-ordered.session.send.json"
            ))),
            follow: result(include_str!(
                "../../../test-vectors/broca-capacity-refusal-1125b/admission-ordered.session.send_status.json"
            )),
            run_status: result(include_str!(
                "../../../test-vectors/broca-capacity-refusal-1125b/admission-ordered.run.status.json"
            )),
            assistant_content: Some(json!([])),
            ..Replies::default()
        }
    } else {
        Replies {
            send_error: Some(crate::broca_refusal_samples::CONCURRENCY.body()),
            ..Replies::default()
        }
    }
}

fn assert_one_capacity_send(probe_calls: &Mutex<Vec<String>>) {
    assert_eq!(
        probe_calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| *call == "session.send")
            .count(),
        1,
        "the refused session must not retry its send"
    );
    assert!(!probe_calls
        .lock()
        .unwrap()
        .iter()
        .any(|call| call == "run.cancel"));
}

#[tokio::test(start_paused = true)]
async fn sidekick_capacity_admission_refusal_reroutes_before_the_retry_hint() {
    for ordered in [false, true] {
        let probe = probe(capacity_admission_replies(ordered)).await;
        let backend = TurnRetryBackend::new(probe.session);
        let (result, report) = tokio::time::timeout(
            Duration::from_secs(10),
            run_probe_turn(&backend, &probe.shared),
        )
        .await
        .unwrap_or_else(|error| {
            panic!(
                "a replacement must run before the 30 second retry hint: {error:?}; ordered={ordered}, calls={:?}",
                probe.calls.lock().unwrap(),
            )
        });
        assert_eq!(result.unwrap(), r#"{"flags":[]}"#);
        assert_eq!(report.sessions_opened, 2);
        assert_eq!(report.routes[1].route, "openai/gpt-6.1-sol");
        assert_eq!(
            *backend.selections.lock().unwrap(),
            [vec![], vec!["openai/gpt-6-luna"]]
        );
        assert!(matches!(
            backend.settlements.lock().unwrap().as_slice(),
            [RouteSettlement::NotReached(_), RouteSettlement::Answered]
        ));
        assert_one_capacity_send(&probe.calls);
    }
}

fn capacity_sends(probe_calls: &Mutex<Vec<Value>>) -> Vec<String> {
    probe_calls
        .lock()
        .unwrap()
        .iter()
        .filter(|frame| frame["method"] == "session.send")
        .map(|frame| frame["params"]["send_id"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test(start_paused = true)]
async fn sidekick_capacity_admission_refusal_of_replacement_waits_and_resends_on_it() {
    // The replacement's ordered send is refused once at admission; its resend
    // is admitted and answers.
    let first = probe(capacity_admission_replies(false)).await;
    let second = probe(Replies {
        admitted_resends: true,
        ..capacity_admission_replies(true)
    })
    .await;
    let backend = TurnRetryBackend::new(first.session);
    *backend.replacement.lock().unwrap() = Some(second.session);
    let start = tokio::time::Instant::now();
    let (result, report) = tokio::time::timeout(
        Duration::from_secs(60),
        run_probe_turn(&backend, &first.shared),
    )
    .await
    .unwrap_or_else(|error| {
        panic!(
            "the replacement must answer after one wait: {error:?}; first calls={:?}, replacement calls={:?}",
            first.calls.lock().unwrap(),
            second.calls.lock().unwrap(),
        )
    });
    assert_eq!(result.unwrap(), r#"{"flags":[]}"#);
    assert!(start.elapsed() >= Duration::from_secs(30));
    // The first route's refusal moved the slot to the other model once; the
    // replacement's refusal was waited out on the replacement's own session.
    assert_eq!(report.sessions_opened, 2);
    assert_eq!(backend.selections.lock().unwrap().len(), 2);
    assert!(matches!(
        backend.settlements.lock().unwrap().as_slice(),
        [RouteSettlement::NotReached(_), RouteSettlement::Answered]
    ));
    assert_one_capacity_send(&first.calls);
    let sends = capacity_sends(&second.frames);
    assert_eq!(sends.len(), 2, "{sends:?}");
    assert_eq!(sends[1], format!("{}-admission-1", sends[0]));
}

#[tokio::test(start_paused = true)]
async fn sidekick_capacity_admission_refusal_without_alternate_route_waits_and_resends_on_the_same_session(
) {
    // The runner refuses the send twice for a full concurrency cap, then
    // admits it; routing offers no other model.
    let first = probe(Replies {
        send_error_times: Some(Arc::new(std::sync::atomic::AtomicUsize::new(2))),
        answer_after_status: true,
        ..capacity_admission_replies(false)
    })
    .await;
    let mut backend = TurnRetryBackend::new(first.session);
    backend.no_alternate_route = true;
    let start = tokio::time::Instant::now();
    let mut turn = Box::pin(run_probe_turn(&backend, &first.shared));
    assert!(
        tokio::time::timeout(Duration::from_secs(10), &mut turn)
            .await
            .is_err(),
        "the lane waits for the refusal's retry time"
    );
    let progress = first
        .shared
        .manager
        .sidekick_task_progress(
            "sk_poll_probe",
            prefrontal_core_store::awaited_work::sidekick::ItemState::Open,
            now_ms(),
        )
        .unwrap();
    let rendered = crate::sidekick_task_progress::render(&progress);
    assert!(
        rendered.contains("waiting for a free model slot (concurrency_full)"),
        "{rendered}"
    );
    let (result, report) = tokio::time::timeout(Duration::from_secs(120), turn)
        .await
        .expect("the lane answers once the runner admits the send");
    assert_eq!(result.unwrap(), r#"{"flags":[]}"#);
    assert!(start.elapsed() >= Duration::from_secs(60));
    assert_eq!(report.sessions_opened, 1, "one session for the task");
    assert_eq!(report.routes.len(), 1);
    assert_eq!(
        *backend.selections.lock().unwrap(),
        [vec![], vec!["openai/gpt-6-luna"]]
    );
    assert!(backend.replacements.lock().unwrap().is_empty());
    assert!(matches!(
        backend.settlements.lock().unwrap().as_slice(),
        [RouteSettlement::Answered]
    ));
    let sends = capacity_sends(&first.frames);
    assert_eq!(
        sends,
        [
            sends[0].clone(),
            format!("{}-admission-1", sends[0]),
            format!("{}-admission-2", sends[0]),
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn service_tier_sidekick_lane_sends_the_routed_tier() {
    let mut probe = probe(Replies::default()).await;
    probe.session.send("read the change".into()).await.unwrap();
    let frames = probe.frames.lock().unwrap();
    let send = frames
        .iter()
        .find(|frame| frame["method"] == "session.send")
        .unwrap();
    assert_eq!(send["params"]["service_tier"], "fast");
}

#[tokio::test(start_paused = true)]
async fn citation_transcript_wait_is_bounded_even_when_broca_never_replies() {
    let probe = probe(Replies {
        hang: Some("session.read"),
        ..Replies::default()
    })
    .await;
    let start = tokio::time::Instant::now();
    let reads = tokio::time::timeout(
        Duration::from_secs(31),
        session_reads(
            &probe.shared,
            &probe.shared.caller_directory,
            "citation-probe",
        ),
    )
    .await
    .expect("citation transcript collection exceeded its 30s bound");
    assert!(reads.is_empty());
    assert_eq!(start.elapsed(), Duration::from_secs(30));
    assert!(probe
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|call| call == "session.read"));
}

#[tokio::test(start_paused = true)]
async fn queued_turn_recovers_completed_run_after_an_unreadable_send_status_reply() {
    let mut probe = probe(Replies::default()).await;
    let started = tokio::time::Instant::now();
    let answer = probe
        .session
        .send("plan".into())
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    assert_eq!(answer, "the final answer");
    assert!(started.elapsed() < Duration::from_secs(60));
    let calls = probe.calls.lock().unwrap();
    assert_eq!(
        calls.iter().filter(|call| *call == "session.send").count(),
        1
    );
    assert!(calls.iter().any(|call| call == "session.send_status"));
    assert_eq!(calls.iter().filter(|call| *call == "run.status").count(), 2);
}

async fn assert_spending_status_loss(gone: bool) {
    let since = now_ms();
    let runner_wait = json!({"state":"pending", "send_awaits": {
        "party":"runner", "reason":"spend_check", "since_ms":since, "deadline_ms":since + 500
    }});
    let fresh_for = Duration::from_secs(31 * 60);
    let started = tokio::time::Instant::now();
    let mut probe = probe(Replies {
        send_reply: Some(runner_wait.clone()),
        follow: runner_wait,
        follow_error: gone.then(|| json!({"code":"unknown_module", "message":"runner removed"})),
        follow_after: Some((started + fresh_for, json!({"state":"unknown"}))),
        ..Replies::default()
    })
    .await;
    let bounds = if gone {
        Duration::from_secs(60)
    } else {
        fresh_for + Duration::from_secs(31 * 60)
    };
    let error = tokio::time::timeout(bounds, probe.session.send("plan".into()))
        .await
        .expect("spending check did not stop after status was lost")
        .unwrap_err();
    assert_eq!(error.code, "outcome_unknown");
    if !gone {
        assert!(started.elapsed() >= fresh_for + Duration::from_secs(30 * 60));
    }
    let calls = probe.calls.lock().unwrap();
    assert!(calls.iter().any(|call| call == "session.send_status"));
    assert_eq!(
        calls.iter().filter(|call| *call == "session.send").count(),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn sidekick_spending_status_gone_ends_without_another_send() {
    assert_spending_status_loss(true).await;
}

#[tokio::test(start_paused = true)]
async fn sidekick_spending_status_missing_ends_without_another_send() {
    assert_spending_status_loss(false).await;
}

#[tokio::test(start_paused = true)]
async fn host_unavailable_sidekick_send_ends_without_account_or_model_refusal() {
    for terminal in crate::llm_runner_consumer::send_terminal_0853_tests::not_delivered_samples() {
        for direct in [false, true] {
            let mut probe = probe(Replies {
                send_reply: direct.then(|| terminal.clone()),
                follow: terminal.clone(),
                ..Replies::default()
            })
            .await;
            let error = probe.session.send("plan".into()).await.unwrap_err();
            assert_eq!(error.code, "send_not_delivered");
            assert_eq!(error.message, terminal["reason"].as_str().unwrap());
            assert!(error.transient.is_none());
            assert!(error.runner_interruption());
            let calls = probe.calls.lock().unwrap();
            assert_eq!(
                calls.iter().filter(|call| *call == "session.send").count(),
                1
            );
            assert_eq!(
                calls
                    .iter()
                    .filter(|call| *call == "session.send_status")
                    .count(),
                usize::from(!direct)
            );
            assert!(!calls.iter().any(|call| matches!(
                call.as_str(),
                "run.status" | "run.cancel" | "session.retract" | "session.read"
            )));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn reader_0854_sidekick_handover_error_is_not_retryable_or_interrupted() {
    for error in crate::llm_runner_consumer::reader_0854_tests::handover_errors() {
        let mut probe = probe(Replies {
            follow: json!({"state":"finished", "run_id":"run-1", "reason":"error"}),
            run_status: json!({"run_id":"run-1", "state":"error", "error":error}),
            ..Replies::default()
        })
        .await;
        let failure = probe.session.send("plan".into()).await.unwrap_err();
        assert_eq!(failure.code, "provider_error");
        assert!(failure.message.contains("prompt hand-over failed"));
        assert!(failure.transient.is_none());
        assert!(!failure.runner_interruption());
        assert_eq!(
            probe
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|call| *call == "session.send")
                .count(),
            1
        );
    }
}

#[tokio::test(start_paused = true)]
async fn queued_refusal_sidekick_harvest_keeps_routing_code_and_retry_hint() {
    use crate::broca_queued_refusal_samples::sample;
    for hint in [None, Some(2.5)] {
        let mut status = sample("after.run.status.json");
        if let Some(seconds) = hint {
            status["error"]["retry_after_secs"] = json!(seconds);
            status["error"]["resets_at_ms"] = json!(now_ms() + 2_500);
        }
        let mut probe = probe(Replies {
            follow: sample("after.send.status.json"),
            run_status: status,
            ..Replies::default()
        })
        .await;
        let error = probe.session.send("plan".into()).await.unwrap_err();
        assert_eq!(error.code, "routing_unavailable");
        let transient = error.transient.unwrap();
        assert!(transient.same_route);
        assert_eq!(transient.retry_after, hint.map(Duration::from_secs_f64));
        let calls = probe.calls.lock().unwrap();
        assert_eq!(
            calls.iter().filter(|call| *call == "session.send").count(),
            1
        );
        assert_eq!(
            calls
                .iter()
                .filter(|call| *call == "session.send_status")
                .count(),
            1
        );
    }
}

#[tokio::test(start_paused = true)]
async fn broca_generation_sidekick_turn_keeps_completed_answer() {
    use crate::broca_generation_samples as samples;
    for &(name, bytes) in samples::SAMPLES {
        let status: Value = cortexkit_role_llm_runner::wire::read_reply(bytes).unwrap();
        samples::assert_usage(name, &status["usage"]);
        let mut probe = probe(Replies {
            follow: json!({"state":"active", "run_id":"sample"}),
            run_status: status,
            ..Replies::default()
        })
        .await;
        let answer = probe
            .session
            .send("plan".into())
            .await
            .unwrap_or_else(|error| panic!("{name}: {}: {}", error.code, error.message));
        assert_eq!(answer, "the final answer", "{name}");
        assert_eq!(
            probe
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|call| *call == "run.status")
                .count(),
            1,
            "{name}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn broca_contract_0748_sidekick_turn() {
    use crate::broca_contract_0748_fixtures as samples;
    for &(family, result_bytes, status_bytes) in samples::FINISH {
        for bytes in [result_bytes, status_bytes] {
            let mut probe = probe(Replies {
                follow: json!({"state":"active", "run_id": samples::run_id(result_bytes)}),
                run_status: samples::result(bytes),
                ..Replies::default()
            })
            .await;
            // Every recorded family stopped at the output limit (`finish: "length"`),
            // so the reply is a cut prefix: it is refused as incomplete, with the
            // text that arrived kept as an excerpt, never returned as an answer.
            let error = probe.session.send("plan".into()).await.unwrap_err();
            assert_eq!(error.code, "output_limit", "{family}");
            assert!(
                error.message.contains("the final answer"),
                "{family}: {error:?}"
            );
            assert!(probe
                .calls
                .lock()
                .unwrap()
                .iter()
                .any(|call| call == "run.status"));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn queued_turn_recovers_completed_run_after_pending_unknown_or_unanswered_receipts() {
    for follow in [
        json!({"state":"pending","submission_id":"still-queued"}),
        json!({"state":"future_receipt"}),
    ] {
        let mut probe = probe(Replies {
            follow,
            ..Default::default()
        })
        .await;
        assert_eq!(
            probe.session.send("plan".into()).await.unwrap(),
            "the final answer"
        );
    }
    let mut probe = probe(Replies {
        hang: Some("session.send_status"),
        ..Default::default()
    })
    .await;
    assert_eq!(
        probe.session.send("plan".into()).await.unwrap(),
        "the final answer"
    );
}

#[tokio::test(start_paused = true)]
async fn broca_service_tier_run_following_keeps_completed_answer() {
    use crate::broca_service_tier_samples as samples;
    for &(name, bytes) in samples::RUN_SAMPLES {
        let status: Value = cortexkit_role_llm_runner::wire::read_reply(bytes).unwrap();
        let mut probe = probe(Replies {
            follow: json!({"state":"active", "run_id":samples::run_id(name)}),
            run_status: status,
            ..Replies::default()
        })
        .await;
        assert_eq!(
            probe.session.send("plan".into()).await.unwrap(),
            "the final answer",
            "{name}"
        );
        assert_eq!(
            probe
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|call| *call == "run.status")
                .count(),
            1,
            "{name}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn thalamus_chatgpt_usage_limit_sidekick_reroutes_without_sleeping_to_the_reset() {
    let status: Value = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/thalamus-chatgpt-usage-limit-v1/run-status.json"
    ))
    .unwrap();
    let mut probe = probe(Replies {
        follow: json!({"state":"active", "run_id":"r1"}),
        run_status: status,
        ..Replies::default()
    })
    .await;
    let error = probe.session.send("plan".into()).await.unwrap_err();
    assert_eq!(error.code, "account_limit_exhausted");
    let detail = error
        .detail
        .as_ref()
        .expect("the account reset belongs in the turn error detail");
    assert_eq!(detail["class"], "provider_unavailable");
    assert_eq!(detail["provider_code"], "account_limit_exhausted");
    assert_eq!(detail["resets_at_ms"], 1_797_653_100_000_i64);
    assert_eq!(detail["provider_detail_code"], "usage_limit_reached");
    assert_eq!(detail["limit_window"], "seven_day");
    assert!(detail.get("message").is_none());
    assert!(error
        .transient
        .as_ref()
        .is_some_and(|retry| !retry.same_route));
    let calls = probe.calls.lock().unwrap();
    assert_eq!(calls.iter().filter(|call| *call == "run.status").count(), 1);
    assert!(!calls
        .iter()
        .any(|call| call == "run.result" || call == "run.cancel"));
}

#[tokio::test(start_paused = true)]
async fn account_continue_sidekick_turn_keeps_terminal_account_limit_error() {
    use crate::broca_account_continue_samples as samples;
    for sample in samples::SAMPLES {
        let mut probe = probe(Replies {
            follow: json!({"state":"active", "run_id":"r1"}),
            run_status: samples::body(sample.status),
            ..Replies::default()
        })
        .await;
        let error = probe.session.send("plan".into()).await.unwrap_err();
        assert_eq!(error.code, "account_limit_exhausted", "{}", sample.name);
        assert!(
            error
                .message
                .contains("the account's usage window is spent"),
            "{}",
            error.message
        );
        let calls = probe.calls.lock().unwrap();
        assert_eq!(calls.iter().filter(|call| *call == "run.status").count(), 1);
        assert!(!calls.iter().any(|call| call == "run.result"));
    }
}

#[tokio::test(start_paused = true)]
async fn cache_write_split_sidekick_turn_reports_unchanged_usage() {
    use crate::broca_cache_write_split_samples::{Sample, PAIRS};
    for pair in PAIRS {
        let mut usages = Vec::new();
        for sample in [&pair.before, &pair.after] {
            let mut probe = probe_with_decision(
                Replies {
                    follow: json!({"state":"active", "run_id":"cache-run"}),
                    run_status: Sample::body(sample.status),
                    ..Replies::default()
                },
                None,
                Some("cache-split-decision"),
            )
            .await;
            probe
                .shared
                .manager
                .store
                .routing_report_register_decision("cache-split-decision", None, now_ms())
                .unwrap();
            assert_eq!(
                probe.session.send("plan".into()).await.unwrap(),
                "the final answer"
            );
            let conn =
                rusqlite::Connection::open(&probe.shared.manager.core_ctx.sqlite_path).unwrap();
            let raw: String = conn.query_row(
                "SELECT usage_json FROM routing_report_run WHERE decision_id='cache-split-decision' AND run_id='cache-run'",
                [], |row| row.get(0)).unwrap();
            let usage: Value = serde_json::from_str(&raw).unwrap();
            assert_eq!(usage["input_tokens"], pair.expected_usage().input_tokens);
            assert_eq!(
                usage["cache_write_tokens"],
                pair.expected_usage().cache_write_tokens
            );
            assert_eq!(usage["output_tokens"], pair.expected_usage().output_tokens);
            usages.push(usage);
        }
        assert_eq!(usages[0], usages[1], "{}", pair.name);
    }
}

struct UsageRouting(tokio::sync::mpsc::UnboundedSender<crate::routing_wire::NativeUsageFacts>);

impl crate::routing_cooldown::RouteCooldownRecorder for UsageRouting {
    fn record_cooldown<'a>(
        &'a self,
        _: crate::routing_cooldown::RouteCooldownUpdate,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }

    fn select_route<'a>(
        &'a self,
        _: RouteSelectInput,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<crate::routing_cooldown::RouteSelectResult, String>,
                > + Send
                + 'a,
        >,
    > {
        unreachable!("the probe opens its session with a fixed route")
    }

    fn record_usage<'a>(
        &'a self,
        facts: crate::routing_wire::NativeUsageFacts,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async move {
            self.0.send(facts).unwrap();
            Ok(())
        })
    }
}

#[tokio::test(start_paused = true)]
async fn finished_sidekick_run_reports_generation_duration_and_requested_tier() {
    use crate::broca_service_tier_samples as samples;
    for &(name, bytes) in samples::RUN_SAMPLES {
        let status = cortexkit_role_llm_runner::wire::read_reply(bytes).unwrap();
        let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
        let mut probe = probe_with_routing(
            Replies {
                follow: json!({"state":"active", "run_id":samples::run_id(name)}),
                run_status: status,
                ..Replies::default()
            },
            Some(Arc::new(UsageRouting(sent))),
        )
        .await;
        assert_eq!(
            probe.session.send("plan".into()).await.unwrap(),
            "the final answer",
            "{name}"
        );
        let entries = if name.contains("-conflicting") { 2 } else { 1 };
        for index in 0..entries {
            let facts = tokio::time::timeout(Duration::from_secs(1), received.recv())
                .await
                .expect("the finished sidekick run must report a speed sample")
                .unwrap();
            assert_eq!(
                facts.message_id,
                format!("{}:gen:{index}", samples::run_id(name))
            );
            assert!(
                facts.input_tokens.is_none(),
                "timing must not duplicate accounting"
            );
            crate::routing_fixture_bodies::assert_native("speed_observation", &facts);
        }
        assert!(received.try_recv().is_err(), "{name}");
    }
}

#[tokio::test(start_paused = true)]
async fn an_idle_session_cannot_complete_a_foreign_or_older_run() {
    for replies in [
        Replies {
            foreign_run: true,
            ..Default::default()
        },
        Replies {
            old_prompt: true,
            ..Default::default()
        },
    ] {
        let mut probe = probe(replies).await;
        let started = tokio::time::Instant::now();
        let error = probe.session.send("plan".into()).await.unwrap_err();
        assert_eq!(error.code, "ended_run_unsettled", "{}", error.message);
        assert!(started.elapsed() < Duration::from_secs(240));
    }
}

struct Warnings(Arc<Mutex<Vec<String>>>);

#[test]
fn unsettled_status_logs_once_per_turn_and_level_without_the_wire_dump() {
    use crate::llm_runner_consumer::LlmRunnerStatusSnapshot;
    let captured = crate::log_capture::LogCapture::default();
    let _subscriber = tracing::subscriber::set_default(captured.clone());
    let mut polls = TurnPolls::default();
    let mut status = LlmRunnerStatusSnapshot {
        state: Some(LlmRunnerLineageRunState::Active),
        ..Default::default()
    };
    let wire = json!({"state":"active", "usage":{"steps":3,"by_model":[{"irrelevant":"secret-dump"}]}, "last_event":"tool_call"}).to_string();
    for _ in 0..3 {
        polls.status_unsettled("session", "send", &status, Some(&wire));
    }
    // A live observation must not suppress a later warning about an ended run.
    polls.ended("run ended".into());
    status.state = Some(LlmRunnerLineageRunState::Completed);
    for _ in 0..3 {
        polls.status_unsettled("session", "send", &status, Some(&wire));
    }
    let entries = captured.entries();
    assert_eq!(entries.len(), 2, "{entries:?}");
    assert_eq!(entries[0].0, tracing::Level::DEBUG);
    assert_eq!(entries[1].0, tracing::Level::WARN);
    for (_, line) in &entries {
        assert!(line.contains("sidekick turn observation did not settle the turn"));
        assert!(line.contains("steps") && line.contains('3'));
        assert!(line.contains("last_event") && line.contains("tool_call"));
        assert!(!line.contains("secret-dump") && !line.contains("by_model"));
    }
    let mut next_turn = TurnPolls::default();
    next_turn.status_unsettled("session", "next-send", &status, Some(&wire));
    assert_eq!(captured.entries().len(), 3);
}

#[test]
fn a_run_status_with_the_models_answer_stays_out_of_the_log() {
    use crate::llm_runner_consumer::LlmRunnerStatusSnapshot;
    let captured = crate::log_capture::LogCapture::default();
    let _subscriber = tracing::subscriber::set_default(captured.clone());
    let status = LlmRunnerStatusSnapshot::default();
    let wire = json!({"result":{"state":"future_state", "structured_output":{"value":{"answer":"marker words"}}}}).to_string();
    let mut polls = TurnPolls::default();
    polls.ended_status(&status, Some(&wire));
    assert!(polls.ended_observation.contains("marker words"));
    assert!(polls.ended_log.contains("future_state"));
    assert!(!polls.ended_log.contains("marker"), "{}", polls.ended_log);
    let error = polls.failed(
        "session",
        "send",
        "status_unrecognized",
        &status,
        Some(&wire),
    );
    // The caller still reads the runner's whole answer.
    assert_eq!(error.message, wire);
    let entries = captured.entries();
    assert_eq!(entries.len(), 1, "{entries:?}");
    assert!(entries[0].1.contains("future_state"), "{entries:?}");
    assert!(!entries[0].1.contains("marker"), "{entries:?}");
    let line = stage_failure(&error);
    assert!(line.contains("status_unrecognized"), "{line}");
    assert!(!line.contains("marker"), "{line}");
}

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields(String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                use std::fmt::Write;
                write!(self.0, " {}={value:?}", field.name()).unwrap();
            }
        }
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
}

#[tokio::test(start_paused = true)]
async fn ended_run_without_a_settleable_status_is_logged_once_and_bounded() {
    let warnings = Arc::new(Mutex::new(Vec::new()));
    let _subscriber = tracing::subscriber::set_default(Warnings(warnings.clone()));
    let mut probe = probe(Replies {
        run_status: json!({"state":"future_end_state", "new_field":42}),
        ..Default::default()
    })
    .await;
    let started = tokio::time::Instant::now();
    let error = probe.session.send("plan".into()).await.unwrap_err();
    assert_eq!(error.code, "ended_run_unsettled", "{}", error.message);
    assert!(error.message.contains("session.read lineage"));
    assert!(started.elapsed() >= ENDED_RUN_GRACE);
    assert!(started.elapsed() < Duration::from_secs(240));
    let warnings = warnings.lock().unwrap();
    for path in [
        "send_follow_failed",
        "status_unsettled",
        "ended_run_unsettled",
    ] {
        let entries = warnings
            .iter()
            .filter(|entry| entry.contains(&format!("path=\"{path}\"")))
            .collect::<Vec<_>>();
        assert_eq!(entries.len(), 1, "{warnings:?}");
        assert!(entries[0].contains("session="));
        assert!(entries[0].contains("send="));
        assert!(entries[0].contains("observation="));
    }
    assert!(warnings
        .iter()
        .any(|entry| entry.contains("future_end_state")));
    assert!(warnings
        .iter()
        .any(|entry| entry.contains("completed") || entry.contains("Completed")));
}

#[tokio::test(start_paused = true)]
async fn definitive_read_and_status_errors_end_with_named_reasons() {
    for (replies, expected) in [
        (
            Replies {
                page_error: true,
                ..Default::default()
            },
            "read_failed",
        ),
        (
            Replies {
                status_error: true,
                ..Default::default()
            },
            "status_failed",
        ),
    ] {
        let warnings = Arc::new(Mutex::new(Vec::new()));
        let _subscriber = tracing::subscriber::set_default(Warnings(warnings.clone()));
        let mut probe = probe(replies).await;
        let started = tokio::time::Instant::now();
        let error = probe.session.send("plan".into()).await.unwrap_err();
        assert_eq!(error.code, expected, "{}", error.message);
        assert!(started.elapsed() < Duration::from_secs(60));
        let warnings = warnings.lock().unwrap();
        let entry = warnings
            .iter()
            .find(|entry| entry.contains(&format!("path=\"{expected}\"")))
            .unwrap();
        assert!(
            entry.contains(&format!(
                "observation={:?}",
                bounded_runner_observation(&error.message)
            )),
            "{entry}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn unrecognized_receipt_logs_the_exact_bounded_wire_reply() {
    let warnings = Arc::new(Mutex::new(Vec::new()));
    let _subscriber = tracing::subscriber::set_default(Warnings(warnings.clone()));
    let follow = json!({"state":"future_receipt", "zz_future":"é".repeat(400)});
    let wire = serde_json::to_string(&json!({"result":follow})).unwrap();
    let mut probe = probe(Replies {
        follow,
        ..Default::default()
    })
    .await;
    assert_eq!(
        probe.session.send("plan".into()).await.unwrap(),
        "the final answer"
    );
    let warnings = warnings.lock().unwrap();
    let entries = warnings
        .iter()
        .filter(|entry| entry.contains("path=\"send_unknown\""))
        .collect::<Vec<_>>();
    assert_eq!(entries.len(), 1);
    let excerpt = bounded_runner_observation(&wire);
    assert!(excerpt.len() <= 300);
    assert!(excerpt.len() >= 298);
    assert!(
        entries[0].contains(&format!("observation={excerpt:?}")),
        "{}",
        entries[0]
    );
    assert!(entries[0].contains("session="));
    assert!(entries[0].contains("send="));
    assert!(!entries[0].contains(&"é".repeat(400)));
}

#[tokio::test(start_paused = true)]
async fn an_unrecognized_live_status_or_wrong_run_ends_with_a_named_reason() {
    let mut unknown = probe(Replies {
        session_state: "unknown",
        live_lineage: true,
        ..Default::default()
    })
    .await;
    assert_eq!(
        unknown.session.send("plan".into()).await.unwrap_err().code,
        "outcome_unknown"
    );
    for (run_status, expected) in [
        (json!({"state":"new_live_state"}), "status_unrecognized"),
        (json!({}), "status_unrecognized"),
        (
            json!({"state":"completed", "run_id":"someone-elses-run"}),
            "status_run_mismatch",
        ),
    ] {
        let mut probe = probe(Replies {
            follow: json!({"state":"active", "run_id":"this-turn"}),
            run_status,
            live_lineage: true,
            ..Default::default()
        })
        .await;
        let error = probe.session.send("plan".into()).await.unwrap_err();
        assert_eq!(error.code, expected, "{}", error.message);
    }
}

#[test]
fn ended_run_status_is_not_hidden_by_additive_wait_metadata() {
    use crate::llm_runner_consumer::{
        decode_run_status_with_held_calls_for_test, read_snapshot_from_wire_value,
    };
    let read = read_snapshot_from_wire_value(json!({"history_version":1,"incarnation":"record-test","messages":[{"ordinal":1,"mid":"m1","message":{"role":"assistant","content":[{"type":"text","text":"answer"}]}}],"lineage_state":{}})).unwrap();
    for state in [
        "completed",
        "max_steps",
        "cancelled",
        "interrupted",
        "error",
        "budget_exhausted",
        "context_ceiling",
        "transform_unavailable",
    ] {
        let status = decode_run_status_with_held_calls_for_test(
            json!({
                "state":state,
                "deadline_ms":u64::MAX,
                "held_calls":[{"call_key":"c","tool":"read","provider":"p","reason":"future_wait","held_at_ms":1}],
                "auth_selection":{"credential_id":"chatgpt:openai", "extra":true},
                "future_field":true
            }),
            true,
        );
        assert!(!status.runner_wait(), "{state}");
        assert!(
            short_call_status_outcome("openai", &read, &status).is_some(),
            "{state}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn later_lane_turns_keep_the_session_and_variant_but_inherit_system_and_tools() {
    let mut probe = probe(Replies::default()).await;
    for _ in 0..2 {
        assert_eq!(
            probe.session.send("plan".into()).await.unwrap(),
            "the final answer"
        );
    }
    let frames = probe.frames.lock().unwrap();
    let sends = frames
        .iter()
        .filter(|frame| frame["method"] == "session.send")
        .map(|frame| &frame["params"])
        .collect::<Vec<_>>();
    assert_eq!(sends.len(), 2);
    assert!(sends[0]["system"]
        .as_str()
        .is_some_and(|system| !system.is_empty()));
    assert_eq!(sends[0]["tools"], json!([]));
    assert!(sends[1].get("system").is_none());
    assert!(sends[1].get("tools").is_none());
    assert_ne!(sends[0]["send_id"], sends[1]["send_id"]);
    assert_eq!(sends[0]["model"], sends[1]["model"]);
    assert!(sends[0]["model"].to_string().contains("xhigh"));
    for send in sends {
        assert!(send.get("stop_when").is_none(), "{send}");
        assert!(send.get("context_limit").is_none(), "{send}");
        assert!(
            send["generation"].get("max_output_tokens").is_none(),
            "{send}"
        );
    }
    assert_eq!(probe.shared.opened.lock().unwrap().len(), 1);
}

/// Every lane session's loop takes its answer from the final assistant text
/// after a turn's tool calls. broca's captured outage error, with its
/// extended siblings, decodes and leaves that answer intact.
#[test]
fn captured_extended_tool_outage_turn_still_yields_its_final_answer() {
    let snapshot = crate::llm_runner_consumer::snapshot_from_inline_fixture(
        crate::broca_tool_outage_samples::read_answer(),
    )
    .expect("the extended tool error leaves the read decodable");
    assert_eq!(turn_answer(&snapshot.messages).unwrap(), "done");
    // Cut after the failed result, the turn has no final answer yet; the result
    // itself is never taken for one.
    let through_result =
        &snapshot.messages[..=crate::broca_tool_outage_samples::RESULT_ORDINAL as usize];
    assert!(turn_answer(through_result).is_err());
}

#[test]
fn provider_fallback_sidekick_answer_harvest() {
    use crate::broca_provider_fallback_samples::{self as samples, as_read_answer, captures};
    for (_, answer) in captures() {
        let snapshot = crate::llm_runner_consumer::snapshot_from_inline_fixture(as_read_answer(
            answer.clone(),
        ))
        .unwrap();
        samples::assert_messages(&snapshot.messages, &answer);
        assert_eq!(turn_answer(&snapshot.messages).unwrap(), "done");
        assert!(turn_answer(&snapshot.messages[..3]).is_err());
    }
}

#[test]
fn broca_tool_routes_1128_sidekick_only_takes_assistant_text_as_the_answer() {
    use crate::llm_runner_consumer::{parse_envelope, read_snapshot_from_wire_value};

    let completed = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-tool-routes-1128/session_read.reply.json"
    ));
    let interrupted = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-tool-routes-1128/interrupted_session_read.reply.json"
    ));
    let answered_error = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-tool-routes-1128/session_read_answered_error.reply.json"
    ));
    let read = |bytes| {
        read_snapshot_from_wire_value(parse_envelope("session.read", bytes).unwrap())
            .unwrap()
            .messages
    };
    for bytes in [completed.as_slice(), answered_error.as_slice()] {
        let messages = read(bytes);
        assert_eq!(turn_answer(&messages).unwrap(), "done");
        // A tool result on the page is not an answer before the final assistant message appears.
        assert!(turn_answer(&messages[..3]).is_err());
    }
    assert!(turn_answer(&read(interrupted.as_slice())).is_err());
}

#[test]
fn broca_read_role_sidekick_answer_harvest() {
    use crate::broca_read_role_samples as samples;
    for (name, answer) in samples::reads() {
        let snapshot =
            crate::llm_runner_consumer::read_snapshot_from_wire_value(answer.clone()).unwrap();
        let legacy = crate::llm_runner_consumer::read_snapshot_from_wire_value(
            samples::without_roles(answer),
        )
        .unwrap();
        assert_eq!(snapshot.messages, legacy.messages, "{name}");
        let result = turn_answer(&snapshot.messages);
        if snapshot
            .messages
            .iter()
            .any(|message| message.message_id.as_deref() == Some("m3"))
        {
            assert_eq!(result.unwrap(), "synthetic role answer", "{name}");
        } else {
            assert!(
                result.is_err(),
                "a prompt or tool output is not the answer: {name}"
            );
        }
    }
}

#[test]
fn broca_send_ids_sidekick_answer_harvest() {
    use crate::broca_send_ids_samples as samples;
    for name in samples::READS {
        let mut messages = Vec::new();
        for version in ["before", "after"] {
            let snapshot = crate::llm_runner_consumer::read_snapshot_from_wire_value(
                samples::body(version, name),
            )
            .unwrap();
            assert_eq!(
                turn_answer(&snapshot.messages).unwrap(),
                "synthetic answer",
                "{version}/{name}"
            );
            assert_eq!(snapshot.messages.len(), 15);
            messages.push(snapshot.messages);
        }
        assert_eq!(messages[0], messages[1], "{name}");
    }
}

#[test]
fn broca_media_sidekick_answer_harvest() {
    for (_, answer) in crate::broca_media_samples::read_answers() {
        let snapshot = crate::llm_runner_consumer::snapshot_from_inline_fixture(
            crate::broca_provider_fallback_samples::as_read_answer(answer),
        )
        .unwrap();
        crate::broca_media_samples::assert_messages(&snapshot.messages);
        assert_eq!(turn_answer(&snapshot.messages).unwrap(), "seen");
        assert!(turn_answer(&snapshot.messages[..5]).is_err());
    }
}

#[test]
fn rich_ui_stamp_sidekick_answer_harvest() {
    use crate::broca_rich_ui_stamp_samples::{self as samples, read_answers};
    for (_, answer) in read_answers() {
        let snapshot = crate::llm_runner_consumer::snapshot_from_inline_fixture(answer).unwrap();
        samples::assert_messages(&snapshot.messages);
        assert_eq!(turn_answer(&snapshot.messages).unwrap(), "answer");
    }
}

#[tokio::test(start_paused = true)]
async fn active_turn_persists_progress_from_existing_reads_without_view_polling() {
    let Probe {
        mut session,
        shared,
        calls,
        _cancel: cancel,
        ..
    } = probe(Replies {
        progress: true,
        follow: json!({"state":"active","run_id":"run-polled"}),
        run_status: json!({"state":"active","run_id":"run-polled","step":{
            "step_id":2,"started_at_ms":200,"attempt":1,"attempt_started_at_ms":200,
            "last_content_at_ms":400
        }}),
        ..Default::default()
    })
    .await;
    let turn = tokio::spawn(async move { session.send("inspect source".into()).await });
    let mut observed = None;
    for _ in 0..120 {
        observed = shared
            .manager
            .store
            .sidekick_progress_sessions("sk_poll_probe")
            .unwrap()
            .1
            .into_iter()
            .find_map(|session| session.progress);
        if observed.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let observed = observed.unwrap_or_else(|| {
        panic!(
            "the active turn must persist existing reads; calls={:?}",
            calls.lock().unwrap()
        )
    });
    assert_eq!(observed.steps_finished, Some(1));
    assert_eq!(observed.last_tool.as_deref(), Some("read"));
    assert!(observed.last_tool_at_ms.is_some());
    assert_eq!(observed.silent_since_ms, Some(400));
    assert!(!turn.is_finished());
    let calls_before = calls.lock().unwrap().len();
    let progress = shared
        .manager
        .sidekick_task_progress(
            "sk_poll_probe",
            prefrontal_core_store::awaited_work::sidekick::ItemState::Open,
            500,
        )
        .unwrap();
    assert_eq!(progress[0]["silent_for_ms"], 100);
    assert_eq!(
        calls.lock().unwrap().len(),
        calls_before,
        "display reads must not poll Broca"
    );
    cancel.send(true).unwrap();
    assert_eq!(turn.await.unwrap().unwrap_err().code, "cancelled");
    let cleared = shared
        .manager
        .store
        .sidekick_progress_sessions("sk_poll_probe")
        .unwrap()
        .1;
    assert_eq!(cleared[0].progress.as_ref().unwrap().silent_since_ms, None);
}

#[tokio::test]
async fn host_refused_sidekick_direct_and_queued_sends_end_without_resend() {
    for queued in [false, true] {
        let sample = crate::llm_runner_consumer::send_terminal_0853_tests::host_refused_samples()
            .remove(usize::from(queued));
        let mut probe = probe_with_routing(
            Replies {
                send_reply: (!queued).then_some(sample.clone()),
                follow: sample,
                ..Replies::default()
            },
            None,
        )
        .await;
        let error = probe
            .session
            .send("Please review this change.".into())
            .await
            .unwrap_err();
        assert_eq!(error.code, "host_refused");
        assert!(error.message.contains("host_refused"));
        assert!(!error.runner_interruption());
        assert_eq!(
            probe
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|method| method.as_str() == "session.send")
                .count(),
            1
        );
    }
}

use prefrontal_base::test_support::{host_frame_lists, steer_frame_claude_code};

#[test]
fn steer_frame_claude_code_sidekick_recovers_the_persons_request() {
    for sample in steer_frame_claude_code::steer_frames() {
        let run = sample.entry["run"]["run_id"].as_str().unwrap();
        let at = sample.entry["written_at"].as_i64().unwrap();
        for (entry, expected) in [
            (sample.entry.clone(), true),
            (sample.without_host_frame(), false),
        ] {
            let page = crate::llm_runner_consumer::read_page_from_wire_value(json!({
                "messages": [entry], "history_version": 1, "incarnation": "steer-frames",
                "lineage_state": {"last_run_id":run, "state":"completed"}
            }))
            .unwrap();
            assert_eq!(
                recoverable_turn_run(&page, run, at),
                expected,
                "steer-{}",
                sample.number
            );
        }
    }
}

#[test]
fn steer_frame_claude_code_sidekick_never_reuses_answer_before_the_steer() {
    for sample in steer_frame_claude_code::steer_frames() {
        let messages =
            |entry| {
                crate::llm_runner_consumer::read_snapshot_from_wire_value(json!({
            "messages": [{"mid":"previous-answer", "ordinal":1,
                          "message":{"role":"assistant", "content":"previous answer"}}, entry],
            "history_version": 1, "incarnation": "steer-frames"
        })).unwrap().messages
            };
        let unframed = messages(sample.without_host_frame());
        let framed = messages(sample.entry);
        assert_eq!(
            framed[1].parts,
            [CanonicalPart::Text { text: sample.words }],
            "steer-{}",
            sample.number
        );
        assert_eq!(
            turn_answer(&framed).unwrap_err().code,
            "no_output",
            "steer-{}",
            sample.number
        );
        assert_eq!(turn_answer(&unframed).unwrap(), "previous answer");
    }
}

#[test]
fn host_frame_list_sidekick_counts_distinct_verified_requests() {
    for case in host_frame_lists::host_frame_lists() {
        let at = case.entry["written_at"].as_i64().unwrap();
        let raw = json!({
            "messages": [{"mid":"previous-answer", "ordinal":1,
                          "message":{"role":"assistant", "content":"previous answer"}}, case.entry],
            "history_version": 1, "incarnation": "host-frame-list",
            "lineage_state": {"last_run_id":"sidekick-run", "state":"completed"}
        });
        let page = crate::llm_runner_consumer::read_page_from_wire_value(raw.clone());
        let snapshot = crate::llm_runner_consumer::read_snapshot_from_wire_value(raw);
        let Some(expected) = case.words else {
            assert!(page.is_err() && snapshot.is_err(), "{}", case.name);
            continue;
        };
        assert_eq!(
            recoverable_turn_run(&page.unwrap(), "sidekick-run", at),
            !expected.is_empty(),
            "{}",
            case.name
        );
        let messages = snapshot.unwrap().messages;
        let people: Vec<_> = messages
            .iter()
            .filter(|message| message.role == "user" && !message.notice)
            .collect();
        assert_eq!(people.len(), expected.len(), "{}", case.name);
        for (message, (_, text)) in people.into_iter().zip(expected) {
            assert_eq!(
                message.parts,
                [CanonicalPart::Text {
                    text: (*text).into()
                }]
            );
        }
        if expected.is_empty() {
            assert_eq!(turn_answer(&messages).unwrap(), "previous answer");
        } else {
            assert_eq!(turn_answer(&messages).unwrap_err().code, "no_output");
        }
    }
}

#[test]
fn recorded_host_frames_sidekick_counts_each_person_message_once() {
    for case in host_frame_lists::recorded_host_frames() {
        let words = case.words.unwrap();
        let at = case.entry["written_at"].as_i64().unwrap();
        let run = case.entry["run"]["run_id"].as_str().unwrap();
        let page = crate::llm_runner_consumer::read_page_from_wire_value(json!({
            "messages": [{"mid":"previous-answer", "ordinal":1,
                          "message":{"role":"assistant", "content":"previous answer"}}, case.entry],
            "history_version": 1, "incarnation": "host-frames-v1",
            "lineage_state": {"last_run_id":run, "state":"completed"}
        }))
        .unwrap_or_else(|err| panic!("{}: {err}", case.name));
        assert_eq!(
            page.messages
                .iter()
                .map(|row| row.person_message_count())
                .sum::<usize>(),
            words.len(),
            "{}",
            case.name
        );
        assert!(recoverable_turn_run(&page, run, at), "{}", case.name);
        let messages = crate::llm_runner_consumer::read_snapshot_from_page(page).messages;
        let people: Vec<_> = messages
            .iter()
            .filter(|row| row.role == "user" && !row.notice)
            .map(|row| row.parts.as_slice())
            .collect();
        let expected: Vec<_> = words
            .iter()
            .map(|(_, text)| {
                [CanonicalPart::Text {
                    text: (*text).into(),
                }]
            })
            .collect();
        assert_eq!(people, expected, "{}", case.name);
        assert_eq!(
            turn_answer(&messages).unwrap_err().code,
            "no_output",
            "{}",
            case.name
        );
    }
}

/// Open a scoped stand-in for a map session of the probe's call, and a guard
/// for one abandoned turn whose run is still active.
async fn abandoned_scoped_turn(probe: &Probe, session: &str) -> AbandonedSendGuard {
    let shared = &probe.shared;
    let root = shared.caller_directory.clone();
    let tools = [json!({"name":"read","module":"aft"})];
    let scope = session_scope::register(
        shared.manager.store.clone(),
        session_scope::ScopeRequest {
            caller_session: "poll-probe-caller",
            module_call: false,
            session,
            request_id: "sk_poll_probe",
            task_position: 1,
            root: &root,
            tools: &tools,
            placement: None,
        },
        now_ms(),
    )
    .await
    .expect("the session's scope registers");
    let consumer = shared
        .manager
        .work
        .llm_runner_consumer_for_placement(&Default::default())
        .await
        .unwrap();
    let lease = shared
        .routes
        .hold(consumer.clone(), &root, session)
        .unwrap();
    let mut guard =
        AbandonedSendGuard::new(consumer, &root, session, &format!("send-{session}"), lease);
    guard.admitted(&LlmRunnerSendResponse::Active {
        run_id: format!("run-{session}"),
    });
    guard.scope_hold = Some(scope.cancel_hold());
    // The session itself is gone, as after a turn that passed the ceiling.
    drop(scope);
    guard
}

async fn until_called(calls: &Arc<Mutex<Vec<String>>>, method: &str) {
    for _ in 0..1000 {
        if calls.lock().unwrap().iter().any(|call| call == method) {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("{method} was never called: {:?}", calls.lock().unwrap());
}

#[tokio::test(start_paused = true)]
async fn an_abandoned_turn_ends_its_scope_only_after_the_runner_answers_the_cancel() {
    let probe = probe(Replies::default()).await;
    let store = probe.shared.manager.store.clone();
    let mut guard = abandoned_scoped_turn(&probe, "sidekick-cancel-answered").await;
    let live = || {
        store
            .sidekick_session_scope_is_live("sidekick-cancel-answered")
            .unwrap()
    };
    assert!(live(), "dropping the session alone keeps the scope");
    let cancel = guard.spawn_abort("deadline", None).expect("an armed turn");
    // The runner's reply to the cancel may be a refusal; only its arrival matters.
    let _ = cancel.await.unwrap();
    assert!(probe
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|call| call == "run.cancel"));
    assert!(!live(), "the answered cancel releases the scope");
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_cancel_holds_the_scope_only_for_its_bound() {
    let probe = probe(Replies {
        hang: Some("run.cancel"),
        ..Replies::default()
    })
    .await;
    let store = probe.shared.manager.store.clone();
    let mut guard = abandoned_scoped_turn(&probe, "sidekick-cancel-unanswered").await;
    let live = || {
        store
            .sidekick_session_scope_is_live("sidekick-cancel-unanswered")
            .unwrap()
    };
    guard.abandon("deadline");
    until_called(&probe.calls, "run.cancel").await;
    assert!(live(), "a cancel in flight keeps the scope under its run");
    tokio::time::sleep(session_scope::SCOPE_RELEASE_CANCEL_BOUND - Duration::from_millis(100))
        .await;
    assert!(live());
    tokio::time::sleep(Duration::from_millis(200)).await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert!(!live(), "past its bound the scope ends without the answer");
}
