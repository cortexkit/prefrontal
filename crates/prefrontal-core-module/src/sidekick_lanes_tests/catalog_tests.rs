//! Detached readers while the runner's model catalog is withdrawn, through the whole
//! engine, the held-turn pass and boot.

use super::*;
use crate::llm_runner_consumer::catalog_policy::{
    CatalogContinuationTexts, CatalogHoldKind, CatalogHoldState, CatalogPolicy, CatalogTrust,
    CatalogTrustReader,
};
use crate::llm_runner_consumer::first_send_probe::test_broca::FINAL_UNKNOWN_SEND_ERROR;
use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::{
    ScriptedBroca, ScriptedBrocaRuntime,
};
use prefrontal_core::manager::substrate::WorkerPlacement;
use prefrontal_core_store::awaited_work::sidekick::{ItemState, SidekickItem, SidekickRead};
use prefrontal_core_store::inbox::DndLayerKey;
use std::collections::VecDeque;
use std::sync::Weak;

const AGENT: &str = "head_catalog_lanes";
const CALLER: &str = "ses_catalog_lanes";
const REQUEST: &str = "sk_00000000000000000000000000000c47";
const STEP: i64 = 30_000;

/// How the runner answers one send it has not seen before.
#[derive(Clone, Copy, PartialEq)]
enum Answer {
    /// The call itself is refused and nothing is recorded.
    Refuse,
    /// The send is queued, then ends without delivery.
    Queue,
    /// The send starts a turn that stops after `steps`.
    Stop {
        steps: u64,
        cause: Option<&'static str>,
    },
    /// Like `Stop`, but the reader had already submitted its answer.
    SubmitThenStop,
    /// The turn stops, and the runner cannot say where the send went.
    StopUnknown,
    FinalUnknown,
    FinalUnknownStatus,
    /// The run waits for its provider rather than its caller.
    StopForProvider,
    /// The turn runs until the test ends it.
    Run,
    /// Like `Run`, but the send's status first repeats the first send's refusal.
    RunWithOlderStatus,
    /// The runner is full. The call is refused before anything starts.
    Full,
    /// The runner is restarting, so the daemon refuses the call in its place.
    Unreachable,
    Answer,
}

#[derive(Clone)]
struct Sent {
    session: String,
    prompt: String,
    status: Value,
    run: Value,
}

#[derive(Default)]
struct RunnerState {
    answers: VecDeque<Answer>,
    /// Every `session.send` call, refused ones included.
    calls: Vec<Value>,
    sent: Vec<(String, Sent)>,
    status_reads: usize,
    manager: Weak<ManagerRuntime>,
}

type Runner = Arc<Mutex<RunnerState>>;

fn stopped_run(run: &str, steps: Option<u64>, cause: Option<&str>, party: &str) -> Value {
    let mut status = json!({
        "state":"error", "run_id":run,
        "error":{"class":"transient", "message":"The model list was withdrawn.",
            "provider_code":"catalog_withdrawn"},
        "awaits":{"party":party, "since_ms":1_790_000_000_000_i64}
    });
    if let Some(steps) = steps {
        status["usage"] = json!({"steps":steps, "input_tokens":400, "output_tokens":20});
    }
    if let Some(cause) = cause {
        status["error"]["cause"] = json!(cause);
    }
    status
}

fn delivered(run: &str, state: &str, reason: &str) -> Value {
    json!({"state":state, "run_id":run, "reason":reason, "delivered":{"as":"turn", "ref":run}})
}

impl RunnerState {
    fn send(&mut self, session: String, params: &Value) -> Result<Value, Value> {
        self.calls.push(params.clone());
        let id = params["send_id"].as_str().unwrap().to_owned();
        if let Some((_, sent)) = self.sent.iter().find(|(known, _)| *known == id) {
            return Ok(sent.status.clone());
        }
        let run = format!("run-{}", self.calls.len());
        let answer = self.answers.pop_front().expect("an unexpected send");
        let (reply, status, run) = match answer {
            Answer::Refuse => {
                return Err(json!({"code":"catalog_withdrawn", "message":"withdrawn",
                    "retryable":true, "detail":{}}))
            }
            Answer::Queue => (
                json!({"state":"pending", "submission_id":format!("sub-{run}")}),
                json!({"state":"not_delivered", "run_id":run, "submission_id":format!("sub-{run}"),
                    "reason":"catalog_withdrawn"}),
                stopped_run(&run, None, None, "caller"),
            ),
            Answer::Stop { steps, cause } => (
                delivered(&run, "active", ""),
                delivered(&run, "finished", "error"),
                stopped_run(&run, Some(steps), cause, "caller"),
            ),
            Answer::SubmitThenStop => {
                let manager = self.manager.upgrade().unwrap();
                let bare = crate::llm_runner_consumer::unwrap_broca_session(&session).to_owned();
                *manager
                    .sidekick_tools
                    .get(&bare)
                    .unwrap()
                    .submitted
                    .lock()
                    .unwrap() = Some(json!({"flags":[]}));
                (
                    delivered(&run, "active", ""),
                    delivered(&run, "finished", "error"),
                    stopped_run(&run, Some(2), None, "caller"),
                )
            }
            Answer::StopUnknown => (
                json!({"state":"active", "run_id":run}),
                json!({"state":"unknown"}),
                stopped_run(&run, Some(1), None, "caller"),
            ),
            Answer::FinalUnknown => {
                return Err(serde_json::from_str(FINAL_UNKNOWN_SEND_ERROR).unwrap())
            }
            Answer::FinalUnknownStatus => (
                json!({"state":"pending", "submission_id":format!("sub-{run}")}),
                serde_json::from_str(FINAL_UNKNOWN_SEND_ERROR).unwrap(),
                json!({"state":"unknown", "run_id":run}),
            ),
            Answer::StopForProvider => (
                delivered(&run, "active", ""),
                delivered(&run, "finished", "error"),
                stopped_run(&run, Some(1), None, "provider"),
            ),
            Answer::Run => (
                delivered(&run, "active", ""),
                delivered(&run, "active", ""),
                json!({"state":"active", "run_id":run}),
            ),
            Answer::RunWithOlderStatus => {
                let (older, sent) = &self.sent[0];
                let mut status = sent.status.clone();
                status["send_id"] = json!(older);
                (
                    json!({"state":"active", "run_id":run}),
                    status,
                    json!({"state":"active", "run_id":run}),
                )
            }
            Answer::Full => {
                return Err(json!({"code":"account_selection_refused", "message":"full",
                    "detail":{"class":"transient", "retry_after_ms":10}}))
            }
            Answer::Unreachable => {
                return Err(json!({"code":"target_unavailable", "message":"restarting"}))
            }
            Answer::Answer => (
                delivered(&run, "active", ""),
                delivered(&run, "finished", "completed"),
                json!({"state":"completed", "run_id":run, "usage":{"steps":1}}),
            ),
        };
        self.sent.push((
            id,
            Sent {
                session,
                prompt: params["prompt"].as_str().unwrap_or_default().to_owned(),
                status,
                run,
            },
        ));
        Ok(reply)
    }

    fn finish(&mut self, index: usize, run: Value) {
        let sent = &mut self.sent[index].1;
        let id = sent.run["run_id"].as_str().unwrap().to_owned();
        let reason = run["state"].as_str().unwrap().to_owned();
        sent.status = delivered(&id, "finished", &reason);
        sent.run = run;
        sent.run["run_id"] = json!(id);
    }

    fn page(&self, session: &str) -> Value {
        let mut messages = Vec::new();
        let mut last = (json!("idle"), Value::Null);
        for (_, sent) in self.sent.iter().filter(|(_, sent)| sent.session == session) {
            if sent.status["state"] == "not_delivered" {
                continue;
            }
            let at = now_ms();
            messages.push(json!({"ordinal":messages.len() + 1, "mid":format!("m{}", messages.len()),
                "created_at_ms":at, "message":{"role":"user", "content":[{"type":"text", "text":sent.prompt}]}}));
            if sent.run["state"] == "completed" {
                messages.push(json!({"ordinal":messages.len() + 1, "mid":format!("m{}", messages.len()),
                    "created_at_ms":at, "message":{"role":"assistant", "content":[{"type":"text", "text":"{\"flags\":[]}"}]}}));
            }
            last = (sent.run["state"].clone(), sent.run["run_id"].clone());
        }
        json!({"history_version":1, "incarnation":"catalog", "messages":messages,
            "lineage_state":{"state":last.0, "last_run_id":last.1}})
    }
}

fn runner() -> (Arc<ScriptedBroca>, Runner) {
    let state = Runner::default();
    let seen = state.clone();
    let broca = ScriptedBroca::new(Arc::new(move |session, request| {
        let seen = seen.clone();
        Box::pin(async move {
            let mut state = seen.lock().unwrap();
            let params = &request["params"];
            match request["method"].as_str().unwrap() {
                "session.send" => state.send(session, params),
                "session.send_status" => {
                    state.status_reads += 1;
                    let id = params["send_id"].as_str().unwrap();
                    state
                        .sent
                        .iter()
                        .find(|(known, _)| known == id)
                        .map(|(_, sent)| sent.status.clone())
                        .ok_or_else(|| json!({"code":"unknown_send", "message":"no such send"}))
                        .and_then(|status| {
                            if status["code"] == "outcome_unknown" {
                                Err(status)
                            } else {
                                Ok(status)
                            }
                        })
                }
                "session.read" => Ok(state.page(&session)),
                "session.head" => {
                    Ok(json!({"history_version":1, "incarnation":"catalog", "first_ordinal":1}))
                }
                "run.status" => Ok(match params["run_id"].as_str() {
                    None => json!({"state":"idle"}),
                    Some(run) => state
                        .sent
                        .iter()
                        .find(|(_, sent)| sent.run["run_id"] == run)
                        .map_or_else(|| json!({"state":"unknown"}), |(_, sent)| sent.run.clone()),
                }),
                "session.baseline" => Ok(json!({"state":"not_yet"})),
                "run.cancel" => Ok(json!("ack")),
                "session.retract" => Ok(json!("retracted")),
                other => panic!("unexpected runner call {other}"),
            }
        })
    }));
    *broca.description.lock().unwrap() = json!({
        "majors":[{"version":"llm-runner/v1", "ops":["session.baseline", "session.send_status"]}],
        "capabilities":["plans", "run_cancel", cortexkit_role_llm_runner::capabilities::SEND_STATUS]
    });
    (broca, state)
}

struct Trust {
    answer: Mutex<CatalogTrust>,
    reads: AtomicU64,
}

impl CatalogTrustReader for Trust {
    fn read(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = CatalogTrust> + Send + '_>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        let answer = self.answer.lock().unwrap().clone();
        Box::pin(async move { answer })
    }

    fn is_missing(&self) -> bool {
        *self.answer.lock().unwrap() == CatalogTrust::Absent
    }
}

struct Fixture {
    repo: LaneRepo,
    manager: Arc<ManagerRuntime>,
    runner: Runner,
    routing: Arc<BackendRouting>,
    trust: Arc<Trust>,
    clock: Arc<AtomicI64>,
}

impl Fixture {
    fn new(answers: &[Answer]) -> Self {
        Self::placed(answers, None)
    }

    fn placed(answers: &[Answer], placement: Option<WorkerPlacement>) -> Self {
        let repo = LaneRepo::new("catalog-lanes");
        repo.write("a.rs", "/// Changed comment\nfn a() {}\n");
        repo.git(&["add", "a.rs"]);
        let (broca, runner) = runner();
        let routing = Arc::new(BackendRouting {
            placement: placement.clone(),
            ..Default::default()
        });
        let mut manager = broca.runtime().as_ref().clone();
        manager.use_route_cooldown_recorder_for_test(routing.clone());
        let trust = Arc::new(Trust {
            answer: Mutex::new(CatalogTrust::Unavailable),
            reads: AtomicU64::new(0),
        });
        let clock = Arc::new(AtomicI64::new(1_000_000));
        let read = clock.clone();
        let policy = CatalogPolicy::with_clock(
            trust.clone(),
            CatalogContinuationTexts::standard(),
            move || read.load(Ordering::SeqCst),
        );
        let manager = Arc::new(manager.with_catalog_policy(Arc::new(policy)));
        if let Some(placement) = placement {
            manager.work.set_worker_runner_for_test(
                broca.placed_consumer(manager.store.clone(), placement),
            );
        }
        manager
            .store
            .register_inbox_test_head(AGENT, "opencode", CALLER)
            .unwrap();
        manager
            .store
            .register_head_session_scope(AGENT, now_ms())
            .unwrap();
        {
            let mut state = runner.lock().unwrap();
            state.answers = answers.iter().copied().collect();
            state.manager = Arc::downgrade(&manager);
        }
        Self {
            repo,
            manager,
            runner,
            routing,
            trust,
            clock,
        }
    }

    /// The request's first run, as the tool call starts it.
    fn start(&self, tasks: usize, detached: bool) -> tokio::task::JoinHandle<LeadOutcome> {
        let tasks = vec![review_task(); tasks];
        let root = self.repo.root();
        let guard = self
            .manager
            .sidekick_inflight_begin_with_payload(
                REQUEST,
                CALLER,
                Some("opencode"),
                None,
                Some((
                    serde_json::to_string(&tasks).unwrap(),
                    root.display().to_string(),
                )),
            )
            .unwrap();
        if detached {
            let reply = self.manager.sidekick_detach(REQUEST, Some(CALLER));
            assert_eq!(reply["detached"], true, "{reply}");
        }
        self.manager
            .store
            .record_agent_sidekick_work(REQUEST, AGENT, "catalog lanes", now_ms())
            .unwrap();
        let call = SidekickCall {
            request_id: REQUEST.into(),
            caller_session: CALLER.into(),
            progress: SidekickProgress::new(REQUEST, CALLER),
            cancellation: guard.cancellation(),
            request: LaneRequest {
                tasks,
                caller_directory: root,
                today: "2026-10-25".into(),
            },
            module: None,
            review_inputs: Default::default(),
        };
        let engine = LanesEngine::for_test(self.manager.clone(), LEAD_LIMITS, Vec::new());
        let manager = self.manager.clone();
        tokio::spawn(async move {
            let outcome = engine.run(call).await;
            // Dropping the guard lets a suspended request go; any other one is over.
            if manager.sidekick_inflight.is_suspended(REQUEST) {
                drop(guard);
            } else {
                guard.settle();
            }
            outcome
        })
    }

    async fn start_held(&self) {
        self.start(1, true).await.unwrap();
        assert!(!self.running(), "the held request leaves the registry");
        assert_eq!(self.item().state, ItemState::Open);
    }

    fn running(&self) -> bool {
        self.manager.sidekick_inflight.contains(REQUEST)
    }

    fn item(&self) -> SidekickItem {
        match self
            .manager
            .store
            .show_sidekick_item(REQUEST, CALLER)
            .unwrap()
        {
            SidekickRead::Owned(item) => item,
            _ => panic!("the request keeps its item"),
        }
    }

    fn turn(&self, lane: usize) -> lane_resume::Turn {
        let journals = self.manager.store.sidekick_lane_journals(REQUEST).unwrap();
        let journal: lane_resume::Journal = serde_json::from_str(&journals[lane].1).unwrap();
        assert_eq!(journal.turns.len(), 1);
        journal.turns.into_iter().next().unwrap()
    }

    fn calls(&self) -> Vec<Value> {
        self.runner.lock().unwrap().calls.clone()
    }

    fn sent_ids(&self) -> Vec<String> {
        self.calls()
            .iter()
            .map(|call| call["send_id"].as_str().unwrap().to_owned())
            .collect()
    }

    fn trust(&self, answer: CatalogTrust) {
        *self.trust.answer.lock().unwrap() = answer;
    }

    fn verify(&self) {
        self.trust(CatalogTrust::Verified { id: "next".into() });
    }

    fn picks(&self) -> usize {
        self.routing.inputs.lock().unwrap().len()
    }

    /// One look of the held-turn pass at `ms` after the last, until its engine ends.
    async fn pass(&self, ms: i64) {
        self.clock.fetch_add(ms, Ordering::SeqCst);
        self.manager.check_held_sidekick_lanes(None).await;
        self.until(|| !self.running()).await;
    }

    async fn until(&self, mut ready: impl FnMut() -> bool) {
        tokio::time::timeout(Duration::from_secs(60), async {
            while !ready() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the reader did not get there");
    }

    /// The same data in a process that never saw this request.
    fn reboot(&self) -> Self {
        let mut manager = self.manager.as_ref().clone();
        manager.sidekick_inflight = Arc::default();
        manager.sidekick_tools = Arc::default();
        Self {
            repo: LaneRepo(prefrontal_test_support::ScratchDir::new("unused")),
            manager: Arc::new(manager),
            runner: self.runner.clone(),
            routing: self.routing.clone(),
            trust: self.trust.clone(),
            clock: self.clock.clone(),
        }
    }
}

#[tokio::test]
async fn a_held_lane_with_an_unreadable_answer_stays_due() {
    let f = Fixture::new(&[Answer::Refuse, Answer::Answer]);
    f.start_held().await;
    let conn = rusqlite::Connection::open(&f.manager.core_ctx.sqlite_path).unwrap();
    conn.execute_batch(
        "ALTER TABLE agent_sidekick_task_session RENAME TO unreadable_lane_answers;",
    )
    .unwrap();
    let next = f.manager.check_held_sidekick_lanes(None).await;
    assert!(
        next.is_some(),
        "a failed answer read must schedule another pass"
    );
    assert_eq!(f.sent_ids().len(), 1);
    conn.execute_batch(
        "ALTER TABLE unreadable_lane_answers RENAME TO agent_sidekick_task_session;",
    )
    .unwrap();
    f.verify();
    f.pass(900_000).await;
    assert_eq!(f.sent_ids().len(), 2);
}

#[tokio::test]
async fn a_refused_lane_outlasts_thirty_minutes_and_goes_out_on_its_own_route() {
    let f = Fixture::new(&[Answer::Refuse, Answer::Answer]);
    f.start_held().await;
    let turn = f.turn(0);
    let hold = turn.pending_hold().expect("the refused turn is held");
    assert_eq!(hold.state(), CatalogHoldState::Waiting);
    assert_eq!(hold.kind(), &CatalogHoldKind::Input);
    assert!(turn.reply.is_none() && turn.catalog.as_ref().unwrap().successors.is_empty());

    // Every step up to and past half an hour reads the trust record and sends nothing.
    let mut waited = 0;
    for step in [30, 60, 120, 240, 480, 900, 900] {
        f.pass(step * 1_000 - 1).await;
        let reads = f.trust.reads.load(Ordering::SeqCst);
        f.pass(1).await;
        assert_eq!(f.trust.reads.load(Ordering::SeqCst), reads + 1);
        waited += step;
    }
    assert!(waited > 30 * 60);
    assert_eq!(f.sent_ids().len(), 1);
    assert_eq!(f.item().state, ItemState::Open);

    f.verify();
    f.pass(900_000).await;
    assert_eq!(f.item().state, ItemState::Done, "{:?}", f.item().summary);
    let calls = f.calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(
        calls[0], calls[1],
        "the frozen request goes out under its own ID"
    );
    assert_eq!(f.picks(), 1, "the lane never asks for another route");
    f.pass(3_600_000).await;
    assert_eq!(f.calls().len(), 2);
    let outcomes = f.routing.outcomes(1).await;
    assert_eq!(outcomes.len(), 1, "{outcomes:?}");
    assert_eq!(
        (outcomes[0].0.as_str(), outcomes[0].1),
        ("decision-1", RouteOutcome::Completed),
        "routing hears of the lane once, when it has answered"
    );
}

#[tokio::test]
async fn a_queued_refusal_takes_a_new_id_each_time_beside_the_first_request() {
    let f = Fixture::new(&[Answer::Queue, Answer::Queue, Answer::Answer]);
    f.start_held().await;
    let first = f.turn(0).send_id;
    f.verify();
    f.pass(STEP).await;
    let turn = f.turn(0);
    assert_eq!(turn.send_id, first);
    let catalog = turn.catalog.as_ref().unwrap();
    assert_eq!((catalog.ordinal, catalog.successors.len()), (1, 1));
    assert_eq!(turn.hold().unwrap().backoff_step(), 1);

    f.pass(STEP).await;
    assert_eq!(f.calls().len(), 2, "the second refusal waits a minute");
    f.pass(STEP).await;
    assert_eq!(f.item().state, ItemState::Done);
    assert_eq!(
        f.sent_ids(),
        [
            first.clone(),
            format!("{first}-catalog-input-1"),
            format!("{first}-catalog-input-2")
        ]
    );
    let mut calls = f.calls();
    for call in &mut calls {
        call["send_id"] = Value::Null;
    }
    assert!(calls.iter().all(|call| *call == calls[0]));
    let turn = f.turn(0);
    let kept: Vec<_> = std::iter::once(turn.admission.as_ref().unwrap())
        .chain(
            turn.catalog
                .as_ref()
                .unwrap()
                .successors
                .iter()
                .map(|s| &s.admission),
        )
        .map(|send| send.recorded.send_id.clone())
        .collect();
    assert_eq!(kept, f.sent_ids());
}

#[tokio::test]
async fn a_held_lane_waits_for_its_sibling_and_both_answers_end_in_one_notice() {
    let f = Fixture::new(&[Answer::Refuse, Answer::Run, Answer::Answer]);
    let run = f.start(2, true);
    f.until(|| f.runner.lock().unwrap().sent.len() == 1).await;
    let journals = || f.manager.store.sidekick_lane_journals(REQUEST).unwrap();
    f.until(|| journals().iter().any(|(_, raw)| raw.contains("lane-hold-")))
        .await;

    // The hold is due and the catalog is trusted, but the sibling still runs.
    f.verify();
    f.clock.fetch_add(STEP, Ordering::SeqCst);
    assert!(f.manager.check_held_sidekick_lanes(None).await.is_some());
    assert!(f.running() && !run.is_finished());
    assert_eq!(f.calls().len(), 2);

    f.runner
        .lock()
        .unwrap()
        .finish(0, json!({"state":"completed", "usage":{"steps":1}}));
    run.await.unwrap();
    assert_eq!(f.item().state, ItemState::Open);
    let answers = || {
        (1..=2)
            .filter(|task| {
                f.manager
                    .store
                    .sidekick_lane_answer(REQUEST, *task)
                    .unwrap()
                    .is_some()
            })
            .count()
    };
    assert_eq!(answers(), 1, "only the sibling has answered");

    f.pass(0).await;
    let item = f.item();
    assert_eq!(item.state, ItemState::Done, "{:?}", item.summary);
    assert_eq!(answers(), 2);
    assert_eq!(f.calls().len(), 3, "the sibling is read from its journal");
    let ended = item.ended_at_ms;
    f.pass(3_600_000).await;
    assert_eq!(f.item().ended_at_ms, ended);
    assert_eq!(f.calls().len(), 3);
}

#[tokio::test]
async fn a_cancelled_request_retires_its_held_turn_and_sends_nothing_after_restart() {
    let placement = WorkerPlacement::new("thalamus-harness", Some("opencode2"));
    let f = Fixture::placed(&[Answer::Refuse], Some(placement.clone()));
    f.start_held().await;
    let session = f.manager.store.sidekick_lane_journals(REQUEST).unwrap()[0]
        .0
        .clone();
    let store = &f.manager.store;
    assert!(
        store.sidekick_session_scope_is_live(&session).unwrap(),
        "the held turn keeps the scope its request names"
    );
    f.manager
        .cancel_detached_sidekick(REQUEST, REQUEST, Some(CALLER))
        .unwrap();
    f.verify();
    f.pass(STEP).await;
    assert!(matches!(f.turn(0).reply, Some(Err(error)) if error.code == "cancelled"));
    assert!(!store.sidekick_session_scope_is_live(&session).unwrap());
    assert_eq!(f.item().state, ItemState::Cancelled);

    let boot = f.reboot();
    assert_eq!(
        boot.manager.recover_sidekick_items_on_boot().unwrap(),
        (0, 0)
    );
    boot.pass(3_600_000).await;
    assert_eq!(f.calls().len(), 1);
}

#[tokio::test]
async fn an_answer_submitted_before_the_closing_step_stopped_is_the_answer() {
    let f = Fixture::new(&[Answer::SubmitThenStop]);
    let outcome = f.start(1, true).await.unwrap();
    assert!(
        matches!(outcome, LeadOutcome::Completed { .. }),
        "{outcome:?}"
    );
    let turn = f.turn(0);
    assert_eq!(turn.reply, Some(Ok("{\"flags\":[]}".into())));
    assert!(turn.catalog.is_none());
    f.verify();
    f.pass(3_600_000).await;
    assert_eq!(f.calls().len(), 1);
}

#[tokio::test]
async fn a_stopped_turn_continues_once_and_a_stopped_successor_waits_after_restart() {
    let f = Fixture::new(&[
        Answer::Stop {
            steps: 1,
            cause: Some("model_list_replaced"),
        },
        Answer::Run,
        Answer::Answer,
    ]);
    f.start_held().await;
    f.verify();
    // A replacement list is checked at once, and only the first time.
    f.clock.fetch_add(1, Ordering::SeqCst);
    f.manager.check_held_sidekick_lanes(None).await;
    f.until(|| {
        f.turn(0)
            .hold()
            .is_some_and(|hold| hold.state() == CatalogHoldState::Episode)
    })
    .await;
    assert_eq!(f.manager.interrupt_detached_sidekick_for_shutdown(), 1);
    f.until(|| !f.running()).await;
    f.runner.lock().unwrap().finish(
        1,
        stopped_run("", Some(0), Some("model_list_replaced"), "caller"),
    );

    let boot = f.reboot();
    assert_eq!(
        boot.manager.recover_sidekick_items_on_boot().unwrap(),
        (1, 0)
    );
    boot.until(|| !boot.running()).await;
    let turn = boot.turn(0);
    let hold = turn.pending_hold().unwrap();
    assert_eq!(hold.backoff_step(), 1);
    assert_eq!(
        hold.next_check_at_ms(),
        Some(boot.clock.load(Ordering::SeqCst) + 60_000)
    );
    assert_eq!(
        hold.kind(),
        &CatalogHoldKind::Continuation {
            stopped_run_id: "run-2".into()
        }
    );
    boot.pass(59_999).await;
    assert_eq!(boot.calls().len(), 2);
    boot.pass(1).await;
    assert_eq!(
        boot.item().state,
        ItemState::Done,
        "{:?}",
        boot.item().summary
    );

    let first = boot.turn(0).send_id;
    assert_eq!(
        boot.sent_ids(),
        [
            first.clone(),
            format!("{first}-catalog-continuation-1"),
            format!("{first}-catalog-continuation-2")
        ]
    );
    let calls = boot.calls();
    let text = CatalogContinuationTexts::standard().lane;
    assert_ne!(calls[0]["prompt"], text);
    assert!(calls[1..].iter().all(|call| call["prompt"] == text));
    assert_eq!(boot.picks(), 1);
}

#[tokio::test]
async fn an_unknown_receipt_ends_the_lane_without_a_hold_or_another_send() {
    let f = Fixture::new(&[Answer::StopUnknown]);
    f.start(1, true).await.unwrap();
    let turn = f.turn(0);
    assert!(matches!(&turn.reply, Some(Err(error)) if error.code == "outcome_unknown"));
    assert!(turn.hold().is_none());
    f.verify();
    f.pass(3_600_000).await;
    assert_eq!(f.calls().len(), 1);
    assert_eq!(f.picks(), 1);
}

#[tokio::test]
async fn final_unknown_send_lookup_journals_uncertainty_without_another_attempt() {
    for (answer, queries) in [(Answer::FinalUnknown, 0), (Answer::FinalUnknownStatus, 1)] {
        let f = Fixture::new(&[answer]);
        tokio::time::timeout(std::time::Duration::from_secs(3), f.start(1, true))
            .await
            .unwrap()
            .unwrap();
        let turn = f.turn(0);
        assert!(matches!(&turn.reply, Some(Err(error)) if error.code == "outcome_unknown"));
        assert!(turn.hold().is_none());
        f.verify();
        f.pass(3_600_000).await;
        assert_eq!(f.calls().len(), 1);
        assert_eq!(f.runner.lock().unwrap().status_reads, queries);
        assert_eq!(f.picks(), 1);
    }
}

#[tokio::test]
async fn a_lane_with_a_waiting_caller_and_a_stop_for_another_party_are_not_held() {
    for (detached, first) in [
        (false, Answer::Refuse),
        (
            false,
            Answer::Stop {
                steps: 1,
                cause: None,
            },
        ),
        (true, Answer::StopForProvider),
    ] {
        let f = Fixture::new(&[first, Answer::Answer]);
        let outcome = f.start(1, detached).await.unwrap();
        assert!(
            matches!(outcome, LeadOutcome::Completed { .. }),
            "{outcome:?}"
        );
        assert_eq!(f.calls().len(), 2, "the lane retries as it does today");
        let raw = format!("{:?}", f.manager.store.sidekick_lane_journals(REQUEST));
        assert!(!raw.contains("lane-hold-"));
        assert_eq!(f.trust.reads.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn an_answer_about_an_older_send_leaves_the_released_one_alone() {
    let f = Fixture::new(&[Answer::Queue, Answer::RunWithOlderStatus]);
    f.start_held().await;
    let first = f.turn(0).send_id;
    f.verify();
    let reads = || f.runner.lock().unwrap().status_reads;
    let before = reads();
    f.clock.fetch_add(STEP, Ordering::SeqCst);
    f.manager.check_held_sidekick_lanes(None).await;
    f.until(|| reads() >= before + 2).await;
    let turn = f.turn(0);
    let hold = turn.hold().unwrap();
    assert_eq!(hold.state(), CatalogHoldState::Released);
    assert_eq!(hold.backoff_step(), 0);
    assert_eq!(turn.latest_send_id(), format!("{first}-catalog-input-1"));
    f.runner
        .lock()
        .unwrap()
        .finish(1, json!({"state":"completed", "usage":{"steps":1}}));
    f.until(|| !f.running()).await;
    assert_eq!(f.item().state, ItemState::Done, "{:?}", f.item().summary);
    assert_eq!(f.calls().len(), 2);
}

#[tokio::test]
async fn a_continuation_the_runner_has_no_room_for_waits_on_its_own_session() {
    let f = Fixture::new(&[
        Answer::Stop {
            steps: 1,
            cause: None,
        },
        Answer::Full,
        Answer::Answer,
    ]);
    f.start_held().await;
    f.verify();
    f.pass(STEP).await;
    assert_eq!(f.item().state, ItemState::Done, "{:?}", f.item().summary);
    let calls = f.calls();
    assert_eq!(calls.len(), 3);
    let text = CatalogContinuationTexts::standard().lane;
    assert!(calls[1..].iter().all(|call| call["prompt"] == text));
    let sessions = f.manager.store.sidekick_lane_journals(REQUEST).unwrap();
    assert_eq!((sessions.len(), f.picks()), (1, 1));
}

/// The runner recorded nothing of the withdrawn send, so its ID was free for the release.
/// The refusal for lack of room is the runner's answer to that ID, and another attempt under
/// it could only get the same answer. Routing has no other model for the lane, so the lane
/// waits and sends again on its own session.
#[tokio::test]
async fn a_released_turn_the_runner_has_no_room_for_goes_out_under_a_new_id() {
    let f = Fixture::new(&[Answer::Refuse, Answer::Full, Answer::Answer]);
    f.routing.one_model.store(true, Ordering::SeqCst);
    f.start_held().await;
    let first = f.turn(0).send_id;
    f.verify();
    f.pass(STEP).await;
    assert_eq!(f.item().state, ItemState::Done, "{:?}", f.item().summary);
    assert_eq!(
        f.sent_ids(),
        [
            first.clone(),
            first.clone(),
            format!("{first}-catalog-input-1")
        ]
    );
    let calls = f.calls();
    assert_eq!(calls[0]["prompt"], calls[2]["prompt"]);
    let sessions = f.manager.store.sidekick_lane_journals(REQUEST).unwrap();
    assert_eq!(sessions.len(), 1);
}

/// The catalog is trusted again while the runner restarts. The trust check has done its
/// part, so only the released turn itself can make the pass open the request once more.
#[tokio::test]
async fn a_released_turn_that_found_the_runner_away_is_opened_again_a_minute_later() {
    let f = Fixture::new(&[Answer::Refuse, Answer::Unreachable, Answer::Answer]);
    f.start_held().await;
    f.verify();
    f.pass(STEP).await;
    assert_eq!(f.item().state, ItemState::Open);
    assert_eq!(f.calls().len(), 2);
    let turn = f.turn(0);
    assert_eq!(turn.hold().unwrap().state(), CatalogHoldState::Released);

    f.pass(59_999).await;
    assert_eq!(f.calls().len(), 2, "the runner gets a minute to come back");
    f.pass(1).await;
    assert_eq!(f.item().state, ItemState::Done, "{:?}", f.item().summary);
    let calls = f.calls();
    assert_eq!(calls.len(), 3);
    assert!(calls.iter().all(|call| *call == calls[0]));
}

#[tokio::test]
async fn a_release_recorded_before_a_crash_is_sent_once_under_its_recorded_id() {
    for arrived in [false, true] {
        release_recorded_before_a_crash(arrived).await;
    }
}

/// `arrived` tells whether the runner got the released request before the crash.
async fn release_recorded_before_a_crash(arrived: bool) {
    let f = Fixture::new(&[Answer::Queue, Answer::Answer]);
    f.start_held().await;
    f.verify();
    f.clock.fetch_add(STEP, Ordering::SeqCst);
    // Stop where the release is bound to its request but the request never left.
    let (session, raw) = f.manager.store.sidekick_lane_journals(REQUEST).unwrap()[0].clone();
    let mut journal: lane_resume::Journal = serde_json::from_str(&raw).unwrap();
    let turn = &mut journal.turns[0];
    let policy = f.manager.catalog_policy.clone().unwrap();
    let check = policy
        .check_batch(&[turn.hold().unwrap()], None)
        .await
        .unwrap();
    let id = format!("{}-catalog-input-1", turn.send_id);
    let mut admission = turn.admission.clone().unwrap();
    admission.recorded.send_id = id.clone();
    Arc::make_mut(&mut admission.recorded.request)["send_id"] = json!(id);
    let catalog = turn.catalog.as_mut().unwrap();
    catalog.ordinal = 1;
    catalog.successors.push(catalog_hold::Successor {
        admission,
        sent_at_ms: now_ms(),
    });
    let hold = catalog.hold.as_mut().unwrap();
    assert!(policy.apply_check(
        hold,
        &check,
        crate::llm_runner_consumer::catalog_policy::CatalogSurface::Lane
    ));
    let mut send = hold.block().send().clone();
    send.send_id = id.clone();
    send.run_id = None;
    assert!(hold.bind_release_send(send));
    f.manager
        .store
        .save_sidekick_lane_journal(
            REQUEST,
            &session,
            &serde_json::to_string(&journal).unwrap(),
            false,
        )
        .unwrap();

    if arrived {
        let mut runner = f.runner.lock().unwrap();
        let first = runner.sent[0].1.clone();
        runner
            .send(first.session, &json!({"send_id":id, "prompt":first.prompt}))
            .unwrap();
    }

    let boot = f.reboot();
    assert_eq!(
        boot.manager.recover_sidekick_items_on_boot().unwrap(),
        (1, 0)
    );
    boot.until(|| !boot.running()).await;
    assert_eq!(
        boot.item().state,
        ItemState::Done,
        "{:?}",
        boot.item().summary
    );
    assert_eq!(boot.sent_ids()[1..], [id], "arrived: {arrived}");
}

#[tokio::test]
async fn sleep_and_a_missing_reader_keep_a_held_lane_silent() {
    let f = Fixture::new(&[Answer::Refuse, Answer::Answer]);
    f.start_held().await;
    f.verify();
    let layer = DndLayerKey::UserAgent(AGENT.into());
    let store = &f.manager.store;
    store
        .inbox_dnd_set(&layer, now_ms() + 3_600_000, now_ms())
        .unwrap()
        .unwrap();
    f.pass(STEP).await;
    assert_eq!(f.trust.reads.load(Ordering::SeqCst), 0);
    store.inbox_dnd_clear(&layer, now_ms()).unwrap();

    // A process without a trust reader resumes the request and suspends it again.
    let mut boot = f.reboot();
    let mut manager = boot.manager.as_ref().clone();
    manager.catalog_policy = None;
    boot.manager = Arc::new(manager);
    assert_eq!(
        boot.manager.recover_sidekick_items_on_boot().unwrap(),
        (1, 0)
    );
    boot.until(|| !boot.running()).await;
    boot.pass(3_600_000).await;
    assert_eq!(boot.calls().len(), 1);
    assert_eq!(boot.item().state, ItemState::Open);

    f.pass(0).await;
    assert_eq!(f.item().state, ItemState::Done);
    assert_eq!(f.calls().len(), 2);
}

/// Without a hold, a refused lane is tried once more at once.
#[tokio::test]
async fn without_a_trust_file_a_refused_lane_takes_its_ordinary_second_try() {
    for refusal in [Answer::Refuse, Answer::Queue] {
        // The file is missing from the start, or goes missing while the lane is held.
        for held_before in [false, true] {
            let mut answers = vec![refusal, Answer::Answer];
            if held_before {
                answers.insert(0, Answer::Refuse);
            }
            let f = Fixture::new(&answers);
            if held_before {
                f.start_held().await;
                f.trust(CatalogTrust::Absent);
                f.pass(STEP).await;
            } else {
                f.trust(CatalogTrust::Absent);
                f.start(1, true).await.unwrap();
            }
            assert_eq!(f.calls().len(), answers.len(), "held_before={held_before}");
            let turns: Vec<lane_resume::Turn> = f
                .manager
                .store
                .sidekick_lane_journals(REQUEST)
                .unwrap()
                .iter()
                .map(|(_, raw)| serde_json::from_str::<lane_resume::Journal>(raw).unwrap())
                .flat_map(|journal| journal.turns)
                .collect();
            assert!(turns.iter().all(|turn| turn.pending_hold().is_none()));
            assert!(turns.iter().any(|turn| matches!(turn.reply, Some(Ok(_)))));
        }
    }
}
