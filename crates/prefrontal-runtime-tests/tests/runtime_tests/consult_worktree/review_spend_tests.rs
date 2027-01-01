use super::runtime_behavior_tests::seed_panel_snapshot;
use crate::manager_runtime::{tests::runtime_with_cooldown_recorder, ManagerRuntime};
use crate::routing_cooldown::{
    v1_select_refusal_error, DecisionSurface, PinOnlySelection, RouteCooldownRecorder,
    RouteCooldownUpdate, RouteSelectInput, RouteSelectPanelInput, RouteSelectPanelResult,
    RouteSelectResult, SelectedRoute, PANEL_RECORD,
};
use crate::test_runtime::panels::selected_panel;
use crate::test_runtime::route_cooldowns::test_pin_runner;
use crate::test_support::runner::ScriptedBroca;
use prefrontal_base::clock::now_ms;
use prefrontal_base::task_lifecycle::launch_admission::tests::SingleRootAuthority;
use prefrontal_core::campaign::{CampaignRolePinRecord, CampaignStore};
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::{
    ConsultPhase, ConsultSnapshot, LifecyclePhase, LlmAttemptRecord, LlmAttemptState,
};
use prefrontal_core_store::{SeatRecordInput, SeatRecordTool};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::future::{pending, Future};
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

const COVERED: &str = "mock/covered";
const COVERED_DECISION: &str = "covered-decision";
const CHAIR: &str = "mock/chair";
const CHAIR_ANSWER: &str = "The covered chair completed the review.";
const RECORDED: &str = "Evidence already recorded before the stop.";
const NEW_ROLE: &str = "The panelist's revalidated role material.";

type RoutingReply<'a, T> = Pin<Box<dyn Future<Output = Result<T, String>> + Send + 'a>>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    Declined,
    PendingDeclined,
    Chair,
    Batch,
    Delivered,
    Timed(Race),
    Legacy,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Race {
    StillWaiting,
    Resumed,
    Finished,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cut {
    RefusalSaved,
    SelectionSaved,
    CancelSent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RunState {
    AtLimit,
    Paused,
    Active,
    Completed,
    Cancelled,
}

#[derive(Clone, Copy)]
enum ChairStatus {
    Declined,
    Pending,
    PendingWithSubmission,
    Missing,
    Gone,
}

#[derive(Clone, Debug)]
struct SentRequest {
    session: String,
    params: Value,
}

impl SentRequest {
    fn route(&self) -> String {
        format!(
            "{}/{}",
            self.params["model"]["provider"].as_str().unwrap(),
            self.params["model"]["model"].as_str().unwrap()
        )
    }

    fn run(&self) -> &str {
        self.params["send_id"].as_str().unwrap()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Event {
    Select,
    Send(String),
    Status(String),
    Cancel(String),
    Result(String),
}

struct RunnerState {
    sends: Vec<SentRequest>,
    runs: BTreeMap<String, RunState>,
    events: Vec<Event>,
    cut: Option<Cut>,
    chair_status: ChairStatus,
}

struct Fixture {
    case: Case,
    reset: i64,
    detail: Value,
    runner: Mutex<RunnerState>,
    stopped: Notify,
}

impl Fixture {
    fn runner(self: &Arc<Self>, modern: bool) -> Arc<ScriptedBroca> {
        let fixture = self.clone();
        let runner = ScriptedBroca::new(Arc::new(move |session, request| {
            let fixture = fixture.clone();
            Box::pin(async move { fixture.call(session, &request).await })
        }));
        let mut capabilities = vec!["plans", "send_status"];
        if modern {
            capabilities.extend(["on_spend_limit", "decision_accounts_only"]);
        }
        if self.case == Case::Delivered {
            capabilities.push("structured_output");
        }
        if matches!(self.case, Case::Timed(_)) {
            capabilities.extend(["run_cancel", "card_withdrawal"]);
        }
        *runner.description.lock().unwrap() = json!({
            "majors":[{"version":"llm-runner/v1", "ops":["session.baseline", "session.send", "session.send_status"]}],
            "capabilities":capabilities,
        });
        runner
    }

    async fn call(&self, session: String, request: &Value) -> Result<Value, Value> {
        let params = &request["params"];
        let method = request["method"].as_str().unwrap();
        match method {
            "session.baseline" => Ok(json!({"state":"not_yet"})),
            "session.send" => self.send(SentRequest {
                session,
                params: params.clone(),
            }),
            "session.send_status" => {
                let id = params["send_id"].as_str().unwrap();
                let runner = self.runner.lock().unwrap();
                if self.case == Case::PendingDeclined
                    && runner
                        .sends
                        .iter()
                        .any(|send| send.run() == id && send.route() == CHAIR)
                {
                    match runner.chair_status {
                        ChairStatus::Declined => Ok(
                            json!({"state":"not_delivered", "reason":"spend_limit_reached", "detail":self.detail}),
                        ),
                        ChairStatus::Pending => Ok(json!({"state":"pending"})),
                        ChairStatus::PendingWithSubmission => {
                            let mut receipt = self.chair_pending();
                            receipt["submission_id"] = json!("chair-submission");
                            Ok(receipt)
                        }
                        ChairStatus::Missing => {
                            Err(json!({"code":"unknown_send", "message":"send_id is not known"}))
                        }
                        ChairStatus::Gone => {
                            Err(json!({"code":"unknown_module", "message":"runner removed"}))
                        }
                    }
                } else if runner.runs.contains_key(id) {
                    Ok(receipt(id))
                } else {
                    Err(json!({"code":"unknown_send", "message":"send_id is not known"}))
                }
            }
            "run.status" | "run.result" | "run.cancel" => {
                let run = params["run_id"].as_str().unwrap();
                let reply = self.run_call(&session, method, run);
                match reply {
                    Some(reply) => Ok(reply),
                    None => {
                        self.stopped.notify_one();
                        pending().await
                    }
                }
            }
            other => panic!("unexpected runner call {other}: {request}"),
        }
    }

    fn send(&self, send: SentRequest) -> Result<Value, Value> {
        let route = send.route();
        let run = send.run().to_owned();
        let opted_in = send.params["on_spend_limit"] == "refuse";
        let mut runner = self.runner.lock().unwrap();
        assert!(
            runner.sends.iter().all(|previous| previous.run() != run),
            "duplicate send {run}"
        );
        runner.events.push(Event::Send(route.clone()));
        runner.sends.push(send);
        if self.case == Case::PendingDeclined && route == CHAIR {
            return Ok(self.chair_pending());
        }
        let limited = match self.case {
            Case::Chair => route == CHAIR,
            Case::Batch => matches!(route.as_str(), "mock/member-0" | "mock/member-1"),
            _ => route == "mock/member-0",
        };
        let state = match (limited, opted_in, self.case) {
            (true, true, Case::Delivered) => RunState::AtLimit,
            (true, true, _) => {
                return Err(json!({
                    "code":"spend_limit_reached", "message":"limit reached", "detail":self.detail,
                }))
            }
            (true, false, Case::Batch | Case::Timed(_) | Case::Legacy) => RunState::Paused,
            _ => RunState::Completed,
        };
        runner.runs.insert(run.clone(), state);
        Ok(receipt(&run))
    }

    fn chair_pending(&self) -> Value {
        json!({"state":"pending", "send_awaits":{
            "party":"runner", "reason":"spend_check", "since_ms":self.reset - 60_000,
            "deadline_ms":self.reset
        }})
    }

    fn run_call(&self, session: &str, method: &str, run: &str) -> Option<Value> {
        let mut runner = self.runner.lock().unwrap();
        let send = runner.sends.iter().find(|send| send.run() == run).unwrap();
        assert_eq!(
            send.session, session,
            "a run belongs to the session that sent it"
        );
        let route = send.route();
        let state = runner.runs[run];
        match method {
            "run.status" => {
                runner.events.push(Event::Status(run.into()));
                if runner.cut == Some(Cut::SelectionSaved)
                    && runner
                        .events
                        .iter()
                        .filter(|event| **event == Event::Select)
                        .count()
                        == 2
                {
                    return None;
                }
            }
            "run.result" => {
                runner.events.push(Event::Result(run.into()));
                if runner.cut == Some(Cut::CancelSent) && state == RunState::Cancelled {
                    return None;
                }
            }
            "run.cancel" => {
                runner.events.push(Event::Cancel(run.into()));
                assert_eq!(state, RunState::Paused);
                runner.runs.insert(run.into(), RunState::Cancelled);
                return Some(json!("ack"));
            }
            _ => unreachable!(),
        }
        Some(match state {
            RunState::AtLimit => json!({"run_id": run, "state":"error", "reason":"error",
                "error":{"class":"permanent", "provider_code":"spend_limit_reached",
                    "message":"limit reached", "detail":self.detail}}),
            RunState::Paused => {
                json!({"run_id":run, "state":"paused", "pause_reason":"spend_limit", "spend_limit":self.detail})
            }
            RunState::Active => json!({"run_id":run, "state":"active"}),
            RunState::Cancelled => json!({"run_id":run, "state":"cancelled", "reason":"cancelled"}),
            RunState::Completed => {
                let answer = if self.case == Case::Chair && route == COVERED {
                    json!({"narrative":CHAIR_ANSWER, "recommendation":[]})
                } else {
                    json!({"verdict_status":"final", "based_on":"P0", "claims":[],
                        "residual_gaps":[], "narrative":format!("Answer from {route}.")})
                };
                let mut reply = json!({"run_id":run, "state":"completed", "finish":{"reason":"stop"},
                    "final_message":{"ordinal":1, "mid":"answer", "text":answer.to_string()}});
                if self.case == Case::Delivered {
                    reply["structured_output"] = json!({"mode":"submit_tool", "enforcement":"enforced",
                        "validation":"passed", "value":answer});
                }
                reply
            }
        })
    }
}

fn receipt(run: &str) -> Value {
    json!({"state":"active", "run_id":run, "delivered":{"as":"turn", "ref":run}})
}

struct Router {
    fixture: Arc<Fixture>,
    modern: bool,
    panels: Mutex<Vec<RouteSelectPanelInput>>,
    singles: Mutex<Vec<RouteSelectInput>>,
}

impl RouteCooldownRecorder for Router {
    fn record_cooldown(&self, _: RouteCooldownUpdate) -> RoutingReply<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    fn routing_capability_groups(&self) -> RoutingReply<'_, Vec<String>> {
        Box::pin(async {
            Ok(if self.modern {
                vec!["cost_nothing_extra".into()]
            } else {
                vec![]
            })
        })
    }

    fn select_route_pin_only(&self, input: RouteSelectInput) -> RoutingReply<'_, PinOnlySelection> {
        Box::pin(async move {
            let pin = input.pin.as_ref().unwrap();
            let model = pin["model"].as_str().unwrap();
            assert_ne!(model, COVERED, "a covered decision must be reused");
            let restricted = input.cost.is_some();
            assert!(
                !restricted,
                "ordinary waits must readmit their original model without cost"
            );
            let (provider, id) = model.split_once('/').unwrap();
            let mut params =
                json!({"providerID":provider,"modelID":id,"runner":test_pin_runner(model)});
            if let Some(variant) = pin.get("variant") {
                params["variant"] = variant.clone();
            }
            self.singles.lock().unwrap().push(input.clone());
            Ok(PinOnlySelection::Admitted(RouteSelectResult {
                decision_id: format!("pin-{model}"),
                decision_surface: DecisionSurface::V1,
                selected: SelectedRoute {
                    model: json!(model),
                    route_key: model.into(),
                    capacity_key: model.into(),
                    prompt_params: params,
                },
            }))
        })
    }

    fn select_route(&self, input: RouteSelectInput) -> RoutingReply<'_, RouteSelectResult> {
        Box::pin(async move {
            let restricted = input.cost.is_some();
            if restricted {
                assert_eq!(json!(input.cost), "nothing_extra");
                self.fixture
                    .runner
                    .lock()
                    .unwrap()
                    .events
                    .push(Event::Select);
            }
            self.singles.lock().unwrap().push(input);
            let (route, decision) = if restricted {
                (COVERED, COVERED_DECISION)
            } else {
                (CHAIR, "chair-decision")
            };
            Ok(RouteSelectResult {
                selected: SelectedRoute {
                    model: json!(route),
                    route_key: route.into(),
                    capacity_key: route.into(),
                    prompt_params: json!({"runner":test_pin_runner(route)}),
                },
                decision_id: decision.into(),
                decision_surface: DecisionSurface::V1,
            })
        })
    }

    fn select_panel(
        &self,
        input: RouteSelectPanelInput,
    ) -> RoutingReply<'_, RouteSelectPanelResult> {
        Box::pin(async move {
            let restricted = input.cost.is_some();
            let restricted_before = {
                let mut calls = self.panels.lock().unwrap();
                let count = calls.iter().filter(|input| input.cost.is_some()).count();
                calls.push(input.clone());
                count
            };
            if !restricted {
                let mut panel = selected_panel(3, None);
                if matches!(self.fixture.case, Case::Chair | Case::PendingDeclined) {
                    panel.policy = Some(json!({"pins":{"synthesizer":{"model":CHAIR}}}));
                }
                for (slot, member) in panel.members.iter_mut().enumerate() {
                    member.prompt_params = json!({
                        "panel_id":panel.decision_id,
                        "panel_slot":slot,
                        "replacementDecisionID":format!("paid-seat-{slot}"),
                        (DecisionSurface::RECORD_KEY):DecisionSurface::V1,
                        "expires_at_ms":self.fixture.reset + 240_000,
                    });
                }
                return Ok(panel);
            }
            assert_eq!(json!(input.cost), "nothing_extra");
            let mut runner = self.fixture.runner.lock().unwrap();
            runner.events.push(Event::Select);
            if matches!(self.fixture.case, Case::Timed(_)) && restricted_before == 0 {
                return Err(panel_refusal(
                    json!({"reason":"quota_or_cooldown", "reset_at_ms":self.fixture.reset}),
                ));
            }
            match self.fixture.case {
                Case::Timed(Race::Resumed | Race::Finished) => {
                    let state = runner
                        .runs
                        .values_mut()
                        .find(|state| **state == RunState::Paused)
                        .unwrap();
                    *state = if self.fixture.case == Case::Timed(Race::Resumed) {
                        RunState::Active
                    } else {
                        RunState::Completed
                    };
                }
                Case::Delivered => {
                    return Err(panel_refusal(json!({"reason":"none_without_extra_cost"})))
                }
                _ => {}
            }
            let mut result = selected_panel(1, None);
            result.decision_id = COVERED_DECISION.into();
            result.members[0].route_key = COVERED.into();
            result.members[0].family = Some("covered-family".into());
            result.members[0].prompt_params = json!({
                "panel_id":result.decision_id,
                "panel_slot":0,
                "replacementDecisionID":COVERED_DECISION,
                (DecisionSurface::RECORD_KEY):DecisionSurface::V1,
            });
            result.policy = Some(json!({(PANEL_RECORD): {"request": {"cost":input.cost}}}));
            Ok(result)
        })
    }
}

fn panel_refusal(detail: Value) -> String {
    v1_select_refusal_error(
        &serde_json::from_value(json!({
            "code":"no_route", "message":"no covered route", "detail":detail,
        }))
        .unwrap(),
    )
}

struct Review {
    rt: Arc<ManagerRuntime>,
    router: Arc<Router>,
    runner: Arc<ScriptedBroca>,
    fixture: Arc<Fixture>,
    clock: Arc<AtomicI64>,
    id: &'static str,
}

impl Review {
    async fn start(id: &'static str, case: Case, modern_router: bool, modern_runner: bool) -> Self {
        let start = now_ms();
        let limit: Value = serde_json::from_str(
            cortexkit_role_llm_runner::vectors::file("other-key-at-limit.json").unwrap(),
        )
        .unwrap();
        let mut detail = limit["refusal"]["detail"].clone();
        detail["limit"]["resets_at_ms"] = json!(start + 3_600_000);
        if matches!(case, Case::Declined | Case::PendingDeclined) {
            detail["limit"]["reason"] = json!("declined");
        }
        let fixture = Arc::new(Fixture {
            case,
            reset: start + 60_000,
            detail,
            runner: Mutex::new(RunnerState {
                sends: vec![],
                runs: BTreeMap::new(),
                events: vec![],
                cut: None,
                chair_status: ChairStatus::Declined,
            }),
            stopped: Notify::new(),
        });
        let router = Arc::new(Router {
            fixture: fixture.clone(),
            modern: modern_router,
            panels: Mutex::default(),
            singles: Mutex::default(),
        });
        let runner = fixture.runner(modern_runner);
        let clock = Arc::new(AtomicI64::new(start + 5_000));
        let mut rt = runtime_with_cooldown_recorder(router.clone());
        rt.store
            .register_inbox_test_head("consult-owner", "opencode", "parent")
            .unwrap();
        Self::configure(&mut rt, &runner, &clock);
        let snapshot = seed_panel_snapshot(&rt, id, "EVALUATE", 3);
        assert!(rt
            .campaign
            .select_and_enter_fanout(rt.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let review = Self {
            rt,
            router,
            runner,
            fixture,
            clock,
            id,
        };
        review.phase().await;
        review
    }

    fn configure(
        rt: &mut Arc<ManagerRuntime>,
        runner: &Arc<ScriptedBroca>,
        clock: &Arc<AtomicI64>,
    ) {
        let clock = clock.clone();
        Arc::get_mut(rt)
            .unwrap()
            .set_consult_recovery_clock_for_tests(Arc::new(move || clock.load(SeqCst)));
        rt.campaign.consult.use_manual_drives_for_test();
        *rt.campaign.consult_probe_script.lock().unwrap() = None;
        rt.work
            .set_llm_runner_consumer_for_test(runner.consumer_with_store(rt.store.clone()));
    }

    fn restart(&mut self) {
        let previous = &self.rt;
        let mut rt = Arc::new(ManagerRuntime::new_with_cooldown_for_tests(
            previous.store.clone(),
            previous.core_ctx.project_root.join("conn.json"),
            previous.core_ctx.sqlite_path.clone(),
            previous.core_ctx.project_root.clone(),
            self.router.clone(),
        ));
        rt.core_ctx
            .projects_consumer
            .store(Arc::new(SingleRootAuthority));
        Self::configure(&mut rt, &self.runner, &self.clock);
        self.rt = rt;
    }

    fn snapshot(&self) -> ConsultSnapshot {
        self.rt
            .store
            .get_consult_snapshot(self.id)
            .unwrap()
            .unwrap()
    }

    async fn phase(&self) {
        let snapshot = self.snapshot();
        match snapshot.consult.phase {
            LifecyclePhase::Fanout => self
                .rt
                .campaign
                .drive_consult_fanout(self.rt.owned_campaign_ports(), &snapshot)
                .await
                .unwrap(),
            LifecyclePhase::Synthesize => self
                .rt
                .campaign
                .drive_consult_synthesize(self.rt.owned_campaign_ports(), &snapshot)
                .await
                .unwrap(),
            phase => panic!("unexpected review phase {phase:?}"),
        };
    }

    async fn due(&self) {
        let now = self.clock.load(SeqCst);
        for attempt in self.rt.store.list_due_attempts(self.id, now, 12).unwrap() {
            self.drive(&attempt).await;
        }
    }

    async fn drive(&self, attempt: &LlmAttemptRecord) {
        self.rt
            .campaign
            .drive_due_consult_attempt(
                self.rt.owned_campaign_ports(),
                attempt,
                self.clock.load(SeqCst),
            )
            .await;
    }

    fn attempt(&self, send: &SentRequest) -> LlmAttemptRecord {
        self.snapshot()
            .attempts
            .into_iter()
            .find(|row| row.send_id == send.run())
            .unwrap()
    }

    fn sends(&self, route: &str) -> Vec<SentRequest> {
        self.fixture
            .runner
            .lock()
            .unwrap()
            .sends
            .iter()
            .filter(|send| send.route() == route)
            .cloned()
            .collect()
    }

    fn attempt_errors(&self) -> Vec<(String, LlmAttemptState, Option<String>)> {
        self.snapshot()
            .attempts
            .into_iter()
            .map(|row| (row.subject_key, row.state, row.error_json))
            .collect()
    }

    fn events(&self) -> Vec<Event> {
        self.fixture.runner.lock().unwrap().events.clone()
    }

    fn complete_run(&self, send: &SentRequest) {
        *self
            .fixture
            .runner
            .lock()
            .unwrap()
            .runs
            .get_mut(send.run())
            .unwrap() = RunState::Completed;
    }

    fn assert_answers(&self, answers: &[&SentRequest]) {
        let snapshot = self.snapshot();
        let ids = answers
            .iter()
            .map(|send| {
                let attempt = self.attempt(send);
                assert_eq!(attempt.state, LlmAttemptState::Replied, "{attempt:?}");
                attempt.attempt_id
            })
            .collect::<BTreeSet<_>>();
        assert_eq!(snapshot.member_verdicts.len(), answers.len());
        assert_eq!(
            snapshot
                .member_verdicts
                .iter()
                .map(|row| row.attempt_id.clone())
                .collect::<BTreeSet<_>>(),
            ids
        );
    }

    async fn waiting_seat(&self) -> SentRequest {
        self.phase().await;
        self.due().await;
        self.due().await;
        let sends = self.sends("mock/member-0");
        assert_eq!(
            sends.len(),
            2,
            "refused send and ordinary wait: {:?}",
            self.attempt_errors()
        );
        assert_opt_in(&sends[0]);
        assert_ordinary(&sends[1]);
        assert_eq!(self.attempt(&sends[1]).state, LlmAttemptState::Sent);
        assert_eq!(self.attempt(&sends[1]).next_action_at, self.fixture.reset);
        sends[1].clone()
    }

    async fn pending_chair(&self) -> SentRequest {
        self.due().await;
        self.due().await;
        self.phase().await;
        assert_eq!(self.snapshot().consult.phase, LifecyclePhase::Synthesize);
        self.phase().await;
        let prepared = self
            .snapshot()
            .attempts
            .into_iter()
            .find(|row| row.phase == ConsultPhase::Synthesize)
            .unwrap();
        self.clock.fetch_max(prepared.next_action_at, SeqCst);
        self.due().await;
        let sends = self.sends(CHAIR);
        assert_eq!(sends.len(), 1);
        sends[0].clone()
    }

    fn chair_status(&self, status: ChairStatus) {
        self.fixture.runner.lock().unwrap().chair_status = status;
    }
}

fn assert_opt_in(send: &SentRequest) {
    assert_eq!(send.params["on_spend_limit"], "refuse");
}

fn assert_ordinary(send: &SentRequest) {
    assert!(
        send.params.get("on_spend_limit").is_none(),
        "{:?}",
        send.params
    );
}

fn assert_covered(send: &SentRequest) {
    assert_ordinary(send);
    assert_eq!(send.params["route_decision_id"], COVERED_DECISION);
}

#[tokio::test]
async fn review_spend_chair_refusal_completes_on_covered_model() {
    let review = Review::start("ct-spend-chair", Case::Chair, true, true).await;
    review.due().await;
    review.due().await;
    review.phase().await;
    assert_eq!(
        review.snapshot().consult.phase,
        LifecyclePhase::Synthesize,
        "{:?}",
        review.attempt_errors()
    );
    review.phase().await;
    review.due().await;
    let first = review.sends(CHAIR);
    assert_eq!(first.len(), 1, "{:?}", review.attempt_errors());
    assert_opt_in(&first[0]);
    assert_eq!(review.attempt(&first[0]).state, LlmAttemptState::Failed);
    review.phase().await;
    review.due().await;
    review.due().await;
    review.phase().await;

    let covered = review.sends(COVERED);
    assert_eq!(covered.len(), 1);
    assert_covered(&covered[0]);
    assert_eq!(review.attempt(&covered[0]).state, LlmAttemptState::Replied);
    let result = review.snapshot();
    assert_eq!(result.consult.phase, LifecyclePhase::Done);
    let synthesis = result.synthesis_result.unwrap();
    assert!(!synthesis.mechanical);
    assert_eq!(
        serde_json::from_str::<Value>(&synthesis.result_json).unwrap()["narrative"],
        CHAIR_ANSWER
    );
    let restricted: Vec<_> = review
        .router
        .singles
        .lock()
        .unwrap()
        .iter()
        .filter(|input| input.cost.is_some())
        .cloned()
        .collect();
    assert_eq!(restricted.len(), 1);
}

#[tokio::test]
async fn spend_declined_review_drops_the_seat_without_another_send() {
    let review = Review::start("ct-spend-declined", Case::Declined, true, true).await;
    for drive_phase in [false, false, true, false] {
        if drive_phase {
            review.phase().await;
        }
        // Preparing a seat uses wall time. Move the test clock to the saved
        // action time so a slow fixture setup doesn't skip the sends entirely.
        if let Some(at) = review
            .snapshot()
            .attempts
            .iter()
            .filter(|attempt| {
                matches!(
                    attempt.state,
                    LlmAttemptState::Prepared | LlmAttemptState::Sent
                )
            })
            .map(|attempt| attempt.next_action_at)
            .max()
        {
            review.clock.fetch_max(at, SeqCst);
        }
        review.due().await;
    }
    let refused = review.sends("mock/member-0");
    assert_eq!(refused.len(), 1, "{:?}", review.attempt_errors());
    assert_eq!(review.sends(COVERED).len(), 0);
    assert_eq!(review.sends("mock/member-1").len(), 1);
    assert_eq!(review.sends("mock/member-2").len(), 1);
    let snapshot = review.snapshot();
    assert_eq!(
        snapshot
            .attempts
            .iter()
            .filter(|attempt| attempt.phase == ConsultPhase::Fanout)
            .count(),
        3
    );
    assert_eq!(snapshot.member_verdicts.len(), 2);
    let attempt = review.attempt(&refused[0]);
    assert_eq!(attempt.state, LlmAttemptState::Failed);
    assert_eq!(
        serde_json::from_str::<Value>(attempt.error_json.as_deref().unwrap()).unwrap()["code"],
        "spend_limit_declined"
    );
}

#[tokio::test]
async fn review_spend_pending_decline_survives_restart_after_receipt() {
    let mut review = Review::start("ct-pending-decline", Case::PendingDeclined, true, true).await;
    let send = review.pending_chair().await;
    let attempt = review.attempt(&send);
    assert_eq!(attempt.state, LlmAttemptState::Prepared);
    let context: Value =
        serde_json::from_str(attempt.registry_context_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        context["brocaSend"]["receipt"]["send_awaits"]["reason"],
        "spend_check"
    );

    // Restart between saving the receipt and marking the chair attempt as failed.
    let consumer = review.runner.consumer_with_store(review.rt.store.clone());
    let root = &review.rt.core_ctx.project_root;
    let receipt = consumer
        .follow_runner_owned_send(root, &attempt.session_id, &attempt.send_id, None)
        .await
        .unwrap();
    assert_eq!(
        receipt,
        prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse::NotDelivered {
            reason: "spend_limit_reached".into(),
        }
    );
    review
        .rt
        .campaign
        .record_consult_send_receipt(
            review.rt.owned_campaign_ports().as_ref(),
            root,
            &consumer,
            &attempt,
            &receipt,
        )
        .await
        .unwrap();

    review.restart();
    review.clock.fetch_max(attempt.next_action_at, SeqCst);
    review.due().await;
    let attempt = review.attempt(&send);
    assert_eq!(attempt.state, LlmAttemptState::Failed);
    assert_eq!(
        serde_json::from_str::<Value>(attempt.error_json.as_deref().unwrap()).unwrap()["code"],
        "spend_limit_declined"
    );
    review.phase().await;
    review.clock.fetch_add(120_000, SeqCst);
    review.due().await;
    assert_eq!(review.sends(CHAIR).len(), 1);
    assert!(review.sends(COVERED).is_empty());
}

async fn assert_review_spending_status_loss(id: &'static str, gone: bool) {
    let mut review = Review::start(id, Case::PendingDeclined, true, true).await;
    let send = review.pending_chair().await;
    if gone {
        review.chair_status(ChairStatus::Gone);
        review
            .clock
            .fetch_max(review.attempt(&send).next_action_at, SeqCst);
    } else {
        const MINUTE: i64 = 60_000;
        let first = review.attempt(&send).next_action_at;
        for (at, status) in [
            (first, ChairStatus::Missing),
            (first + 28 * MINUTE, ChairStatus::Pending),
            (first + 29 * MINUTE, ChairStatus::Missing),
            (first + 58 * MINUTE, ChairStatus::Missing),
        ] {
            review.clock.store(at, SeqCst);
            review.chair_status(status);
            review.due().await;
            assert_eq!(review.attempt(&send).state, LlmAttemptState::Prepared);
        }
        review.restart();
        review.clock.store(first + 59 * MINUTE, SeqCst);
    }
    review.due().await;
    let attempt = review.attempt(&send);
    assert_eq!(attempt.state, LlmAttemptState::Dead, "{id}");
    assert_eq!(
        serde_json::from_str::<Value>(attempt.error_json.as_deref().unwrap()).unwrap()
            ["runner_code"],
        "outcome_unknown"
    );
    review.phase().await;
    review.clock.fetch_add(120_000, SeqCst);
    review.due().await;
    assert_eq!(review.sends(CHAIR).len(), 1);
    assert!(review.sends(COVERED).is_empty());
}

#[tokio::test]
async fn review_spend_status_gone_ends_without_another_send() {
    assert_review_spending_status_loss("ct-pending-gone", true).await;
}

#[tokio::test]
async fn review_spend_status_missing_ends_without_another_send() {
    assert_review_spending_status_loss("ct-pending-missing", false).await;
}

#[tokio::test]
async fn review_spend_pending_poll_reads_one_request_and_only_writes_a_changed_receipt() {
    use prefrontal_core_store::AlfonsoCoreStore;

    let review = Review::start("ct-pending-cost", Case::PendingDeclined, true, true).await;
    let send = review.pending_chair().await;
    let conn = rusqlite::Connection::open(&review.rt.core_ctx.sqlite_path).unwrap();
    conn.execute_batch(
        "CREATE TABLE receipt_updates (n INTEGER NOT NULL);
         INSERT INTO receipt_updates VALUES (0);
         CREATE TRIGGER count_receipt_updates AFTER UPDATE OF registry_context_json ON llm_attempt
           WHEN NEW.phase='synthesize'
           BEGIN UPDATE receipt_updates SET n=n+1; END;",
    )
    .unwrap();
    review.chair_status(ChairStatus::PendingWithSubmission);
    let writes = || {
        conn.query_row("SELECT n FROM receipt_updates", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap()
    };
    let mut measurements = Vec::new();
    for _ in 0..2 {
        let attempt = review.attempt(&send);
        review.clock.fetch_max(attempt.next_action_at, SeqCst);
        let previous = (
            AlfonsoCoreStore::pending_send_request_reads_for_test(),
            writes(),
        );
        review.drive(&attempt).await;
        measurements.push((
            AlfonsoCoreStore::pending_send_request_reads_for_test() - previous.0,
            writes() - previous.1,
        ));
        let attempt = review.attempt(&send);
        assert_eq!(attempt.state, LlmAttemptState::Prepared);
        let context: Value =
            serde_json::from_str(attempt.registry_context_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            context["brocaSend"]["receipt"]["submission_id"],
            "chair-submission"
        );
    }
    assert_eq!(
        measurements,
        [(1, 1), (1, 0)],
        "(request reads, receipt writes)"
    );
    assert_eq!(review.sends(CHAIR).len(), 1);
}

#[tokio::test]
async fn review_spend_batch_moves_one_seat_and_keeps_the_other_two() {
    let review = Review::start("ct-spend-batch", Case::Batch, true, true).await;
    review.due().await;
    review.due().await;
    let healthy = review.sends("mock/member-2");
    assert_eq!(healthy.len(), 1, "{:?}", review.attempt_errors());
    review.assert_answers(&[&healthy[0]]);
    review.phase().await;
    review.due().await;
    review.due().await;

    let covered = review.sends(COVERED);
    assert_eq!(covered.len(), 1);
    assert_covered(&covered[0]);
    let mut waiting = Vec::new();
    for route in ["mock/member-0", "mock/member-1"] {
        let sends = review.sends(route);
        assert_opt_in(&sends[0]);
        let refused = review.attempt(&sends[0]);
        assert!(matches!(
            refused.state,
            LlmAttemptState::Failed | LlmAttemptState::Superseded
        ));
        if let Some(wait) = sends.get(1) {
            assert_eq!(sends.len(), 2);
            assert_ordinary(wait);
            assert_eq!(review.attempt(wait).state, LlmAttemptState::Sent);
            waiting.push(wait.clone());
        }
    }
    assert_eq!(waiting.len(), 1);
    review.phase().await;
    assert_eq!(review.snapshot().consult.phase, LifecyclePhase::Fanout);
    assert_eq!(review.sends("mock/member-2").len(), 1);
    review.assert_answers(&[&covered[0], &healthy[0]]);
    let panels = review.router.panels.lock().unwrap();
    let picks: Vec<_> = panels.iter().filter(|input| input.cost.is_some()).collect();
    assert_eq!(picks.len(), 1);
    for route in ["mock/member-0", "mock/member-1", "mock/member-2"] {
        assert!(
            picks[0].exclude_route_keys.iter().any(|key| key == route),
            "missing {route}"
        );
    }
}

#[tokio::test]
async fn review_spend_delivered_seat_continues_in_its_session() {
    for role_changed in [false, true] {
        let review = Review::start("ct-spend-delivered", Case::Delivered, true, true).await;
        review.due().await;
        let first = review.sends("mock/member-0").remove(0);
        let attempt = review.attempt(&first);
        review
            .rt
            .store
            .record_seat_item_by_session(
                &attempt.session_id,
                SeatRecordTool::Claim,
                review.clock.load(SeqCst),
                || {
                    Ok(SeatRecordInput::Record {
                        item_id: "finding-1".into(),
                        body_json: json!({
                            "id":"finding-1", "statement":RECORDED, "stance":"support",
                            "confidence":0.9, "evidence_refs":[],
                        })
                        .to_string(),
                    })
                },
            )
            .unwrap()
            .unwrap();
        review.due().await;
        review.phase().await;
        if role_changed {
            let pin = review
                .rt
                .store
                .get_campaign_role_pin(review.id, "athena.panel_member")
                .unwrap()
                .unwrap();
            let updated = CampaignRolePinRecord {
                bytes_utf8: NEW_ROLE.into(),
                ..pin.clone()
            };
            assert!(review
                .rt
                .store
                .replace_campaign_role_pin(&pin, &updated)
                .unwrap());
            review.due().await;
        }
        review.due().await;
        review.due().await;

        let original = review.sends("mock/member-0");
        assert_eq!(original.len(), 2, "{:?}", review.attempt_errors());
        assert_opt_in(&original[0]);
        assert_ordinary(&original[1]);
        assert_ne!(original[0].run(), original[1].run());
        let prompt = original[1].params["prompt"].as_str().unwrap();
        if role_changed {
            assert_ne!(original[0].session, original[1].session);
            let frozen = review
                .rt
                .store
                .get_llm_attempt_payload(&review.attempt(&original[1]).attempt_id)
                .unwrap()
                .unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&frozen).unwrap()["system"],
                NEW_ROLE
            );
            assert_eq!(prompt.matches(RECORDED).count(), 1);
            assert!(prompt.contains("don't record them again"));
            assert_eq!(
                review
                    .events()
                    .iter()
                    .filter(|event| **event == Event::Select)
                    .count(),
                1
            );
        } else {
            assert_eq!(original[0].session, original[1].session);
            assert!(!prompt.is_empty() && prompt.len() < 240);
            assert!(!prompt.contains(RECORDED));
            assert!(original[1].params.get("system").is_none());
            assert!(original[1].params.get("prompt_blocks").is_none());
        }
        let answered = review.attempt(&original[1]);
        assert_eq!(answered.state, LlmAttemptState::Replied, "{answered:?}");
        assert_eq!(
            review
                .rt
                .store
                .list_seat_record_items(&answered.attempt_id)
                .unwrap()
                .len(),
            1
        );
    }
}

#[tokio::test]
async fn review_spend_timed_switch_only_cancels_the_still_waiting_run() {
    for race in [Race::StillWaiting, Race::Resumed, Race::Finished] {
        let review = Review::start("ct-spend-timed", Case::Timed(race), true, true).await;
        review.due().await;
        review.due().await;
        let waiting = review.waiting_seat().await;
        let run = waiting.run().to_owned();
        let start = review.events().len();
        review.clock.store(review.fixture.reset - 1, SeqCst);
        review.due().await;
        assert_eq!(review.events().len(), start);

        review.clock.store(review.fixture.reset, SeqCst);
        review.due().await;
        let events = review.events();
        let retry = &events[start..];
        assert_eq!(
            &retry[..3],
            &[
                Event::Status(run.clone()),
                Event::Select,
                Event::Status(run.clone())
            ]
        );
        if race == Race::StillWaiting {
            assert_eq!(
                &retry[3..],
                &[Event::Cancel(run.clone()), Event::Result(run.clone())]
            );
            review.phase().await;
            review.due().await;
            review.due().await;
            let covered = review.sends(COVERED);
            assert_eq!(covered.len(), 1);
            assert_covered(&covered[0]);
            assert_eq!(review.attempt(&covered[0]).state, LlmAttemptState::Replied);
            assert_eq!(review.events()[start + 5], Event::Send(COVERED.into()));
        } else {
            assert!(!retry.contains(&Event::Cancel(run.clone())));
            if race == Race::Resumed {
                assert_eq!(review.attempt(&waiting).state, LlmAttemptState::Sent);
                review.complete_run(&waiting);
            }
            review
                .clock
                .store(review.attempt(&waiting).next_action_at, SeqCst);
            review.due().await;
            review.phase().await;
            assert_eq!(review.attempt(&waiting).state, LlmAttemptState::Replied);
            assert!(review.sends(COVERED).is_empty());
            assert!(!review.events().contains(&Event::Cancel(run)));
        }
    }
}

#[tokio::test]
async fn review_spend_restarts_with_one_selection_per_boundary_and_one_answer_per_seat() {
    for cut in [Cut::RefusalSaved, Cut::SelectionSaved, Cut::CancelSent] {
        let case = if cut == Cut::RefusalSaved {
            Case::Batch
        } else {
            Case::Timed(Race::StillWaiting)
        };
        let mut review = Review::start("ct-spend-restart", case, true, true).await;
        review.due().await;
        review.due().await;
        if cut == Cut::RefusalSaved {
            let refused = review.sends("mock/member-0");
            assert_eq!(refused.len(), 1, "{:?}", review.attempt_errors());
            let attempt = review.attempt(&refused[0]);
            assert_eq!(attempt.state, LlmAttemptState::Failed);
            assert_eq!(
                serde_json::from_str::<Value>(&attempt.error_json.unwrap()).unwrap()["code"],
                "spend_limit_reached"
            );
            assert!(!review.events().contains(&Event::Select));
        } else {
            let waiting = review.waiting_seat().await;
            review.clock.store(review.fixture.reset, SeqCst);
            review.fixture.runner.lock().unwrap().cut = Some(cut);
            let attempt = review.attempt(&waiting);
            // Drop this drive mid-call, then discard the runtime without touching its store.
            tokio::select! {
                _ = review.drive(&attempt) => panic!("drive passed {cut:?}"),
                _ = review.fixture.stopped.notified() => {},
            }
            let saved = review.snapshot();
            let journal: Value =
                serde_json::from_str(saved.consult.effective_config_json.as_deref().unwrap())
                    .unwrap();
            assert_eq!(
                journal["spendRecovery"]["pending_cancel"][&review.attempt(&waiting).attempt_id],
                waiting.run()
            );
            assert_eq!(
                review
                    .events()
                    .contains(&Event::Cancel(waiting.run().into())),
                cut == Cut::CancelSent
            );
            assert!(review.sends(COVERED).is_empty());
            review.fixture.runner.lock().unwrap().cut = None;
        }
        review.restart();
        if cut != Cut::RefusalSaved {
            review.due().await;
        }
        review.phase().await;
        review.due().await;
        review.due().await;

        let covered = review.sends(COVERED);
        assert_eq!(covered.len(), 1, "{cut:?}");
        assert_covered(&covered[0]);
        let first = review.sends("mock/member-0");
        let second = review.sends("mock/member-1");
        let healthy = review.sends("mock/member-2");
        assert_eq!(healthy.len(), 1, "{cut:?}");
        if cut == Cut::RefusalSaved {
            let waiting = [&first, &second]
                .into_iter()
                .find(|sends| sends.len() == 2)
                .unwrap();
            review.complete_run(&waiting[1]);
            review
                .clock
                .store(review.attempt(&waiting[1]).next_action_at, SeqCst);
            review.due().await;
            review.assert_answers(&[&covered[0], &waiting[1], &healthy[0]]);
        } else {
            assert_eq!(first.len(), 2);
            review.assert_answers(&[&covered[0], &second[0], &healthy[0]]);
            assert_eq!(
                review
                    .events()
                    .iter()
                    .filter(|event| matches!(event, Event::Cancel(_)))
                    .count(),
                1
            );
        }
        assert_eq!(
            review
                .events()
                .iter()
                .filter(|event| **event == Event::Select)
                .count(),
            if cut == Cut::RefusalSaved { 1 } else { 2 }
        );
        review.phase().await;
        assert_eq!(review.snapshot().consult.phase, LifecyclePhase::Synthesize);
    }
}

#[tokio::test]
async fn review_spend_undeclared_group_keeps_the_ordinary_pause() {
    for (router, runner) in [(true, false), (false, true)] {
        let review = Review::start("ct-spend-legacy", Case::Legacy, router, runner).await;
        review.due().await;
        review.due().await;
        review.phase().await;
        let sends = review.sends("mock/member-0");
        assert_eq!(sends.len(), 1, "{:?}", review.attempt_errors());
        assert_ordinary(&sends[0]);
        let attempt = review.attempt(&sends[0]);
        assert_eq!(attempt.state, LlmAttemptState::Sent);
        assert!(attempt.next_action_at - review.clock.load(SeqCst) >= 60_000);
        assert_eq!(review.snapshot().consult.phase, LifecyclePhase::Fanout);
        assert!(!review.events().contains(&Event::Select));
    }
}
