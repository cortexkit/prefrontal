use super::*;
use crate::llm_runner_consumer::RawCallTransport;
use crate::routing_cooldown::{RouteCooldownRecorder, RouteCooldownUpdate, RouteSelectResult};
use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::EventBroca;
use cortexkit_role_routing::cost::Cost;
use subc_client_rs::{CallError, CallOptions, ScopeSelector};
use subc_protocol::{BindIdentity, RouteTarget};

const PAID: &str = "gpt-5";
const COVERED: &str = "gpt-6-luna";

fn detail() -> Value {
    let sample: Value = serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("other-key-at-limit.json").unwrap(),
    )
    .unwrap();
    sample["refusal"]["detail"].clone()
}

#[derive(Clone, Copy)]
enum Refusal {
    AtSend,
    AtReceipt,
    Declined,
    Unconfirmed,
    AfterFirstTurn,
    SecondLimit,
    Timed,
    TimedWithoutWithdrawal,
    TimedRaised,
}

struct Runner {
    event: Arc<EventBroca>,
    refusal: Refusal,
    sends: Mutex<Vec<(bool, Value)>>,
    limited_run: Mutex<Option<SessionRun>>,
    waiting_run: Mutex<Option<SessionRun>>,
    raised: std::sync::atomic::AtomicBool,
    cancelled: Mutex<Vec<String>>,
    hold_covered: std::sync::atomic::AtomicBool,
    covered_run: Mutex<Option<SessionRun>>,
    observing_covered: tokio::sync::Notify,
}

#[derive(Clone)]
struct SessionRun {
    session: String,
    id: String,
}

impl SessionRun {
    fn from_send(session: &str, reply: &[u8]) -> Self {
        let envelope: Value = serde_json::from_slice(reply).unwrap();
        Self {
            session: session.into(),
            id: envelope["result"]["run_id"].as_str().unwrap().into(),
        }
    }

    fn matches(run: &Mutex<Option<Self>>, session: &str, params: &Value) -> bool {
        run.lock()
            .unwrap()
            .as_ref()
            .is_some_and(|run| run.session == session && params["run_id"] == run.id)
    }
}

type WireReply<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>;

impl RawCallTransport for Runner {
    fn call<'a>(
        &'a self,
        target: RouteTarget,
        identity: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> WireReply<'a> {
        self.call_scoped(target, identity, None, body, options)
    }

    fn call_scoped<'a>(
        &'a self,
        target: RouteTarget,
        identity: BindIdentity,
        scope: Option<&ScopeSelector>,
        body: Vec<u8>,
        options: CallOptions,
    ) -> WireReply<'a> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let scoped = scope.is_some();
        let session = identity.session.clone();
        let delegate = self
            .event
            .call_scoped(target, identity, scope, body, options);
        Box::pin(async move {
            let params = &request["params"];
            match request["method"].as_str().unwrap() {
                "session.send" => {
                    let count = {
                        let mut sends = self.sends.lock().unwrap();
                        sends.push((scoped, params.clone()));
                        sends.len()
                    };
                    let first_refusal = params["on_spend_limit"] == "refuse"
                        && params["route_decision_id"] == "decision-1";
                    let second_refusal = matches!(self.refusal, Refusal::SecondLimit)
                        && params["model"]["model"] == COVERED;
                    let timed = matches!(
                        self.refusal,
                        Refusal::Timed | Refusal::TimedWithoutWithdrawal | Refusal::TimedRaised
                    );
                    if second_refusal
                        || (first_refusal
                            && (timed
                                || matches!(
                                    self.refusal,
                                    Refusal::AtSend | Refusal::Unconfirmed | Refusal::SecondLimit
                                )))
                    {
                        let mut error =
                            subc_protocol::ErrorBody::new("spend_limit_reached", "limit reached");
                        let mut evidence = detail();
                        if matches!(self.refusal, Refusal::Unconfirmed) {
                            evidence["limit"]["scope"] = json!("sign_in");
                            evidence.as_object_mut().unwrap().remove("keys_exhausted");
                        }
                        error.detail = Some(evidence);
                        return Err(CallError::Module(error));
                    }
                    if first_refusal && matches!(self.refusal, Refusal::AtReceipt) {
                        return Ok(serde_json::to_vec(&json!({"result": {
                            "state":"not_delivered", "reason":"spend_limit_reached", "detail":detail()
                        }})).unwrap());
                    }
                    if first_refusal && matches!(self.refusal, Refusal::Declined) {
                        let sample =
                            cortexkit_role_llm_runner::vectors::file("other-key-at-limit.json")
                                .unwrap();
                        let mut sample: Value = serde_json::from_str(sample).unwrap();
                        sample["send_status"]["detail"]["limit"]["reason"] = json!("declined");
                        return Ok(
                            serde_json::to_vec(&json!({"result": sample["send_status"]})).unwrap(),
                        );
                    }
                    let covered = params["model"]["model"] == COVERED;
                    if covered && matches!(self.refusal, Refusal::Timed) {
                        assert_eq!(self.cancelled.lock().unwrap().len(), 1);
                    }
                    let result = delegate.await?;
                    if covered {
                        *self.covered_run.lock().unwrap() =
                            Some(SessionRun::from_send(&session, &result));
                    }
                    if timed && params["route_decision_id"] == "decision-1" && !first_refusal {
                        *self.waiting_run.lock().unwrap() =
                            Some(SessionRun::from_send(&session, &result));
                    }
                    if first_refusal
                        && count == 2
                        && matches!(self.refusal, Refusal::AfterFirstTurn)
                    {
                        *self.limited_run.lock().unwrap() =
                            Some(SessionRun::from_send(&session, &result));
                    }
                    Ok(result)
                }
                "run.status"
                    if self.hold_covered.load(Ordering::SeqCst)
                        && SessionRun::matches(&self.covered_run, &session, params) =>
                {
                    self.observing_covered.notify_one();
                    std::future::pending().await
                }
                "run.status" | "run.result"
                    if SessionRun::matches(&self.limited_run, &session, params) =>
                {
                    let error = json!({"class":"permanent", "provider_code":"spend_limit_reached", "message":"limit reached", "detail":detail()});
                    Ok(serde_json::to_vec(&json!({"result":{"run_id":params["run_id"],"state":"error","reason":"error","error":error}})).unwrap())
                }
                "run.status" | "run.result"
                    if SessionRun::matches(&self.waiting_run, &session, params) =>
                {
                    let run = params["run_id"].as_str().unwrap();
                    if self.cancelled.lock().unwrap().iter().any(|id| id == run) {
                        Ok(serde_json::to_vec(&json!({"result":{"run_id":run, "state":"cancelled", "reason":"cancelled"}})).unwrap())
                    } else if self.raised.load(Ordering::SeqCst) {
                        delegate.await
                    } else {
                        Ok(serde_json::to_vec(&json!({"result": {
                            "run_id":run, "state":"paused", "pause_reason":"spend_limit", "spend_limit":detail()
                        }})).unwrap())
                    }
                }
                "run.cancel" if SessionRun::matches(&self.waiting_run, &session, params) => {
                    assert!(scoped);
                    self.cancelled
                        .lock()
                        .unwrap()
                        .push(params["run_id"].as_str().unwrap().into());
                    Ok(serde_json::to_vec(&json!({"result":"ack"})).unwrap())
                }
                _ => delegate.await,
            }
        })
    }
}

#[derive(Clone, Copy)]
enum Pick {
    Covered,
    None,
    SettingsPin,
    CallerPin,
    BlockFirstRestricted,
    Timed,
    ExpiredOriginal,
    OriginalGone,
}

struct Router {
    legacy: bool,
    pick: Pick,
    inputs: Mutex<Vec<RouteSelectInput>>,
    restricted: tokio::sync::Notify,
    runner: Arc<Runner>,
}

impl RouteCooldownRecorder for Router {
    fn record_cooldown(&self, _: RouteCooldownUpdate) -> RoutingReply<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    fn routing_capability_groups(&self) -> RoutingReply<'_, Vec<String>> {
        Box::pin(async {
            Ok(if self.legacy {
                vec![]
            } else {
                vec!["cost_nothing_extra".into()]
            })
        })
    }

    fn select_route(&self, input: RouteSelectInput) -> RoutingReply<'_, RouteSelectResult> {
        Box::pin(async move {
            let (number, first_restricted) = {
                let mut inputs = self.inputs.lock().unwrap();
                let first_restricted = inputs.iter().all(|input| input.cost.is_none());
                inputs.push(input.clone());
                (inputs.len(), first_restricted)
            };
            if input.cost.is_some()
                && matches!(self.pick, Pick::BlockFirstRestricted)
                && first_restricted
            {
                self.restricted.notify_one();
                std::future::pending::<()>().await;
            }
            if input.cost.is_some() && matches!(self.pick, Pick::Timed) {
                if first_restricted {
                    let body = json!({"code":"no_route","message":"the covered route is busy","detail":{"reason":"quota_or_cooldown","reset_at_ms":now_ms() + 100}});
                    return Err(crate::routing_cooldown::v1_select_refusal_error(
                        &serde_json::from_value(body).unwrap(),
                    ));
                }
                if matches!(self.runner.refusal, Refusal::TimedRaised) {
                    self.runner.raised.store(true, Ordering::SeqCst);
                }
            }
            if input.cost.is_some()
                && matches!(
                    self.pick,
                    Pick::None | Pick::SettingsPin | Pick::ExpiredOriginal | Pick::OriginalGone
                )
            {
                let body = if matches!(self.pick, Pick::SettingsPin) {
                    json!({"code":"pin_unavailable","message":"the pinned route costs extra","detail":{"pin":{"provider":"openai","model":PAID},"reason":"costs_extra"}})
                } else {
                    json!({"code":"no_route","message":"nothing extra available","detail":{"reason":"none_without_extra_cost"}})
                };
                return Err(crate::routing_cooldown::v1_select_refusal_error(
                    &serde_json::from_value(body).unwrap(),
                ));
            }
            if matches!(self.pick, Pick::OriginalGone) && number > 1 {
                let body = json!({"code":"pin_unavailable","message":"the pinned model is switched off","detail":{"pin":{"provider":"openai","model":PAID},"reason":"disabled"}});
                return Err(crate::routing_cooldown::v1_select_refusal_error(
                    &serde_json::from_value(body).unwrap(),
                ));
            }
            let model = if input.cost.is_some() { COVERED } else { PAID };
            let prompt_params = if matches!(self.pick, Pick::CallerPin) {
                json!({"pin_outcome":"pinned"})
            } else if matches!(self.pick, Pick::ExpiredOriginal | Pick::OriginalGone) && number == 1
            {
                json!({"expires_at_ms":now_ms() - 1})
            } else {
                json!({})
            };
            Ok(RouteSelectResult {
                decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
                decision_id: format!("decision-{number}"),
                selected: crate::routing_cooldown::SelectedRoute {
                    model: json!({"provider":"openai","model":model}),
                    route_key: format!("openai/{model}"),
                    capacity_key: format!("openai/{model}"),
                    prompt_params,
                },
            })
        })
    }
}

struct Rig {
    manager: Arc<ManagerRuntime>,
    call: SidekickCall,
    stop: Arc<tokio::sync::watch::Sender<bool>>,
    runner: Arc<Runner>,
    router: Arc<Router>,
}

impl Rig {
    fn new(refusal: Refusal, pick: Pick, legacy_router: bool, legacy_runner: bool) -> Self {
        let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, r#"{"flags":[]}"#);
        if !legacy_runner {
            event.description.lock().unwrap()["capabilities"]
                .as_array_mut()
                .unwrap()
                .extend([json!("on_spend_limit"), json!("decision_accounts_only")]);
        }
        if matches!(
            refusal,
            Refusal::Timed | Refusal::TimedWithoutWithdrawal | Refusal::TimedRaised
        ) {
            let mut description = event.description.lock().unwrap();
            description["capabilities"]
                .as_array_mut()
                .unwrap()
                .push(json!("run_cancel"));
            if !matches!(refusal, Refusal::TimedWithoutWithdrawal) {
                description["capabilities"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!("card_withdrawal"));
            }
        }
        let runner = Arc::new(Runner {
            event,
            refusal,
            sends: Mutex::default(),
            limited_run: Mutex::default(),
            waiting_run: Mutex::default(),
            raised: false.into(),
            cancelled: Mutex::default(),
            hold_covered: false.into(),
            covered_run: Mutex::default(),
            observing_covered: tokio::sync::Notify::new(),
        });
        let runtime =
            crate::test_runtime::broca::consumer::runner_runtime_with_transport(runner.clone());
        let router = Arc::new(Router {
            legacy: legacy_router,
            pick,
            inputs: Mutex::default(),
            restricted: tokio::sync::Notify::new(),
            runner: runner.clone(),
        });
        let mut manager = runtime.as_ref().clone();
        manager.use_route_cooldown_recorder_for_test(router.clone());
        let manager = Arc::new(manager);
        runner.event.serve(&manager);
        let (call, stop) = backend_call(
            &manager,
            manager.core_ctx.project_root.clone(),
            vec![review_task(), review_task()],
        );
        bind_caller_scope(&manager, &call.caller_session);
        Self {
            manager,
            call,
            stop,
            runner,
            router,
        }
    }

    fn backend(&self) -> BrocaLanesBackend {
        test_backend(self.manager.clone(), &self.call, self.stop.clone())
    }

    fn task(&self, position: usize) -> TaskContext {
        TaskContext {
            position,
            task: review_task(),
            binding: self.manager.core_ctx.project_root.clone(),
            limits: LEAD_LIMITS,
        }
    }

    async fn review(&self, backend: &BrocaLanesBackend, position: usize) {
        let result = crate::sidekick::lanes::run_session(
            backend,
            &self.task(position),
            Some(1),
            "look here".into(),
            &mut Default::default(),
        )
        .await;
        assert_eq!(result.unwrap(), r#"{"flags":[]}"#);
    }

    fn wire(&self) -> Vec<(String, Option<String>)> {
        self.runner
            .sends
            .lock()
            .unwrap()
            .iter()
            .map(|(scoped, params)| {
                assert!(scoped, "the lookup must send on its scope");
                (
                    params["model"]["model"].as_str().unwrap().into(),
                    params
                        .get("on_spend_limit")
                        .map(|option| option.as_str().unwrap().into()),
                )
            })
            .collect()
    }

    fn costs(&self) -> Vec<Option<Cost>> {
        self.router
            .inputs
            .lock()
            .unwrap()
            .iter()
            .map(|input| input.cost)
            .collect()
    }
}

fn opted_in() -> (String, Option<String>) {
    (PAID.into(), Some("refuse".into()))
}

fn ordinary(model: &str) -> (String, Option<String>) {
    (model.into(), None)
}

#[tokio::test]
async fn spend_retry_scoped_first_refusal_and_terminal_receipt_choose_covered_model() {
    for refusal in [Refusal::AtSend, Refusal::AtReceipt] {
        let rig = Rig::new(refusal, Pick::Covered, false, false);
        let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(rig.call.request_id.clone());
        rig.review(&rig.backend(), 1).await;
        assert_eq!(rig.wire(), vec![opted_in(), ordinary(COVERED)]);
        assert_eq!(
            rig.runner.sends.lock().unwrap()[1].1["route_decision_id"],
            "decision-2"
        );
        assert_eq!(rig.costs(), vec![None, Some(Cost::NothingExtra)]);
        let inputs = rig.router.inputs.lock().unwrap();
        assert_eq!(inputs[0].requirements, inputs[1].requirements);
        assert_eq!(inputs[0].exclude_route_keys, inputs[1].exclude_route_keys);
    }
}

#[tokio::test]
async fn spend_declined_lookup_never_sends_the_fallback() {
    let rig = Rig::new(Refusal::Declined, Pick::Covered, false, false);
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(rig.call.request_id.clone());
    let error = crate::sidekick::lanes::run_session(
        &rig.backend(),
        &rig.task(1),
        Some(1),
        "look here".into(),
        &mut Default::default(),
    )
    .await
    .unwrap_err();
    assert_eq!(rig.wire(), vec![opted_in()]);
    assert_eq!(rig.costs(), vec![None]);
    assert_eq!(error.code, "spend_limit_declined");
}

#[tokio::test]
async fn spend_retry_none_settings_pin_and_second_limit_return_only_to_first_model() {
    for (pick, refusal) in [
        (Pick::None, Refusal::AtSend),
        (Pick::SettingsPin, Refusal::AtSend),
        (Pick::Covered, Refusal::SecondLimit),
    ] {
        let rig = Rig::new(refusal, pick, false, false);
        let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(rig.call.request_id.clone());
        rig.review(&rig.backend(), 1).await;
        let mut expected = vec![opted_in()];
        if matches!(refusal, Refusal::SecondLimit) {
            expected.push(ordinary(COVERED));
        }
        expected.push(ordinary(PAID));
        assert_eq!(rig.wire(), expected);
        assert_eq!(rig.costs(), vec![None, Some(Cost::NothingExtra)]);
    }
}

#[tokio::test]
async fn spend_retry_unconfirmed_sign_in_limit_reopens_only_the_original_route() {
    let rig = Rig::new(Refusal::Unconfirmed, Pick::Covered, false, false);
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(rig.call.request_id.clone());
    rig.review(&rig.backend(), 1).await;
    assert_eq!(rig.wire(), vec![opted_in(), ordinary(PAID)]);
    assert_eq!(rig.costs(), vec![None]);
}

#[tokio::test]
async fn spend_retry_refreshes_an_expired_original_decision_with_an_exact_pin() {
    let rig = Rig::new(Refusal::AtSend, Pick::ExpiredOriginal, false, false);
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(rig.call.request_id.clone());
    rig.review(&rig.backend(), 1).await;
    assert_eq!(rig.wire(), vec![opted_in(), ordinary(PAID)]);
    assert_eq!(rig.costs(), vec![None, Some(Cost::NothingExtra), None]);
    let inputs = rig.router.inputs.lock().unwrap();
    assert_eq!(inputs[2].pin, Some(json!("openai/gpt-5")));
    assert!(inputs[2].pin_fallback.is_none());
    assert!(inputs[2].pin_origin.is_none());
    assert_eq!(
        rig.runner.sends.lock().unwrap()[1].1["route_decision_id"],
        "decision-3"
    );
}

#[tokio::test]
async fn spend_retry_ends_with_the_reason_when_the_first_model_is_gone_too() {
    let rig = Rig::new(Refusal::AtSend, Pick::OriginalGone, false, false);
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(rig.call.request_id.clone());
    let error = crate::sidekick::lanes::run_session(
        &rig.backend(),
        &rig.task(1),
        Some(1),
        "look here".into(),
        &mut Default::default(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, crate::sidekick::lanes::SPEND_LIMIT_NO_MODEL);
    assert!(
        error.message.contains(PAID) && error.message.contains("switched off"),
        "{}",
        error.message
    );
    assert_eq!(rig.wire(), vec![opted_in()]);
}

#[tokio::test]
async fn spend_retry_undeclared_group_or_caller_pin_keeps_the_ordinary_send() {
    for (pick, legacy_router, legacy_runner) in [
        (Pick::Covered, true, false),
        (Pick::Covered, false, true),
        (Pick::CallerPin, false, false),
    ] {
        let rig = Rig::new(Refusal::AtSend, pick, legacy_router, legacy_runner);
        let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(rig.call.request_id.clone());
        rig.review(&rig.backend(), 1).await;
        assert_eq!(rig.wire(), vec![ordinary(PAID)]);
        assert_eq!(rig.costs(), vec![None]);
    }
}

async fn open(
    backend: &BrocaLanesBackend,
    task: usize,
    attempt: usize,
    route: Option<RouteChoice>,
) -> Box<dyn LaneSession> {
    let slot = Slot {
        task,
        lane: Lane::Review,
        group: Some(1),
    };
    let route = match route {
        Some(route) => route,
        None => backend.select_route(slot, vec![]).await.unwrap(),
    };
    backend
        .open_session(SessionSpec {
            slot,
            attempt,
            route,
            route_exclusions: Vec::new(),
            binding: backend.shared.caller_directory.clone(),
        })
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message))
}

#[tokio::test]
async fn spend_retry_later_run_end_does_not_replace_a_sibling_already_selected() {
    let rig = Rig::new(Refusal::AfterFirstTurn, Pick::Covered, false, false);
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(rig.call.request_id.clone());
    let backend = rig.backend();
    let mut first = open(&backend, 1, 1, None).await;
    let mut sibling = open(&backend, 2, 1, None).await;
    first.send("first message".into()).await.unwrap();
    let error = first.send("later message".into()).await.unwrap_err();
    assert_eq!(error.code, "spend_limit_retry");
    let replacement = first.take_spend_retry_route().unwrap();
    let mut covered = open(&backend, 1, 2, Some(replacement)).await;
    covered.send("first message".into()).await.unwrap();
    sibling.send("sibling's own task".into()).await.unwrap();
    assert!(sibling.take_spend_retry_route().is_none());
    assert_eq!(
        rig.wire(),
        vec![opted_in(), opted_in(), ordinary(COVERED), opted_in()]
    );
    let resumed = rig.backend();
    let unseen_slot = Slot {
        task: 3,
        lane: Lane::Review,
        group: Some(1),
    };
    assert_eq!(
        resumed
            .select_route(unseen_slot, vec![])
            .await
            .unwrap()
            .model
            .model,
        COVERED
    );
    assert_eq!(
        rig.costs(),
        vec![
            None,
            None,
            Some(Cost::NothingExtra),
            Some(Cost::NothingExtra)
        ]
    );
}

#[tokio::test]
async fn spend_retry_recovers_the_refusal_before_selection_without_resending() {
    let rig = Rig::new(Refusal::AtSend, Pick::BlockFirstRestricted, false, false);
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(rig.call.request_id.clone());
    {
        let backend = rig.backend();
        tokio::select! {
            () = rig.review(&backend, 1) => panic!("selection should not have answered"),
            () = rig.router.restricted.notified() => {}
        }
    }
    rig.review(&rig.backend(), 1).await;
    assert_eq!(rig.wire(), vec![opted_in(), ordinary(COVERED)]);
    assert_eq!(
        rig.costs(),
        vec![None, Some(Cost::NothingExtra), Some(Cost::NothingExtra)]
    );
    let inputs = rig.router.inputs.lock().unwrap();
    assert_eq!(inputs[1].exclude_route_keys, inputs[2].exclude_route_keys);
}

#[tokio::test]
async fn spend_retry_replays_the_selected_route_and_never_resends_its_answered_turn() {
    let rig = Rig::new(Refusal::AtSend, Pick::Covered, false, false);
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(rig.call.request_id.clone());
    {
        let before = rig.backend();
        let mut session = open(&before, 1, 1, None).await;
        assert_eq!(
            session.send("look here".into()).await.unwrap_err().code,
            "spend_limit_retry"
        );
    }
    rig.review(&rig.backend(), 1).await;
    rig.review(&rig.backend(), 1).await;
    assert_eq!(rig.wire(), vec![opted_in(), ordinary(COVERED)]);
    assert_eq!(rig.costs(), vec![None, Some(Cost::NothingExtra)]);
}

#[tokio::test]
async fn spend_retry_recovers_the_started_replacement_by_its_original_run_id() {
    let rig = Rig::new(Refusal::AtSend, Pick::Covered, false, false);
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(rig.call.request_id.clone());
    rig.runner.hold_covered.store(true, Ordering::SeqCst);
    let backend = rig.backend();
    {
        let mut reviewing = Box::pin(rig.review(&backend, 1));
        tokio::select! {
            () = &mut reviewing => panic!("the replacement status should not have answered"),
            () = rig.runner.observing_covered.notified() => backend.shared.suspension.store(true, Ordering::SeqCst),
        }
    }
    backend.shared.suspension.store(false, Ordering::SeqCst);
    drop(backend);
    rig.runner.hold_covered.store(false, Ordering::SeqCst);
    rig.review(&rig.backend(), 1).await;
    assert_eq!(rig.wire(), vec![opted_in(), ordinary(COVERED)]);
    assert!(rig.runner.cancelled.lock().unwrap().is_empty());
}

#[tokio::test]
async fn spend_retry_timed_route_starts_only_after_cancelling_the_still_paused_run() {
    let rig = Rig::new(Refusal::Timed, Pick::Timed, false, false);
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(rig.call.request_id.clone());
    rig.review(&rig.backend(), 1).await;
    let waiting = rig.runner.waiting_run.lock().unwrap().clone().unwrap();
    assert_eq!(*rig.runner.cancelled.lock().unwrap(), vec![waiting.id]);
    assert_eq!(
        rig.wire(),
        vec![opted_in(), ordinary(PAID), ordinary(COVERED)]
    );
    assert_eq!(
        rig.costs(),
        vec![None, Some(Cost::NothingExtra), Some(Cost::NothingExtra)]
    );
    let inputs = rig.router.inputs.lock().unwrap();
    assert_eq!(inputs[1].exclude_route_keys, inputs[2].exclude_route_keys);
}

#[tokio::test]
async fn spend_retry_timed_route_leaves_a_run_that_resumed_during_selection_alone() {
    let rig = Rig::new(Refusal::TimedRaised, Pick::Timed, false, false);
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(rig.call.request_id.clone());
    let backend = rig.backend();
    rig.review(&backend, 1).await;
    assert!(rig.runner.cancelled.lock().unwrap().is_empty());
    assert_eq!(rig.wire(), vec![opted_in(), ordinary(PAID)]);
    assert_eq!(
        rig.costs(),
        vec![None, Some(Cost::NothingExtra), Some(Cost::NothingExtra)]
    );
    let later = rig.backend();
    let slot = Slot {
        task: 3,
        lane: Lane::Review,
        group: Some(1),
    };
    assert_eq!(
        later.select_route(slot, vec![]).await.unwrap().model.model,
        PAID
    );
    assert_eq!(rig.costs().last(), Some(&None));
}

#[tokio::test]
async fn spend_retry_does_not_make_a_timed_pick_when_the_runner_cannot_withdraw_the_card() {
    let rig = Rig::new(Refusal::TimedWithoutWithdrawal, Pick::Timed, false, false);
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(rig.call.request_id.clone());
    let backend = rig.backend();
    tokio::select! {
        () = rig.review(&backend, 1) => panic!("the original run should still be waiting"),
        () = tokio::time::sleep(Duration::from_millis(650)) => {
            assert!(rig.runner.waiting_run.lock().unwrap().is_some());
            assert!(rig.runner.cancelled.lock().unwrap().is_empty());
            assert_eq!(rig.wire(), vec![opted_in(), ordinary(PAID)]);
            assert_eq!(rig.costs(), vec![None, Some(Cost::NothingExtra)]);
        }
    }
}
