use crate::llm_runner_consumer::{
    bind_identity, EphemeralRoutes, EphemeralSessionRoutes, LlmRunnerConsumer, RawCallTransport,
    RecordedScope, WorkerNeeds, MODULE_ID, OP_RUN_CANCEL, OP_RUN_RESULT, OP_RUN_STATUS,
    OP_SESSION_READ, OP_SESSION_RETRACT, OP_SESSION_SEND,
};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

type Route = (PathBuf, String, bool, Option<String>);

#[derive(Default)]
struct SendRace {
    started: tokio::sync::Notify,
    finish: tokio::sync::Notify,
    admitted: std::sync::atomic::AtomicBool,
}

#[derive(Default)]
pub(crate) struct RecordingRoutes {
    live: Mutex<BTreeSet<Route>>,
    pub(crate) calls: Mutex<Vec<(String, String)>>,
    pub(crate) requests: Mutex<Vec<Value>>,
    pub(crate) reply: Mutex<String>,
    pub(crate) reading: tokio::sync::Notify,
    pub(crate) cancelling: tokio::sync::Notify,
    hang_cancel: bool,
    hang_close: bool,
    fail_cancel: bool,
    pending_read: bool,
    fail_send: bool,
    fail_poll: Option<&'static str>,
    panic_read: bool,
    /// When set, `role.describe` answers this instead of `{}`.
    pub(crate) describe: Mutex<Option<Value>>,
    /// When set, `session.read` pages these wire messages (each with its `ordinal`) by
    /// `from_ordinal` and `limit` instead of answering the fixed two-message reply. A read
    /// without `from_ordinal` gets only the newest message, as from a session longer than
    /// one page, so anything older must come from reads that name where to start.
    pub(crate) transcript: Mutex<Option<Vec<Value>>>,
    send_race: Option<Arc<SendRace>>,
}

impl RecordingRoutes {
    pub(crate) fn waiting() -> Self {
        Self {
            pending_read: true,
            ..Default::default()
        }
    }

    pub(crate) fn waiting_with_hanging_cancel() -> Self {
        Self {
            pending_read: true,
            hang_cancel: true,
            ..Default::default()
        }
    }

    pub(crate) fn refusing_send() -> Self {
        Self {
            fail_send: true,
            ..Default::default()
        }
    }

    pub(crate) fn live_sessions(&self) -> Vec<String> {
        self.live
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, session, _, _)| session != "test-describe")
            .map(|(_, session, _, _)| session.clone())
            .collect()
    }

    pub(crate) fn runtime(self: &Arc<Self>) -> Arc<crate::manager_runtime::ManagerRuntime> {
        crate::runtime_tests::runner::llm_runner_consumer::one_shot_runtime_with_transport(
            self.clone(),
        )
    }

    fn consumer(self: &Arc<Self>) -> Arc<LlmRunnerConsumer> {
        Arc::new(
            crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(
                self.clone(),
            ),
        )
    }

    fn route(
        identity: &BindIdentity,
        subscription: bool,
        module: Option<&subc_client_rs::ConsumerIdentity>,
    ) -> Route {
        (
            PathBuf::from("broca-unscoped-v1"),
            identity.session.clone(),
            subscription,
            module.map(|identity| identity.module_id.clone()),
        )
    }

    pub(crate) async fn drained(&self) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !self.live_sessions().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("ephemeral routes must close after caller drop");
    }
}

#[tokio::test]
async fn worker_placement_fit_refuses_before_send_and_names_missing_capability() {
    use prefrontal_core::manager::substrate::WorkerPlacement;

    let runner = ScriptedBroca::new(Arc::new(|_, request| {
        Box::pin(async move { panic!("fit refusal must not send: {request}") })
    }));
    *runner.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1","ops":["session.send","session.baseline"]}],"capabilities":["plans"]});
    let placement = WorkerPlacement::new("thalamus-harness", Some("claude-code"));
    let rt = runner.runtime();
    let consumer = runner.placed_consumer(rt.store.clone(), placement.clone());
    let error = consumer
        .require_worker_fit(&placement, Path::new("/"), "worker-fit", WorkerNeeds::Mason)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("thalamus-harness")
            && error.contains("claude-code")
            && error.contains("submit_result"),
        "{error}"
    );
    let calls = runner.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].1.harness, "claude-code");
    assert_eq!(calls[0].2, json!({"method":"role.describe","params":{}}));
}

impl RawCallTransport for RecordingRoutes {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        identity: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            self.live.lock().unwrap().insert(Self::route(
                &identity,
                false,
                options.consumer_identity.as_ref(),
            ));
            let request: Value = serde_json::from_slice(&body).unwrap();
            let method = request["method"].as_str().unwrap();
            self.calls
                .lock()
                .unwrap()
                .push((identity.session.clone(), method.into()));
            self.requests.lock().unwrap().push(request.clone());
            if self.fail_poll == Some(method) {
                return Err(CallError::Module(
                    serde_json::from_value(json!({"code":"internal", "message":"poll failed"}))
                        .unwrap(),
                ));
            }
            let result = match method {
                "role.describe" => self.describe.lock().unwrap().clone().unwrap_or(json!({
                    "majors":[{"version":"llm-runner/v1", "ops":["session.send_status", "send.status", "session.retract", "run.cancel"]}],
                    "capabilities":["send_status", "retract", "run_cancel"],
                })),
                OP_SESSION_SEND if self.fail_send => {
                    return Err(CallError::Module(
                        serde_json::from_value(
                            json!({"code":"invalid_request", "message":"refused"}),
                        )
                        .unwrap(),
                    ))
                }
                OP_SESSION_SEND => {
                    if let Some(race) = &self.send_race {
                        race.started.notify_one();
                        race.finish.notified().await;
                        race.admitted.store(true, std::sync::atomic::Ordering::SeqCst);
                        return Err(CallError::OutcomeUnknown("runner admitted the send but the reply was lost".into()));
                    }
                    json!({"state":"active", "run_id":"run-routes"})
                }
                "session.send_status" if self.send_race.is_some() => {
                    let race = self.send_race.as_ref().unwrap();
                    if !race.admitted.load(std::sync::atomic::Ordering::SeqCst) {
                        return Err(CallError::Module(subc_protocol::ErrorBody::new("unknown_send", "not admitted yet")));
                    }
                    json!({"state":"active", "run_id":"run-routes", "delivered":{"as":"turn", "ref":"run-routes"}})
                }
                OP_SESSION_READ => {
                    self.reading.notify_one();
                    assert!(!self.panic_read, "injected reader panic");
                    if self.pending_read {
                        std::future::pending::<()>().await;
                    }
                    if let Some(transcript) = self.transcript.lock().unwrap().as_ref() {
                        let params = &request["params"];
                        let limit = params["limit"].as_u64().unwrap() as usize;
                        let (messages, next) = match params["from_ordinal"].as_u64() {
                            Some(from) => {
                                let rest: Vec<_> = transcript
                                    .iter()
                                    .filter(|message| message["ordinal"].as_u64().unwrap() >= from)
                                    .collect();
                                let next =
                                    rest.get(limit).map(|message| message["ordinal"].clone());
                                (rest.into_iter().take(limit).cloned().collect(), next)
                            }
                            None => (
                                transcript.last().cloned().into_iter().collect::<Vec<_>>(),
                                None,
                            ),
                        };
                        let messages = messages
                            .into_iter()
                            .map(|mut message| {
                                let mid = format!("m{}", message["ordinal"]);
                                message
                                    .as_object_mut()
                                    .unwrap()
                                    .entry("mid")
                                    .or_insert(json!(mid));
                                message
                            })
                            .collect::<Vec<_>>();
                        let mut page = json!({"messages": messages, "history_version":1,"incarnation":"record-routes", "lineage_state":{"state":"completed", "last_run_id":"run-routes"}});
                        if let Some(next) = next {
                            page["next_from_ordinal"] = next;
                        }
                        return Ok(serde_json::to_vec(&json!({"result": page})).unwrap());
                    }
                    json!({"history_version":1,"incarnation":"record-routes","messages":[
                        {"ordinal":1, "mid":"m1","message":{"role":"user", "content":[{"type":"text","text":"prompt"}]}, "created_at_ms":1},
                        {"ordinal":2, "mid":"m2","message":{"role":"assistant", "content":[{"type":"text","text":self.reply.lock().unwrap().clone()}]}, "created_at_ms":2}
                    ], "lineage_state":{"state":"completed", "last_run_id":"run-routes"}})
                }
                OP_RUN_STATUS => {
                    json!({"run_id":"run-routes", "state":"completed", "final_step_finish_reason":"stop", "undelivered_steers":[]})
                }
                OP_SESSION_RETRACT => json!("retracted"),
                OP_RUN_CANCEL => {
                    self.cancelling.notify_one();
                    if self.hang_cancel {
                        std::future::pending::<()>().await;
                    }
                    if self.fail_cancel {
                        return Err(CallError::Module(
                            serde_json::from_value(json!({
                                "code": "internal", "message": "cancel unavailable"
                            }))
                            .unwrap(),
                        ));
                    }
                    json!("ack")
                }
                other => panic!("unexpected fake call {other}"),
            };
            Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
        })
    }

    fn close_route<'a>(
        &'a self,
        identity: BindIdentity,
        subscription: bool,
        options: subc_client_rs::CloseRouteOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            if self.hang_close {
                self.calls
                    .lock()
                    .unwrap()
                    .push((identity.session.clone(), "blocked-close".into()));
                std::future::pending::<()>().await;
            }
            self.live.lock().unwrap().remove(&Self::route(
                &identity,
                subscription,
                options.consumer_identity.as_ref(),
            ));
            self.calls.lock().unwrap().push((
                identity.session,
                if subscription {
                    "close-subscription"
                } else {
                    "close-call"
                }
                .into(),
            ));
        })
    }
}

#[tokio::test]
async fn ephemeral_routes_oneshots_return_to_zero_and_leave_worker_open() {
    let transport = Arc::new(RecordingRoutes {
        reply: Mutex::new("answer".into()),
        ..Default::default()
    });
    let runtime = transport.runtime();
    let consumer = transport.consumer();
    runtime
        .work
        .set_llm_runner_consumer_for_test(consumer.clone());
    consumer
        .send_worker_turn(
            Path::new("/work/repo"),
            "worker-lived-on",
            "worker-send",
            json!({"prompt":"work", "model":{"provider":"xai", "model":"grok-test"}}),
        )
        .await
        .unwrap();
    for _ in 0..5 {
        let outcome = runtime
            .llm_oneshot(
                crate::runtime_tests::runner::llm_runner_consumer::oneshot_params(),
                std::future::pending(),
            )
            .await;
        assert!(
            matches!(outcome, crate::llm_runner_consumer::oneshot::LlmOneshotOutcome::Emit(ref value) if value["text"] == "answer")
        );
        assert_eq!(transport.live_sessions(), vec!["alfonso:worker-lived-on"]);
    }
    assert!(!transport
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(session, op)| session == "alfonso:worker-lived-on" && op.starts_with("close-")));
}

async fn assert_poll_error_cancels_run(method: &'static str) {
    let transport = Arc::new(RecordingRoutes {
        fail_poll: Some(method),
        ..Default::default()
    });
    let runtime = transport.runtime();
    let outcome = runtime
        .llm_oneshot(
            crate::runtime_tests::runner::llm_runner_consumer::oneshot_params(),
            std::future::pending(),
        )
        .await;
    assert!(
        matches!(outcome, crate::llm_runner_consumer::oneshot::LlmOneshotOutcome::Emit(ref value)
        if value["error"]["code"] == "internal"),
        "{outcome:?}"
    );
    transport.drained().await;
    let requests = transport.requests.lock().unwrap();
    assert!(requests.iter().any(|request| request["method"] == method));
    let cancels: Vec<_> = requests
        .iter()
        .filter(|request| request["method"] == OP_RUN_CANCEL)
        .collect();
    assert_eq!(cancels.len(), 1, "{requests:?}");
    assert_eq!(cancels[0]["params"]["run_id"], "run-routes");
    assert!(!requests
        .iter()
        .any(|request| request["method"] == OP_SESSION_RETRACT));
}

#[tokio::test]
async fn oneshot_read_error_cancels_admitted_run_on_drop() {
    assert_poll_error_cancels_run(OP_SESSION_READ).await;
}

#[tokio::test]
async fn oneshot_status_error_cancels_admitted_run_on_drop() {
    assert_poll_error_cancels_run(OP_RUN_STATUS).await;
}

#[tokio::test]
async fn ephemeral_routes_cleanup_lease_cannot_close_a_reader_continuation() {
    let transport = Arc::new(RecordingRoutes::default());
    let consumer = transport.consumer();
    let root = Path::new("/work/repo");
    let routes = EphemeralRoutes::default();
    let cleanup = routes
        .hold(consumer.clone(), root, "shared-reader")
        .unwrap();
    let continuation = routes
        .hold(consumer.clone(), root, "shared-reader")
        .unwrap();
    consumer
        .send_worker_turn(
            root,
            "shared-reader",
            "first",
            json!({
                "prompt":"read", "model":{"provider":"xai", "model":"grok-test"}
            }),
        )
        .await
        .unwrap();

    cleanup.close().await;
    assert!(!transport.live_sessions().is_empty());
    let mut closing = Box::pin(routes.close());
    assert!(futures_util::poll!(&mut closing).is_pending());
    assert!(!transport.live_sessions().is_empty());
    assert!(!transport
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(_, op)| op.starts_with("close-")));
    continuation.close().await;
    closing.await;
    assert!(transport.live_sessions().is_empty());
    assert!(routes.hold(consumer, root, "late-reader").is_none());
}

#[tokio::test(start_paused = true)]
async fn ephemeral_routes_do_not_wait_forever_for_a_held_reader_lease() {
    let transport = Arc::new(RecordingRoutes::default());
    let routes = EphemeralRoutes::default();
    let lease = routes
        .hold(transport.consumer(), Path::new("/work/repo"), "held-reader")
        .unwrap();
    let start = tokio::time::Instant::now();
    routes.close().await;
    assert_eq!(start.elapsed(), Duration::from_secs(5));
    assert!(routes
        .hold(transport.consumer(), Path::new("/work/repo"), "late-reader")
        .is_none());
    lease.close().await;
}

#[tokio::test]
async fn ephemeral_routes_do_not_wait_forever_for_a_stalled_close_transport() {
    let transport = Arc::new(RecordingRoutes {
        hang_close: true,
        ..Default::default()
    });
    let lease = EphemeralSessionRoutes::new(
        transport.consumer(),
        Path::new("/work/repo"),
        "stalled-close",
    );
    tokio::time::timeout(Duration::from_secs(10), lease.close())
        .await
        .expect("route close must return despite a stuck transport");
    assert!(transport
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(_, op)| op == "blocked-close"));
}

#[tokio::test]
async fn ephemeral_routes_cancelled_oneshot_closes_abort_and_call_routes() {
    let transport = Arc::new(RecordingRoutes {
        pending_read: true,
        ..Default::default()
    });
    let runtime = transport.runtime();
    let outcome = runtime
        .llm_oneshot(
            crate::runtime_tests::runner::llm_runner_consumer::oneshot_params(),
            transport.reading.notified(),
        )
        .await;
    assert!(matches!(
        outcome,
        crate::llm_runner_consumer::oneshot::LlmOneshotOutcome::Cancelled
    ));
    tokio::time::timeout(Duration::from_secs(2), transport.cancelling.notified())
        .await
        .unwrap();
    transport.drained().await;
    assert!(transport
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(_, op)| op == OP_RUN_CANCEL));
    assert!(
        transport.live_sessions().is_empty(),
        "{:?}",
        transport.live_sessions()
    );
}

#[tokio::test]
async fn ephemeral_routes_close_after_definitive_oneshot_send_error() {
    let transport = Arc::new(RecordingRoutes {
        fail_send: true,
        ..Default::default()
    });
    let runtime = transport.runtime();
    let outcome = runtime
        .llm_oneshot(
            crate::runtime_tests::runner::llm_runner_consumer::oneshot_params(),
            std::future::pending(),
        )
        .await;
    assert!(
        matches!(outcome, crate::llm_runner_consumer::oneshot::LlmOneshotOutcome::Emit(ref value) if value["error"].is_object())
    );
    transport.drained().await;
    assert!(transport.live_sessions().is_empty());
}

#[tokio::test]
async fn ephemeral_routes_dropped_and_panicking_oneshots_close() {
    for panic_read in [false, true] {
        let transport = Arc::new(RecordingRoutes {
            pending_read: !panic_read,
            panic_read,
            ..Default::default()
        });
        let runtime = transport.runtime();
        let task = tokio::spawn(async move {
            runtime
                .llm_oneshot(
                    crate::runtime_tests::runner::llm_runner_consumer::oneshot_params(),
                    std::future::pending(),
                )
                .await
        });
        transport.reading.notified().await;
        if !panic_read {
            task.abort();
        }
        let failure = task.await.err().expect("task was aborted or panicked");
        assert_eq!(failure.is_panic(), panic_read);
        transport.drained().await;
    }
}

#[tokio::test]
async fn cancellation_waits_for_a_send_that_lands_after_the_oneshot_waiter_drops() {
    let race = Arc::new(SendRace::default());
    let transport = Arc::new(RecordingRoutes {
        send_race: Some(race.clone()),
        ..Default::default()
    });
    let runtime = transport.runtime();
    let mut call = Box::pin(runtime.llm_oneshot(
        crate::runtime_tests::runner::llm_runner_consumer::oneshot_params(),
        std::future::pending(),
    ));
    tokio::select! {
        _ = race.started.notified() => {},
        _ = &mut call => panic!("the send is still on its route"),
    }
    drop(call);
    tokio::task::yield_now().await;
    assert_eq!(
        transport.requests.lock().unwrap().last().unwrap()["method"],
        OP_SESSION_SEND
    );
    race.finish.notify_one();
    tokio::time::timeout(Duration::from_secs(2), transport.cancelling.notified())
        .await
        .unwrap();
    transport.drained().await;
    let requests = transport.requests.lock().unwrap();
    let operations: Vec<_> = requests
        .iter()
        .map(|r| r["method"].as_str().unwrap())
        .filter(|op| *op != "role.describe")
        .collect();
    assert_eq!(
        operations,
        [OP_SESSION_SEND, "session.send_status", OP_RUN_CANCEL]
    );
    assert_eq!(
        requests[requests.len() - 2]["params"]["send_id"],
        requests[requests.len() - 3]["params"]["send_id"]
    );
    assert_eq!(
        requests.last().unwrap()["params"],
        json!({"run_id":"run-routes"})
    );
}

#[tokio::test]
async fn abandoned_oneshot_outer_deadline_cancels_exactly_its_run_once() {
    let transport = Arc::new(RecordingRoutes::waiting());
    let runtime = transport.runtime();
    let mut params = crate::runtime_tests::runner::llm_runner_consumer::oneshot_params();
    params.short_call_lane = Some("wake.author".into());
    let mut call = Box::pin(runtime.llm_oneshot(params, std::future::pending()));
    tokio::select! {
        _ = transport.reading.notified() => {},
        _ = &mut call => panic!("the mock run must still be active"),
    }
    assert!(tokio::time::timeout(Duration::from_millis(10), call)
        .await
        .is_err());
    tokio::time::timeout(Duration::from_secs(2), transport.cancelling.notified())
        .await
        .unwrap();
    transport.drained().await;
    let requests = transport.requests.lock().unwrap();
    let cancels = requests
        .iter()
        .filter(|request| request["method"] == OP_RUN_CANCEL)
        .collect::<Vec<_>>();
    assert_eq!(cancels.len(), 1, "{requests:?}");
    assert_eq!(cancels[0]["params"]["run_id"], "run-routes");
    assert!(!requests
        .iter()
        .any(|request| request["method"] == OP_SESSION_RETRACT));
}

#[tokio::test]
async fn ephemeral_routes_guard_closes_subscription_connection_too() {
    let transport = Arc::new(RecordingRoutes::default());
    let consumer = transport.consumer();
    let identity = bind_identity(Path::new("/work/repo"), "oneshot-subscription");
    for subscription in [false, true] {
        transport
            .live
            .lock()
            .unwrap()
            .insert(RecordingRoutes::route(&identity, subscription, None));
    }
    EphemeralSessionRoutes::new(consumer, Path::new("/work/repo"), "oneshot-subscription")
        .close()
        .await;
    assert!(transport.live_sessions().is_empty());
}

/// One run an [`EventBroca`] session holds: its prompt, its id, and whether it ended.
type EventBrocaRun = (String, String, bool);

/// A Broca that publishes run events the way its bus publisher does: each send
/// starts a run whose `run.started` reaches core's event hub `start_after` later
/// and whose `run.ended` follows `end_after` after that. Every call is counted by
/// method, so a test can state how many reads a caller makes for one run.
pub(crate) struct EventBroca {
    hub: std::sync::OnceLock<Arc<crate::bus::broca_run_events::BrocaRunEvents>>,
    start_after: Duration,
    end_after: Duration,
    reply: String,
    calls: Mutex<Vec<String>>,
    sessions: Arc<Mutex<std::collections::BTreeMap<String, Vec<EventBrocaRun>>>>,
    send_ids: Mutex<std::collections::BTreeMap<(String, String), String>>,
    retention_policies: Mutex<std::collections::BTreeMap<String, Value>>,
    pub(crate) description: Mutex<Value>,
    pub(crate) result_structured_output: Mutex<Option<Value>>,
    pub(crate) result_finish: Mutex<Option<String>>,
    pub(crate) terminal_finish: Mutex<Option<String>>,
    pub(crate) terminal_lineage_error: Mutex<Option<Value>>,
    pub(crate) terminal_usage: Mutex<Option<Value>>,
    pub(crate) unreadable_describe_until: Mutex<Option<tokio::time::Instant>>,
    pub(crate) run_id_override: Mutex<Option<String>>,
    pub(crate) publish_end: std::sync::atomic::AtomicBool,
    pub(crate) subscribe_end: std::sync::atomic::AtomicBool,
    pub(crate) pause_runs: std::sync::atomic::AtomicBool,
    pub(crate) honor_read_cursor: std::sync::atomic::AtomicBool,
    /// Every request this Broca was asked, in call order.
    pub(crate) requests: Mutex<Vec<Value>>,
    pub(crate) scoped_requests: Mutex<Vec<(Value, RecordedScope)>>,
    pub(crate) bindings: Mutex<Vec<(RouteTarget, BindIdentity, String)>>,
    pub(crate) require_send_workdir: Mutex<Option<Arc<prefrontal_core_store::AlfonsoCoreStore>>>,
    pub(crate) refuse_plan_readers: std::sync::atomic::AtomicBool,
    pub(crate) report_generation_progress_since: Mutex<Option<tokio::time::Instant>>,
}

impl EventBroca {
    pub(crate) fn new(start_after: Duration, end_after: Duration, reply: &str) -> Arc<Self> {
        Arc::new(Self {
            hub: std::sync::OnceLock::new(),
            start_after,
            end_after,
            reply: reply.into(),
            calls: Mutex::default(),
            sessions: Arc::default(),
            send_ids: Mutex::default(),
            retention_policies: Mutex::default(),
            description: Mutex::new(json!({})),
            result_structured_output: Mutex::new(None),
            result_finish: Mutex::new(None),
            terminal_finish: Mutex::new(None),
            terminal_lineage_error: Mutex::new(None),
            terminal_usage: Mutex::new(None),
            unreadable_describe_until: Mutex::new(None),
            run_id_override: Mutex::new(None),
            publish_end: std::sync::atomic::AtomicBool::new(true),
            subscribe_end: std::sync::atomic::AtomicBool::new(false),
            pause_runs: std::sync::atomic::AtomicBool::new(false),
            honor_read_cursor: std::sync::atomic::AtomicBool::new(false),
            requests: Mutex::default(),
            scoped_requests: Mutex::default(),
            bindings: Mutex::default(),
            require_send_workdir: Mutex::default(),
            refuse_plan_readers: std::sync::atomic::AtomicBool::new(false),
            report_generation_progress_since: Mutex::default(),
        })
    }

    /// A runtime on this Broca whose event consumer is attached and has already
    /// applied another session's event, as a live core's has.
    pub(crate) fn runtime(self: &Arc<Self>) -> Arc<crate::manager_runtime::ManagerRuntime> {
        let runtime =
            crate::runtime_tests::runner::llm_runner_consumer::one_shot_runtime_with_transport(
                self.clone(),
            );
        self.serve(&runtime);
        runtime
    }

    pub(crate) fn consumer(self: &Arc<Self>) -> Arc<LlmRunnerConsumer> {
        Arc::new(
            crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(
                self.clone(),
            ),
        )
    }

    pub(crate) fn placed_consumer(
        self: &Arc<Self>,
        placement: prefrontal_core::manager::substrate::WorkerPlacement,
    ) -> Arc<LlmRunnerConsumer> {
        Arc::new(
            crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(
                self.clone(),
            )
            .with_worker_placement_for_test(placement),
        )
    }

    /// Publish this Broca's run events into `runtime`'s hub, attached and already
    /// live with another session's event.
    pub(crate) fn serve(&self, runtime: &crate::manager_runtime::ManagerRuntime) {
        let hub = Arc::clone(&runtime.core_ctx.broca_run_events);
        hub.attached();
        assert!(hub.apply(&crate::bus::broca_run_events::RunEventNotice {
            kind: crate::bus::broca_run_events::RunEventKind::Progress,
            run_id: "run-of-another-session".into(),
            session_ref: "f".repeat(32),
            epoch: "lineage-1".into(),
            seq: 1,
            event_key: format!("{:064x}", 1),
        }));
        self.hub.set(hub).ok().expect("one runtime per EventBroca");
    }

    /// How many calls of `method` this Broca answered.
    pub(crate) fn count(&self, method: &str) -> usize {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|called| called.as_str() == method)
            .count()
    }

    pub(crate) fn finish_session(&self, session: &str) {
        self.sessions
            .lock()
            .unwrap()
            .get_mut(session)
            .unwrap()
            .last_mut()
            .unwrap()
            .2 = true;
    }

    fn publish_run(&self, module: &str, bind: &BindIdentity, session: String, run_id: String) {
        use crate::bus::broca_run_events::{RunEventKind, RunEventNotice};
        let hub = Arc::clone(self.hub.get().expect("EventBroca::runtime was called"));
        let session_ref = crate::session_ref::hosted(module, &bind.harness, &bind.session);
        let sessions = Arc::clone(&self.sessions);
        let (start_after, end_after) = (self.start_after, self.end_after);
        let publish_end = self.publish_end.load(std::sync::atomic::Ordering::SeqCst);
        tokio::spawn(async move {
            let notice = |kind, seq| RunEventNotice {
                kind,
                run_id: run_id.clone(),
                session_ref: session_ref.clone(),
                epoch: "lineage-1".into(),
                seq,
                event_key: format!("{run_id}-{seq}"),
            };
            tokio::time::sleep(start_after).await;
            hub.apply(&notice(RunEventKind::Started, 1));
            tokio::time::sleep(end_after).await;
            if let Some(run) = sessions
                .lock()
                .unwrap()
                .get_mut(&session)
                .and_then(|runs| runs.iter_mut().find(|run| run.1 == run_id))
            {
                run.2 = true;
            }
            if publish_end {
                hub.apply(&notice(RunEventKind::Ended, 2));
            }
        });
    }
}

impl RawCallTransport for EventBroca {
    fn subscribe_for_test(
        &self,
        identity: BindIdentity,
        from: crate::llm_runner_consumer::LlmRunnerSubscribeFrom,
    ) -> Option<crate::llm_runner_consumer::DrainedSubscription> {
        if !self.subscribe_end.load(std::sync::atomic::Ordering::SeqCst) {
            return None;
        }
        assert_eq!(
            from,
            crate::llm_runner_consumer::LlmRunnerSubscribeFrom::Start
        );
        self.calls.lock().unwrap().push("session.subscribe".into());
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let sessions = self.sessions.clone();
        tokio::spawn(async move {
            loop {
                let run = sessions
                    .lock()
                    .unwrap()
                    .get(&identity.session)
                    .and_then(|runs| runs.last())
                    .filter(|(_, _, ended)| *ended)
                    .map(|(_, run, _)| run.clone());
                if let Some(run) = run {
                    let _ = tx.send(
                        serde_json::to_vec(&json!({
                            "kind":"control", "cursor":{"wal_seq":2,"sub_index":0},
                            "event":{"type":"run_finished","run_id":run,"reason":"completed"},
                            "runner_event":"run_ended",
                        }))
                        .unwrap(),
                    );
                    break;
                }
                if tx.is_closed() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        });
        Some(
            crate::llm_runner_consumer::DrainedSubscription::from_test_channel_with_close(
                rx,
                Ok(()),
            ),
        )
    }

    fn call<'a>(
        &'a self,
        target: RouteTarget,
        identity: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            let method = request["method"].as_str().unwrap().to_owned();
            if method == OP_SESSION_SEND {
                if let Some(store) = self.require_send_workdir.lock().unwrap().as_ref() {
                    let scoped = self.scoped_requests.lock().unwrap();
                    let problem = match scoped.iter().rev().find(|(sent, _)| sent == &request) {
                        None => Some("scope_required"),
                        Some((_, scope)) => {
                            match store.session_scope_workdir(&scope.scope_ref).unwrap() {
                                None => Some("workdir_required"),
                                Some(path) if !Path::new(&path).is_dir() => Some("workdir_missing"),
                                Some(_) => None,
                            }
                        }
                    };
                    if let Some(problem) = problem {
                        let mut error = subc_protocol::ErrorBody::new(
                            "invalid_params",
                            "review needs a scope with a workdir",
                        );
                        error.detail = Some(json!({"field":"scope", "problem":problem}));
                        return Err(CallError::Module(error));
                    }
                }
            }
            self.bindings
                .lock()
                .unwrap()
                .push((target.clone(), identity.clone(), method.clone()));
            self.calls.lock().unwrap().push(method.clone());
            self.requests.lock().unwrap().push(request.clone());
            if method == "role.describe"
                && self
                    .unreadable_describe_until
                    .lock()
                    .unwrap()
                    .is_some_and(|until| tokio::time::Instant::now() < until)
            {
                return Ok(b"unreadable role.describe during restart".to_vec());
            }
            let session = identity.session.clone();
            let paused = self.pause_runs.load(std::sync::atomic::Ordering::SeqCst);
            let result = match method.as_str() {
                "role.describe" => self.description.lock().unwrap().clone(),
                "session.head" => {
                    let sessions = self.sessions.lock().unwrap();
                    let runs = sessions.get(&session).cloned().unwrap_or_default();
                    let mut head =
                        json!({"history_version":1,"incarnation":format!("record-{session}")});
                    if let Some(policy) = self.retention_policies.lock().unwrap().get(&session) {
                        head["retention_policy"] = policy.clone();
                    }
                    if let Some((_, run, ended)) = runs.last() {
                        head["first_ordinal"] = json!(1);
                        head["last_ordinal"] = json!(runs
                            .iter()
                            .map(|(_, _, ended)| 1 + usize::from(*ended))
                            .sum::<usize>());
                        head["updated_at"] = json!(1);
                        head["last_run_state"] =
                            json!({"run_id":run,"state":if *ended {"completed"} else {"active"}});
                    }
                    head
                }
                OP_SESSION_SEND => {
                    if self
                        .refuse_plan_readers
                        .load(std::sync::atomic::Ordering::SeqCst)
                        && request["params"]["plan"].get("readers").is_some()
                    {
                        let mut error = subc_protocol::ErrorBody::new(
                            "invalid_params",
                            "the runner refuses readers in the plan",
                        );
                        error.detail = Some(json!({"field": "plan.readers"}));
                        return Err(CallError::Module(error));
                    }
                    let send_key = (
                        session.clone(),
                        request["params"]["send_id"]
                            .as_str()
                            .unwrap_or_default()
                            .to_owned(),
                    );
                    let admitted = |run_id: String| {
                        if paused {
                            json!({"state":"paused", "run_id":run_id, "pause_reason":"restart"})
                        } else {
                            json!({"state":"active", "run_id":run_id})
                        }
                    };
                    if let Some(run_id) = self.send_ids.lock().unwrap().get(&send_key).cloned() {
                        return Ok(serde_json::to_vec(&json!({"result":admitted(run_id)})).unwrap());
                    }
                    if let Some(policy) = request["params"].get("retention_policy") {
                        self.retention_policies
                            .lock()
                            .unwrap()
                            .entry(session.clone())
                            .or_insert_with(|| policy.clone());
                    }
                    let run_id = {
                        let mut sessions = self.sessions.lock().unwrap();
                        let runs = sessions.entry(session.clone()).or_default();
                        let run_id = self
                            .run_id_override
                            .lock()
                            .unwrap()
                            .clone()
                            .unwrap_or_else(|| format!("run-{}", runs.len() + 1));
                        let prompt = request["params"]["prompt"].as_str().unwrap_or_default();
                        runs.push((prompt.to_owned(), run_id.clone(), false));
                        run_id
                    };
                    self.send_ids
                        .lock()
                        .unwrap()
                        .insert(send_key, run_id.clone());
                    let module = match &target {
                        RouteTarget::ManagementSurface { module_id } => module_id,
                        _ => MODULE_ID,
                    };
                    if !paused {
                        self.publish_run(module, &identity, session, run_id.clone());
                    }
                    admitted(run_id)
                }
                OP_SESSION_READ => {
                    let sessions = self.sessions.lock().unwrap();
                    let runs = sessions.get(&session).cloned().unwrap_or_default();
                    let mut messages = Vec::new();
                    for (prompt, _, ended) in &runs {
                        messages.push(
                            json!({"role": "user", "content": [{"type": "text", "text": prompt}]}),
                        );
                        if *ended {
                            messages.push(json!({"role": "assistant", "content": [{"type": "text", "text": self.reply}]}));
                        } else if let Some(since) =
                            *self.report_generation_progress_since.lock().unwrap()
                        {
                            // Simulate an in-place reasoning update every five minutes.
                            let chunk = since.elapsed().as_secs() / (5 * 60);
                            messages.push(json!({"role":"assistant", "content":[{"type":"reasoning", "text":format!("reasoning chunk {chunk}")}]}));
                        }
                    }
                    let messages = messages
                        .into_iter()
                        .enumerate()
                        .filter(|(index, _)| {
                            !self.honor_read_cursor.load(std::sync::atomic::Ordering::SeqCst)
                                || request["params"]["from_ordinal"].as_u64()
                                    .is_none_or(|from| (*index as u64 + 1) >= from)
                        })
                        .map(|(ordinal, message)| json!({"ordinal": ordinal + 1,"mid":format!("m{}",ordinal+1), "message": message, "created_at_ms": ordinal + 1}))
                        .collect::<Vec<_>>();
                    let (state, last_run) = match runs.last() {
                        Some((_, run, true)) => ("completed", run.clone()),
                        Some((_, run, false)) if paused => ("paused", run.clone()),
                        Some((_, run, false)) => ("active", run.clone()),
                        None => ("idle", String::new()),
                    };
                    let mut lineage = json!({"state": state, "last_run_id": last_run});
                    if let ("completed", Some(error)) =
                        (state, self.terminal_lineage_error.lock().unwrap().as_ref())
                    {
                        lineage["error"] = error.clone();
                    }
                    json!({"history_version":1,"incarnation":format!("record-{session}"),"messages": messages, "lineage_state": lineage})
                }
                OP_RUN_STATUS => {
                    let sessions = self.sessions.lock().unwrap();
                    let runs = sessions.get(&session).cloned().unwrap_or_default();
                    match request["params"]["run_id"].as_str() {
                        Some(wanted) => {
                            let ended = runs.iter().any(|run| run.1 == wanted && run.2);
                            let mut status = json!({"run_id": wanted, "state": if ended { "completed" } else if paused { "paused" } else { "running" },
                                "final_step_finish_reason": "stop", "undelivered_steers": []});
                            if let (true, Some(finish)) =
                                (ended, self.terminal_finish.lock().unwrap().as_ref())
                            {
                                status["final_step_finish_reason"] = json!(finish);
                            }
                            if paused && !ended {
                                status["pause_reason"] = json!("restart");
                            }
                            if let (true, Some(usage)) =
                                (ended, self.terminal_usage.lock().unwrap().as_ref())
                            {
                                status["usage"] = usage.clone();
                            }
                            if let (true, Some(output)) = (
                                ended,
                                self.result_structured_output.lock().unwrap().as_ref(),
                            ) {
                                status["structured_output"] = output.clone();
                            }
                            status
                        }
                        None => match runs.last() {
                            Some((_, run, false)) => json!({"state": "active", "run_id": run}),
                            _ => json!({"state": "idle"}),
                        },
                    }
                }
                OP_RUN_RESULT => {
                    let run_id = request["params"]["run_id"].as_str().unwrap();
                    let ended = self
                        .sessions
                        .lock()
                        .unwrap()
                        .get(&session)
                        .is_some_and(|runs| runs.iter().any(|run| run.1 == run_id && run.2));
                    json!({
                        "run_id": run_id,
                        "state": if ended { "completed" } else { "running" },
                        "final_message": ended.then(|| json!({"ordinal": 2, "mid": "m2", "text": self.reply})),
                        "finish": if ended { self.result_finish.lock().unwrap().clone() } else { None },
                        "structured_output": if ended { self.result_structured_output.lock().unwrap().clone() } else { None },
                    })
                }
                "session.send_status" => {
                    let key = (
                        session.clone(),
                        request["params"]["send_id"].as_str().unwrap().into(),
                    );
                    let Some(run_id) = self.send_ids.lock().unwrap().get(&key).cloned() else {
                        return Err(CallError::Module(subc_protocol::ErrorBody::new(
                            "unknown_send",
                            "no admission for this send",
                        )));
                    };
                    let ended = self
                        .sessions
                        .lock()
                        .unwrap()
                        .get(&session)
                        .is_some_and(|runs| runs.iter().any(|run| run.1 == run_id && run.2));
                    if ended {
                        json!({"state":"finished", "run_id":run_id, "reason":"completed"})
                    } else {
                        json!({"state":"active", "run_id":run_id})
                    }
                }
                OP_RUN_CANCEL => json!("ack"),
                OP_SESSION_RETRACT => json!("retracted"),
                "session.release" => json!({"state":"deleted"}),
                other => panic!("unexpected EventBroca call {other}"),
            };
            Ok(serde_json::to_vec(&json!({ "result": result })).unwrap())
        })
    }

    fn call_scoped<'a>(
        &'a self,
        target: RouteTarget,
        identity: BindIdentity,
        scope: Option<&subc_client_rs::ScopeSelector>,
        body: Vec<u8>,
        options: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        if let Err(error) = refuse_scoped_inline_tools(scope, &body) {
            return Box::pin(async move { Err(error) });
        }
        if let Some(scope) = scope {
            self.scoped_requests.lock().unwrap().push((
                serde_json::from_slice(&body).unwrap(),
                RecordedScope::capture(scope),
            ));
        }
        self.call(target, identity, body, options)
    }
}

#[tokio::test]
async fn broca_read_counters_attribute_wire_requests_by_caller_and_source() {
    use crate::bus::broca_run_events::{read_as, BrocaRunEvents};
    let transport = EventBroca::new(Duration::ZERO, Duration::ZERO, "done");
    let consumer = transport.consumer();
    let hub = Arc::new(BrocaRunEvents::default());
    hub.attached();
    consumer.set_read_events(&hub);
    let root = Path::new("/work/repo");
    read_as(
        "watchdog",
        consumer.status_snapshot(root, "worker", Some("run-1")),
    )
    .await
    .unwrap();
    read_as("delivery_review", consumer.read(root, "worker"))
        .await
        .unwrap();
    hub.detached("test disconnect");
    read_as(
        "worker_sweep",
        consumer.status_snapshot(root, "worker", Some("run-1")),
    )
    .await
    .unwrap();
    let counts = hub.health()["read_calls"].clone();
    assert_eq!(counts["attached/watchdog/run.status"], 1);
    assert_eq!(counts["attached/delivery_review/session.read"], 1);
    assert_eq!(counts["detached/worker_sweep/run.status"], 1);
    assert_eq!(transport.count(OP_RUN_STATUS), 2);
    assert_eq!(transport.count(OP_SESSION_READ), 1);
}

#[tokio::test]
async fn broca_cancel_confirmation_counts_its_caller_and_unlabelled_reads_keep_fallback() {
    use crate::bus::broca_run_events::BrocaRunEvents;
    let transport = EventBroca::new(Duration::ZERO, Duration::ZERO, "done");
    let consumer = transport.consumer();
    let hub = Arc::new(BrocaRunEvents::default());
    hub.attached();
    consumer.set_read_events(&hub);
    let root = Path::new("/work/repo");

    consumer
        .confirm_cancel_target_ended(root, "worker", "run-1")
        .await
        .unwrap();
    consumer
        .status_snapshot(root, "worker", Some("run-1"))
        .await
        .unwrap();

    let counts = hub.health()["read_calls"].clone();
    assert_eq!(counts["attached/cancel_confirm/run.status"], 1);
    assert_eq!(counts["attached/other/run.status"], 1);
    assert_eq!(counts.as_object().unwrap().len(), 2);
    assert_eq!(transport.count(OP_RUN_STATUS), 2);
}

pub(crate) use crate::test_support::runner::{
    refuse_scoped_inline_tools, BrocaHandler, ScriptedBroca,
};
pub(crate) trait ScriptedBrocaRuntime {
    fn runtime(self: &Arc<Self>) -> Arc<crate::manager_runtime::ManagerRuntime>;
}
impl ScriptedBrocaRuntime for ScriptedBroca {
    fn runtime(self: &Arc<Self>) -> Arc<crate::manager_runtime::ManagerRuntime> {
        crate::runtime_tests::runner::llm_runner_consumer::one_shot_runtime_with_transport(
            self.clone(),
        )
    }
}
