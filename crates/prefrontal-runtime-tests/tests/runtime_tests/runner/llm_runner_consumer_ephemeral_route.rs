use crate::llm_runner_consumer::{
    bind_identity, EphemeralRoutes, EphemeralSessionRoutes, LlmRunnerConsumer, RawCallTransport,
    WorkerNeeds, OP_RUN_CANCEL, OP_RUN_STATUS, OP_SESSION_READ, OP_SESSION_RETRACT,
    OP_SESSION_SEND,
};
pub(crate) use crate::test_runtime::broca::scripted::{EventBroca, ScriptedBrocaRuntime};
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
    let params = crate::runtime_tests::runner::llm_runner_consumer::oneshot_params();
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

pub(crate) use crate::test_support::runner::ScriptedBroca;
