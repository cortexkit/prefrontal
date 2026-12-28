use crate::llm_runner_consumer::{
    bind_identity, EphemeralRoutes, EphemeralSessionRoutes, LlmRunnerConsumer, RawCallTransport,
    WorkerNeeds, OP_RUN_STATUS, OP_SESSION_READ, OP_SESSION_SEND,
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
pub(crate) struct RecordingRoutes {
    live: Mutex<BTreeSet<Route>>,
    pub(crate) calls: Mutex<Vec<(String, String)>>,
    hang_close: bool,
}

impl RecordingRoutes {
    pub(crate) fn live_sessions(&self) -> Vec<String> {
        self.live
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, session, _, _)| session != "test-describe")
            .map(|(_, session, _, _)| session.clone())
            .collect()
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
            let result = match method {
                "role.describe" => json!({
                    "majors":[{"version":"llm-runner/v1", "ops":["session.send_status", "send.status", "session.retract", "run.cancel"]}],
                    "capabilities":["send_status", "retract", "run_cancel"],
                }),
                OP_SESSION_SEND => json!({"state":"active", "run_id":"run-routes"}),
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
