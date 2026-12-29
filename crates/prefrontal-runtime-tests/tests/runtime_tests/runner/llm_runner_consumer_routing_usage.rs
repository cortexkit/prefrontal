//! Core's usage sends and durable run state. Routing replays the same fixture
//! bodies in its own tests to check token rows, speed samples, and deduplication.

use prefrontal_core::manager::{store::TaskCasOutcome, ManagerTaskStore};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::routing_wire::NativeUsageFacts;
use prefrontal_core::manager::task_record::RecordTaskInput;
use tokio::sync::mpsc;

use crate::clock::now_ms;
use crate::llm_runner_consumer::{parse_subscription_event, BrocaUsage, LlmRunnerRunState};
use crate::manager_runtime::tests::runtime_with_cooldown_recorder;
use crate::manager_runtime::ManagerRuntime;
use crate::routing_cooldown::{RouteCooldownRecorder, RouteCooldownUpdate, RouteSelectInput};
use crate::work_run_state::parse_llm_runner_run_state;
use serde_json::{json, Value};
use std::sync::Arc;

const TASK_ID: &str = "bg_broca_usage";
const SESSION_ID: &str = "ses_broca_usage";

/// An invented usage block of a Codex worker's run. Broca's `output_tokens` (4,000) includes the
/// 1,000 reasoning tokens (broca-protocol `Usage::reasoning_tokens`: "ALWAYS A SUBSET of
/// `output_tokens`"), so the visible output is 3,000.
fn codex_mason_run_usage() -> BrocaUsage {
    BrocaUsage {
        input_tokens: 30_000,
        cached_input_tokens: 2_000_000,
        cache_write_tokens: 0,
        output_tokens: 4_000,
        reasoning_tokens: Some(1_000),
        retries_used: 0,
        service_tier_applied: None,
        service_tier_served: None,
    }
}

/// Record the bus-boundary payload only; routing owns its interpretation.
struct RoutingBodyRecorder {
    deliveries: mpsc::UnboundedSender<NativeUsageFacts>,
}
impl RoutingBodyRecorder {
    fn open() -> (Arc<Self>, mpsc::UnboundedReceiver<NativeUsageFacts>) {
        let (deliveries, received) = mpsc::unbounded_channel();
        (Arc::new(Self { deliveries }), received)
    }
}

impl RouteCooldownRecorder for RoutingBodyRecorder {
    fn for_project(&self, project_id: &str) -> Option<Arc<dyn RouteCooldownRecorder>> {
        panic!("timing-only samples must use the default connection, not {project_id}");
    }

    fn record_cooldown<'a>(
        &'a self,
        _update: RouteCooldownUpdate,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }

    fn select_route<'a>(
        &'a self,
        _input: RouteSelectInput,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<crate::routing_cooldown::RouteSelectResult, String>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async { Err("no selection in this test".to_string()) })
    }

    fn record_usage<'a>(
        &'a self,
        facts: NativeUsageFacts,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async move {
            let _ = self.deliveries.send(facts);
            Ok(())
        })
    }
}

/// Routing unreachable: every call fails, as a closed routing connection does.
#[derive(Default)]
struct UnreachableRouting {
    attempts: AtomicUsize,
}

impl RouteCooldownRecorder for UnreachableRouting {
    fn record_cooldown<'a>(
        &'a self,
        _update: RouteCooldownUpdate,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async { Err("routing unreachable".to_string()) })
    }

    fn select_route<'a>(
        &'a self,
        _input: RouteSelectInput,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<crate::routing_cooldown::RouteSelectResult, String>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async { Err("routing unreachable".to_string()) })
    }

    fn record_usage<'a>(
        &'a self,
        _facts: NativeUsageFacts,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err("route.record_usage: connection refused".to_string()) })
    }
}

/// Routing that never answers.
struct SilentRouting;

impl RouteCooldownRecorder for SilentRouting {
    fn record_cooldown<'a>(
        &'a self,
        _update: RouteCooldownUpdate,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(std::future::pending())
    }

    fn select_route<'a>(
        &'a self,
        _input: RouteSelectInput,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<crate::routing_cooldown::RouteSelectResult, String>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(std::future::pending())
    }

    fn record_usage<'a>(
        &'a self,
        _facts: NativeUsageFacts,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(std::future::pending())
    }
}

fn seed_running_mason(rt: &ManagerRuntime) {
    rt.store
        .record_task(
            &RecordTaskInput {
                background_task_id: TASK_ID.into(),
                parent_session_id: Some("ses_broca_usage_parent".into()),
                parent_provider_id: Some("prov".into()),
                agent: Some("mason".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                owner_provider_id: Some(
                    prefrontal_core::manager::substrate::BROCA_SUBSTRATE_OWNER.into(),
                ),
                substrate: Some("broca".into()),
                model_json: Some(
                    r#"{"providerID":"openai","modelID":"gpt-6.1-sol","variant":"xhigh"}"#.into(),
                ),
                ..Default::default()
            },
            1_000,
        )
        .unwrap();
    let task = rt.store.get_task(TASK_ID).unwrap().unwrap();
    rt.store
        .set_task_session(TASK_ID, SESSION_ID, task.row_version, 1_001)
        .unwrap();
}

fn stored_run_usage(rt: &ManagerRuntime) -> Option<BrocaUsage> {
    parse_llm_runner_run_state(&rt.store.get_task(TASK_ID).unwrap().unwrap()).usage
}

async fn next_delivery(
    received: &mut mpsc::UnboundedReceiver<NativeUsageFacts>,
) -> NativeUsageFacts {
    tokio::time::timeout(Duration::from_secs(10), received.recv())
        .await
        .expect("routing received the run's usage")
        .expect("delivery channel open")
}

#[tokio::test]
async fn broca_generation_multi_entry_keeps_two_speed_samples_without_a_token_total() {
    let (routing, mut received) = RoutingBodyRecorder::open();
    let rt = runtime_with_cooldown_recorder(Arc::clone(&routing) as Arc<dyn RouteCooldownRecorder>);
    seed_running_mason(&rt);
    let task = rt.store.get_task(TASK_ID).unwrap().unwrap();
    let updated = rt
        .store
        .set_live_task_model_and_routing(
            TASK_ID,
            task.model_json.as_deref().unwrap(),
            r#"{"project_id":"non-default-project"}"#,
            task.row_version,
            1_002,
        )
        .unwrap();
    assert!(matches!(updated, TaskCasOutcome::Applied { .. }));
    let state = LlmRunnerRunState {
        active_run_id: Some("run-1".into()),
        latest_run_id: Some("run-1".into()),
        ..Default::default()
    };
    rt.store
        .set_task_substrate_run_json(
            TASK_ID,
            Some(&serde_json::to_string(&state).unwrap()),
            1_002,
        )
        .unwrap();
    let mut reply: Value =
        serde_json::from_slice(crate::broca_generation_samples::SAMPLES[0].1).unwrap();
    reply["result"]["run_id"] = json!("run-1");
    let usage = &mut reply["result"]["usage"];
    usage["input_tokens"] = json!(100);
    // A run's tier is fixed when it starts, so every sample takes the run's applied
    // tier; the provider's per-entry word ("default" here) doesn't decide it.
    usage["service_tier_applied"] = json!("fast");
    let mut second = usage["generation"][0].clone();
    second["model"] = json!("other/second");
    second["service_tier"] = json!("default");
    second["speed"] = json!("standard");
    second["output_tokens"] = json!(60);
    second["reasoning_tokens"] = json!(20);
    second["sent_to_last_content_ms"] = json!(200);
    usage["generation"].as_array_mut().unwrap().push(second);
    usage["output_tokens"] = json!(90);
    usage["reasoning_tokens"] = json!(30);
    let usage = usage.clone();
    rt.work.set_llm_runner_consumer_for_test(Arc::new(
        crate::llm_runner_consumer::broca_generation_tests::consumer(
            &serde_json::to_vec(&reply).unwrap(),
        ),
    ));
    // Broca's terminal unit has the flat accounting total, not generation or by_model.
    let mut total = usage.clone();
    total.as_object_mut().unwrap().remove("generation");
    total.as_object_mut().unwrap().remove("by_model");
    let bytes = serde_json::to_vec(&json!({"kind":"control", "unit":{
        "type":"run_finished", "run_id":"run-1", "reason":"completed", "usage":total,
    }}))
    .unwrap();
    let event = parse_subscription_event(SESSION_ID, &bytes, true).unwrap();
    crate::subscription_hub::ingest_subscription_control(&*rt, SESSION_ID, event).await;
    for _ in 0..2 {
        let facts = next_delivery(&mut received).await;
        assert!(facts.speed_sample && facts.input_tokens.is_none());
        crate::routing_fixture_bodies::assert_native("speed_usage", &facts);
    }
    let task = rt.store.get_task(TASK_ID).unwrap().unwrap();
    assert!(
        !rt.work
            .worker_runner_wait(rt.work_context().ports, &task, SESSION_ID, now_ms())
            .await
    );
    for _ in 0..2 {
        crate::routing_fixture_bodies::assert_native(
            "speed_usage",
            &next_delivery(&mut received).await,
        );
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(20), received.recv())
            .await
            .is_err(),
        "one fresh watchdog status read must relay each timing sample only once"
    );
}

#[tokio::test(start_paused = true)]
async fn a_mason_broca_run_keeps_usage_without_sending_a_token_relay_row() {
    let (routing, mut received) = RoutingBodyRecorder::open();
    let rt = runtime_with_cooldown_recorder(Arc::clone(&routing) as Arc<dyn RouteCooldownRecorder>);
    seed_running_mason(&rt);
    rt.record_llm_runner_substrate_usage(SESSION_ID, Some("run-1"), codex_mason_run_usage())
        .await;
    assert!(
        tokio::time::timeout(Duration::from_millis(1), received.recv())
            .await
            .is_err(),
        "core sent a token route.record_usage row"
    );
    crate::routing_fixture_bodies::assert_request("no_usage_mason", json!({"requests":[]}));
    assert_eq!(stored_run_usage(&rt), Some(codex_mason_run_usage()));
}

#[tokio::test(start_paused = true)]
async fn redelivery_and_a_second_legacy_run_never_restore_the_deleted_token_relay() {
    let (routing, mut received) = RoutingBodyRecorder::open();
    let rt = runtime_with_cooldown_recorder(routing.clone());
    seed_running_mason(&rt);
    for run in ["run-1", "run-1", "run-2"] {
        rt.record_llm_runner_substrate_usage(SESSION_ID, Some(run), codex_mason_run_usage())
            .await;
        assert!(
            tokio::time::timeout(Duration::from_millis(1), received.recv())
                .await
                .is_err()
        );
    }
    crate::routing_fixture_bodies::assert_request("no_usage_redelivery", json!({"requests":[]}));
}

#[tokio::test(start_paused = true)]
async fn unreachable_routing_leaves_the_run_untouched() {
    let routing = Arc::new(UnreachableRouting::default());
    let rt = runtime_with_cooldown_recorder(Arc::clone(&routing) as Arc<dyn RouteCooldownRecorder>);
    seed_running_mason(&rt);
    let before = rt.store.get_task(TASK_ID).unwrap().unwrap();

    rt.record_llm_runner_substrate_usage(SESSION_ID, Some("run-1"), codex_mason_run_usage())
        .await;

    let after = rt.store.get_task(TASK_ID).unwrap().unwrap();
    assert_eq!(stored_run_usage(&rt), Some(codex_mason_run_usage()));
    assert_eq!(after.task_state, before.task_state);
    assert_eq!(after.status_snapshot, before.status_snapshot);
    assert_eq!(after.terminal_reason, None);
    assert_eq!(after.last_error, before.last_error);
    // Usage remains local; no token-usage request is sent to routing.
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(routing.attempts.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn routing_that_never_answers_does_not_hold_the_run_stream() {
    let rt = runtime_with_cooldown_recorder(Arc::new(SilentRouting));
    seed_running_mason(&rt);

    tokio::time::timeout(
        Duration::from_secs(10),
        rt.record_llm_runner_substrate_usage(SESSION_ID, Some("run-1"), codex_mason_run_usage()),
    )
    .await
    .expect("recording usage returns while routing is still silent");
    assert_eq!(stored_run_usage(&rt), Some(codex_mason_run_usage()));
}

#[tokio::test]
async fn current_run_usage_is_frozen_under_its_admitting_decision_not_the_latest_task_route() {
    let (routing, _received) = RoutingBodyRecorder::open();
    let rt = runtime_with_cooldown_recorder(routing.clone());
    seed_running_mason(&rt);
    for (decision, run) in [("first-decision", "run-1"), ("second-decision", "run-2")] {
        rt.store
            .routing_report_register_decision(decision, None, 1_000)
            .unwrap();
        rt.store
            .routing_report_track_run(decision, run, TASK_ID)
            .unwrap();
        let end = serde_json::to_string(&crate::routing_report::end_report(
            decision,
            crate::routing_wire::RouteOutcome::Completed,
            None,
        ))
        .unwrap();
        rt.store
            .routing_report_end(
                decision,
                run,
                TASK_ID,
                &end,
                1_000,
                crate::routing_report::USAGE_WAIT_MS,
                true,
            )
            .unwrap();
    }
    for run in ["run-2", "run-1", "run-1"] {
        rt.record_llm_runner_substrate_usage(SESSION_ID, Some(run), codex_mason_run_usage())
            .await;
    }
    crate::routing_report::sweep(&rt.store, &rt.core_ctx.route_cooldown_recorder, now_ms())
        .await
        .unwrap();
    let rows = rt.store.routing_report_due(i64::MAX, 128).unwrap();
    assert_eq!(rows.len(), 2);
    let mut bodies = rows
        .into_iter()
        .map(|row| serde_json::from_str::<Value>(&row.body_json).unwrap())
        .collect::<Vec<_>>();
    bodies.sort_by_key(|body| body["usage"]["run_id"].as_str().unwrap().to_owned());
    assert_eq!(bodies[0]["decision_id"], "first-decision");
    assert_eq!(bodies[0]["usage"]["run_id"], "run-1");
    assert_eq!(bodies[1]["decision_id"], "second-decision");
    assert_eq!(bodies[1]["usage"]["run_id"], "run-2");
    assert_eq!(bodies[0]["usage"]["output_tokens"], 4_000);
    assert_eq!(bodies[0]["usage"]["reasoning_tokens"], 1_000);
    assert!(
        _received.is_empty(),
        "no legacy token-usage request is sent"
    );
}
