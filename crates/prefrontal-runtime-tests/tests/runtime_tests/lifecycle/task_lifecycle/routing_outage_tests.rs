use super::*;
use crate::peer_presence::BoxFuture;
use crate::routing_cooldown::{
    concurrency_full_tests, LazyRoutingCooldownRecorder, RouteModuleCatalog, RoutingCallError,
    RoutingDialer, RoutingLink,
};
use crate::test_support::runner::ScriptedBroca;
use cortexkit_role_routing::errors::{NoRouteReason, Refusal};
use cortexkit_role_routing::select::{RouteRef, RunnerRef, SelectAnswer};

const TASK: &str = "bg_host_listed";
const OUTAGE: &str = "routing_outage";

enum Step {
    DescribeTimeout,
    SelectDisconnected,
    SelectRefused,
    SelectionReadiness(Refusal),
    Selected,
}

struct Script {
    steps: Mutex<std::collections::VecDeque<Step>>,
    describe: Arc<concurrency_full_tests::RefusingLink>,
}

impl RoutingLink for Script {
    fn call(&self, bytes: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&bytes).unwrap();
            let method = request["method"].as_str().unwrap();
            let reply = {
                let mut steps = self.steps.lock().unwrap();
                match (method, steps.front().expect("unexpected routing call")) {
                    ("role.describe", Step::DescribeTimeout) => {
                        steps.pop_front();
                        Err(RoutingCallError::Transport("role.describe timed out".into()))
                    }
                    ("role.describe", _) => Ok(None),
                    ("route.select", Step::SelectDisconnected) => {
                        steps.pop_front();
                        Err(RoutingCallError::Transport("disconnected".into()))
                    }
                    ("route.select", Step::SelectRefused) => {
                        steps.pop_front();
                        let refusal = Refusal::no_route(NoRouteReason::AllInadequate, None);
                        Err(RoutingCallError::Module {
                            code: refusal.code.to_string(),
                            message: refusal.message,
                            detail: Some(json!(refusal.detail)),
                        })
                    }
                    ("route.select", Step::SelectionReadiness(_)) => {
                        let Some(Step::SelectionReadiness(refusal)) = steps.pop_front() else {
                            unreachable!()
                        };
                        Err(RoutingCallError::Module {
                            code: refusal.code.to_string(),
                            message: refusal.message,
                            detail: Some(json!(refusal.detail)),
                        })
                    }
                    ("route.select", Step::Selected) => {
                        steps.pop_front();
                        let route = RouteRef::new("meta", "muse-spark-1.3-contributor");
                        let answer = SelectAnswer::new(
                            "dec_routing_returned",
                            route.clone(),
                            RunnerRef::new("broca", route),
                            200_000,
                            32_000,
                            1,
                            "chosen",
                        );
                        Ok(Some(cortexkit_role_routing::wire::reply_body(&answer).unwrap()))
                    }
                    _ => panic!("unexpected routing method {method}"),
                }
            }?;
            match reply {
                Some(bytes) => Ok(bytes),
                None => self.describe.call(bytes).await,
            }
        })
    }

    fn catalog_list(&self) -> BoxFuture<'_, Result<RouteModuleCatalog, RoutingCallError>> {
        self.describe.catalog_list()
    }
}

struct Dialer(Arc<Script>);

impl RoutingDialer for Dialer {
    fn dial(&self) -> BoxFuture<'_, Result<Arc<dyn RoutingLink>, String>> {
        let link: Arc<dyn RoutingLink> = self.0.clone();
        Box::pin(async move { Ok(link) })
    }
}

fn scripted_runtime(steps: impl IntoIterator<Item = Step>) -> (Arc<ManagerRuntime>, Arc<Script>) {
    let (_, describe) = concurrency_full_tests::recorder();
    let script = Arc::new(Script {
        steps: Mutex::new(steps.into_iter().collect()),
        describe,
    });
    let router = LazyRoutingCooldownRecorder::with_dialer(Arc::new(Dialer(script.clone())));
    let rt = runtime_with_cooldown_recorder(Arc::new(router));
    (rt, script)
}

async fn launch(steps: impl IntoIterator<Item = Step>) -> (Arc<ManagerRuntime>, Arc<Script>, Value) {
    let (rt, script) = scripted_runtime(steps);
    let f = crate::task_lifecycle::launch_admission::tests::Fixture::new();
    rt.core_ctx.projects_consumer.store(f.authority.clone());
    rt.set_substrate_config_op(json!({"substrates":{"workloads":{"mason":"broca"}}}))
        .unwrap();
    let reply = rt
        .launch(host_listed_mason_launch_params(&f.home))
        .await
        .expect("a routing outage must not refuse the launch");
    assert_eq!(reply["state"], "waiting", "{reply}");
    assert_eq!(reply["reason"], OUTAGE, "{reply}");
    (rt, script, reply)
}

fn task(rt: &ManagerRuntime) -> ManagerTaskRecord {
    rt.store.get_task(TASK).unwrap().unwrap()
}

fn wait(task: &ManagerTaskRecord) -> Value {
    let progress: Value = serde_json::from_str(task.progress_json.as_deref().unwrap()).unwrap();
    progress["masonAccountLaunchWait"]["wait"].clone()
}

#[tokio::test]
async fn mason_launch_routing_outage_recovers_after_the_router_answers() {
    let (rt, script, reply) = launch([Step::DescribeTimeout, Step::Selected]).await;
    let held = task(&rt);
    assert!(held.finalized_at.is_none());
    let retry = reply["retryAt"].as_i64().unwrap();
    assert!(rt
        .work
        .reprobe_account_launch(rt.work_context().ports, &held, retry - 1)
        .await
        .is_none());
    assert_eq!(script.steps.lock().unwrap().len(), 1);
    let (_, _, routing) = rt
        .work
        .reprobe_account_launch(rt.work_context().ports, &held, retry)
        .await
        .expect("the queue must admit the original launch without a new work run");
    assert_eq!(
        serde_json::from_str::<Value>(&routing).unwrap()["decisionID"],
        "dec_routing_returned"
    );
    assert!(script.steps.lock().unwrap().is_empty());
}

#[tokio::test]
async fn mason_launch_routing_outage_fails_at_the_fifteen_minute_ceiling() {
    let observed_after = now_ms();
    let (rt, script, reply) = launch([Step::SelectDisconnected, Step::SelectDisconnected]).await;
    let held = task(&rt);
    let deadline = wait(&held)["deadline"].as_i64().unwrap();
    assert!((observed_after + 900_000..=now_ms() + 900_000).contains(&deadline));
    assert!(reply["retryAt"].as_i64().unwrap() < deadline);
    assert!(rt
        .work
        .reprobe_account_launch(rt.work_context().ports, &held, deadline)
        .await
        .is_none());
    let failed = task(&rt);
    assert!(failed.finalized_at.is_some());
    assert!(failed.last_error.unwrap().contains("disconnected"));
    assert!(script.steps.lock().unwrap().is_empty(), "one last call at the deadline");
}

/// Core can be stopped when the time runs out, and Routing can be back when it starts again.
#[tokio::test]
async fn mason_launch_past_the_ceiling_starts_when_routing_answers_the_last_question() {
    let (rt, script, _) = launch([Step::SelectDisconnected, Step::Selected]).await;
    let held = task(&rt);
    let deadline = wait(&held)["deadline"].as_i64().unwrap();
    assert!(rt
        .work
        .reprobe_account_launch(rt.work_context().ports, &held, deadline + 5 * 60_000)
        .await
        .is_some());
    assert!(script.steps.lock().unwrap().is_empty());
    assert!(task(&rt).finalized_at.is_none());
}

#[tokio::test]
async fn mason_launch_routing_outage_goes_on_after_the_computer_slept() {
    let (rt, script, _) =
        launch([Step::DescribeTimeout, Step::SelectDisconnected, Step::Selected]).await;
    let held = task(&rt);
    let deadline = wait(&held)["deadline"].as_i64().unwrap();
    let asleep = deadline - 10 * 60_000;
    rt.work.awake.note_pass(&rt.store, asleep);
    let woke = asleep + 8 * 3_600_000;
    assert!(rt
        .work
        .reprobe_account_launch(rt.work_context().ports, &held, woke)
        .await
        .is_none());
    assert_eq!(script.steps.lock().unwrap().len(), 1, "routing is asked after the sleep");
    let held = task(&rt);
    assert!(held.finalized_at.is_none(), "{:?}", held.last_error);
    let retry = wait(&held)["retry_at"].as_i64().unwrap();
    assert!((woke + 1..woke + 120_000).contains(&retry));

    rt.work.awake.note_pass(&rt.store, woke);
    assert!(rt
        .work
        .reprobe_account_launch(rt.work_context().ports, &held, retry)
        .await
        .is_some());
}

#[tokio::test]
async fn mason_launch_routing_outage_stops_on_a_real_refusal() {
    let (rt, script, reply) = launch([Step::DescribeTimeout, Step::SelectRefused]).await;
    let held = task(&rt);
    assert!(rt
        .work
        .reprobe_account_launch(rt.work_context().ports, &held, reply["retryAt"].as_i64().unwrap())
        .await
        .is_none());
    let failed = task(&rt);
    assert!(failed.finalized_at.is_some());
    assert!(failed.last_error.unwrap().contains("no_route"));
    assert!(script.steps.lock().unwrap().is_empty());
}

async fn assert_mason_recovers_after_selection_readiness(reason: &str, first_ms: i64) {
    let refusal: Refusal = serde_json::from_value(crate::routing_wait::refusal_fixture(reason)).unwrap();
    let (rt, script) = scripted_runtime([
        Step::SelectionReadiness(refusal.clone()),
        Step::SelectionReadiness(refusal),
        Step::Selected,
    ]);
    let f = crate::task_lifecycle::launch_admission::tests::Fixture::new();
    rt.core_ctx.projects_consumer.store(f.authority.clone());
    rt.set_substrate_config_op(json!({"substrates":{"workloads":{"mason":"broca"}}})).unwrap();
    rt.core_ctx.worktrees.lock().unwrap().hydrate_enabled = false;
    let broca = ScriptedBroca::new(Arc::new(|_, request| {
        panic!("the scripted first send must not call Broca: {request}")
    }));
    *broca.description.lock().unwrap() = serde_json::from_slice(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"), "/../../test-vectors/broca-role-describe-v1/role_describe.json"
    ))).unwrap();
    rt.work.set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
    script_broca_masons(&rt, 1);
    let before = now_ms();
    let reply = rt.launch(host_listed_mason_launch_params(&f.home)).await
        .unwrap_or_else(|error| panic!("{reason} must hold the original launch: {}", error.message));
    assert_eq!(reply["state"], "waiting", "{reply}");
    assert_eq!(reply["reason"], reason, "{reply}");
    let retry = reply["retryAt"].as_i64().unwrap();
    assert!((before + first_ms..=now_ms() + first_ms).contains(&retry));
    let held = task(&rt);
    assert_eq!(wait(&held)["deadline"], i64::MAX);
    assert_eq!(wait(&held)["refused_probes"], 1);
    assert!(rt.work.reprobe_account_launch(rt.work_context().ports, &held, retry - 1).await.is_none());
    assert_eq!(script.steps.lock().unwrap().len(), 2, "no selection before retryAt");

    rt.work.queued.lock().unwrap().clear();
    rt.work.reconcile_orphaned_pending();
    assert_eq!(rt.work.queued.lock().unwrap()[TASK].account_retry_at, Some(retry));
    assert!(rt.work.reprobe_account_launch(rt.work_context().ports, &task(&rt), retry).await.is_none());
    let held = task(&rt);
    let second = wait(&held);
    assert_eq!(second["reason"], reason);
    assert_eq!(second["refused_probes"], 2);
    assert_eq!(second["retry_at"], retry + 2 * first_ms);
    assert_eq!(script.steps.lock().unwrap().len(), 1);

    // Make the stored check due without waiting for the real-time backoff.
    let progress: Value = serde_json::from_str(held.progress_json.as_deref().unwrap()).unwrap();
    let mut launch_hold = progress["masonAccountLaunchWait"].clone();
    launch_hold["wait"]["retry_at"] = json!(now_ms());
    assert!(rt.work.persist_launch_hold(TASK, Some(launch_hold), now_ms()));
    rt.work.queued.lock().unwrap().clear();
    rt.work.reconcile_orphaned_pending();
    assert_eq!(rt.work.promote_queued(rt.owned_work_ports()).await, 1);
    wait_project_cap_running(&rt, TASK).await;
    assert!(script.steps.lock().unwrap().is_empty());
    let started = task(&rt);
    assert_eq!(started.session_id.as_deref(), Some(TASK));
    assert!(wait(&started).is_null());
}

#[tokio::test]
async fn mason_launch_catalog_withdrawn_waits_across_restart_and_starts() {
    assert_mason_recovers_after_selection_readiness("catalog_withdrawn", 60_000).await;
}

#[tokio::test]
async fn mason_launch_routing_not_ready_waits_across_restart_and_starts() {
    assert_mason_recovers_after_selection_readiness("routing_not_ready", 5_000).await;
}
