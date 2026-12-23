use crate::clock::now_ms;
use crate::manager_runtime::tests::runtime_with_cooldown_recorder;
use crate::manager_runtime::work_prompt_items::model_key_from_json;
use crate::routing_cooldown::{RouteCooldownRecorder, RouteSelectInput};
use crate::runtime_tests::lifecycle::task_lifecycle::seed_noticed_broca_task;
use crate::task_lifecycle::broca_provider_retry::{broca_provider_retry, BrocaModelRefusal};
use crate::task_lifecycle::work_prompt_items::is_terminal_state_token;
use crate::task_lifecycle::work_recovery_items::model_side_refusal_code;
use crate::work_run_state::parse_llm_runner_run_state;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core::work_graph::types::WorkItemType;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

// A retry of a work item whose previous execution the model's provider refused
// (a permanent `request_invalid`) leaves that route out of its selection.
// An account or quota error excludes nothing, and a pinned retry keeps its pin
// and excludes nothing.

const MODEL_REFUSING_ROUTE: &str = "kimi-code-plan-global/k3.1-pro";
const MODEL_REFUSAL_FALLBACK_ROUTE: &str = "openai/gpt-6.1-sol";

/// Stands in for routing on a Broca mason retry. An unpinned selection picks
/// the first served route the request does not exclude, by exact route key or
/// bare provider id; the refusing route comes first, as routing ranked it when
/// the refused execution launched. A pinned selection admits its pin.
#[derive(Default)]
struct ModelRefusalRetryRouter {
    selects: Mutex<Vec<RouteSelectInput>>,
    pins: Mutex<Vec<(RouteSelectInput, String)>>,
}

fn model_refusal_retry_selection(
    route: &str,
    decision: &str,
) -> crate::routing_cooldown::RouteSelectResult {
    let (provider, model) = route.split_once('/').unwrap();
    serde_json::from_value(json!({
        "selected": {"routeKey": route, "capacityKey": route,
            "promptParams": {"providerID": provider, "modelID": model}},
        "decisionID": decision,
        "runner": crate::routing_wire::RunnerModel::broca(provider, model, None),
    }))
    .unwrap()
}

impl RouteCooldownRecorder for ModelRefusalRetryRouter {
    fn record_cooldown<'a>(
        &'a self,
        _: crate::routing_cooldown::RouteCooldownUpdate,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }
    fn select_route<'a>(
        &'a self,
        input: RouteSelectInput,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<crate::routing_cooldown::RouteSelectResult, String>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            self.selects.lock().unwrap().push(input.clone());
            let excluded = |route: &str| {
                input.exclude_route_keys.iter().any(|key| {
                    key == route
                        || route
                            .split_once('/')
                            .is_some_and(|(provider, _)| provider == key)
                })
            };
            let route = [MODEL_REFUSING_ROUTE, MODEL_REFUSAL_FALLBACK_ROUTE]
                .into_iter()
                .find(|route| !excluded(route))
                .ok_or_else(|| "no route".to_string())?;
            Ok(model_refusal_retry_selection(
                route,
                "dec_model_refusal_retry",
            ))
        })
    }
    fn select_pinned_route<'a>(
        &'a self,
        input: RouteSelectInput,
        model_pin: &'a str,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        crate::routing_cooldown::RouteSelectResult,
                        crate::routing_cooldown::PoolCallError,
                    >,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            self.pins
                .lock()
                .unwrap()
                .push((input, model_pin.to_string()));
            Ok(model_refusal_retry_selection(
                model_pin,
                "dec_model_refusal_pin",
            ))
        })
    }
}

/// A Broca mason item whose one execution ran on the refusing route and
/// ended when Broca reported `error` for its run, then the owner's
/// `work run` retry of the item (pinned to the refusing route when `pinned`).
async fn model_refusal_retry(
    error: Value,
    pinned: bool,
) -> (
    ManagerTaskRecord,
    Arc<ModelRefusalRetryRouter>,
    ManagerTaskRecord,
) {
    let router = Arc::new(ModelRefusalRetryRouter::default());
    let rt = runtime_with_cooldown_recorder(router.clone());
    let (previous, session) = ("bg_model_refused", "ses_model_refused");
    seed_noticed_broca_task(&rt, previous, session);
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
        "UPDATE manager_task SET parent_directory=?1, model_json=?2, routing_json=?3 WHERE background_task_id=?4",
        rusqlite::params![
            rt.core_ctx.project_root.to_string_lossy(),
            json!({"providerID":"kimi-code-plan-global","modelID":"k3.1-pro"}).to_string(),
            json!({"consumer":"mason","targetAgent":"mason","routeKey":MODEL_REFUSING_ROUTE,"decisionID":"dec_refused"}).to_string(),
            previous,
        ]).unwrap();
    let item = rt
        .store
        .create_item(
            &prefrontal_core::work_graph::types::CreateWorkItemInput::new(
                WorkItemType::Task,
                "model refusal",
            ),
        )
        .unwrap();
    rt.store.link_execution(&item.id, previous).unwrap();
    let task = rt.store.get_task(previous).unwrap().unwrap();
    let run = parse_llm_runner_run_state(&task)
        .status_run_id()
        .unwrap()
        .to_string();
    let snapshot = crate::llm_runner_consumer::decode_run_status_reply_for_test(
        json!({"state":"error", "run_id":run, "error":error}),
    );
    assert!(
        rt.work
            .handle_broca_provider_error(
                rt.work_context().ports,
                &task,
                session,
                &snapshot,
                now_ms()
            )
            .await
    );
    let ended = rt.store.get_task(previous).unwrap().unwrap();
    assert_eq!(
        ended.terminal_reason.as_deref(),
        Some("session_error"),
        "{:?}",
        ended.last_error
    );

    let f = crate::task_lifecycle::launch_admission::tests::Fixture::new();
    rt.core_ctx.projects_consumer.store(f.authority.clone());
    rt.set_substrate_config_op(json!({"substrates":{"workloads":{"mason":"broca"}}}))
        .unwrap();
    let head_model = json!({"providerID":"kimi-code-plan-global", "modelID":"k3.1-pro"});
    let mut routing = json!({"consumer":"mason", "targetAgent":"mason", "requirements":{"iq":60,"eq":0},
        "routeKey":MODEL_REFUSING_ROUTE, "excludedRouteKeys":[], "decisionID":"host-decision",
        "availableModels":[], "reselectAttempts":0});
    if pinned {
        routing["modelPin"] = json!(MODEL_REFUSING_ROUTE);
    }
    let reply = rt.launch(json!({"backgroundTaskId":"bg_model_refusal_retry", "providerId":"prov", "parentSessionId":"parent",
        "agent":"mason", "workload":"mason", "directory":f.home, "prompt":"Add the export command",
        "workItemId":item.id, "workExecutionGeneration":2,
        "model":head_model, "initialPrompt":{"prompt":"Add the export command", "model":head_model},
        "routing":routing})).await.unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    let retry = rt
        .store
        .get_task(reply["backgroundTaskId"].as_str().unwrap())
        .unwrap()
        .unwrap();
    (ended, router, retry)
}

fn retry_excluded_routes(task: &ManagerTaskRecord) -> Value {
    serde_json::from_str::<Value>(task.routing_json.as_deref().unwrap()).unwrap()
        ["excludedRouteKeys"]
        .clone()
}

#[tokio::test]
async fn retry_after_a_permanent_request_refusal_excludes_the_refusing_route() {
    for code in ["request_invalid", "invalid_request", "provider_error"] {
        let mut error = json!({"class":"permanent", "provider_code":code, "status":400,
            "message":"tools[3].input_schema: unsupported keyword"});
        if code == "provider_error" {
            error["provider_detail_code"] = json!("invalid_request_error");
        }
        let (ended, router, retry) = model_refusal_retry(error, false).await;
        assert_eq!(
            broca_provider_retry(&ended).terminal_model_refusal,
            Some(BrocaModelRefusal {
                run_id: parse_llm_runner_run_state(&ended)
                    .status_run_id()
                    .unwrap()
                    .into(),
                route_key: MODEL_REFUSING_ROUTE.into(),
                provider_code: code.into(),
            }),
            "{code}"
        );
        let selects = router.selects.lock().unwrap();
        assert_eq!(selects.len(), 1, "{code}: {selects:?}");
        assert_eq!(
            selects[0].exclude_route_keys,
            vec![MODEL_REFUSING_ROUTE.to_string()],
            "{code}"
        );
        assert_eq!(
            model_key_from_json(retry.model_json.as_deref()),
            MODEL_REFUSAL_FALLBACK_ROUTE,
            "{code}"
        );
        assert_eq!(retry_excluded_routes(&retry), json!([MODEL_REFUSING_ROUTE]));
    }
}

#[tokio::test]
async fn permanent_model_deprecated_provider_error_reroutes_on_retry() {
    let error = json!({"class":"permanent", "provider_code":"ModelDeprecated", "status":410});
    let (ended, router, retry) = model_refusal_retry(error, false).await;
    assert_withdrawn_model_rerouted(&ended, &router, &retry);
    let failure = ended.last_error.as_deref().unwrap();
    assert!(
        failure.contains("provider code ModelDeprecated"),
        "{failure}"
    );
}

#[test]
fn permanent_model_deprecated_provider_code_does_not_require_http_410() {
    let error = json!({"class":"permanent", "providerCode":"ModelDeprecated"});
    assert_eq!(model_side_refusal_code(&error), Some("ModelDeprecated"));
}

#[tokio::test]
async fn codeless_permanent_http_410_provider_error_reroutes_on_retry() {
    let error = json!({"class":"permanent", "status":410});
    let (ended, router, retry) = model_refusal_retry(error, false).await;
    assert_withdrawn_model_rerouted(&ended, &router, &retry);
    let failure = ended.last_error.as_deref().unwrap();
    assert!(failure.contains("HTTP 410"), "{failure}");
    assert!(!failure.contains("provider code"), "{failure}");
}

fn assert_withdrawn_model_rerouted(
    ended: &ManagerTaskRecord,
    router: &ModelRefusalRetryRouter,
    retry: &ManagerTaskRecord,
) {
    let selects = router.selects.lock().unwrap();
    assert_eq!(selects.len(), 1, "{selects:?}");
    assert_eq!(selects[0].exclude_route_keys, [MODEL_REFUSING_ROUTE]);
    assert_eq!(selects[0].requirements["iq"], json!(60));
    assert_eq!(
        model_key_from_json(retry.model_json.as_deref()),
        MODEL_REFUSAL_FALLBACK_ROUTE
    );
    assert!(!is_terminal_state_token(
        retry
            .task_state
            .as_deref()
            .unwrap_or(&retry.status_snapshot)
    ));
    assert_eq!(retry_excluded_routes(retry), json!([MODEL_REFUSING_ROUTE]));
    let failure = ended.last_error.as_deref().unwrap();
    assert!(failure.contains("work(action=\"run\", id="), "{failure}");
    assert!(failure.contains("another route"), "{failure}");
}

#[tokio::test]
async fn permanent_http_410_with_another_provider_code_does_not_reroute_on_retry() {
    let error = json!({"class":"permanent", "provider_code":"provider_error", "status":410});
    let (ended, router, retry) = model_refusal_retry(error, false).await;
    assert!(broca_provider_retry(&ended)
        .terminal_model_refusal
        .is_none());
    let selects = router.selects.lock().unwrap();
    assert_eq!(selects.len(), 1, "{selects:?}");
    assert!(selects[0].exclude_route_keys.is_empty(), "{selects:?}");
    assert_eq!(retry_excluded_routes(&retry), json!([]));
}

#[tokio::test]
async fn permanent_provider_error_401_is_not_a_model_refusal() {
    let error = json!({"class":"permanent", "provider_code":"provider_error", "status":401});
    let (ended, router, retry) = model_refusal_retry(error, false).await;
    assert!(broca_provider_retry(&ended)
        .terminal_model_refusal
        .is_none());
    let selects = router.selects.lock().unwrap();
    assert_eq!(selects.len(), 1, "{selects:?}");
    assert!(selects[0].exclude_route_keys.is_empty(), "{selects:?}");
    assert_eq!(retry_excluded_routes(&retry), json!([]));
}

#[tokio::test]
async fn retry_after_an_account_wait_excludes_nothing() {
    for code in ["account_selection_refused", "account_limit_exhausted"] {
        let error = json!({"class":"permanent", "provider_code":code, "status":400, "message":"no account"});
        let (_ended, router, retry) = model_refusal_retry(error, false).await;
        let selects = router.selects.lock().unwrap();
        assert_eq!(selects.len(), 1, "{code}: {selects:?}");
        assert!(
            selects[0].exclude_route_keys.is_empty(),
            "{code}: {selects:?}"
        );
        assert_eq!(
            model_key_from_json(retry.model_json.as_deref()),
            MODEL_REFUSING_ROUTE,
            "{code}"
        );
        assert_eq!(retry_excluded_routes(&retry), json!([]), "{code}");
    }
}

#[tokio::test]
async fn pinned_retry_after_a_permanent_request_refusal_keeps_its_pin_and_excludes_nothing() {
    let error = json!({"class":"permanent", "provider_code":"request_invalid", "status":400, "message":"bad schema"});
    let (_ended, router, retry) = model_refusal_retry(error, true).await;
    assert!(
        router.selects.lock().unwrap().is_empty(),
        "a pin is never selected automatically"
    );
    let pins = router.pins.lock().unwrap();
    assert_eq!(pins.len(), 1);
    assert_eq!(pins[0].1, MODEL_REFUSING_ROUTE);
    assert!(pins[0].0.exclude_route_keys.is_empty(), "{:?}", pins[0].0);
    assert_eq!(
        model_key_from_json(retry.model_json.as_deref()),
        MODEL_REFUSING_ROUTE
    );
    assert_eq!(retry_excluded_routes(&retry), json!([]));
}
