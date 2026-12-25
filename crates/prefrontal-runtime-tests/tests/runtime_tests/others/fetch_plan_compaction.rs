use crate::fetch_plan::admission::catalog_advertises_compaction;
use crate::fetch_plan::plan::build_plan;
use crate::fetch_plan::plan::head_persona_item;
use crate::fetch_plan::plan::session_spec;
use crate::fetch_plan::plan::worker_role_item;
use crate::fetch_plan::plan::ComposedTool;
use crate::fetch_plan::plan::FetchPlan;
use crate::fetch_plan::plan::Manifests;
use crate::fetch_plan::plan::PlanError;
use crate::fetch_plan::plan::PlanItem;
use crate::fetch_plan::plan::PlanSpec;
use crate::fetch_plan::plan::RunnerCapabilities;
use crate::fetch_plan::plan::SessionKind;
use crate::fetch_plan::plan::HEAD_COMPACTION_BENCHMARKED;
use crate::fetch_plan::preflight::describe_confirms_tool_provider;
use crate::fetch_plan::preflight::ManifestCache;
use crate::fetch_plan::preflight::PreflightError;
use crate::fetch_plan::preflight::PreflightPort;
use crate::fetch_plan::preflight::Preflighter;
use crate::runtime_tests::others::fetch_plan::context_manifest;
use crate::runtime_tests::others::fetch_plan::opus;
use crate::runtime_tests::others::fetch_plan::position;
use crate::runtime_tests::others::fetch_plan::FakeProviders;
use crate::runtime_tests::others::fetch_plan::MAGIC_CONTEXT_PROVIDER;
use prefrontal_core::manager::store::ManagerTaskStore;
use serde_json::json;
use serde_json::Map;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use crate::fetch_plan::production::HeadCompaction;

#[path = "fetch_plan_compaction/upfront_tests.rs"]
mod upfront;

#[path = "fetch_plan_compaction/app_server_grace_tests.rs"]
mod app_server_grace;

// Exact tool-provider role.describe bytes from ck-mc commit ae7315da25.
const MC_DESCRIBE: &[u8] = include_bytes!(
    "../../../../prefrontal-core-module/tests/fixtures/role_describe.magic_context.ae7315da25.json"
);

const PLAIN_TOOLS: &[&str] = &["ctx_memory", "ctx_note", "ctx_search"];
const COMPACTING_TOOLS: &[&str] = &[
    "ctx_expand",
    "ctx_memory",
    "ctx_note",
    "ctx_reduce",
    "ctx_search",
];
const COMPACTING_WORKER_TOOLS: &[&str] = &["ctx_expand", "ctx_keep", "ctx_reduce", "ctx_search"];

fn mc_description(compacting: bool) -> Value {
    let mut description: Value = serde_json::from_slice(MC_DESCRIBE).unwrap();
    if !compacting {
        // Model an older provider by removing only the compacting capability.
        description["capabilities"] = json!([]);
    }
    description
}

#[test]
fn mc_tool_provider_describe_capture_is_pinned() {
    assert_eq!(MC_DESCRIBE.len(), 186);
    assert_eq!(
        format!("{:x}", Sha256::digest(MC_DESCRIBE)),
        "d398819f068fd1f39a73658ccc8bc274c9da17892a7be761c03c626277ab161d"
    );
    let description = serde_json::from_slice(MC_DESCRIBE).unwrap();
    assert!(describe_confirms_tool_provider(&description));
}

fn runner_capabilities(compaction: bool) -> RunnerCapabilities {
    let modules = [
        json!({"module_id":"broca","capabilities":{"provides":if compaction {vec!["compaction-runner/v1"]} else {vec![]}}}),
    ];
    assert_eq!(catalog_advertises_compaction(&modules, "broca"), compaction);
    RunnerCapabilities {
        declares_compaction: compaction,
        ..Default::default()
    }
}

struct MagicContextPort {
    module: String,
    repository: Arc<FakeProviders>,
    description: Value,
    requests: Arc<Mutex<Vec<Value>>>,
    refuse_compacting: bool,
    failure: Option<(&'static str, PreflightError)>,
    late_compacting: std::sync::atomic::AtomicUsize,
}

impl PreflightPort for MagicContextPort {
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
        request: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            if module != self.module {
                return self.repository.catalog(module, cwd, request).await;
            }
            self.requests.lock().unwrap().push(request.clone());
            let compacting = request["params"]["compacting"] == true;
            if let Some((stage, error)) = &self.failure {
                if (*stage == "default_catalog" && request.get("preset").is_none())
                    || (*stage == "compacting_catalog" && compacting)
                {
                    return Err(error.clone());
                }
            }
            if compacting
                && self
                    .late_compacting
                    .try_update(
                        std::sync::atomic::Ordering::SeqCst,
                        std::sync::atomic::Ordering::SeqCst,
                        |remaining| remaining.checked_sub(1),
                    )
                    .is_ok()
            {
                return std::future::pending().await;
            }
            if compacting && self.refuse_compacting {
                return Err(PreflightError::PlanParamRefused {
                    module: module.into(),
                    message: "compacting preflight unavailable".into(),
                    detail: Value::Null,
                });
            }
            let tools = if compacting && request["preset"] == "worker" {
                COMPACTING_WORKER_TOOLS
            } else if compacting {
                COMPACTING_TOOLS
            } else if request["preset"]
                .as_str()
                .is_some_and(|preset| preset != "head")
            {
                &[]
            } else {
                PLAIN_TOOLS
            };
            // Synthetic catalog: no captured compacting catalog is available.
            // Preflights omit composition, so the answer omits composition_digest.
            Ok(crate::fetch_plan::synthetic_role_catalog(
                json!({
                    "tools": tools.iter().map(|name| json!({
                        "name": name, "capabilities": []
                    })).collect::<Vec<_>>(),
                    "system_text": if compacting { "compacting guidance" } else { "plain guidance" },
                }),
                &request,
            ))
        })
    }

    fn describe<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            if module == self.module {
                if let Some(("describe", error)) = &self.failure {
                    return Err(error.clone());
                }
                Ok(self.description.clone())
            } else {
                self.repository.describe(module, cwd).await
            }
        })
    }

    fn transform_declare<'a>(
        &'a self,
        _module: &'a str,
        _cwd: &'a Path,
        _preset: &'a str,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async {
            Ok(
                json!({"subscriptions":[{"hook":"pre_user","ops":["prepend"],"on_unavailable":"pass","budget_ms":1500}]}),
            )
        })
    }
}

fn magic_context_preflighter(
    compacting: bool,
    refuse_compacting: bool,
) -> (Preflighter<MagicContextPort>, Arc<Mutex<Vec<Value>>>) {
    magic_context_preflighter_with_tools(compacting, refuse_compacting, vec!["read"])
}

fn magic_context_preflighter_with_tools(
    compacting: bool,
    refuse_compacting: bool,
    tools: Vec<&'static str>,
) -> (Preflighter<MagicContextPort>, Arc<Mutex<Vec<Value>>>) {
    let repository = Arc::new(FakeProviders::default());
    repository.serve("aft", tools);
    let requests = Arc::new(Mutex::new(Vec::new()));
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        MagicContextPort {
            module: MAGIC_CONTEXT_PROVIDER.into(),
            repository,
            description: mc_description(compacting),
            requests: Arc::clone(&requests),
            refuse_compacting,
            failure: None,
            late_compacting: 0.into(),
        },
        "machine",
    );
    (preflighter, requests)
}

async fn compose(
    preflighter: &Preflighter<MagicContextPort>,
    kind: SessionKind,
    runner_compaction: bool,
) -> PlanSpec {
    compose_with_policy(preflighter, kind, runner_compaction, false, "mason").await
}

async fn compose_with_policy(
    preflighter: &Preflighter<MagicContextPort>,
    kind: SessionKind,
    runner_compaction: bool,
    workers_compaction: bool,
    role: &str,
) -> PlanSpec {
    compose_with_head_policy(
        preflighter,
        kind,
        runner_compaction,
        workers_compaction,
        None,
        role,
    )
    .await
}

/// A test-only listed pair: the runner the test hosts the head on,
/// benchmarked with Magic Context. Production's list is empty, so only tests
/// pass this gate.
const TEST_BENCHMARKED_RUNNER: &str = "test-benchmarked-runner";
const TEST_BENCHMARKED: &[(&str, &str)] = &[(TEST_BENCHMARKED_RUNNER, MAGIC_CONTEXT_PROVIDER)];

fn test_only_gate() -> HeadCompaction<'static> {
    HeadCompaction {
        runner_module: TEST_BENCHMARKED_RUNNER,
        benchmarked: TEST_BENCHMARKED,
    }
}

/// Compose as the runner-head adopt path does: `head_compaction` marks a
/// runner-hosted head, which compacts only for a benchmarked pair naming its
/// runner while both sides still declare the capabilities.
async fn compose_with_head_policy(
    preflighter: &Preflighter<MagicContextPort>,
    kind: SessionKind,
    runner_compaction: bool,
    workers_compaction: bool,
    head_compaction: Option<HeadCompaction<'_>>,
    role: &str,
) -> PlanSpec {
    compose_with_runner_policy(
        preflighter,
        kind,
        runner_capabilities(runner_compaction),
        workers_compaction,
        head_compaction,
        role,
    )
    .await
}

async fn compose_with_runner_policy(
    preflighter: &Preflighter<MagicContextPort>,
    kind: SessionKind,
    runner_capabilities: RunnerCapabilities,
    workers_compaction: bool,
    head_compaction: Option<HeadCompaction<'_>>,
    role: &str,
) -> PlanSpec {
    try_compose_with_runner_policy(
        preflighter,
        kind,
        runner_capabilities,
        workers_compaction,
        head_compaction,
        role,
        true,
        false,
    )
    .await
    .unwrap()
}

async fn try_compose_with_runner_policy(
    preflighter: &Preflighter<MagicContextPort>,
    kind: SessionKind,
    runner_capabilities: RunnerCapabilities,
    workers_compaction: bool,
    head_compaction: Option<HeadCompaction<'_>>,
    role: &str,
    context_provider: bool,
    replan: bool,
) -> Result<PlanSpec, crate::fetch_plan::production::ComposeError> {
    let mut modules = vec![
        json!({"module_id":"broca", "capabilities":{"provides":if runner_capabilities.declares_compaction {vec!["compaction-runner/v1"]} else {vec![]}}}),
        json!({"module_id": "aft", "capabilities": {"provides": ["tool-provider/v1"]}}),
    ];
    if context_provider {
        modules.push(json!({"module_id": "magic-context", "capabilities": {"provides": ["tool-provider/v1", "compaction-provider/v2"]}}));
    }
    crate::fetch_plan::production::compose_session_with_worker_params(
        "broca",
        preflighter,
        &modules,
        Path::new("/project"),
        kind,
        if kind == SessionKind::Head {
            head_persona_item(&opus())
        } else {
            worker_role_item(role)
        },
        runner_capabilities,
        replan,
        None,
        workers_compaction,
        head_compaction,
    )
    .await
}

/// A Broca head plan as the adopt path composes it in production: Broca
/// declares compaction and the (broca, magic-context) pair is measured, so
/// the head preflights Magic Context compacting and carries its compaction
/// item.
pub(crate) async fn broca_head_plan(describe: &Value) -> FetchPlan {
    let (preflighter, requests) = magic_context_preflighter(true, false);
    let mut capabilities = crate::runner_head_runtime::runner_capabilities(describe);
    capabilities.declares_compaction = true;
    let spec = compose_with_runner_policy(
        &preflighter,
        SessionKind::Head,
        capabilities,
        false,
        Some(HeadCompaction {
            runner_module: "broca",
            benchmarked: HEAD_COMPACTION_BENCHMARKED,
        }),
        "alfonso",
    )
    .await;
    assert_eq!(
        *requests.lock().unwrap(),
        [
            json!({"params":{}}),
            json!({"preset":"head","params":{"compacting":true}})
        ]
    );
    let plan = build_plan(&spec).unwrap();
    assert_eq!(
        plan.value["compaction_item"],
        json!({"provider": MAGIC_CONTEXT_PROVIDER, "preset": "head", "params": {}})
    );
    plan
}

/// A Claude Code head plan as the adopt path composes it: thalamus-harness
/// declares compaction and Claude Code's pair is measured, so the head
/// preflights Magic Context compacting and carries its compaction item.
pub(crate) async fn claude_code_head_plan(model: &crate::fetch_plan::plan::PlanModel) -> FetchPlan {
    let (preflighter, requests) =
        magic_context_preflighter_with_tools(true, false, vec!["read", "bash"]);
    let modules = [
        json!({"module_id":"thalamus-harness", "capabilities":{"provides":["compaction-runner/v1"]}}),
        json!({"module_id":"aft", "capabilities":{"provides":["tool-provider/v1"]}}),
        json!({"module_id":"magic-context", "capabilities":{"provides":["tool-provider/v1", "compaction-provider/v2"]}}),
    ];
    let spec = crate::fetch_plan::production::compose_session_with_worker_params(
        "thalamus-harness",
        &preflighter,
        &modules,
        Path::new("/project"),
        SessionKind::Head,
        head_persona_item(model),
        runner_capabilities(true),
        false,
        None,
        false,
        Some(HeadCompaction {
            runner_module: "thalamus-harness",
            benchmarked: crate::fetch_plan::plan::head_compaction_benchmarks("claude-code"),
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        *requests.lock().unwrap(),
        [
            json!({"params":{}}),
            json!({"preset":"head","params":{"compacting":true}})
        ]
    );
    let plan = build_plan(&spec).unwrap();
    assert_eq!(
        plan.value["compaction_item"],
        json!({"provider": MAGIC_CONTEXT_PROVIDER, "preset": "head", "params": {}})
    );
    assert!(plan.tool_names.iter().any(|name| name == "bash"));
    plan
}

pub(crate) async fn runner_head_plan_with_late_catalog(
    model: &crate::runner_head::ModelRef,
    timeouts: usize,
    required: bool,
    cached: bool,
) -> Result<FetchPlan, subc_protocol::ErrorBody> {
    let (preflighter, _) = magic_context_preflighter(true, false);
    let preflighter = preflighter
        .with_deadline(Duration::from_millis(1))
        .with_required_fetches(required);
    let modules = [
        json!({"module_id":"thalamus-harness","capabilities":{"provides":["compaction-runner/v1"]}}),
        json!({"module_id":"aft","capabilities":{"provides":["tool-provider/v1"]}}),
        json!({"module_id":"magic-context","capabilities":{"provides":["tool-provider/v1","compaction-provider/v2","step-transform-provider/v2"]}}),
    ];
    let capabilities = RunnerCapabilities {
        declares_compaction: true,
        step_hooks: crate::fetch_plan::plan::StepHooks {
            pre_user: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let compose = || {
        crate::runner_head_runtime::compose_head_spec(
            &preflighter,
            &modules,
            Path::new("/project"),
            "thalamus-harness",
            model,
            capabilities,
            Some(HeadCompaction {
                runner_module: "thalamus-harness",
                benchmarked: &[("thalamus-harness", MAGIC_CONTEXT_PROVIDER)],
            }),
            crate::fetch_plan::production::launch_preflight_deadline(),
        )
    };
    if cached {
        compose().await?;
        preflighter.cache.resume_from(Some(position(1)));
        preflighter
            .cache
            .observe_spawn_event(position(2), "magic-context", true);
    }
    preflighter
        .port_for_tests()
        .late_compacting
        .store(timeouts, std::sync::atomic::Ordering::SeqCst);
    let spec = compose().await?;
    build_plan(&spec)
        .map_err(|error| subc_protocol::ErrorBody::new(error.code(), error.to_string()))
}

#[tokio::test]
async fn best_effort_late_context_catalog_keeps_independent_step_provider() {
    let model = crate::runner_head::ModelRef {
        provider: "openai".into(),
        model: "test-model".into(),
        variant: None,
        service_tier: None,
    };
    let plan = runner_head_plan_with_late_catalog(&model, usize::MAX, false, false)
        .await
        .unwrap();
    assert!(plan.value["tool_items"]
        .as_array()
        .unwrap()
        .iter()
        .all(|item| item["provider"] != MAGIC_CONTEXT_PROVIDER));
    assert!(plan.value["system_text_items"]
        .as_array()
        .unwrap()
        .iter()
        .all(|item| item["provider"] != MAGIC_CONTEXT_PROVIDER));
    assert!(plan.value["compaction_item"].is_null());
    assert_eq!(
        plan.value["step_transform_items"][0]["provider"],
        MAGIC_CONTEXT_PROVIDER
    );
}

#[tokio::test]
async fn antigravity_translation_starts_and_adopts_with_the_same_compacting_plan() {
    let previous: Value = serde_json::from_str(include_str!(
        "../../../../../test-vectors/thalamus-harness-move-describe-v1/describe-antigravity.json"
    ))
    .unwrap();
    // The original runner listed session.adopt but omitted the group that permits it.
    assert!(!crate::runner_head::declares_group(
        &previous,
        crate::runner_head::ADOPT_GROUP
    ));
    let wire = include_bytes!("../../../../../test-vectors/thalamus-reader-checks/antigravity-adopt-1220-v1/response.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(wire)),
        "cd16c4709ceb9f686bebc66e779d1e243d66588e275081d38946bfc804520efd"
    );
    let describe = serde_json::from_slice::<Value>(wire).unwrap()["result"].take();
    assert!(crate::runner_head::declares_group(
        &describe,
        crate::runner_head::ADOPT_GROUP
    ));
    assert!(crate::fetch_plan::admission::describe_advertises_plans(
        &describe
    ));
    assert!(describe["majors"][0]["ops"]
        .as_array()
        .unwrap()
        .contains(&json!("session.adopt")));
    assert!(describe["extensions"]
        .as_array()
        .unwrap()
        .contains(&json!("harness.host_start")));
    let model = crate::runner_head::ModelRef {
        provider: "google".into(),
        model: "antigravity-gemini-4-neon".into(),
        variant: None,
        service_tier: None,
    };
    let runner = "thalamus-harness";
    let modules = [
        json!({"module_id":runner, "capabilities":{"provides":["compaction-runner/v1"]}}),
        json!({"module_id":"aft", "capabilities":{"provides":["tool-provider/v1"]}}),
        json!({"module_id":"magic-context", "capabilities":{"provides":["tool-provider/v1", "compaction-provider/v2"]}}),
    ];
    let (preflighter, requests) = magic_context_preflighter(true, false);
    let spec = crate::runner_head_runtime::compose_head_spec(
        &preflighter,
        &modules,
        Path::new("/project"),
        runner,
        &model,
        crate::runner_head_runtime::runner_capabilities(&describe),
        Some(HeadCompaction {
            runner_module: runner,
            benchmarked: crate::fetch_plan::plan::head_compaction_benchmarks("antigravity"),
        }),
        crate::fetch_plan::production::launch_preflight_deadline(),
    )
    .await
    .unwrap();
    let mut plan = build_plan(&spec).unwrap();
    crate::runner_head::select_plan_model(&mut plan, &describe, &model).unwrap();
    let start = crate::runner_head::host_start_request(&plan.value, &plan.identity, &model);
    let adopt = crate::runner_head::adopt_request(&plan.value, &plan.identity);
    assert_eq!(
        start["plan"]["compaction_item"],
        json!({"provider":"magic-context","preset":"head","params":{}})
    );
    assert_eq!(start["model"]["model"], model.model);
    assert!(start["plan"].get("model").is_none());
    assert_eq!(adopt["plan"], start["plan"]);
    assert!(requests
        .lock()
        .unwrap()
        .contains(&json!({"preset":"head", "params":{"compacting":true}})));
}

/// A harness the runner hosts without its own benchmark gets no compaction,
/// even when the runner module's pair is listed for its other harnesses.
#[tokio::test]
async fn an_unbenchmarked_harness_on_a_listed_runner_stays_plain() {
    let (preflighter, _) = magic_context_preflighter_with_tools(true, false, vec!["read"]);
    let modules = [
        json!({"module_id":"thalamus-harness", "capabilities":{"provides":["compaction-runner/v1"]}}),
        json!({"module_id":"aft", "capabilities":{"provides":["tool-provider/v1"]}}),
        json!({"module_id":"magic-context", "capabilities":{"provides":["tool-provider/v1", "compaction-provider/v2"]}}),
    ];
    let spec = crate::fetch_plan::production::compose_session_with_worker_params(
        "thalamus-harness",
        &preflighter,
        &modules,
        Path::new("/project"),
        SessionKind::Head,
        head_persona_item(&opus()),
        runner_capabilities(true),
        false,
        None,
        false,
        Some(HeadCompaction {
            runner_module: "thalamus-harness",
            benchmarked: crate::fetch_plan::plan::head_compaction_benchmarks("codex"),
        }),
    )
    .await
    .unwrap();
    assert_plain(&spec);
}

fn assert_plain(spec: &PlanSpec) -> Value {
    let built = build_plan(spec).unwrap();
    assert!(built.value.get("compaction_item").is_none());
    assert!(built.value["composition"].get("compaction").is_none());
    for list in ["tool_items", "system_text_items"] {
        for item in built.value[list].as_array().unwrap() {
            if item["provider"] == MAGIC_CONTEXT_PROVIDER {
                assert_eq!(item["params"], json!({}));
            }
        }
    }
    let tools = spec
        .tool_items
        .iter()
        .find(|item| item.item.provider == MAGIC_CONTEXT_PROVIDER)
        .unwrap();
    assert_eq!(
        tools
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        PLAIN_TOOLS
    );
    built.value
}

#[tokio::test]
async fn heads_with_both_gates_open_keep_plain_magic_context_until_benchmarked() {
    let (preflighter, requests) = magic_context_preflighter(true, false);
    let spec = compose_with_policy(&preflighter, SessionKind::Head, true, true, "alfonso").await;
    let plan = assert_plain(&spec);
    assert_eq!(
        *requests.lock().unwrap(),
        [json!({"params":{}}), json!({"preset":"head","params":{}})]
    );
    for list in ["tool_items", "system_text_items"] {
        let item = plan[list]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["provider"] == MAGIC_CONTEXT_PROVIDER)
            .unwrap();
        assert_eq!(
            item,
            &json!({"provider":"magic-context","preset":"head","params":{}})
        );
    }
}

async fn assert_closed_gate(runner: bool, mc: bool) {
    let (preflighter, requests) = magic_context_preflighter(mc, false);
    let spec = compose(&preflighter, SessionKind::Head, runner).await;
    let plan = assert_plain(&spec);
    assert_eq!(
        *requests.lock().unwrap(),
        [
            json!({"params":{}}),
            json!({"preset": "head", "params": {}})
        ]
    );
    let (plain, _) = magic_context_preflighter(false, false);
    let plain = compose(&plain, SessionKind::Head, false).await;
    assert_eq!(
        serde_json::to_vec(&plan).unwrap(),
        serde_json::to_vec(&assert_plain(&plain)).unwrap()
    );
}

#[tokio::test]
async fn a_missing_compaction_capability_keeps_plain_plan_and_preflight() {
    // (runner compaction, magic-context compacting preflight): every case missing one.
    for (runner, mc) in [(false, true), (true, false), (false, false)] {
        assert_closed_gate(runner, mc).await;
    }
}

#[tokio::test]
async fn workers_and_readers_stay_plain_with_both_capabilities() {
    for kind in [SessionKind::Worker, SessionKind::Reader] {
        let (preflighter, requests) = magic_context_preflighter(true, false);
        let spec = compose(&preflighter, kind, true).await;
        let plan = build_plan(&spec).unwrap().value;
        assert!(plan.get("compaction_item").is_none());
        assert!(plan["composition"].get("compaction").is_none());
        for list in ["tool_items", "system_text_items"] {
            assert!(plan[list]
                .as_array()
                .unwrap()
                .iter()
                .all(|item| item["provider"] != MAGIC_CONTEXT_PROVIDER));
        }
        assert_eq!(
            *requests.lock().unwrap(),
            [
                json!({"params":{}}),
                json!({"preset": kind.role_preset(), "params": {}})
            ]
        );
        let (plain, _) = magic_context_preflighter(false, false);
        let plain = build_plan(&compose(&plain, kind, false).await)
            .unwrap()
            .value;
        assert_eq!(
            serde_json::to_vec(&plan).unwrap(),
            serde_json::to_vec(&plain).unwrap()
        );
    }
}

// Pin the plain worker composer, including its composition digest, so enabling
// optional compaction cannot silently change the non-compacting launch contract.
const PLAIN_WORKER_PLAN: &str =
    include_str!("../../../../prefrontal-core-module/tests/fixtures/worker_plan.plain.json");

#[tokio::test]
#[ignore = "writes the plain worker plan fixture"]
async fn record_plain_worker_plan_fixture() {
    let (preflighter, _) = magic_context_preflighter(false, false);
    let spec = compose_with_policy(&preflighter, SessionKind::Worker, false, false, "mason").await;
    let mut bytes = serde_json::to_string(&build_plan(&spec).unwrap().value).unwrap();
    bytes.push('\n');
    std::fs::write(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../prefrontal-core-module/tests/fixtures/worker_plan.plain.json"),
        bytes,
    )
    .unwrap();
}

fn assert_legacy_worker_bytes(spec: &PlanSpec) {
    let recorded: Value = serde_json::from_str(PLAIN_WORKER_PLAN).unwrap();
    let mut expected = crate::test_paths::current_sample_identity(&recorded);
    // Only identity names and their composition hash change; the recorded fixture
    // stays frozen. This hash is independently pinned for the renamed composition.
    expected["composition_digest"] =
        json!("305e39a44620d0bd14166d8f9401217f4d830dbe69c4fbc23d354614100eb237");
    assert_eq!(
        serde_json::to_string(&build_plan(spec).unwrap().value).unwrap(),
        serde_json::to_string(&expected).unwrap()
    );
}

struct ProjectWorkerConfig {
    scratch: prefrontal_test_support::ScratchDir,
    store: prefrontal_core_store::AlfonsoCoreStore,
    files: crate::core_config::AppliedSettings,
}

impl ProjectWorkerConfig {
    fn new() -> Self {
        let scratch = prefrontal_test_support::ScratchDir::new("worker-file-compaction");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "worker-file-compaction",
                scratch.path().join("store.sqlite").to_string_lossy(),
            ))
            .unwrap();
        let files = crate::core_config::AppliedSettings::new();
        Self {
            scratch,
            store,
            files,
        }
    }

    fn write(&self, value: Value) {
        use crate::core_config::applied::fixtures::view;
        self.files.bind_project(self.scratch.path(), "p");
        let absent = value.pointer("/workers/compaction").is_none();
        let mut view = view(None, Some(("p", value)));
        if absent {
            view.effective["workers"]
                .as_object_mut()
                .unwrap()
                .remove("compaction");
        }
        self.files.publish(view);
    }

    fn compaction(&self) -> bool {
        let root = crate::remote_workspaces::repository_for_workspace(self.scratch.path());
        crate::llm_runner_consumer::worker_plan_refresh::worker_compaction(&self.files, &root)
            .unwrap()
    }

    async fn launch(&self) -> PlanSpec {
        let (preflighter, _) = magic_context_preflighter(true, false);
        compose_with_policy(
            &preflighter,
            SessionKind::Worker,
            true,
            self.compaction(),
            "mason",
        )
        .await
    }
}

#[tokio::test]
async fn worker_project_file_enables_compaction_without_a_push() {
    let project = ProjectWorkerConfig::new();
    project.write(json!({"workers":{"compaction":true}}));
    let plan = build_plan(&project.launch().await).unwrap();
    assert_eq!(
        plan.value["compaction_item"],
        json!({"provider":"magic-context","preset":"worker","params":{}})
    );
}

#[tokio::test]
async fn worker_project_file_flip_changes_the_next_launch_without_a_push() {
    let project = ProjectWorkerConfig::new();
    project.write(json!({"workers":{"compaction":true}}));
    assert!(build_plan(&project.launch().await)
        .unwrap()
        .value
        .get("compaction_item")
        .is_some());
    project.write(json!({"workers":{"compaction":false}}));
    assert_legacy_worker_bytes(&project.launch().await);
}

#[tokio::test]
async fn worker_project_file_without_compaction_ignores_a_stale_push() {
    let project = ProjectWorkerConfig::new();
    project.write(json!({"workers":{"max_running":2}}));
    project
        .store
        .save_module_config(
            &format!(
                "workers:{}",
                crate::remote_workspaces::config_key(project.scratch.path().to_str().unwrap())
            ),
            r#"{"compaction":false}"#,
            1,
        )
        .unwrap();
    assert!(project.launch().await.compaction_item.is_some());
}

#[tokio::test]
async fn worker_compaction_defaults_only_on_advertised_mason_launch_and_replan() {
    let project = ProjectWorkerConfig::new();
    for setting in [None, Some(false), Some(true)] {
        project.write(match setting {
            Some(value) => json!({"workers":{"compaction":value}}),
            None => json!({"workers":{"max_running":2}}),
        });
        for replan in [false, true] {
            for (runner, provider, context_provider, kind, role) in [
                (true, true, true, SessionKind::Worker, "mason"),
                (false, true, true, SessionKind::Worker, "mason"),
                (true, false, true, SessionKind::Worker, "mason"),
                (true, true, false, SessionKind::Worker, "mason"),
                (true, true, true, SessionKind::Worker, "sidekick"),
                (true, true, true, SessionKind::ReadOnlyWorker, "mason"),
            ] {
                let expected = setting != Some(false)
                    && runner
                    && provider
                    && context_provider
                    && kind == SessionKind::Worker
                    && role == "mason";
                let (preflighter, requests) = magic_context_preflighter(provider, false);
                let spec = try_compose_with_runner_policy(
                    &preflighter,
                    kind,
                    runner_capabilities(runner),
                    project.compaction(),
                    None,
                    role,
                    context_provider,
                    replan,
                )
                .await
                .unwrap();
                let plan = build_plan(&spec).unwrap().value;
                assert_eq!(
                    plan.get("compaction_item").is_some(),
                    expected,
                    "setting={setting:?}, replan={replan}, runner={runner}, provider={provider}, context_provider={context_provider}, kind={kind:?}, role={role}"
                );
                assert_eq!(
                    requests.lock().unwrap().iter().any(|request| {
                        request["preset"] == "worker" && request["params"]["compacting"] == true
                    }),
                    expected
                );
                if !expected && kind == SessionKind::Worker && role == "mason" {
                    assert_legacy_worker_bytes(&spec);
                }
            }
        }
    }
}

#[tokio::test]
async fn worker_compaction_switch_off_preserves_current_plan_bytes() {
    let (preflighter, requests) = magic_context_preflighter(true, false);
    let spec = compose_with_policy(&preflighter, SessionKind::Worker, true, false, "mason").await;
    assert_legacy_worker_bytes(&spec);
    assert_eq!(
        *requests.lock().unwrap(),
        [json!({"params":{}}), json!({"preset":"worker","params":{}})]
    );
}

#[tokio::test]
async fn opted_in_mason_compaction_uses_worker_tools_and_engine() {
    let (preflighter, requests) = magic_context_preflighter(true, false);
    let spec = compose_with_policy(&preflighter, SessionKind::Worker, true, true, "mason").await;
    let plan = build_plan(&spec).unwrap();
    assert_eq!(
        *requests.lock().unwrap(),
        [
            json!({"params":{}}),
            json!({"preset":"worker","params":{"compacting":true}})
        ]
    );
    assert_eq!(
        plan.value["compaction_item"],
        json!({"provider":"magic-context","preset":"worker","params":{}})
    );
    assert_eq!(
        plan.value["composition"]["compaction"],
        json!({"provider":"magic-context"})
    );
    for list in ["tool_items", "system_text_items"] {
        let items: Vec<_> = plan.value[list]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| item["provider"] == MAGIC_CONTEXT_PROVIDER)
            .collect();
        assert_eq!(
            items,
            vec![
                &json!({"provider":"magic-context","preset":"worker","params":{"compacting":true}})
            ]
        );
    }
    assert_eq!(
        spec.tool_items
            .iter()
            .find(|item| item.item.provider == MAGIC_CONTEXT_PROVIDER)
            .unwrap()
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        ["ctx_expand", "ctx_keep", "ctx_reduce", "ctx_search"]
    );
}

#[tokio::test]
async fn mode3_plans_leave_tag_rendering_to_compaction() {
    for (kind, compacting) in [
        (SessionKind::Worker, true),
        (SessionKind::Worker, false),
        (SessionKind::Head, false),
        (SessionKind::Head, true),
    ] {
        let (preflighter, _) = magic_context_preflighter(true, false);
        let spec = compose_with_runner_policy(
            &preflighter,
            kind,
            runner_capabilities(true),
            compacting,
            (kind == SessionKind::Head && compacting).then(test_only_gate),
            "mason",
        )
        .await;
        assert_eq!(
            spec.tool_items
                .iter()
                .any(|item| item.tools.iter().any(|tool| tool.name == "ctx_reduce")),
            compacting
        );
        let plan = build_plan(&spec).unwrap().value;
        assert!(plan.get("render_tags").is_none());
        if kind == SessionKind::Worker && !compacting {
            assert_legacy_worker_bytes(&spec);
        }
    }
}

#[tokio::test]
async fn worker_compaction_closed_gates_preserve_current_plan_bytes() {
    for (runner, mc) in [(false, true), (true, false), (false, false)] {
        let (preflighter, requests) = magic_context_preflighter(mc, false);
        let spec =
            compose_with_policy(&preflighter, SessionKind::Worker, runner, true, "mason").await;
        assert_legacy_worker_bytes(&spec);
        assert_eq!(
            *requests.lock().unwrap(),
            [json!({"params":{}}), json!({"preset":"worker","params":{}})]
        );
    }
}

#[tokio::test]
async fn worker_compaction_never_grants_readers_or_other_roles_magic_context() {
    for (kind, role) in [
        (SessionKind::Reader, "mason"),
        (SessionKind::ReadOnlyWorker, "mason"),
        (SessionKind::Worker, "sidekick"),
        (SessionKind::Worker, "spec"),
    ] {
        let (preflighter, requests) = magic_context_preflighter(true, false);
        let spec = compose_with_policy(&preflighter, kind, true, true, role).await;
        let (plain, _) = magic_context_preflighter(true, false);
        let plain = compose_with_policy(&plain, kind, true, false, role).await;
        assert_eq!(build_plan(&spec).unwrap(), build_plan(&plain).unwrap());
        assert_eq!(
            *requests.lock().unwrap(),
            [
                json!({"params":{}}),
                json!({"preset":kind.context_provider_preset(),"params":{}})
            ]
        );
        assert!(spec
            .tool_items
            .iter()
            .all(|item| item.item.provider != MAGIC_CONTEXT_PROVIDER));
        assert!(spec.compaction_item.is_none());
    }
}

#[tokio::test]
async fn compacting_worker_preflight_cache_is_separate_from_plain_worker() {
    let (preflighter, requests) = magic_context_preflighter(true, false);
    let plain = compose_with_policy(&preflighter, SessionKind::Worker, true, false, "mason").await;
    assert_legacy_worker_bytes(&plain);
    let compacting =
        compose_with_policy(&preflighter, SessionKind::Worker, true, true, "mason").await;
    assert!(compacting.compaction_item.is_some());
    assert_legacy_worker_bytes(
        &compose_with_policy(&preflighter, SessionKind::Worker, true, false, "mason").await,
    );
    assert_eq!(
        *requests.lock().unwrap(),
        [
            json!({"params":{}}),
            json!({"preset":"worker","params":{}}),
            json!({"preset":"worker","params":{"compacting":true}})
        ]
    );
}

#[tokio::test]
async fn worker_compaction_param_refusal_is_not_unsupported() {
    let (preflighter, _) = magic_context_preflighter(true, true);
    let result = try_compose_with_runner_policy(
        &preflighter,
        SessionKind::Worker,
        runner_capabilities(true),
        true,
        None,
        "mason",
        true,
        false,
    )
    .await;
    assert!(matches!(
        result,
        Err(crate::fetch_plan::production::ComposeError::Preflight(
            PreflightError::PlanParamRefused { .. }
        ))
    ));
}

#[tokio::test]
async fn worker_compaction_auth_refusals_are_not_unsupported() {
    for stage in ["describe", "default_catalog", "compacting_catalog"] {
        let (mut preflighter, _) = magic_context_preflighter(true, false);
        preflighter.port_mut_for_tests().failure = Some((
            stage,
            PreflightError::Refused {
                module: MAGIC_CONTEXT_PROVIDER.into(),
                code: "scope_not_authorized".into(),
                message: "fixture refusal".into(),
                temporary: None,
            },
        ));
        let result = try_compose_with_runner_policy(
            &preflighter,
            SessionKind::Worker,
            runner_capabilities(true),
            true,
            None,
            "mason",
            true,
            false,
        )
        .await;
        assert!(matches!(
            result,
            Err(crate::fetch_plan::production::ComposeError::Preflight(
                PreflightError::Refused { code, .. }
            )) if code == "scope_not_authorized"
        ));
    }
}

#[tokio::test]
async fn non_runner_hosted_heads_never_request_a_compacting_preflight() {
    // The generic composition path never marks a head runner-hosted, so its
    // Magic Context preflight stays plain however the capabilities read.
    let (preflighter, requests) = magic_context_preflighter(true, true);
    assert_plain(&compose(&preflighter, SessionKind::Head, true).await);
    assert_eq!(
        *requests.lock().unwrap(),
        [json!({"params":{}}), json!({"preset":"head","params":{}})]
    );
}

#[tokio::test]
async fn heads_reuse_the_plain_preflight_with_both_gates_open() {
    let (preflighter, requests) = magic_context_preflighter(true, false);
    let plain = assert_plain(&compose(&preflighter, SessionKind::Head, false).await);
    let enabled = assert_plain(
        &compose_with_policy(&preflighter, SessionKind::Head, true, true, "alfonso").await,
    );
    assert_eq!(plain, enabled);
    assert_eq!(
        *requests.lock().unwrap(),
        [json!({"params":{}}), json!({"preset":"head","params":{}})]
    );
}

#[tokio::test]
async fn runner_hosted_head_with_benchmarked_pair_and_both_capabilities_compacts() {
    // The adopt path marks the head runner-hosted, so for a benchmarked pair
    // with the runner declaring compaction and Magic Context advertising the
    // compacting preflight, the head preset preflights compacting and the
    // plan carries Magic Context's compaction item, never an optional one.
    let (preflighter, requests) = magic_context_preflighter(true, false);
    let spec = compose_with_head_policy(
        &preflighter,
        SessionKind::Head,
        true,
        false,
        Some(test_only_gate()),
        "alfonso",
    )
    .await;
    assert_eq!(
        *requests.lock().unwrap(),
        [
            json!({"params":{}}),
            json!({"preset":"head","params":{"compacting":true}})
        ]
    );
    let plan = build_plan(&spec).unwrap();
    assert_eq!(
        plan.value["compaction_item"],
        json!({"provider": MAGIC_CONTEXT_PROVIDER, "preset": "head", "params": {}})
    );
    assert!(plan.value["compaction_item"].get("optional").is_none());
    assert_eq!(
        plan.value["composition"]["compaction"],
        json!({"provider": MAGIC_CONTEXT_PROVIDER})
    );
    for list in ["tool_items", "system_text_items"] {
        let items: Vec<Value> = plan.value[list]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| item["provider"] == MAGIC_CONTEXT_PROVIDER)
            .cloned()
            .collect();
        assert_eq!(
            items,
            vec![
                json!({"provider": MAGIC_CONTEXT_PROVIDER, "preset": "head", "params": {"compacting": true}})
            ],
            "{list}: the head item carries the compacting preflight"
        );
    }
    assert_eq!(
        spec.tool_items
            .iter()
            .find(|item| item.item.provider == MAGIC_CONTEXT_PROVIDER)
            .unwrap()
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        COMPACTING_TOOLS.to_vec()
    );
}

#[test]
fn retired_pi_runner_has_no_benchmarked_compaction_pair() {
    assert!(
        !HEAD_COMPACTION_BENCHMARKED.contains(&("thalamus-pi", "magic-context")),
        "the retired runner must not be admitted to head compaction"
    );
}

#[tokio::test]
async fn unlisted_runner_keeps_plain_head_plan_with_both_capabilities() {
    // Declarations alone are not enough: a runner missing from production's
    // benchmarked list stays plain however the capabilities read.
    assert!(
        !HEAD_COMPACTION_BENCHMARKED
            .iter()
            .any(|(runner, _)| *runner == "any-runner"),
        "the test needs a runner production does not list"
    );
    let (preflighter, requests) = magic_context_preflighter(true, false);
    let gate = HeadCompaction {
        runner_module: "any-runner",
        benchmarked: HEAD_COMPACTION_BENCHMARKED,
    };
    let spec = compose_with_head_policy(
        &preflighter,
        SessionKind::Head,
        true,
        false,
        Some(gate),
        "alfonso",
    )
    .await;
    let plan = assert_plain(&spec);
    assert_eq!(
        *requests.lock().unwrap(),
        [
            json!({"params":{}}),
            json!({"preset": "head", "params": {}})
        ]
    );
    for list in ["tool_items", "system_text_items"] {
        let items: Vec<Value> = plan[list]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| item["provider"] == MAGIC_CONTEXT_PROVIDER)
            .cloned()
            .collect();
        assert_eq!(
            items,
            vec![json!({"provider": MAGIC_CONTEXT_PROVIDER, "preset": "head", "params": {}})],
            "{list}: the head item stays plain without a benchmarked pair"
        );
    }
}

#[tokio::test]
async fn listed_pair_without_both_capabilities_stays_plain() {
    // A benchmarked pair still needs both declarations: with either side
    // missing, the head preset preflights plain.
    for (runner_compaction, mc_compacting) in [(false, true), (true, false)] {
        let (preflighter, requests) = magic_context_preflighter(mc_compacting, false);
        let spec = compose_with_head_policy(
            &preflighter,
            SessionKind::Head,
            runner_compaction,
            false,
            Some(test_only_gate()),
            "alfonso",
        )
        .await;
        assert_plain(&spec);
        assert_eq!(
            *requests.lock().unwrap(),
            [
                json!({"params":{}}),
                json!({"preset": "head", "params": {}})
            ],
            "runner {runner_compaction}, magic-context {mc_compacting}"
        );
    }
}

#[test]
fn compaction_items_require_runner_capability_and_cannot_be_optional() {
    let mut spec = PlanSpec {
        compaction_item: Some(PlanItem::new(MAGIC_CONTEXT_PROVIDER, "head", json!({}))),
        ..Default::default()
    };
    assert_eq!(
        build_plan(&spec),
        Err(PlanError::RunnerDoesNotDeclareCompaction)
    );
    spec.runner_capabilities.declares_compaction = true;
    assert!(build_plan(&spec).is_ok());
    spec.compaction_item.as_mut().unwrap().optional = true;
    assert_eq!(
        build_plan(&spec),
        Err(PlanError::OptionalNotAllowed {
            list: "compaction_item",
            provider: MAGIC_CONTEXT_PROVIDER.into()
        })
    );
}

#[test]
fn head_spec_compacts_only_for_runner_hosted_heads() {
    let tools: Vec<ComposedTool> = PLAIN_TOOLS
        .iter()
        .map(|name| ComposedTool::new(*name, &[]))
        .collect();
    // The plain flag is the gate for every head that is not runner-hosted:
    // Magic Context stays a plain tool and text item with no compaction.
    let plain = session_spec(
        SessionKind::Head,
        head_persona_item(&opus()),
        &Manifests {
            context_provider: Some(context_manifest(tools.clone())),
            context_provider_compacting: false,
            ..Default::default()
        },
        runner_capabilities(true),
    );
    assert_plain(&plain);
    // The runner-hosted flag compacts the head preset instead: compacting
    // params on the head items and a non-optional head compaction item.
    let compacting = session_spec(
        SessionKind::Head,
        head_persona_item(&opus()),
        &Manifests {
            context_provider: Some(context_manifest(tools)),
            context_provider_compacting: true,
            ..Default::default()
        },
        runner_capabilities(true),
    );
    let built = build_plan(&compacting).unwrap();
    assert_eq!(
        built.value["compaction_item"],
        json!({"provider": MAGIC_CONTEXT_PROVIDER, "preset": "head", "params": {}})
    );
    assert!(built.value["compaction_item"].get("optional").is_none());
    assert_eq!(
        built.value["composition"]["compaction"],
        json!({"provider": MAGIC_CONTEXT_PROVIDER})
    );
    for list in ["tool_items", "system_text_items"] {
        let items: Vec<Value> = built.value[list]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| item["provider"] == MAGIC_CONTEXT_PROVIDER)
            .cloned()
            .collect();
        assert_eq!(
            items,
            vec![
                json!({"provider": MAGIC_CONTEXT_PROVIDER, "preset": "head", "params": {"compacting": true}})
            ]
        );
    }
}

// Magic Context's role.describe fixture. Its `reminder_templates` extension names
// the 77 templates Magic Context's reminder sends use.
const MC_DESCRIBE_FF2C9D7A: &[u8] = include_bytes!(
    "../../../../prefrontal-core-module/tests/fixtures/role_describe.magic_context.ff2c9d7a.json"
);

// Magic Context's own role.describe capture for its clock-note build, with
// only implementation_version normalized by the provider.
// SHA-256: 892f48ea561ce4545cb19b6c7434707f921a9a08312f2ab3c4022ba31175dcff
const MC_CLOCK_NOTE_DESCRIBE: &[u8] =
    include_bytes!("../../../../prefrontal-core-module/tests/fixtures/role_describe.magic_context.clock_note.v1.json");

fn reminder_preflighter(description: Value) -> Preflighter<MagicContextPort> {
    let repository = Arc::new(FakeProviders::default());
    repository.serve("aft", vec!["read"]);
    Preflighter::new(
        Arc::new(ManifestCache::new()),
        MagicContextPort {
            module: MAGIC_CONTEXT_PROVIDER.into(),
            repository,
            description,
            requests: Arc::new(Mutex::new(Vec::new())),
            refuse_compacting: false,
            failure: None,
            late_compacting: 0.into(),
        },
        "machine",
    )
}

/// Compose a compacting mason worker using `description` as Magic Context's
/// `role.describe` reply, on a runner that declares compaction and delivery order.
async fn reminder_worker_plan(description: Value) -> PlanSpec {
    let preflighter = reminder_preflighter(description);
    let capabilities = RunnerCapabilities {
        declares_compaction: true,
        declares_delivery_order: true,
        ..Default::default()
    };
    compose_with_runner_policy(
        &preflighter,
        SessionKind::Worker,
        capabilities,
        true,
        None,
        "mason",
    )
    .await
}

fn magic_context_sender(spec: &PlanSpec) -> &cortexkit_role_llm_runner::delivery_order::PlanSender {
    spec.senders
        .iter()
        .find(|sender| sender.module == MAGIC_CONTEXT_PROVIDER)
        .expect("a plan granting Magic Context's tools lists it as a sender")
}

/// The runner renders a sender's template send only from templates its plan
/// sender carries. Magic Context's first worker reminder was refused as an
/// unknown template because core listed Magic Context with none.
#[tokio::test]
async fn a_worker_plan_carries_the_reminder_templates_magic_context_advertises() {
    assert_eq!(
        format!("{:x}", Sha256::digest(MC_DESCRIBE_FF2C9D7A)),
        "be1de5f74f16064d4c16ffa80fd7d29a0fb94ac1174a9c1f9dff9772b285a08f"
    );
    let description: Value = serde_json::from_slice(MC_DESCRIBE_FF2C9D7A).unwrap();
    let spec = reminder_worker_plan(description.clone()).await;
    let sender = magic_context_sender(&spec);
    assert_eq!(sender.templates.len(), 77);
    assert!(sender
        .templates
        .iter()
        .any(|template| template.id == "mc.time.single.v1"));
    assert!(!sender.idle_start, "a reminder sender never starts a turn");
    // The plan the runner receives carries them too.
    let built = build_plan(&spec).unwrap();
    let sent = built.value["senders"]
        .as_array()
        .unwrap()
        .iter()
        .find(|sender| sender["module"] == MAGIC_CONTEXT_PROVIDER)
        .unwrap();
    assert_eq!(sent["templates"].as_array().unwrap().len(), 77);

    // Without the extension the sender stays listed, with no templates.
    let mut bare = description;
    bare.as_object_mut().unwrap().remove("reminder_templates");
    let spec = reminder_worker_plan(bare).await;
    assert!(magic_context_sender(&spec).templates.is_empty());
}

#[tokio::test]
async fn a_worker_plan_keeps_all_reminder_templates_with_unknown_delivery_modes() {
    let mut description: Value = serde_json::from_slice(MC_DESCRIBE_FF2C9D7A).unwrap();
    let templates = description["reminder_templates"]["templates"]
        .as_array_mut()
        .unwrap();
    templates[0]["delivery"] = json!(["turn_system_cleared"]);
    templates[1]["delivery"] = json!(["future_delivery_mode"]);
    let expected = description["reminder_templates"]["sender"]["templates"].clone();

    let spec = reminder_worker_plan(description).await;
    let sender = magic_context_sender(&spec);
    assert_eq!(sender.templates.len(), 77);
    assert!(!sender.idle_start);
    let built = build_plan(&spec).unwrap();
    let sent = built.value["senders"]
        .as_array()
        .unwrap()
        .iter()
        .find(|sender| sender["module"] == MAGIC_CONTEXT_PROVIDER)
        .unwrap();
    assert_eq!(sent["templates"], expected);
    assert_eq!(sent["templates"].as_array().unwrap().len(), 77);
}

#[tokio::test]
async fn captured_magic_context_clock_note_follows_runner_capability() {
    use cortexkit_role_llm_runner::{capabilities, delivery_order};

    let description: Value = serde_json::from_slice(MC_CLOCK_NOTE_DESCRIBE).unwrap();
    let advertised = description["reminder_templates"]["sender"].clone();
    let mut without_clock = advertised.clone();
    let templates = without_clock["templates"].as_array_mut().unwrap();
    let count = templates.len();
    templates.retain(|template| template["id"] != "mc.clock_note.v1");
    assert_eq!(templates.len() + 1, count, "capture has one clock note");
    let preflighter = reminder_preflighter(description);

    for (extra_group, expected) in [
        (None, &without_clock),
        (Some(capabilities::TEMPLATE_DATETIME), &advertised),
    ] {
        let mut groups = vec![capabilities::PLANS, capabilities::DELIVERY_ORDER];
        groups.extend(extra_group);
        let caps = RunnerCapabilities {
            declares_compaction: true,
            ..crate::runner_head_runtime::runner_capabilities(&json!({"capabilities": groups}))
        };
        let spec = compose_with_runner_policy(
            &preflighter,
            SessionKind::Worker,
            caps,
            true,
            None,
            "mason",
        )
        .await;
        let plan = build_plan(&spec).unwrap();
        let sender = plan.value["senders"]
            .as_array()
            .expect("the plan has a senders array")
            .iter()
            .find(|sender| sender["module"] == MAGIC_CONTEXT_PROVIDER)
            .expect("the plan keeps Magic Context's sender");
        assert_eq!(sender, expected, "runner groups: {groups:?}");
        delivery_order::check_plan(plan.value.as_object().unwrap(), &groups).unwrap();
    }
}

#[tokio::test]
async fn template_datetime_recorded_describes_keep_or_filter_clock_note() {
    use cortexkit_role_llm_runner::{capabilities, delivery_order, describe::check_describe};

    let reminder: Value = serde_json::from_slice(MC_CLOCK_NOTE_DESCRIBE).unwrap();
    let advertised = reminder["reminder_templates"]["sender"].clone();
    let mut without_clock = advertised.clone();
    let templates = without_clock["templates"].as_array_mut().unwrap();
    let count = templates.len();
    templates.retain(|template| template["id"] != "mc.clock_note.v1");
    assert_eq!(templates.len() + 1, count);
    let preflighter = reminder_preflighter(reminder);

    for (host, bytes) in [
        (
            "opencode2",
            include_bytes!(
                "../../../../../test-vectors/template-datetime-v1/role-describe-opencode2.json"
            )
            .as_slice(),
        ),
        (
            "pi",
            include_bytes!(
                "../../../../../test-vectors/template-datetime-v1/role-describe-pi.json"
            )
            .as_slice(),
        ),
        (
            "claude-code",
            include_bytes!(
                "../../../../../test-vectors/template-datetime-v1/role-describe-claude-code.json"
            )
            .as_slice(),
        ),
    ] {
        let recorded: Value = serde_json::from_slice(bytes).unwrap();
        check_describe(&recorded).unwrap();
        for declared in [true, false] {
            let mut describe = recorded.clone();
            if !declared {
                describe["capabilities"]
                    .as_array_mut()
                    .unwrap()
                    .retain(|group| group != capabilities::TEMPLATE_DATETIME);
            }
            assert_eq!(
                crate::runner_head::declares_group(&describe, capabilities::TEMPLATE_DATETIME),
                declared,
                "{host}"
            );
            let caps = RunnerCapabilities {
                declares_compaction: true,
                ..crate::runner_head_runtime::runner_capabilities(&describe)
            };
            assert_eq!(caps.declares_template_datetime, declared, "{host}");
            let spec = compose_with_runner_policy(
                &preflighter,
                SessionKind::Worker,
                caps,
                true,
                None,
                "mason",
            )
            .await;
            let plan = build_plan(&spec).unwrap();
            let sender = plan.value["senders"]
                .as_array()
                .unwrap()
                .iter()
                .find(|sender| sender["module"] == MAGIC_CONTEXT_PROVIDER)
                .unwrap();
            assert_eq!(
                sender,
                if declared {
                    &advertised
                } else {
                    &without_clock
                },
                "{host}, declared={declared}"
            );
            let groups: Vec<&str> = describe["capabilities"]
                .as_array()
                .unwrap()
                .iter()
                .map(|group| group.as_str().unwrap())
                .collect();
            delivery_order::check_plan(plan.value.as_object().unwrap(), &groups).unwrap();
        }
    }
}

#[tokio::test]
async fn datetime_reminder_templates_follow_runner_capability_on_compose_and_refresh() {
    use cortexkit_role_llm_runner::{capabilities, delivery_order};

    let captured: Value = serde_json::from_slice(MC_DESCRIBE_FF2C9D7A).unwrap();
    let extension = &captured["reminder_templates"];
    let plain = extension["sender"]["templates"][0].clone();
    let plain_entry = extension["templates"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["id"] == plain["id"])
        .unwrap();
    let clock = json!({
        "id": "mc.clock.test.v1",
        "text": "Clock notice {index}: {now}",
        "slots": {"index": {"type": "percentage"}, "now": {"type": "datetime", "format": "utc_minute"}}
    });
    let clock_entry = json!({
        "id": clock["id"],
        "digest": delivery_order::template_digest(&serde_json::from_value(clock.clone()).unwrap()),
        "delivery": ["tool_result"]
    });
    let modules = context_modules(&[MAGIC_CONTEXT_PROVIDER]);
    for include_plain in [true, false] {
        let mut description = captured.clone();
        let mut advertised = json!({"module": MAGIC_CONTEXT_PROVIDER, "templates": [&clock]});
        let mut entries = vec![&clock_entry];
        let mut without_datetime = json!({"module": MAGIC_CONTEXT_PROVIDER});
        if include_plain {
            advertised["templates"]
                .as_array_mut()
                .unwrap()
                .push(plain.clone());
            entries.push(plain_entry);
            without_datetime["templates"] = json!([plain]);
        }
        description["reminder_templates"] = json!({"sender": advertised, "templates": entries});
        let preflighter = reminder_preflighter(description);

        for kind in [SessionKind::Head, SessionKind::Worker] {
            for refresh in [false, true] {
                for declares_datetime in [false, true] {
                    let mut groups = vec![capabilities::PLANS, capabilities::DELIVERY_ORDER];
                    if declares_datetime {
                        groups.push(capabilities::TEMPLATE_DATETIME);
                    }
                    let caps = crate::runner_head_runtime::runner_capabilities(
                        &json!({"capabilities": groups}),
                    );
                    let spec = crate::fetch_plan::production::compose_session_with_worker_params(
                        "broca",
                        &preflighter,
                        &modules,
                        Path::new("/project"),
                        kind,
                        if kind == SessionKind::Head {
                            head_persona_item(&opus())
                        } else {
                            worker_role_item("mason")
                        },
                        caps,
                        refresh,
                        None,
                        true,
                        None,
                    )
                    .await
                    .unwrap();
                    let expected = if declares_datetime {
                        &advertised
                    } else {
                        &without_datetime
                    };
                    assert_eq!(
                        &serde_json::to_value(magic_context_sender(&spec)).unwrap(),
                        expected,
                        "{kind:?}, refresh={refresh}, template_datetime={declares_datetime}"
                    );
                    let plan = build_plan(&spec).unwrap();
                    assert!(
                        delivery_order::check_plan(plan.value.as_object().unwrap(), &groups)
                            .is_ok()
                    );
                }
            }
        }
    }
}

fn replacement_context_preflighter() -> (Preflighter<MagicContextPort>, Arc<Mutex<Vec<Value>>>) {
    let repository = Arc::new(FakeProviders::default());
    repository.serve("aft", vec!["read"]);
    let mut description: Value = serde_json::from_slice(MC_DESCRIBE_FF2C9D7A).unwrap();
    description["reminder_templates"]["sender"]["module"] = json!("replacement-context");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        MagicContextPort {
            module: "replacement-context".into(),
            repository,
            description,
            requests: Arc::clone(&requests),
            refuse_compacting: false,
            failure: None,
            late_compacting: 0.into(),
        },
        "machine",
    );
    (preflighter, requests)
}

fn context_modules(claimants: &[&str]) -> Vec<Value> {
    let mut modules = vec![
        json!({"module_id":TEST_BENCHMARKED_RUNNER, "capabilities":{"provides":["compaction-runner/v1"]}}),
        json!({"module_id":"broca", "capabilities":{"provides":["compaction-runner/v1"]}}),
        json!({
            "module_id": "aft", "capabilities": {"provides": ["tool-provider/v1"]}
        }),
    ];
    modules.extend(claimants.iter().map(|module| {
        json!({
            "module_id": module,
            "capabilities": {"provides": ["tool-provider/v1", "compaction-provider/v2"]}
        })
    }));
    modules
}

async fn compose_context_catalog(
    preflighter: &Preflighter<MagicContextPort>,
    modules: &[Value],
    kind: SessionKind,
    head_compaction: Option<HeadCompaction<'_>>,
) -> PlanSpec {
    crate::fetch_plan::production::compose_session_with_worker_params(
        "broca",
        preflighter,
        modules,
        Path::new("/project"),
        kind,
        if kind == SessionKind::Head {
            head_persona_item(&opus())
        } else {
            worker_role_item("mason")
        },
        RunnerCapabilities {
            declares_compaction: true,
            declares_delivery_order: true,
            ..Default::default()
        },
        false,
        None,
        true,
        head_compaction,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn replacement_context_provider_gets_items_compaction_and_verified_reminders() {
    let (preflighter, _) = replacement_context_preflighter();
    let modules = context_modules(&["replacement-context"]);
    for (kind, gate, compacting) in [
        (SessionKind::Head, None, false),
        (SessionKind::Worker, None, true),
        // A benchmark for Magic Context must not authorize another provider.
        (SessionKind::Head, Some(test_only_gate()), false),
        (
            SessionKind::Head,
            Some(HeadCompaction {
                runner_module: TEST_BENCHMARKED_RUNNER,
                benchmarked: &[(TEST_BENCHMARKED_RUNNER, "replacement-context")],
            }),
            true,
        ),
    ] {
        let spec = compose_context_catalog(&preflighter, &modules, kind, gate).await;
        let tool = spec
            .tool_items
            .iter()
            .find(|item| item.item.provider == "replacement-context")
            .expect("the capability-selected provider gets its tool item");
        let params = if compacting {
            json!({"compacting": true})
        } else {
            json!({})
        };
        assert_eq!(tool.item.preset.as_deref(), Some(kind.role_preset()));
        assert_eq!(tool.item.params, *params.as_object().unwrap());
        let expected_tools = if compacting && kind == SessionKind::Worker {
            COMPACTING_WORKER_TOOLS
        } else if compacting {
            COMPACTING_TOOLS
        } else {
            PLAIN_TOOLS
        };
        assert_eq!(
            tool.tools
                .iter()
                .map(|tool| tool.name.as_str())
                .collect::<Vec<_>>(),
            expected_tools
        );
        assert!(spec.system_text_items.iter().any(|item| item == &tool.item));
        assert_eq!(
            spec.compaction_item
                .as_ref()
                .map(|item| item.provider.as_str()),
            compacting.then_some("replacement-context")
        );
        let sender = spec
            .senders
            .iter()
            .find(|sender| sender.module == "replacement-context")
            .unwrap();
        assert_eq!(sender.templates.len(), 77);
        assert!(!sender.idle_start);
        assert_eq!(
            spec.provider_observations["replacement-context"],
            crate::fetch_plan::provider::ProviderObservation::Available
        );
        let built = build_plan(&spec).unwrap();
        assert!(!built.value.to_string().contains("magic-context"));
    }
}

/// Only the capability-selected app server receives app grants.
#[tokio::test]
async fn the_app_server_declarer_gets_the_app_senders_grants() {
    let (preflighter, _) = replacement_context_preflighter();
    let mut modules = context_modules(&["replacement-context"]);
    let without = compose_context_catalog(&preflighter, &modules, SessionKind::Head, None).await;
    assert!(without
        .senders
        .iter()
        .all(|sender| sender.module != "occipital"));
    modules.push(json!({
        "module_id": "occipital",
        "capabilities": {"provides": ["tool-provider/v1", "app-server/v1"]}
    }));
    for kind in [SessionKind::Head, SessionKind::Worker] {
        let spec = compose_context_catalog(&preflighter, &modules, kind, None).await;
        let names: Vec<_> = spec.senders.iter().map(|s| s.module.as_str()).collect();
        assert_eq!(names, ["occipital", "replacement-context"], "{kind:?}");
        let occipital = &spec.senders[0];
        assert_eq!(occipital.idle_start, kind == SessionKind::Head);
        assert_eq!(occipital.interrupt, kind == SessionKind::Head);
    }
    modules.push(json!({
        "module_id": "second-app-server",
        "capabilities": {"provides": ["app-server/v1"]}
    }));
    let two = compose_context_catalog(&preflighter, &modules, SessionKind::Head, None).await;
    assert!(two
        .senders
        .iter()
        .all(|sender| sender.module != "occipital" && sender.module != "second-app-server"));
}

/// A runner that declares `app_readers` gets a `readers` list naming the
/// `app-server/v1` declarer and the context provider; one that
/// doesn't gets no list, so its own read admission stands.
#[tokio::test]
async fn antigravity_app_readers_captured_description_drives_head_and_worker_plans() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(
        "../../test-vectors/thalamus-reader-checks/antigravity-app-readers-v1/role-describe.json",
    );
    let description: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let (preflighter, _) = replacement_context_preflighter();
    let mut modules = context_modules(&["replacement-context"]);
    modules.push(json!({"module_id": "occipital", "capabilities": {"provides": ["tool-provider/v1", "app-server/v1"]}}));
    for declared in [true, false] {
        let mut describe = description.clone();
        if !declared {
            describe["capabilities"]
                .as_array_mut()
                .unwrap()
                .retain(|v| v != "app_readers");
        }
        let caps = crate::runner_head_runtime::runner_capabilities(&describe);
        assert_eq!(caps.declares_app_readers, declared);
        for kind in [SessionKind::Head, SessionKind::Worker] {
            let spec = crate::fetch_plan::production::compose_session_with_worker_params(
                "thalamus-harness",
                &preflighter,
                &modules,
                Path::new("/project"),
                kind,
                if kind == SessionKind::Head {
                    head_persona_item(&opus())
                } else {
                    worker_role_item("mason")
                },
                caps.clone(),
                false,
                None,
                true,
                None,
            )
            .await
            .unwrap();
            let plan = build_plan(&spec).unwrap().value;
            if declared {
                assert!(
                    plan["readers"]
                        .as_array()
                        .unwrap()
                        .contains(&json!("occipital")),
                    "{kind:?}: {plan}"
                );
            } else {
                assert!(plan.get("readers").is_none(), "{kind:?}: {plan}");
            }
        }
    }
}

#[tokio::test]
async fn app_readers_name_the_app_servers_and_the_context_provider_only_when_declared() {
    let (preflighter, _) = replacement_context_preflighter();
    let mut modules = context_modules(&["replacement-context"]);
    modules.push(json!({
        "module_id": "occipital",
        "capabilities": {"provides": ["tool-provider/v1", "app-server/v1"]}
    }));
    for (declared, kind) in [
        (true, SessionKind::Head),
        (true, SessionKind::Worker),
        (false, SessionKind::Head),
    ] {
        let spec = crate::fetch_plan::production::compose_session_with_worker_params(
            "broca",
            &preflighter,
            &modules,
            Path::new("/project"),
            kind,
            if kind == SessionKind::Head {
                head_persona_item(&opus())
            } else {
                worker_role_item("mason")
            },
            RunnerCapabilities {
                declares_compaction: true,
                declares_delivery_order: true,
                declares_app_readers: declared,
                ..Default::default()
            },
            false,
            None,
            true,
            None,
        )
        .await
        .unwrap();
        let built = build_plan(&spec).unwrap();
        if declared {
            assert_eq!(
                built.value["readers"],
                json!(["occipital", "replacement-context"]),
                "{kind:?}"
            );
        } else {
            assert!(spec.readers.is_empty());
            assert!(built.value.get("readers").is_none());
        }
    }
    // A list on a plan for a runner that never declared the group is refused.
    let mut spec = crate::fetch_plan::production::compose_session_with_worker_params(
        "broca",
        &preflighter,
        &modules,
        Path::new("/project"),
        SessionKind::Head,
        head_persona_item(&opus()),
        RunnerCapabilities {
            declares_delivery_order: true,
            ..Default::default()
        },
        false,
        None,
        true,
        None,
    )
    .await
    .unwrap();
    spec.readers.push("occipital".into());
    assert_eq!(
        build_plan(&spec).unwrap_err(),
        PlanError::Mode3Field("plan.readers")
    );
}

#[tokio::test]
async fn only_the_capability_selected_app_sender_is_person_and_only_with_call_yield() {
    let (preflighter, _) = replacement_context_preflighter();
    for app in [Some("occipital"), Some("renamed-app"), None] {
        let mut modules = context_modules(&["replacement-context"]);
        if let Some(app) = app {
            modules.push(json!({"module_id":app,"capabilities":{"provides":["app-server/v1"]}}));
        }
        for declared in [true, false] {
            let spec = crate::fetch_plan::production::compose_session_with_worker_params(
                "broca",
                &preflighter,
                &modules,
                Path::new("/project"),
                SessionKind::Head,
                head_persona_item(&opus()),
                RunnerCapabilities {
                    declares_delivery_order: true,
                    declares_call_yield: declared,
                    ..Default::default()
                },
                false,
                None,
                true,
                None,
            )
            .await
            .unwrap();
            let built = build_plan(&spec).unwrap();
            let senders = built.value["senders"].as_array().unwrap();
            for sender in senders {
                if declared && sender["module"].as_str() == app && app.is_some() {
                    assert_eq!(sender["person"], true);
                } else {
                    assert!(sender.get("person").is_none(), "{sender}");
                }
            }
            if !declared {
                let mut invalid = spec.clone();
                invalid.senders[0].person = true;
                assert_eq!(
                    build_plan(&invalid).unwrap_err(),
                    PlanError::Mode3Field("senders.person")
                );
            }
        }
    }
}

/// On a runner that declares `sender_succession`, the app server succeeds
/// thalamus-harness, so an app retry of a message first sent through Thalamus
/// matches it. A runner without the group gets no `succeeds`, and a plan that
/// carries one anyway is refused.
#[tokio::test]
async fn the_app_server_succeeds_thalamus_only_when_the_runner_declares_it() {
    let (preflighter, _) = replacement_context_preflighter();
    let mut modules = context_modules(&["replacement-context"]);
    modules.push(json!({
        "module_id": "occipital",
        "capabilities": {"provides": ["tool-provider/v1", "app-server/v1"]}
    }));
    for declared in [true, false] {
        let spec = crate::fetch_plan::production::compose_session_with_worker_params(
            "broca",
            &preflighter,
            &modules,
            Path::new("/project"),
            SessionKind::Head,
            head_persona_item(&opus()),
            RunnerCapabilities {
                declares_delivery_order: true,
                declares_sender_succession: declared,
                ..Default::default()
            },
            false,
            None,
            true,
            None,
        )
        .await
        .unwrap();
        let built = build_plan(&spec).unwrap();
        let senders = built.value["senders"].as_array().unwrap();
        let occipital = senders
            .iter()
            .find(|sender| sender["module"] == "occipital")
            .unwrap();
        assert!(senders
            .iter()
            .all(|sender| sender["module"] != "thalamus-harness"));
        if declared {
            assert_eq!(occipital["succeeds"], "thalamus-harness");
        } else {
            assert!(occipital.get("succeeds").is_none());
            let mut spec = spec.clone();
            for sender in &mut spec.senders {
                if sender.module == "occipital" {
                    sender.succeeds = Some("thalamus-harness".into());
                }
            }
            assert_eq!(
                build_plan(&spec).unwrap_err(),
                PlanError::Mode3Field("senders.succeeds")
            );
        }
    }
}

#[tokio::test]
async fn app_server_is_the_only_app_principal_on_every_harness() {
    let (preflighter, _) = replacement_context_preflighter();
    let mut modules = context_modules(&["replacement-context"]);
    modules.push(json!({
        "module_id": "occipital",
        "capabilities": {"provides": ["app-server/v1"]}
    }));
    // Occipital, not the session's hosting runner, sends and reads for the
    // apps, including Broca workers.
    for (kind, runner) in [
        (SessionKind::Head, "thalamus-harness"),
        (SessionKind::Worker, "broca"),
        (SessionKind::ReadOnlyWorker, "broca"),
        (SessionKind::Reader, "broca"),
    ] {
        let spec = crate::fetch_plan::production::compose_session_with_worker_params(
            runner,
            &preflighter,
            &modules,
            Path::new("/project"),
            kind,
            if kind == SessionKind::Head {
                head_persona_item(&opus())
            } else {
                worker_role_item("mason")
            },
            RunnerCapabilities {
                declares_delivery_order: true,
                declares_app_readers: true,
                declares_sender_succession: true,
                ..Default::default()
            },
            false,
            None,
            false,
            None,
        )
        .await
        .unwrap();
        let plan = build_plan(&spec).unwrap().value;
        let senders = plan["senders"].as_array().unwrap();
        let readers = plan["readers"].as_array().unwrap();
        for retired in ["thalamus-harness", "thalamus-pi", "broca"] {
            assert!(
                senders.iter().all(|sender| sender["module"] != retired),
                "{runner} {kind:?}"
            );
            assert!(
                readers.iter().all(|reader| reader != retired),
                "{runner} {kind:?}"
            );
        }
        let app = senders
            .iter()
            .find(|sender| sender["module"] == "occipital")
            .unwrap();
        assert_eq!(
            app["idle_start"].as_bool().unwrap_or(false),
            kind == SessionKind::Head
        );
        assert_eq!(
            app["interrupt"].as_bool().unwrap_or(false),
            kind == SessionKind::Head
        );
        assert_eq!(app["succeeds"], "thalamus-harness");
        assert!(readers.iter().any(|reader| reader == "occipital"));
    }
}

fn assert_no_context(spec: &PlanSpec) {
    assert!(spec
        .tool_items
        .iter()
        .all(|item| !item.item.provider.contains("context")));
    assert!(spec
        .system_text_items
        .iter()
        .all(|item| !item.provider.contains("context")));
    assert!(spec.compaction_item.is_none());
    assert!(spec
        .senders
        .iter()
        .all(|sender| !sender.module.contains("context")));
}

#[tokio::test]
async fn conflicting_context_providers_are_omitted_and_log_once_per_composition_key() {
    let (preflighter, requests) = replacement_context_preflighter();
    let mut modules = context_modules(&["replacement-context", "other-context"]);
    let key = preflighter.key("broca", Path::new("/project"), "head", &Map::new());
    let mut logs = Vec::new();
    for _ in 0..2 {
        assert!(crate::fetch_plan::context_provider::select(
            &modules,
            &preflighter.cache,
            key.clone(),
            |message| logs.push(message.to_owned())
        )
        .is_none());
        modules.reverse();
    }
    assert_eq!(
        logs.len(),
        1,
        "catalog ordering must not create a new conflict log"
    );
    assert!(logs[0].contains("replacement-context") && logs[0].contains("other-context"));
    let mut other_key = key;
    other_key.preset = "worker".into();
    assert!(crate::fetch_plan::context_provider::select(
        &modules,
        &preflighter.cache,
        other_key,
        |message| logs.push(message.to_owned())
    )
    .is_none());
    assert_eq!(
        logs.len(),
        2,
        "a different composition key gets its own diagnostic"
    );
    for kind in [SessionKind::Head, SessionKind::Worker] {
        let spec = compose_context_catalog(&preflighter, &modules, kind, None).await;
        assert_no_context(&spec);
        for module in ["replacement-context", "other-context"] {
            assert!(matches!(&spec.provider_observations[module],
                crate::fetch_plan::provider::ProviderObservation::Unavailable { stage: "composition", error }
                    if error == "rule=multiple_compaction_providers"));
        }
    }
    assert!(requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn no_compaction_claim_means_no_context_items_even_for_the_legacy_module_id() {
    let (preflighter, requests) = magic_context_preflighter(true, false);
    let mut modules = context_modules(&[]);
    modules.push(json!({"module_id": MAGIC_CONTEXT_PROVIDER, "capabilities": {"provides": ["tool-provider/v1"]}}));
    for kind in [SessionKind::Head, SessionKind::Worker, SessionKind::Reader] {
        assert_no_context(&compose_context_catalog(&preflighter, &modules, kind, None).await);
    }
    assert!(!requests
        .lock()
        .unwrap()
        .iter()
        .any(|request| request["params"]["compacting"] == true));
}

#[tokio::test]
async fn mode3_provider_catalog_requires_v2_and_logs_v1_omission() {
    for (role, expected) in [
        ("compaction-provider/v2", true),
        ("compaction-provider/v1", false),
    ] {
        let (preflighter, _) = replacement_context_preflighter();
        let mut modules = context_modules(&["replacement-context"]);
        let provider = modules
            .iter_mut()
            .find(|m| m["module_id"] == "replacement-context")
            .unwrap();
        provider["capabilities"]["provides"] = json!(["tool-provider/v1", role]);
        let mut logs = Vec::new();
        let selected = crate::fetch_plan::context_provider::select(
            &modules,
            &preflighter.cache,
            preflighter.key("broca", Path::new("/project"), "worker", &Map::new()),
            |line| logs.push(line.to_string()),
        );
        assert_eq!(selected, expected.then_some("replacement-context"));
        assert_eq!(logs.is_empty(), expected);
        if !expected {
            assert!(
                logs[0].contains("compaction-provider/v1")
                    && logs[0].contains("compaction-provider/v2")
            );
        }
        let spec = compose_context_catalog(&preflighter, &modules, SessionKind::Worker, None).await;
        let plan = build_plan(&spec).unwrap();
        assert_eq!(plan.value.get("compaction_item").is_some(), expected);
        if expected {
            assert_eq!(plan.value["compaction_item"]["preset"], "worker");
            assert_eq!(
                plan.value["senders"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|s| s["module"] == "replacement-context")
                    .count(),
                1
            );
        }
    }
}

#[test]
fn mode3_unlisted_compaction_preset_omits_the_whole_item() {
    let mut spec = PlanSpec {
        compaction_item: Some(PlanItem::new("provider", "worker", json!({"setting":true}))),
        runner_capabilities: RunnerCapabilities {
            declares_compaction: true,
            ..Default::default()
        },
        ..Default::default()
    };
    spec.retain_provider_presets("provider", &["head".into()]);
    assert!(spec.compaction_item.is_none());
    let plan = build_plan(&spec).unwrap();
    assert!(plan.value.get("compaction_item").is_none());
    assert!(plan.value["composition"].get("compaction").is_none());
    cortexkit_role_llm_runner::compaction::check_plan(plan.value.as_object().unwrap()).unwrap();
    spec.compaction_item = Some(PlanItem::new("provider", "worker", json!({})));
    spec.retain_provider_presets("provider", &["worker".into()]);
    let plan = build_plan(&spec).unwrap();
    assert_eq!(plan.value["compaction_item"]["preset"], "worker");
    cortexkit_role_llm_runner::compaction::check_plan(plan.value.as_object().unwrap()).unwrap();
}

#[tokio::test]
async fn mode3_compacting_preflight_flags_match_the_final_compaction_item() {
    for kind in [SessionKind::Head, SessionKind::Worker, SessionKind::Reader] {
        for enabled in [false, true] {
            for runner in [false, true] {
                for provider in [false, true] {
                    let (preflighter, requests) = magic_context_preflighter(provider, false);
                    let spec = compose_with_head_policy(
                        &preflighter,
                        kind,
                        runner,
                        enabled,
                        (kind == SessionKind::Head && enabled).then(test_only_gate),
                        "mason",
                    )
                    .await;
                    let plan = build_plan(&spec).unwrap().value;
                    let compacting = plan["compaction_item"]["provider"] == MAGIC_CONTEXT_PROVIDER;
                    let requests = requests.lock().unwrap();
                    for request in requests.iter().filter(|r| r.get("preset").is_some()) {
                        assert_eq!(
                            request["params"]["compacting"] == true,
                            compacting,
                            "{kind:?}: {request}"
                        );
                    }
                    for list in ["tool_items", "system_text_items"] {
                        for item in plan[list]
                            .as_array()
                            .unwrap()
                            .iter()
                            .filter(|item| item["provider"] == MAGIC_CONTEXT_PROVIDER)
                        {
                            assert_eq!(
                                item["params"]["compacting"] == true,
                                compacting,
                                "{kind:?}: {item}"
                            );
                            if let Some(params) =
                                item.get("system_text").and_then(|text| text.get("params"))
                            {
                                assert_eq!(params["compacting"] == true, compacting);
                            }
                        }
                    }
                }
            }
        }
    }
}
