use super::*;
use crate::effect_dispatch::EffectExecutor;
use crate::fetch_plan::plan::{build_plan, PlanItem, ToolItem};
use prefrontal_core::effects::DispatchOutcome;
use prefrontal_core::manager::store::ManagerTaskStore;
use std::sync::Mutex;

#[tokio::test]
async fn worker_catalog_tracks_the_routed_model_on_launch_and_refresh() {
    use crate::fetch_plan::preflight::{ManifestCache, Preflighter};
    use crate::fetch_plan::production::SubcPreflightPort;

    let root = prefrontal_test_support::ScratchDir::new("worker-catalog-project");
    let mut port = SubcPreflightPort::new("unused");
    let calls = Arc::new(Mutex::new(Vec::new()));
    let captured = calls.clone();
    port.test_scoped_call = Some(Box::new(move |_, _, method, request| {
        if method == "role.describe" {
            return json!({
                "implementation_version":"test",
                "majors":[{"version":"tool-provider/v1", "stability":"alpha", "ops":["role.describe", "tool.catalog"]}],
                "capabilities":["tool-catalog-model/v1"]
            });
        }
        captured.lock().unwrap().push(request.clone());
        let mut tools = vec![json!({"name":"read", "capabilities":["code.read/v1"]})];
        if request["preset"] == "worker" {
            tools.push(json!({"name":"bash", "capabilities":["shell.exec/v1"]}));
            let edits: &[&str] = match request["params"]["model"]["model"].as_str() {
                Some("gpt-5.5") => &["patch"],
                Some("claude-opus-5") => &["edit", "write"],
                _ => &["edit", "write", "patch"],
            };
            tools.extend(
                edits
                    .iter()
                    .map(|name| json!({"name":name, "capabilities":["code.edit/v1"]})),
            );
        }
        crate::fetch_plan::synthetic_role_catalog(json!({"tools":tools}), request)
    }));
    let modules = [
        json!({"module_id":"aft", "capabilities":{"provides":["tool-provider/v1"]}}),
        serde_json::from_str(include_str!(
            "../../../../../test-vectors/core-forwarding-catalog-v1/cerebellum-catalog-entry.json"
        ))
        .unwrap(),
    ];
    let cache = Arc::new(ManifestCache::new());
    let port = Arc::new(port);
    for (refresh, kind, provider, id, expected) in [
        (
            false,
            SessionKind::Worker,
            "anthropic",
            "claude-opus-5",
            &[
                "ask", "bash", "edit", "knowhow", "notify", "read", "sidekick", "write",
            ][..],
        ),
        (
            true,
            SessionKind::Worker,
            "openai",
            "gpt-5.5",
            &[
                "ask", "bash", "knowhow", "notify", "patch", "read", "sidekick",
            ][..],
        ),
        (
            false,
            SessionKind::Reader,
            "openai",
            "gpt-5.5",
            &["git_history", "read", "read_json"][..],
        ),
        (
            true,
            SessionKind::ReadOnlyWorker,
            "anthropic",
            "claude-opus-5",
            &["ask", "knowhow", "notify", "read", "sidekick"][..],
        ),
    ] {
        calls.lock().unwrap().clear();
        let routed = json!({"provider":provider, "model":id, "variant":"max"}).to_string();
        let model = crate::fetch_plan::system_text_facts::worker_model(Some(&routed), &Value::Null)
            .unwrap();
        let mut params = kind.aft_params();
        if kind == SessionKind::Worker {
            params["host"] = json!("broca");
            params["scope"] = json!("readwrite");
            params["tool_descs"] = json!("concise");
            params["remote_exec"] = json!({"enabled":true, "default_demand":"linux"});
            params["siblings"] = json!([
                "/Users/example/projects/commons",
                "/Users/example/projects/claustrum"
            ]);
        }
        let spec = compose_worker_spec(
            "broca",
            Preflighter::new(cache.clone(), port.clone(), "machine"),
            &modules,
            root.path(),
            kind,
            if kind == SessionKind::Worker {
                "mason"
            } else {
                "reader"
            },
            Some(&model),
            RunnerCapabilities::default(),
            refresh,
            params,
            false,
            crate::fetch_plan::production::launch_preflight_deadline(),
        )
        .await
        .unwrap();
        let plan = build_plan(&spec).unwrap();
        let aft = plan.value["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["provider"] == "aft")
            .unwrap();
        assert_eq!(
            aft["params"]["model"],
            json!({"provider":provider, "model":id})
        );
        assert!(calls
            .lock()
            .unwrap()
            .contains(&json!({"preset":aft["preset"], "params":aft["params"]})));
        let mut names = plan.tool_names.clone();
        names.sort();
        eprintln!("{kind:?} {id}: {names:?}");
        assert_eq!(names, expected);
        if kind == SessionKind::Worker && !refresh {
            if let Some(path) = std::env::var_os("PREFRONTAL_WORKER_PLAN_SAMPLE") {
                std::fs::write(path, serde_json::to_vec_pretty(&plan.value).unwrap()).unwrap();
            }
        }
    }
}

const TASK: &str = "bg_scope_refusal";
const SESSION: &str = "refresh-worker";

struct Catalog {
    answer: Mutex<Value>,
    compaction: Mutex<Option<&'static str>>,
    /// Whether the plan also offers the codemode tool, which needs a grant.
    codemode: std::sync::atomic::AtomicBool,
    logs: Mutex<Vec<String>>,
    compositions: std::sync::atomic::AtomicUsize,
    scopes: Mutex<Vec<Option<subc_client_rs::ScopeSelector>>>,
}

impl Catalog {
    fn plan(&self) -> FetchPlan {
        let manifest = crate::fetch_plan::preflight::manifest_from_answer(
            "provider",
            &self.answer.lock().unwrap(),
        )
        .unwrap();
        let mut spec = PlanSpec::default();
        if let Some(provider) = *self.compaction.lock().unwrap() {
            spec.runner_capabilities.declares_compaction = true;
            spec.compaction_item = Some(PlanItem::new(provider, "worker", json!({})));
        }
        if let Some(fingerprint) = manifest.fingerprint() {
            spec.provider_fingerprints
                .insert("provider".into(), fingerprint);
        }
        spec.tool_items.push(ToolItem {
            item: PlanItem::new("provider", "worker", json!({})),
            tools: manifest.tools,
        });
        if self.codemode.load(std::sync::atomic::Ordering::SeqCst) {
            let capability = crate::persona::tool_gate::CODEMODE_CAPABILITY;
            let manifest = crate::fetch_plan::preflight::manifest_from_answer(
                "basal",
                &json!({"generation":"one", "catalog_digest":"digest-basal", "tools":[{
                    "name":"codemode", "description":"fixture", "capabilities":[capability],
                    "schema":{"type":"object"},
                }]}),
            )
            .unwrap();
            spec.tool_items.push(ToolItem {
                item: PlanItem::new("basal", "worker", json!({})),
                tools: manifest.tools,
            });
        }
        build_plan(&spec).unwrap()
    }
}

#[async_trait::async_trait]
impl WorkerPlanComposer for Catalog {
    async fn compose(
        &self,
        _: &ManagerTaskRecord,
        _: &Path,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<FetchPlan, String> {
        self.scopes.lock().unwrap().push(scope.cloned());
        self.compositions
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(self.plan())
    }

    fn log(&self, line: &str) {
        self.logs.lock().unwrap().push(line.to_owned());
    }
}

fn catalog(version: &str, extra_tool: bool) -> Value {
    let mut tools = vec![json!({
        "name":"sidekick", "description":"fixture", "capabilities":[],
        "schema":{"type":"object","properties":{(version):{"type":"string"}}},
    })];
    if extra_tool {
        tools.push(json!({"name":"read", "description":"fixture", "capabilities":[], "schema":{"type":"object"}}));
    }
    json!({"generation":version, "catalog_digest":format!("digest-{version}"), "tools":tools})
}

/// A stand-in for Broca's session-change behaviour (0.3.296). Only the first
/// admission's send reply carries a baseline. A refresh applies at the next
/// run's start without a prefix rebuild, so `session.baseline` keeps the
/// admitted plan at its top level and names the applied refresh under
/// `effective`.
struct Runner {
    calls: Mutex<Vec<Value>>,
    admitted_plan: Mutex<Value>,
    /// The accepted refresh: generation, plan, and whether a run applied it.
    refresh: Mutex<Option<(Value, Value, bool)>>,
    session_change: bool,
    cache_groups: Mutex<Vec<&'static str>>,
    tool_versions: std::sync::atomic::AtomicBool,
    refusal: Option<&'static str>,
    active: std::sync::atomic::AtomicBool,
    /// False for a Broca older than 0.3.296, whose baseline has no `effective`.
    reports_effective: std::sync::atomic::AtomicBool,
    /// How many of the next `session.baseline` reads fail.
    baseline_failures: std::sync::atomic::AtomicUsize,
    /// Whether a planless send's reply carries the baseline too.
    baseline_in_reply: std::sync::atomic::AtomicBool,
    /// Reports this digest for the applied refresh instead of the plan's own.
    applied_digest: Mutex<Option<&'static str>>,
}

impl Runner {
    fn baseline(&self) -> Value {
        let mut baseline = json!({
            "composition_digest":self.admitted_plan.lock().unwrap()["composition_digest"]
        });
        if let (true, Some((generation, plan, true))) = (
            self.reports_effective
                .load(std::sync::atomic::Ordering::SeqCst),
            self.refresh.lock().unwrap().as_ref(),
        ) {
            baseline["effective"] = json!({
                "generation": generation, "applied_by": "append",
                "composition_digest": plan["composition_digest"],
            });
            if let Some(digest) = *self.applied_digest.lock().unwrap() {
                baseline["effective"]["composition_digest"] = json!(digest);
            }
        }
        baseline
    }
}

impl RawCallTransport for Runner {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let call: Value = serde_json::from_slice(&body).unwrap();
            self.calls.lock().unwrap().push(call.clone());
            let result = match call["method"].as_str().unwrap() {
                "role.describe" => {
                    let mut description = crate::broca_session_change_fixtures::result(
                        crate::broca_session_change_fixtures::DESCRIBE,
                    );
                    if !self.session_change {
                        description["capabilities"]
                            .as_array_mut()
                            .unwrap()
                            .retain(|group| group != "session_change");
                    }
                    if self.tool_versions.load(std::sync::atomic::Ordering::SeqCst) {
                        description["capabilities"]
                            .as_array_mut()
                            .unwrap()
                            .push(json!("tool_versions"));
                    }
                    description["capabilities"].as_array_mut().unwrap().extend(
                        self.cache_groups
                            .lock()
                            .unwrap()
                            .iter()
                            .map(|name| json!(name)),
                    );
                    description
                }
                OP_RUN_STATUS => {
                    json!({"state":if self.active.load(std::sync::atomic::Ordering::SeqCst) {"active"} else {"idle"}, "run_id":"old-run"})
                }
                "session.refresh" => {
                    if call["params"]["plan"]["cache"]["keep_warm"] == "tool_waits"
                        && !self
                            .cache_groups
                            .lock()
                            .unwrap()
                            .contains(&"cache_tool_waits")
                    {
                        return Err(CallError::Module(
                            serde_json::from_value(json!({
                                "code":"invalid_params","message":"unsupported cache mode",
                                "detail":{"field":"plan.cache"}
                            }))
                            .unwrap(),
                        ));
                    }
                    if let Some(code) = self.refusal {
                        return Err(CallError::Module(subc_protocol::ErrorBody::new(
                            code,
                            "fixture refusal\nreason",
                        )));
                    }
                    let generation = &call["params"]["generation"];
                    *self.refresh.lock().unwrap() =
                        Some((generation.clone(), call["params"]["plan"].clone(), false));
                    json!({"accepted_generation":generation, "pending":{"generation":generation,"policy":"immediately"}, "run_in_progress":false, "applies_from_next_run":true})
                }
                OP_SESSION_SEND => {
                    let mut reply = json!({"state":"active", "run_id":format!("run-{}",call["params"]["send_id"].as_str().unwrap())});
                    if let Some(plan) = call["params"].get("plan") {
                        *self.admitted_plan.lock().unwrap() = plan.clone();
                        reply["baseline"] =
                            json!({"composition_digest": plan["composition_digest"]});
                    } else if let Some(refresh) = self.refresh.lock().unwrap().as_mut() {
                        refresh.2 = true;
                    }
                    if self
                        .baseline_in_reply
                        .load(std::sync::atomic::Ordering::SeqCst)
                    {
                        reply["baseline"] = self.baseline();
                    }
                    reply
                }
                "session.baseline" => {
                    let failures = &self.baseline_failures;
                    if failures.load(std::sync::atomic::Ordering::SeqCst) > 0 {
                        failures.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                        return Err(CallError::Module(subc_protocol::ErrorBody::new(
                            "store_error",
                            "fixture read failure",
                        )));
                    }
                    json!({"state":"ready", "baseline": self.baseline()})
                }
                other => panic!("unexpected request {other}"),
            };
            Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
        })
    }
}

struct Fixture {
    _scratch: prefrontal_core_store::ScratchDir,
    store: Arc<AlfonsoCoreStore>,
    executor: LlmRunnerEffectExecutor,
    catalog: Arc<Catalog>,
    runner: Arc<Runner>,
}

impl Fixture {
    async fn new(session_change: bool, refusal: Option<&'static str>) -> Self {
        Self::with_launch_plan(session_change, refusal, None, false).await
    }

    async fn with_launch_plan(
        session_change: bool,
        refusal: Option<&'static str>,
        compaction: Option<&'static str>,
        mason: bool,
    ) -> Self {
        let scratch = prefrontal_core_store::ScratchDir::new("worker-plan-refresh");
        let store = crate::test_support::runner::store_with_broca_task(&scratch, SESSION);
        let catalog = Arc::new(Catalog {
            answer: Mutex::new(catalog("request", false)),
            compaction: Mutex::new(compaction),
            codemode: Default::default(),
            logs: Default::default(),
            compositions: Default::default(),
            scopes: Default::default(),
        });
        let runner = Arc::new(Runner {
            calls: Default::default(),
            admitted_plan: Mutex::new(Value::Null),
            refresh: Mutex::new(None),
            session_change,
            cache_groups: Default::default(),
            tool_versions: Default::default(),
            refusal,
            active: Default::default(),
            reports_effective: std::sync::atomic::AtomicBool::new(true),
            baseline_failures: Default::default(),
            baseline_in_reply: Default::default(),
            applied_digest: Default::default(),
        });
        let consumer =
            crate::test_support::runner::consumer_with_raw_call_transport(runner.clone())
                .with_worker_store(store.clone());
        let mut executor = LlmRunnerEffectExecutor::new(
            Arc::new(consumer),
            store.clone(),
            scratch.path().to_owned(),
            Default::default(),
        );
        executor.worker_plan_composer = Some(catalog.clone());
        let plan = catalog.plan();
        let mut payload = json!({
            "target_session_id":SESSION, "prompt":"launch", "model":{"providerID":"openai","modelID":"gpt-5"},
            (SEND_PLAN_KEY):{"plan":plan.value,"identity":plan.identity,"composition_digest":plan.composition_digest,"provider_fingerprints":plan.provider_fingerprints},
            (SESSION_SEND_FRAME_KEY):true,
        });
        if mason {
            payload["work_class"] = json!(BROCA_MASON_WORKLOAD);
        }
        let (outcome, _) = executor
            .execute_effect("launch", "prompt_session", payload, None)
            .await
            .unwrap();
        assert!(
            matches!(outcome, DispatchOutcome::Result { .. }),
            "{outcome:?}"
        );
        assert_eq!(
            parse_run_state(&store.get_task(TASK).unwrap().unwrap()).plan_provider_fingerprints,
            catalog.plan().provider_fingerprints
        );
        runner.calls.lock().unwrap().clear();
        Self {
            _scratch: scratch,
            store,
            executor,
            catalog,
            runner,
        }
    }

    async fn revive(&self, id: &str, steer: bool) {
        let mut payload = json!({"target_session_id":SESSION,"prompt":"continue","model":{"providerID":"openai","modelID":"gpt-5"}});
        if steer {
            payload[send_delivery::SEND_DELIVERY_REQUEST_KEY] = json!("steer");
        }
        let (outcome, _) = self
            .executor
            .execute_effect(id, "prompt_session", payload, None)
            .await
            .unwrap();
        assert!(
            matches!(outcome, DispatchOutcome::Result { .. })
                || (steer && matches!(outcome, DispatchOutcome::WaitingOnRun { .. })),
            "{outcome:?}"
        );
    }

    fn state(&self) -> LlmRunnerRunState {
        parse_run_state(&self.store.get_task(TASK).unwrap().unwrap())
    }
}

#[tokio::test]
async fn worker_plan_refresh_keeps_the_admitted_compaction_provider() {
    for (admitted, proposed, refreshes) in [
        (None, None, true),
        (None, Some("magic-context"), false),
        (Some("magic-context"), Some("magic-context"), true),
        (Some("magic-context"), Some("other-context"), false),
        (Some("magic-context"), None, false),
    ] {
        let fixture = Fixture::with_launch_plan(true, None, admitted, true).await;
        *fixture.catalog.answer.lock().unwrap() = catalog("updated", true);
        *fixture.catalog.compaction.lock().unwrap() = proposed;
        fixture.revive("revive", false).await;

        let calls = fixture.runner.calls.lock().unwrap();
        let refresh = calls
            .iter()
            .find(|call| call["method"] == "session.refresh");
        assert_eq!(refresh.is_some(), refreshes, "{admitted:?} -> {proposed:?}");
        if let Some(refresh) = refresh {
            assert_eq!(compaction_provider(&refresh["params"]["plan"]), admitted);
        }
        assert!(calls.iter().any(|call| call["method"] == OP_SESSION_SEND));
        let state = fixture.state();
        assert_eq!(state.refreshed_plan.is_some(), refreshes);
        assert_eq!(
            recorded_worker_plan(&state).and_then(compaction_provider),
            admitted
        );
    }
}

async fn refetch_event(
    executor: &LlmRunnerEffectExecutor,
    expected: u64,
    current: u64,
) -> tool_refetch::Pass {
    // The fixtures use the same synthetic session ID, even in a parallel test run.
    static FIXTURE_CLAIM: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _fixture = FIXTURE_CLAIM.lock().await;
    let placement = executor.placement();
    let claim =
        RefetchClaim::acquire(&placement.module, &placement.harness, SESSION, "provider").unwrap();
    let pin = |major| format!("tp2:work:{}:{major}", "a".repeat(64));
    let change = cortexkit_role_llm_runner::live::ToolChanged::new(
        "provider",
        "work",
        pin(expected),
        pin(current),
    );
    executor
        .refetch_worker_tool_provider(
            TASK,
            SESSION,
            "provider",
            &placement,
            claim,
            RefetchTrigger::Event(&change),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn tool_changed_refetches_the_named_provider_on_a_running_worker() {
    for declared in [false, true] {
        let f = Fixture::new(true, None).await;
        f.runner
            .active
            .store(true, std::sync::atomic::Ordering::SeqCst);
        f.runner
            .tool_versions
            .store(declared, std::sync::atomic::Ordering::SeqCst);
        // Use a new connection so its capability snapshot comes from the
        // runner's declaration for this case, not from the launch.
        let executor = LlmRunnerEffectExecutor::new(
            Arc::new(
                crate::test_support::runner::consumer_with_raw_call_transport(f.runner.clone())
                    .with_worker_store(f.store.clone()),
            ),
            f.store.clone(),
            f._scratch.path().to_owned(),
            Default::default(),
        );
        assert_eq!(
            refetch_event(&executor, 2, 3).await,
            if declared {
                tool_refetch::Pass::Refreshed
            } else {
                tool_refetch::Pass::Skipped(tool_refetch::Skip::Unsupported)
            }
        );
        let calls = f.runner.calls.lock().unwrap();
        let refreshes: Vec<_> = calls
            .iter()
            .filter(|call| call["method"] == "session.refresh")
            .collect();
        assert_eq!(refreshes.len(), usize::from(declared));
        if declared {
            assert_eq!(
                refreshes[0]["params"],
                json!({
                    "plan": f.catalog.plan().value, "generation": 1,
                    "policy": "immediately", "refetch": ["provider"],
                })
            );
        }
        assert_eq!(f.state().plan_refresh_generation, u64::from(declared));
    }
}

#[tokio::test]
async fn broca_reader_check_worker_refetch() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/broca-reader-checks");
    for (folder, prefix) in [
        ("schema-tool-changed-v1", "schema-change"),
        ("schema-tool-changed-tp2-v1", "schema-change-tp2"),
    ] {
        let f = Fixture::new(true, None).await;
        f.runner
            .active
            .store(true, std::sync::atomic::Ordering::SeqCst);
        f.runner
            .tool_versions
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let executor = LlmRunnerEffectExecutor::new(
            Arc::new(
                crate::test_support::runner::consumer_with_raw_call_transport(f.runner.clone())
                    .with_worker_store(f.store.clone()),
            ),
            f.store.clone(),
            f._scratch.path().to_owned(),
            Default::default(),
        );
        let placement = executor.placement();
        for phase in ["live", "replay"] {
            for case in ["digest-a", "digest-b", "full-pin", "equal-digests"] {
                let file = format!("{folder}/{prefix}.{phase}.schema-{case}.frame.json");
                let bytes = std::fs::read(root.join(&file)).unwrap();
                let change =
                    crate::llm_runner_consumer::parse_subscription_event(SESSION, &bytes, true)
                        .unwrap_or_else(|e| panic!("{file}: {e}"))
                        .tool_changed
                        .expect("tool_changed missing");
                let claim = RefetchClaim::acquire(
                    &placement.module,
                    &placement.harness,
                    SESSION,
                    &change.provider,
                )
                .unwrap();
                let result = executor
                    .refetch_worker_tool_provider(
                        TASK,
                        SESSION,
                        &change.provider,
                        &placement,
                        claim,
                        RefetchTrigger::Event(&change),
                    )
                    .await
                    .unwrap_or_else(|e| panic!("{file}: {e:?}"));
                println!("{file}: decoded OK; worker={result:?}");
                assert_eq!(
                    result,
                    if case == "digest-b" {
                        tool_refetch::Pass::Skipped(tool_refetch::Skip::AlreadyCurrentPin)
                    } else {
                        tool_refetch::Pass::Refreshed
                    },
                    "{file}"
                );
            }
        }
    }
}

#[tokio::test]
async fn tool_changed_refetches_again_after_a_planless_worker_send() {
    let f = Fixture::new(true, None).await;
    f.runner
        .tool_versions
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let executor = LlmRunnerEffectExecutor::new(
        Arc::new(
            crate::test_support::runner::consumer_with_raw_call_transport(f.runner.clone())
                .with_worker_store(f.store.clone()),
        ),
        f.store.clone(),
        f._scratch.path().to_owned(),
        Default::default(),
    );
    assert_eq!(
        refetch_event(&executor, 2, 3).await,
        tool_refetch::Pass::Refreshed
    );
    f.revive("apply-tool-refetch", false).await;
    assert!(f.runner.refresh.lock().unwrap().as_ref().unwrap().2);
    let state = f.state();
    assert!(state.refreshed_plan.is_none());
    assert!(state.last_send.unwrap().request.get("plan").is_none());

    assert_eq!(
        refetch_event(&executor, 3, 2).await,
        tool_refetch::Pass::Refreshed
    );
    let calls = f.runner.calls.lock().unwrap();
    let refreshes: Vec<_> = calls
        .iter()
        .filter(|call| call["method"] == "session.refresh")
        .map(|call| &call["params"])
        .collect();
    assert_eq!(
        refreshes.len(),
        2,
        "the rollback must trigger a second refetch"
    );
    assert_eq!(
        refreshes[1],
        &json!({
            "plan": f.catalog.plan().value, "generation": 2,
            "policy": "immediately", "refetch": ["provider"],
        })
    );
}

#[test]
fn worker_refetch_skip_log_limits_repeats_per_session_and_reason() {
    let mut log = RefetchSkipLog::default();
    let now = Instant::now();
    assert!(log.admit("worker-a", "worker_plan_missing", now));
    assert!(!log.admit("worker-a", "worker_plan_missing", now));
    assert!(log.admit("worker-b", "worker_plan_missing", now));
    assert!(log.admit("worker-a", "refetch_in_flight", now));
    assert!(log.admit(
        "worker-a",
        "worker_plan_missing",
        now + REFETCH_SKIP_LOG_INTERVAL
    ));
    assert_eq!(log.0.len(), 1, "expired session/reason entries are removed");
}

#[tokio::test]
async fn worker_plan_refresh_forwards_the_callers_exact_scope_epoch() {
    let f = Fixture::new(true, None).await;
    *f.catalog.answer.lock().unwrap() = catalog("changed", true);
    let scope = subc_client_rs::ScopeSelector::new(
        subc_protocol::Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        "fedcba9876543210fedcba9876543210",
        Some(7),
    );
    let task = f.store.get_task(TASK).unwrap().unwrap();
    let mut state = f.state();
    f.executor
        .refresh_worker_plan_before_run(&task, f._scratch.path(), SESSION, Some(&scope), &mut state)
        .await;
    let scopes = f.catalog.scopes.lock().unwrap();
    assert_eq!(scopes.len(), 1);
    let forwarded = scopes[0]
        .as_ref()
        .expect("the composer must receive the caller scope");
    assert_eq!(forwarded.scope_ref, scope.scope_ref);
    assert_eq!(forwarded.scope_epoch, Some(7));
}

#[tokio::test]
async fn worker_tool_refetch_refits_tool_waits_after_a_runner_downgrade() {
    for (fresh_description, cache_policy) in [(true, false), (false, true)] {
        let f = Fixture::new(true, None).await;
        let mut task = f.store.get_task(TASK).unwrap().unwrap();
        task.agent = Some("mason".into());
        let mut state = f.state();
        let consumer = &f.executor.consumer;
        f.runner
            .tool_versions
            .store(true, std::sync::atomic::Ordering::SeqCst);
        *f.runner.cache_groups.lock().unwrap() = vec!["cache_policy", "cache_tool_waits"];
        consumer
            .role_description_fresh(consumer.connection_epoch())
            .await
            .unwrap();
        f.executor
            .refresh_worker_plan_before_run(&task, f._scratch.path(), SESSION, None, &mut state)
            .await;
        assert_eq!(
            state.refreshed_plan.as_ref().unwrap()["cache"]["keep_warm"],
            "tool_waits"
        );

        *f.runner.cache_groups.lock().unwrap() = if cache_policy {
            vec!["cache_policy"]
        } else {
            vec![]
        };
        if fresh_description {
            consumer
                .role_description_fresh(consumer.connection_epoch())
                .await
                .unwrap();
        }
        f.runner.calls.lock().unwrap().clear();
        assert_eq!(
            refetch_event(&f.executor, 2, 3).await,
            tool_refetch::Pass::Refreshed
        );

        let calls = f.runner.calls.lock().unwrap();
        let attempts: Vec<_> = calls
            .iter()
            .filter(|call| call["method"] == "session.refresh")
            .map(|call| &call["params"])
            .collect();
        assert_eq!(
            attempts.len(),
            if fresh_description { 1 } else { 2 },
            "{calls:?}"
        );
        let accepted = attempts.last().unwrap();
        let mut expected = state.refreshed_plan.clone().unwrap();
        if cache_policy {
            expected["cache"]["keep_warm"] = json!("auto");
        } else {
            expected.as_object_mut().unwrap().remove("cache");
        }
        assert_eq!(accepted["plan"], expected);
        assert_eq!(accepted["refetch"], json!(["provider"]));
        if !fresh_description {
            assert_eq!(attempts[0]["plan"]["cache"]["keep_warm"], "tool_waits");
            assert_eq!(attempts[0]["generation"], accepted["generation"]);
        }
    }
}

#[tokio::test]
async fn worker_plan_refresh_keeps_tool_wait_warming_until_the_runner_drops_it() {
    let f = Fixture::new(true, None).await;
    let mut task = f.store.get_task(TASK).unwrap().unwrap();
    task.agent = Some("mason".into());
    let mut state = f.state();
    let consumer = &f.executor.consumer;
    *f.runner.cache_groups.lock().unwrap() = vec!["cache_policy", "cache_tool_waits"];
    consumer
        .role_description_fresh(consumer.connection_epoch())
        .await
        .unwrap();
    f.executor
        .refresh_worker_plan_before_run(&task, f._scratch.path(), SESSION, None, &mut state)
        .await;
    assert_eq!(
        state.refreshed_plan.as_ref().unwrap()["cache"]["keep_warm"],
        "tool_waits"
    );

    *f.runner.cache_groups.lock().unwrap() = vec!["cache_policy"];
    *f.catalog.answer.lock().unwrap() = catalog("after-restart", true);
    f.executor
        .refresh_worker_plan_before_run(&task, f._scratch.path(), SESSION, None, &mut state)
        .await;
    assert_eq!(
        state.refreshed_plan.as_ref().unwrap()["cache"]["keep_warm"],
        "auto"
    );
    let calls = f.runner.calls.lock().unwrap();
    let refreshes: Vec<_> = calls
        .iter()
        .filter(|call| call["method"] == "session.refresh")
        .collect();
    assert_eq!(refreshes.len(), 3, "{calls:?}");
    assert_eq!(
        refreshes[1]["params"]["plan"]["cache"]["keep_warm"],
        "tool_waits"
    );
    assert_eq!(
        refreshes[1]["params"]["generation"],
        refreshes[2]["params"]["generation"]
    );
}

#[tokio::test]
async fn worker_plan_refresh_revived_catalog_change_precedes_send_and_records_acceptance() {
    let fixture = Fixture::new(true, None).await;
    let old = fixture.state().plan.unwrap().identity;
    *fixture.catalog.answer.lock().unwrap() = catalog("tasks", true);
    let new = fixture.catalog.plan();
    assert_ne!(old, new.identity);
    fixture.revive("revive", false).await;
    let state = fixture.state();
    assert_eq!(state.plan.as_ref().unwrap().identity, new.identity);
    assert_eq!(state.plan_provider_fingerprints, new.provider_fingerprints);
    assert_eq!(state.plan_refresh_generation, 1);
    assert!(crate::fetch_plan::admission::recorded_admitted_composition(&state).is_some());
    let calls = fixture.runner.calls.lock().unwrap();
    let refresh = calls
        .iter()
        .position(|call| call["method"] == "session.refresh")
        .unwrap();
    let send = calls
        .iter()
        .position(|call| call["method"] == OP_SESSION_SEND)
        .unwrap();
    assert!(refresh < send);
    assert_eq!(calls[refresh]["params"]["policy"], "immediately");
    assert_eq!(calls[refresh]["params"]["generation"], 1);
    assert_eq!(calls[refresh]["params"]["plan"], new.value);
    assert_eq!(
        crate::fetch_plan::plan::plan_identity(&calls[refresh]["params"]["plan"]).unwrap(),
        new.identity
    );
    assert!(fixture.catalog.logs.lock().unwrap().is_empty());
}

#[tokio::test]
async fn worker_plan_refresh_runner_without_effective_keeps_the_admitted_baseline() {
    let fixture = Fixture::new(true, None).await;
    fixture
        .runner
        .reports_effective
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let admitted = fixture.state().plan.unwrap().baseline;
    assert!(admitted.as_ref().is_some_and(Value::is_object));
    *fixture.catalog.answer.lock().unwrap() = catalog("tasks", true);
    fixture.revive("older-runner", false).await;
    let state = fixture.state();
    assert_eq!(state.plan_refresh_generation, 1);
    assert_eq!(state.plan.unwrap().baseline, admitted);
}

#[tokio::test]
async fn worker_plan_refresh_schema_only_change_refreshes_once_then_reuses_cache() {
    let fixture = Fixture::new(true, None).await;
    let old = fixture.state().plan.unwrap().identity;
    *fixture.catalog.answer.lock().unwrap() = catalog("tasks", false);
    assert_eq!(
        old,
        fixture.catalog.plan().identity,
        "schema-only changes do not change wire identity"
    );
    fixture.revive("schema-revive", false).await;
    assert_eq!(
        fixture.state().plan_provider_fingerprints,
        fixture.catalog.plan().provider_fingerprints
    );
    assert_eq!(fixture.state().plan_refresh_generation, 1);
    fixture.revive("unchanged-follow-up", false).await;
    let calls = fixture.runner.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|call| call["method"] == "session.refresh")
            .count(),
        1
    );
    assert_eq!(
        calls
            .iter()
            .filter(|call| call["method"] == OP_SESSION_SEND)
            .count(),
        2
    );
    assert!(fixture.catalog.logs.lock().unwrap().is_empty());
}

#[tokio::test]
async fn worker_plan_refresh_unchanged_catalog_sends_no_refresh() {
    let fixture = Fixture::new(true, None).await;
    fixture.revive("unchanged", false).await;
    let calls = fixture.runner.calls.lock().unwrap();
    assert!(!calls.iter().any(|call| call["method"] == "session.refresh"));
    assert_eq!(
        calls
            .iter()
            .filter(|call| call["method"] == OP_SESSION_SEND)
            .count(),
        1
    );
    assert_eq!(fixture.state().plan_refresh_generation, 0);
    assert!(fixture.catalog.logs.lock().unwrap().is_empty());
}

#[tokio::test]
async fn worker_plan_refresh_unadvertised_and_refused_log_once_and_still_send() {
    for (advertised, refusal, code) in [
        (false, None, "session_change_unadvertised"),
        (true, Some("run_in_progress"), "run_in_progress"),
        (true, Some("rung_unsupported"), "rung_unsupported"),
    ] {
        let fixture = Fixture::new(advertised, refusal).await;
        let old = fixture.state().plan.unwrap().identity;
        let old_fingerprints = fixture.state().plan_provider_fingerprints;
        *fixture.catalog.answer.lock().unwrap() = catalog("tasks", true);
        fixture.revive("fallback", false).await;
        assert_eq!(fixture.state().plan.unwrap().identity, old);
        assert_eq!(fixture.state().plan_provider_fingerprints, old_fingerprints);
        let calls = fixture.runner.calls.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .filter(|call| call["method"] == OP_SESSION_SEND)
                .count(),
            1
        );
        assert_eq!(
            calls
                .iter()
                .filter(|call| call["method"] == "session.refresh")
                .count(),
            usize::from(advertised)
        );
        let logs = fixture.catalog.logs.lock().unwrap();
        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0].lines().count(), 1);
        assert!(logs[0].contains(TASK), "{}", logs[0]);
        assert!(logs[0].contains(code), "{}", logs[0]);
        assert!(logs[0].contains("reason="), "{}", logs[0]);
    }
}

#[tokio::test]
async fn worker_plan_refresh_active_steer_does_not_compose_or_refresh() {
    let fixture = Fixture::new(true, None).await;
    *fixture.catalog.answer.lock().unwrap() = catalog("tasks", true);
    fixture
        .runner
        .active
        .store(true, std::sync::atomic::Ordering::SeqCst);
    fixture.revive("active-steer", true).await;
    assert_eq!(
        fixture
            .catalog
            .compositions
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    assert!(!fixture
        .runner
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|call| call["method"] == "session.refresh"));
}

#[tokio::test]
async fn worker_plan_refresh_idle_steer_and_inbox_answer_refresh_before_send() {
    for inbox in [false, true] {
        let fixture = Fixture::new(true, None).await;
        *fixture.catalog.answer.lock().unwrap() = catalog("tasks", true);
        if inbox {
            let request = fixture
                .executor
                .inbox_worker_request(TASK, SESSION, "answer", "answer")
                .unwrap();
            fixture.executor.inbox_send(TASK, &request).await.unwrap();
        } else {
            fixture.revive("idle-steer", true).await;
        }
        assert_eq!(
            fixture.state().plan.unwrap().identity,
            fixture.catalog.plan().identity
        );
        let calls = fixture.runner.calls.lock().unwrap();
        let refresh = calls
            .iter()
            .position(|call| call["method"] == "session.refresh")
            .unwrap();
        let send = calls
            .iter()
            .position(|call| call["method"] == OP_SESSION_SEND)
            .unwrap();
        assert!(refresh < send);
        assert_eq!(
            calls
                .iter()
                .filter(|call| call["method"] == "session.refresh")
                .count(),
            1
        );
    }
}

/// A worker whose codemode grant a further refresh withdraws just before an
/// inbox message wakes it, while `failures` reads of the proof fail.
async fn wake_with_withdrawn_grant(
    failures: usize,
    baseline_in_reply: bool,
    applied_digest: Option<&'static str>,
) -> Fixture {
    use std::sync::atomic::Ordering::SeqCst;
    let fixture = Fixture::new(true, None).await;
    fixture.catalog.codemode.store(true, SeqCst);
    fixture.revive("grant", false).await;
    assert_eq!(fixture.codemode_grants(), 1, "precondition");
    *fixture.catalog.answer.lock().unwrap() = catalog("tasks", true);
    fixture.runner.baseline_failures.store(failures, SeqCst);
    fixture
        .runner
        .baseline_in_reply
        .store(baseline_in_reply, SeqCst);
    *fixture.runner.applied_digest.lock().unwrap() = applied_digest;
    fixture.runner.calls.lock().unwrap().clear();
    let request = fixture
        .executor
        .inbox_worker_request(TASK, SESSION, "answer", "answer")
        .unwrap();
    fixture.executor.inbox_send(TASK, &request).await.unwrap();
    assert_eq!(fixture.state().plan_refresh_generation, 2);
    fixture
}

impl Fixture {
    fn codemode_grants(&self) -> usize {
        self.state().plan.unwrap().granted_capabilities.len()
    }

    fn calls_of(&self, method: &str) -> usize {
        let calls = self.runner.calls.lock().unwrap();
        calls.iter().filter(|call| call["method"] == method).count()
    }
}

/// Longer than all pauses between further reads of the proof together.
const ALL_REREADS: Duration = Duration::from_secs(120);

#[tokio::test(start_paused = true)]
async fn a_failed_proof_read_after_an_inbox_wake_is_repeated_without_another_message() {
    let fixture = wake_with_withdrawn_grant(1, false, None).await;
    assert_eq!(fixture.codemode_grants(), 0, "no grant without proof");
    tokio::time::sleep(ALL_REREADS).await;
    assert_eq!(fixture.codemode_grants(), 1);
    assert_eq!(fixture.calls_of("session.baseline"), 2);
    assert_eq!(fixture.calls_of(OP_SESSION_SEND), 1);
}

/// The runner and core are often updated together: the first read of the proof
/// fails, and the task that would read it again ends with core's process.
#[test]
fn a_missing_proof_is_read_again_when_core_follows_the_worker_after_a_restart() {
    let process = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap()
    };
    let first = process();
    let fixture = first.block_on(wake_with_withdrawn_grant(1, false, None));
    // Dropping the runtime stops the reads that the wake started.
    drop(first);
    assert_eq!(fixture.codemode_grants(), 0, "precondition");

    process().block_on(async {
        let consumer =
            crate::test_support::runner::consumer_with_raw_call_transport(fixture.runner.clone())
                .with_worker_store(fixture.store.clone());
        let restarted = LlmRunnerEffectExecutor::new(
            Arc::new(consumer),
            fixture.store.clone(),
            fixture._scratch.path().to_owned(),
            Default::default(),
        );
        // The second call finds the proof, so it reads nothing.
        for _ in 0..2 {
            restarted.resume_refresh_proof(SESSION).unwrap();
            tokio::time::sleep(ALL_REREADS).await;
            assert_eq!(fixture.codemode_grants(), 1);
            assert_eq!(fixture.calls_of("session.baseline"), 2);
        }
    });
    assert_eq!(
        fixture.calls_of(OP_SESSION_SEND),
        1,
        "no message was needed"
    );
}

#[tokio::test(start_paused = true)]
async fn a_proof_of_another_plan_never_gives_the_codemode_grant_back() {
    let fixture = wake_with_withdrawn_grant(1, false, Some("another-plan")).await;
    tokio::time::sleep(ALL_REREADS).await;
    assert_eq!(fixture.codemode_grants(), 0);
    assert_eq!(fixture.calls_of("session.baseline"), 2);
}

#[tokio::test(start_paused = true)]
async fn the_proof_reads_stop_when_the_runner_keeps_failing() {
    let fixture = wake_with_withdrawn_grant(usize::MAX, false, None).await;
    tokio::time::sleep(ALL_REREADS).await;
    assert_eq!(fixture.codemode_grants(), 0);
    assert_eq!(fixture.calls_of("session.baseline"), 5);
}

#[tokio::test]
async fn an_inbox_reply_that_proves_the_refresh_needs_no_further_read() {
    let fixture = wake_with_withdrawn_grant(usize::MAX, true, None).await;
    assert_eq!(fixture.codemode_grants(), 1);
    assert_eq!(fixture.calls_of("session.baseline"), 0);
}

#[test]
fn worker_plan_refresh_unknown_fingerprints_are_not_changes() {
    use crate::fetch_plan::provider::CatalogFingerprint;
    let old = BTreeMap::from([(
        "provider".into(),
        CatalogFingerprint {
            catalog_digest: "digest".into(),
            generation: Some(json!("one")),
        },
    )]);
    assert!(!fingerprints_changed(&old, &BTreeMap::new()));
    assert!(!fingerprints_changed(&BTreeMap::new(), &old));
    let mut next = old.clone();
    next.get_mut("provider").unwrap().generation = Some(json!("two"));
    assert!(fingerprints_changed(&old, &next));
    assert!(!fingerprints_changed(&old, &old));
}
