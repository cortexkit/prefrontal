use super::*;
use crate::fetch_plan::{
    plan::{
        build_plan, head_persona_item, worker_role_item, FetchPlan, PlanModel, RunnerCapabilities,
        SessionKind,
    },
    preflight::ManifestCache,
    production,
};
use cortexkit_role_tool_provider::{catalog::SystemTextAnswer, rich_ui::RichUiStamp};
use sha2::{Digest, Sha256};

const DIALECT: &str = "1.0+catalog-A";
const DIGEST: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const TEACHING: &str = "Use <card> for café ☕.\nKeep the catalog's bytes.\n";

fn setup(names: &[&str]) -> (Preflighter<Arc<Providers>>, Vec<Value>, Arc<Providers>) {
    let mut port = Providers::default();
    port.catalogs.insert(
        "repository".into(),
        json!({"tools": [
            {"name": "read", "capabilities": [REPOSITORY_READ]}
        ]}),
    );
    for name in names {
        let default_digest = format!("{:x}", Sha256::digest(b"[]"));
        port.catalogs.insert(
            (*name).into(),
            json!({"generation": default_digest, "catalog_digest": default_digest, "tools": []}),
        );
        // Occipital lists no presets; do not let the shared mock add role names.
        port.variantless.insert((*name).into());
        // Occipital 2ed853e2: crates/occipital-module/src/serve.rs:142-175
        // returns this teaching-only catalog shape; system_text.rs:63-73 uses
        // the text digest for both text digests and attaches the rich-UI stamp.
        let text_digest = cortexkit_role_tool_provider::catalog::system_text_digest(TEACHING);
        let text = SystemTextAnswer::new(&text_digest, &text_digest)
            .with_text(TEACHING)
            .with_tool_names(Vec::<String>::new())
            .with_rich_ui(RichUiStamp::new(DIALECT, DIGEST).unwrap());
        let catalog_digest = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&(Vec::<Value>::new(), &text)).unwrap())
        );
        port.texts.get_mut().unwrap().insert(
            (*name).into(),
            Ok(json!({
                "generation": catalog_digest,
                "catalog_digest": catalog_digest,
                "tools": [],
                "system_text": text,
            })),
        );
        // Occipital's role.describe constructor: serve.rs:73-83.
        port.role_replies.get_mut().unwrap().insert(
            (*name).into(),
            Ok(
                serde_json::to_value(cortexkit_role_tool_provider::describe::RoleDescribe::new(
                    vec![cortexkit_role_tool_provider::describe::Major {
                        version: cortexkit_role_tool_provider::PROVIDES.into(),
                        ops: cortexkit_role_tool_provider::REQUIRED_OPS
                            .iter()
                            .map(|op| (*op).into())
                            .collect(),
                        stability: "stable".into(),
                    }],
                    "test",
                ))
                .unwrap(),
            ),
        );
    }
    let mut modules: Vec<_> = port
        .catalogs
        .iter()
        .map(|(name, catalog)| {
            let mut module = module_fixture(name, catalog);
            module["nonce_verified"] = json!(true);
            module["ready"] = json!(true);
            if names.contains(&name.as_str()) {
                module["capabilities"]["provides"] = json!([
                    "tool-provider/v1",
                    cortexkit_role_tool_provider::SYSTEM_TEXT_DEFAULT
                ]);
            }
            module
        })
        .collect();
    modules.sort_by(|a, b| a["module_id"].as_str().cmp(&b["module_id"].as_str()));
    let port = Arc::new(port);
    (
        Preflighter::new(Arc::new(ManifestCache::new()), port.clone(), "machine"),
        modules,
        port,
    )
}

async fn compose(
    preflighter: &Preflighter<Arc<Providers>>,
    modules: &[Value],
    kind: SessionKind,
    stamped: bool,
) -> FetchPlan {
    let spec = production::compose_session(
        "broca",
        preflighter,
        modules,
        Path::new("/repo"),
        kind,
        match kind {
            SessionKind::Head => head_persona_item(&PlanModel {
                provider: "test-provider".into(),
                id: "test-model".into(),
                variant: None,
            }),
            SessionKind::Worker => worker_role_item("mason"),
            SessionKind::ReadOnlyWorker => worker_role_item("sidekick.explore"),
            SessionKind::Reader => worker_role_item("sidekick.reader"),
        },
        RunnerCapabilities {
            declares_rich_ui_stamp: stamped,
            declares_system_text_default: true,
            ..Default::default()
        },
        false,
    )
    .await
    .unwrap();
    build_plan(&spec).unwrap()
}

#[derive(Clone, Default)]
struct SystemTextLogs(Arc<std::sync::Mutex<Vec<String>>>);

impl tracing::field::Visit for SystemTextLogs {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        let message = format!("{value:?}");
        if field.name() == "message" && message.contains("plan_system_text_skipped") {
            self.0.lock().unwrap().push(message);
        }
    }
}

impl tracing::Subscriber for SystemTextLogs {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        event.record(&mut self.clone());
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

fn runner_head_setup() -> (Preflighter<Arc<Providers>>, Vec<Value>, Arc<Providers>) {
    let (preflighter, mut modules, port) = setup(&["occipital"]);
    drop(preflighter);
    let mut port = Arc::try_unwrap(port).ok().unwrap();
    let context = json!({"tools":[{"name":"ctx_search"}]});
    let mut context_module = module_fixture("magic-context", &context);
    context_module["capabilities"]["provides"] =
        json!(["tool-provider/v1", "compaction-provider/v2"]);
    modules.push(context_module);
    port.catalogs.insert("magic-context".into(), context);
    let port = Arc::new(port);
    (
        Preflighter::new(Arc::new(ManifestCache::new()), port.clone(), "machine"),
        modules,
        port,
    )
}

async fn runner_head_plan(
    preflighter: &Preflighter<Arc<Providers>>,
    modules: &[Value],
    runner_default: bool,
    refresh: bool,
) -> FetchPlan {
    let mut spec = production::compose_session_with_worker_params(
        "thalamus-harness",
        preflighter,
        modules,
        Path::new("/repo"),
        SessionKind::Head,
        head_persona_item(&PlanModel {
            provider: "test-provider".into(),
            id: "test-model".into(),
            variant: None,
        }),
        RunnerCapabilities {
            declares_rich_ui_stamp: true,
            declares_system_text_default: runner_default,
            ..Default::default()
        },
        refresh,
        None,
        false,
        Some(production::HeadCompaction {
            runner_module: "thalamus-harness",
            benchmarked: &[],
        }),
    )
    .await
    .unwrap();
    crate::runner_head_tools::use_runner_head_tools(
        &mut spec,
        modules,
        &crate::forwarding_provider::ServedTools::from_catalog_modules(modules),
        true,
    )
    .unwrap();
    build_plan(&spec).unwrap()
}

#[tokio::test]
async fn rich_ui_teaching_presetless_is_skipped_without_runner_default_and_logs_once() {
    let (preflighter, modules, port) = runner_head_setup();
    let logs = SystemTextLogs::default();
    let _guard = tracing::subscriber::set_default(logs.clone());
    for refresh in [false, true] {
        // Prepare, adopt and refresh create fresh approval caches for the same
        // runner, but warning deduplication belongs to the core process.
        let scoped = Preflighter::new(Arc::new(ManifestCache::new()), port.clone(), "machine")
            .with_diagnostics(Arc::clone(&preflighter.cache));
        let plan = runner_head_plan(&scoped, &modules, false, refresh).await;
        assert_eq!(
            plan.value["system_text_items"]
                .as_array()
                .unwrap()
                .iter()
                .map(|item| item["provider"].as_str().unwrap())
                .collect::<Vec<_>>(),
            [prefrontal_core::MODULE_ID, "repository", "magic-context"]
        );
        assert_eq!(
            plan.value["tool_items"]
                .as_array()
                .unwrap()
                .iter()
                .map(|item| item["provider"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["repository", "magic-context", prefrontal_core::MODULE_ID]
        );
        for tool in ["read", "ctx_search", "work"] {
            assert!(
                plan.tool_names.iter().any(|name| name == tool),
                "missing {tool}"
            );
        }
        preflighter.cache.invalidate_all();
    }
    assert!(port
        .requests
        .lock()
        .unwrap()
        .contains(&("occipital".into(), json!({"system_text":{}}))));
    let logs = logs.0.lock().unwrap();
    assert_eq!(logs.len(), 1, "{logs:?}");
    for expected in [
        "runner=thalamus-harness",
        "provider=occipital",
        "system_text_preset_required",
        "runner and a ready provider must both support preset-less system text",
        "provider must serve a named preset",
    ] {
        assert!(logs[0].contains(expected), "{logs:?}");
    }
}

#[tokio::test]
async fn rich_ui_teaching_presetless_is_included_with_runner_default() {
    let (preflighter, modules, _) = runner_head_setup();
    let logs = SystemTextLogs::default();
    let _guard = tracing::subscriber::set_default(logs.clone());
    let plan = runner_head_plan(&preflighter, &modules, true, false).await;
    assert!(plan.value["system_text_items"]
        .as_array()
        .unwrap()
        .contains(&json!({"provider":"occipital", "params":{}})));
    assert!(logs.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn rich_ui_teaching_without_a_preset_is_omitted_during_provider_restart() {
    let (preflighter, mut modules, _) = runner_head_setup();
    let provider = modules
        .iter_mut()
        .find(|module| module["module_id"] == "occipital")
        .unwrap();
    // The restarted process can answer tool.catalog before its full capabilities are visible.
    provider["capabilities"]["provides"] = json!(["tool-provider/v1"]);
    let plan = runner_head_plan(&preflighter, &modules, true, true).await;
    assert!(plan.value["system_text_items"]
        .as_array()
        .unwrap()
        .iter()
        .all(|item| item["provider"] != "occipital"));
}

#[tokio::test]
async fn rich_ui_teaching_reserved_occipital_preserves_exact_provider_bytes() {
    let kind = SessionKind::Head;
    let (preflighter, modules, port) = setup(&["occipital"]);
    let before = compose(&preflighter, &modules, kind, false).await;
    let plan = compose(&preflighter, &modules, kind, true).await;
    let texts = plan.value["system_text_items"].as_array().unwrap();
    assert_eq!(texts[0]["provider"], prefrontal_core::MODULE_ID);
    assert_eq!(
        texts.last().unwrap(),
        &json!({
            "provider": "occipital", "params": {}
        })
    );
    assert_eq!(
        texts.len(),
        before.value["system_text_items"].as_array().unwrap().len() + 1
    );
    assert_ne!(plan.identity, before.identity);
    assert_ne!(plan.composition_digest, before.composition_digest);
    assert_eq!(plan.value["tool_items"], before.value["tool_items"]);

    // The plan names a text fetch; the provider, not core, supplies its text
    // and stamp. Inspect the answer to that same request without rebuilding it.
    let manifest = preflighter
        .text_manifest("occipital", Path::new("/repo"), "", false)
        .await
        .unwrap();
    let text = manifest.system_text.unwrap();
    assert_eq!(text.text.unwrap().as_bytes(), TEACHING.as_bytes());
    assert_eq!(
        serde_json::to_value(text.rich_ui.unwrap()).unwrap(),
        json!({
            "dialect": DIALECT, "catalog_digest": DIGEST
        })
    );
    let requests = port.requests.lock().unwrap();
    assert!(requests.contains(&("occipital".into(), json!({"system_text": {}}))));
}

#[tokio::test]
async fn rich_ui_teaching_occipital_served_reply_is_added_to_head_plan() {
    let (preflighter, modules, port) = setup(&["occipital"]);
    let plan = compose(&preflighter, &modules, SessionKind::Head, true).await;
    let requests = port.requests.lock().unwrap();
    let wire_requests: Vec<_> = requests
        .iter()
        .filter(|(module, request)| module == "occipital" && request.get("system_text").is_some())
        .map(|(_, request)| json!({"name": "tool.catalog", "arguments": request}).to_string())
        .collect();
    assert!(
        plan.value["system_text_items"]
            .as_array()
            .unwrap()
            .contains(&json!({"provider": "occipital", "params": {}})),
        "Occipital's teaching-only reply must be retained; requests: {wire_requests:?}"
    );
    assert_eq!(
        wire_requests,
        [r#"{"arguments":{"system_text":{}},"name":"tool.catalog"}"#]
    );
}

#[derive(Default)]
struct RefreshRunner {
    sent: std::sync::Mutex<Vec<Value>>,
    text_provider: Option<Arc<Providers>>,
}

#[async_trait::async_trait]
impl crate::runner_head::RunnerHeadPort for RefreshRunner {
    fn declares_plan_notes(&self) -> bool {
        self.text_provider.is_some()
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, subc_protocol::ErrorBody> {
        assert_eq!(method, "session.refresh");
        let generation = params["generation"].clone();
        let policy = params["policy"].clone();
        self.sent.lock().unwrap().push(params);
        Ok(json!({"accepted_generation":generation,
            "pending":{"generation":generation, "policy":policy},
            "run_in_progress":false, "applies_from_next_run":false}))
    }

    async fn fetch_system_text(
        &self,
        item: &Value,
        _: &Value,
        _: bool,
    ) -> Result<Value, subc_protocol::ErrorBody> {
        if item["provider"] == "occipital" {
            return self.text_provider.as_ref().unwrap().texts.lock().unwrap()["occipital"]
                .clone()
                .map_err(|error| subc_protocol::ErrorBody::new(error.code(), error.to_string()));
        }
        let text = item.to_string();
        Ok(
            json!({"catalog_digest": format!("{:x}", Sha256::digest(text.as_bytes())),
            "system_text":{"text":text}}),
        )
    }
}

fn adopted_head(
    plan: &FetchPlan,
) -> (
    prefrontal_core_store::AlfonsoCoreStore,
    prefrontal_core_store::runner_head::RunnerHeadBinding,
) {
    let scratch = prefrontal_core_store::ScratchDir::new("rich-ui-head-refresh");
    let store =
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "rich-ui-head-refresh",
            scratch.path().join("core.sqlite").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch);
    assert!(
        store
            .runner_head_converter()
            .run_pending()
            .unwrap()
            .unwrap()
            .finalized
    );
    store
        .register_inbox_test_head("head", "opencode", "session")
        .unwrap();
    let binding = prefrontal_core_store::runner_head::RunnerHeadBinding {
        agent_id: "head".into(),
        runner_module: "thalamus-harness".into(),
        harness: "opencode".into(),
        native_session: "session".into(),
        project_root: "/repo".into(),
        model: json!({}),
        plan: plan.value.clone(),
        plan_identity: plan.identity.clone(),
        host_started_at_ms: Some(1),
        adopted_at_ms: Some(1),
    };
    store
        .record_typed_runner_head_plan_mode(&binding, false, 1)
        .unwrap();
    store
        .mark_runner_head_adopted("head", &plan.identity, 1)
        .unwrap();
    (store, binding)
}

fn occipital_text(plan: &Value) -> Option<&Value> {
    plan["system_text_items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["provider"] == "occipital")
}

fn occipital_text_timeout(port: &Providers) {
    port.texts.lock().unwrap().insert(
        "occipital".into(),
        Err(PreflightError::Timeout {
            module: "occipital".into(),
            stage: "tool.catalog",
            elapsed_ms: 1000,
        }),
    );
}

#[tokio::test]
async fn system_text_occipital_restart_does_not_send_a_head_refresh() {
    use crate::runner_head_refresh::{refresh_composed, RefreshAction};

    let (preflighter, modules, port) = runner_head_setup();
    let initial = runner_head_plan(&preflighter, &modules, true, false).await;
    assert!(occipital_text(&initial.value).is_some());
    let (store, binding) = adopted_head(&initial);
    occipital_text_timeout(&port);
    let candidate = runner_head_plan(&preflighter, &modules, true, true).await;
    let runner = RefreshRunner::default();
    let outcome = refresh_composed(&store, &binding, &runner, &candidate, None, false, 2)
        .await
        .unwrap();

    assert_eq!(outcome.action, RefreshAction::Unchanged);
    assert!(runner.sent.lock().unwrap().is_empty());
    let accepted = store.runner_head_binding("head").unwrap().unwrap();
    assert_eq!(accepted.plan_identity, initial.identity);
    assert_eq!(
        occipital_text(&accepted.plan),
        occipital_text(&initial.value)
    );
}

#[tokio::test]
async fn system_text_occipital_withdrawal_sends_a_head_refresh() {
    use crate::runner_head_refresh::{refresh_composed, RefreshAction};

    for withdrawal in ["empty provides", "missing capabilities", "text withdrawn"] {
        let (preflighter, mut modules, port) = runner_head_setup();
        let initial = runner_head_plan(&preflighter, &modules, true, false).await;
        assert!(occipital_text(&initial.value).is_some());
        let (store, binding) = adopted_head(&initial);
        match withdrawal {
            "empty provides" => {
                let module = modules
                    .iter_mut()
                    .find(|module| module["module_id"] == "occipital")
                    .unwrap();
                module["capabilities"]["provides"] = json!([]);
            }
            "missing capabilities" => {
                let module = modules
                    .iter_mut()
                    .find(|module| module["module_id"] == "occipital")
                    .unwrap();
                module.as_object_mut().unwrap().remove("capabilities");
            }
            "text withdrawn" => {
                port.texts
                    .lock()
                    .unwrap()
                    .insert("occipital".into(), Ok(json!({"tools":[]})));
            }
            _ => unreachable!(),
        }
        let candidate = runner_head_plan(&preflighter, &modules, true, true).await;
        assert!(matches!(
            candidate.provider_observations.get("occipital"),
            Some(ProviderObservation::Refused { .. })
        ));
        let runner = RefreshRunner::default();
        let outcome = refresh_composed(&store, &binding, &runner, &candidate, None, false, 2)
            .await
            .unwrap();
        assert_eq!(outcome.action, RefreshAction::Sent, "{withdrawal}");
        let sent = runner.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert!(occipital_text(&sent[0]["plan"]).is_none(), "{withdrawal}");
    }
}

#[tokio::test]
async fn system_text_occipital_restart_keeps_accepted_bytes_in_a_changed_head_plan() {
    use crate::runner_head_refresh::{refresh_composed, RefreshAction};

    let (preflighter, modules, port) = runner_head_setup();
    let initial = runner_head_plan(&preflighter, &modules, true, false).await;
    let (store, binding) = adopted_head(&initial);
    let runner = RefreshRunner {
        text_provider: Some(port.clone()),
        ..Default::default()
    };
    let first = refresh_composed(&store, &binding, &runner, &initial, None, false, 2)
        .await
        .unwrap();
    assert_eq!(first.action, RefreshAction::Unchanged);
    let snapshot = first.status["applied_system_text"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["item"]["provider"] == "occipital")
        .unwrap();
    assert_eq!(snapshot["text"], TEACHING);

    occipital_text_timeout(&port);
    let mut candidate = runner_head_plan(&preflighter, &modules, true, true).await;
    candidate.value["system_text_items"][0]["params"]["revision"] = json!(2);
    let expected_change = candidate.value["system_text_items"][0].clone();
    let outcome = refresh_composed(&store, &binding, &runner, &candidate, None, false, 3)
        .await
        .unwrap();

    assert_eq!(outcome.action, RefreshAction::Sent);
    let sent = runner.sent.lock().unwrap();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0]["plan"]["system_text_items"][0], expected_change);
    assert_eq!(
        occipital_text(&sent[0]["plan"]),
        occipital_text(&initial.value)
    );
    assert_eq!(
        sent[0]["plan"]["composition_digest"],
        initial.value["composition_digest"]
    );
    assert!(outcome.status["system_text"]
        .as_array()
        .unwrap()
        .contains(snapshot));
    let note = sent[0]["system_note"].as_str().unwrap();
    assert!(note.contains("revision"));
    assert!(!note.contains("<card>"));
}

#[tokio::test]
async fn system_text_occipital_catalog_restart_states_keep_accepted_plan_identity() {
    use crate::runner_head_refresh::{refresh_composed, RefreshAction};

    for state in [
        "absent",
        "unverified",
        "starting",
        "starting without claim",
        "unconfirmed",
    ] {
        let (preflighter, mut modules, port) = runner_head_setup();
        let available_modules = modules.clone();
        let initial = runner_head_plan(&preflighter, &modules, true, false).await;
        let (store, binding) = adopted_head(&initial);
        match state {
            "absent" => modules.retain(|module| module["module_id"] != "occipital"),
            "unverified" => {
                modules
                    .iter_mut()
                    .find(|module| module["module_id"] == "occipital")
                    .unwrap()["nonce_verified"] = json!(false);
            }
            "starting" | "starting without claim" => {
                let module = modules
                    .iter_mut()
                    .find(|module| module["module_id"] == "occipital")
                    .unwrap();
                module["ready"] = json!(false);
                if state == "starting without claim" {
                    module["capabilities"]["provides"] = json!([]);
                }
            }
            "unconfirmed" => {
                port.role_replies.lock().unwrap().insert(
                    "occipital".into(),
                    Ok(serde_json::to_value(
                        cortexkit_role_tool_provider::describe::RoleDescribe::new(vec![], "test"),
                    )
                    .unwrap()),
                );
                preflighter.cache.invalidate_module("occipital");
            }
            _ => unreachable!(),
        }
        let candidate = runner_head_plan(&preflighter, &modules, true, true).await;
        assert!(occipital_text(&candidate.value).is_none(), "{state}");
        let observation = candidate.provider_observations.get("occipital");
        if state == "absent" {
            assert_eq!(observation, Some(&ProviderObservation::Absent));
        } else {
            assert!(matches!(
                observation,
                Some(ProviderObservation::Unavailable { .. })
            ));
        }
        let runner = RefreshRunner::default();
        let outcome = refresh_composed(&store, &binding, &runner, &candidate, None, false, 2)
            .await
            .unwrap();

        assert_eq!(outcome.action, RefreshAction::Unchanged, "{state}");
        assert!(runner.sent.lock().unwrap().is_empty(), "{state}");
        let accepted = store.runner_head_binding("head").unwrap().unwrap();
        assert_eq!(accepted.plan_identity, initial.identity, "{state}");
        assert_eq!(accepted.plan, initial.value, "{state}");
        assert_eq!(
            occipital_text(&accepted.plan),
            occipital_text(&initial.value),
            "{state}"
        );

        if state == "absent" {
            let returned = runner_head_plan(&preflighter, &available_modules, true, true).await;
            assert_eq!(returned.value, initial.value);
            assert_eq!(returned.identity, initial.identity);
        }
    }
}

#[tokio::test]
async fn system_text_occipital_catalog_absence_expires_after_the_provider_grace() {
    use crate::runner_head_refresh::{refresh_composed, RefreshAction};

    let (preflighter, mut modules, _) = runner_head_setup();
    let initial = runner_head_plan(&preflighter, &modules, true, false).await;
    let (store, binding) = adopted_head(&initial);
    modules.retain(|module| module["module_id"] != "occipital");
    let candidate = runner_head_plan(&preflighter, &modules, true, true).await;
    let runner = RefreshRunner::default();
    let retained = refresh_composed(&store, &binding, &runner, &candidate, None, false, 2)
        .await
        .unwrap();
    assert_eq!(retained.action, RefreshAction::Unchanged);
    assert!(runner.sent.lock().unwrap().is_empty());

    let expired = refresh_composed(&store, &binding, &runner, &candidate, None, false, 120_002)
        .await
        .unwrap();
    assert_eq!(expired.action, RefreshAction::Sent);
    let sent = runner.sent.lock().unwrap();
    assert_eq!(sent.len(), 1);
    assert!(occipital_text(&sent[0]["plan"]).is_none());
}

#[tokio::test]
async fn rich_ui_teaching_provider_appearing_after_boot_is_discovered() {
    let (preflighter, modules, _) = setup(&["occipital"]);
    let before_placement: Vec<_> = modules
        .iter()
        .filter(|module| module["module_id"] != "occipital")
        .cloned()
        .collect();
    let before = compose(&preflighter, &before_placement, SessionKind::Head, true).await;
    assert!(before.value["system_text_items"]
        .as_array()
        .unwrap()
        .iter()
        .all(|item| item["provider"] != "occipital"));
    // Reuse the preflighter without refreshing or invalidating its manifest
    // cache on a provider spawn. An earlier catalog absence must not be cached.
    let after = compose(&preflighter, &modules, SessionKind::Head, true).await;
    assert!(after.value["system_text_items"]
        .as_array()
        .unwrap()
        .contains(&json!({"provider": "occipital", "params": {}})));
}

#[tokio::test]
async fn rich_ui_teaching_refusals_log_once_per_boot_and_do_not_prevent_recovery() {
    for reason in ["unconfirmed", "unready", "no rich_ui", "request error"] {
        let (preflighter, modules, port) = setup(&["occipital"]);
        let good_reply = port.texts.lock().unwrap()["occipital"].clone();
        let good_role = port.role_replies.lock().unwrap()["occipital"].clone();
        let refused = || PreflightError::Refused {
            module: "occipital".into(),
            code: "invalid_request".into(),
            message: "provider not ready".into(),
            temporary: None,
        };
        match reason {
            "unconfirmed" => {
                port.role_replies.lock().unwrap().insert(
                    "occipital".into(),
                    Ok(serde_json::to_value(
                        cortexkit_role_tool_provider::describe::RoleDescribe::new(vec![], "test"),
                    )
                    .unwrap()),
                );
            }
            "unready" => {
                port.role_replies
                    .lock()
                    .unwrap()
                    .insert("occipital".into(), Err(refused()));
            }
            "no rich_ui" => {
                let mut reply = good_reply.clone().unwrap();
                reply["system_text"]
                    .as_object_mut()
                    .unwrap()
                    .remove("rich_ui");
                port.texts
                    .lock()
                    .unwrap()
                    .insert("occipital".into(), Ok(reply));
            }
            "request error" => {
                port.texts
                    .lock()
                    .unwrap()
                    .insert("occipital".into(), Err(refused()));
            }
            _ => unreachable!(),
        }
        let next_head = Preflighter::new(Arc::new(ManifestCache::new()), port.clone(), "machine")
            .with_diagnostics(Arc::clone(&preflighter.cache));
        let mut logs = Vec::new();
        for head in [&preflighter, &next_head] {
            for refresh in [false, true] {
                assert!(discover_rich_ui_with_log(
                    head,
                    &modules,
                    Path::new("/repo"),
                    "head",
                    refresh,
                    &mut Default::default(),
                    &mut BTreeSet::new(),
                    |line| logs.push(line.to_owned()),
                )
                .await
                .is_none());
            }
        }
        assert_eq!(logs.len(), 1, "{reason}: {logs:?}");
        let expected = match reason {
            "unconfirmed" | "unready" => "discovery refused or unready",
            "no rich_ui" => "no system_text.rich_ui in the reply",
            _ => "request error",
        };
        assert!(logs[0].contains(expected), "{reason}: {logs:?}");
        port.texts
            .lock()
            .unwrap()
            .insert("occipital".into(), good_reply);
        port.role_replies
            .lock()
            .unwrap()
            .insert("occipital".into(), good_role);
        preflighter.cache.invalidate_module("occipital");
        let recovered = compose(&preflighter, &modules, SessionKind::Head, true).await;
        assert!(recovered.value["system_text_items"]
            .as_array()
            .unwrap()
            .contains(&json!({"provider": "occipital", "params": {}})));
    }
}

async fn assert_non_head_ignores_rich_ui_stamp(kind: SessionKind) {
    let (preflighter, modules, port) = setup(&["occipital"]);
    let before = compose(&preflighter, &modules, kind, false).await;
    let plan = compose(&preflighter, &modules, kind, true).await;
    assert!(plan.value["system_text_items"]
        .as_array()
        .unwrap()
        .iter()
        .all(|item| item["provider"] != "occipital"));
    assert_eq!(plan.value, before.value);
    assert_eq!(plan.identity, before.identity);
    assert_eq!(plan.composition_digest, before.composition_digest);
    assert!(!port
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(_, request)| request.get("system_text").is_some()));
}

#[tokio::test]
async fn rich_ui_teaching_is_never_added_to_mason_plans() {
    assert_non_head_ignores_rich_ui_stamp(SessionKind::Worker).await;
}

#[tokio::test]
async fn rich_ui_teaching_is_never_added_to_other_non_head_plans() {
    for kind in [SessionKind::ReadOnlyWorker, SessionKind::Reader] {
        assert_non_head_ignores_rich_ui_stamp(kind).await;
    }
}

#[tokio::test]
async fn rich_ui_teaching_without_runner_group_keeps_plugin_head_bytes() {
    let (plain, modules, _) = setup(&[]);
    let baseline = compose(&plain, &modules, SessionKind::Head, false).await;
    for host in ["OpenCode", "Pi", "runner without rich_ui_stamp"] {
        let (preflighter, modules, port) = setup(&["occipital"]);
        let plan = compose(&preflighter, &modules, SessionKind::Head, false).await;
        assert_eq!(
            serde_json::to_vec(&plan.value).unwrap(),
            serde_json::to_vec(&baseline.value).unwrap(),
            "{host}"
        );
        assert_eq!(plan.identity, baseline.identity, "{host}");
        assert!(
            !port
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|(_, request)| request.get("system_text").is_some()),
            "{host}"
        );
    }
}

#[tokio::test]
async fn rich_ui_teaching_without_publisher_keeps_plan_bytes() {
    let (preflighter, modules, port) = setup(&[]);
    let before = compose(&preflighter, &modules, SessionKind::Head, false).await;
    let after = compose(&preflighter, &modules, SessionKind::Head, true).await;
    assert_eq!(after.value, before.value);
    assert_eq!(after.identity, before.identity);
    assert!(!port
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(_, request)| request.get("system_text").is_some()));
}

#[tokio::test]
async fn rich_ui_teaching_other_stamped_providers_are_never_queried() {
    let (preflighter, modules, port) = setup(&["replaceable-ui", "another-ui"]);
    let mut logs = Vec::new();
    for refresh in [false, true] {
        assert!(discover_rich_ui_with_log(
            &preflighter,
            &modules,
            Path::new("/repo"),
            "head",
            refresh,
            &mut Default::default(),
            &mut BTreeSet::new(),
            |line| logs.push(line.to_owned()),
        )
        .await
        .is_none());
        preflighter.cache.invalidate_all();
    }
    assert_eq!(logs.len(), 1, "{logs:?}");
    assert!(logs[0].contains("discovery refused or unready"));
    for kind in [
        SessionKind::Head,
        SessionKind::Worker,
        SessionKind::ReadOnlyWorker,
    ] {
        let before = compose(&preflighter, &modules, kind, false).await;
        let after = compose(&preflighter, &modules, kind, true).await;
        assert_eq!(after.value, before.value);
        assert_eq!(after.identity, before.identity);
    }

    assert!(!port
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(_, request)| request.get("system_text").is_some()));
}

#[tokio::test]
async fn rich_ui_teaching_only_occipital_is_included_when_other_provider_claims_it() {
    let (only, only_modules, _) = setup(&["occipital"]);
    let (preflighter, mut modules, port) = setup(&["occipital", "replaceable-ui"]);
    let mut logs = Vec::new();
    for kind in [
        SessionKind::Head,
        SessionKind::Worker,
        SessionKind::ReadOnlyWorker,
    ] {
        let item = discover_rich_ui_with_log(
            &preflighter,
            &modules,
            Path::new("/repo"),
            kind.role_preset(),
            false,
            &mut Default::default(),
            &mut BTreeSet::new(),
            |line| logs.push(line.to_owned()),
        )
        .await
        .unwrap();
        assert_eq!(item.provider, "occipital");
        let expected = compose(&only, &only_modules, kind, true).await;
        let actual = compose(&preflighter, &modules, kind, true).await;
        assert_eq!(actual.value, expected.value);
        assert_eq!(actual.identity, expected.identity);
        modules.reverse();
    }
    assert!(logs.is_empty(), "{logs:?}");
    let requests = port.requests.lock().unwrap();
    let text_providers: Vec<_> = requests
        .iter()
        .filter(|(_, request)| request.get("system_text").is_some())
        .map(|(module, _)| module.as_str())
        .collect();
    assert!(!text_providers.is_empty());
    assert!(
        text_providers.iter().all(|module| *module == "occipital"),
        "{text_providers:?}"
    );
}

#[tokio::test]
async fn rich_ui_teaching_occipital_name_requires_daemon_nonce_verification() {
    for verification in [None, Some(json!(false)), Some(json!("true"))] {
        let (preflighter, mut modules, port) = setup(&["occipital"]);
        let next_head = Preflighter::new(Arc::new(ManifestCache::new()), port.clone(), "machine")
            .with_diagnostics(Arc::clone(&preflighter.cache));
        let entry = modules
            .iter_mut()
            .find(|entry| entry["module_id"] == "occipital")
            .unwrap()
            .as_object_mut()
            .unwrap();
        if let Some(value) = verification {
            entry.insert("nonce_verified".into(), value);
        } else {
            entry.remove("nonce_verified");
        }
        let mut logs = Vec::new();
        for head in [&preflighter, &next_head] {
            for refresh in [false, true] {
                assert!(discover_rich_ui_with_log(
                    head,
                    &modules,
                    Path::new("/repo"),
                    "head",
                    refresh,
                    &mut Default::default(),
                    &mut BTreeSet::new(),
                    |line| logs.push(line.to_owned()),
                )
                .await
                .is_none());
                head.cache.invalidate_all();
            }
        }
        assert_eq!(logs.len(), 1, "{logs:?}");
        assert!(logs[0].contains("provider occipital refused"));
        assert!(logs[0].contains("without the daemon's launch verification; no teaching is used"));
        let before = compose(&preflighter, &modules, SessionKind::Head, false).await;
        let after = compose(&preflighter, &modules, SessionKind::Head, true).await;
        assert_eq!(after.value, before.value);
        assert!(!port
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(_, request)| request.get("system_text").is_some()));
    }
}

#[tokio::test]
async fn rich_ui_teaching_occipital_requires_tool_provider_claim() {
    let (preflighter, mut modules, port) = setup(&["occipital"]);
    modules
        .iter_mut()
        .find(|entry| entry["module_id"] == "occipital")
        .unwrap()["capabilities"]["provides"] = json!([]);
    let mut logs = Vec::new();
    assert!(discover_rich_ui_with_log(
        &preflighter,
        &modules,
        Path::new("/repo"),
        "worker",
        false,
        &mut Default::default(),
        &mut BTreeSet::new(),
        |line| logs.push(line.to_owned()),
    )
    .await
    .is_none());
    assert_eq!(logs.len(), 1, "{logs:?}");
    assert!(logs[0].contains("no tool-provider/v1 catalog claim"));
    assert!(!port
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(_, request)| request.get("system_text").is_some()));
}
