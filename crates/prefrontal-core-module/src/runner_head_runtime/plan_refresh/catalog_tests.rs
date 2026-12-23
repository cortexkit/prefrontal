use super::super::{catalog_affected_heads, reactive};
use super::*;
use crate::fetch_plan::preflight::{ManifestCache, PreflightError, Preflighter};
use prefrontal_core_store::runner_head::{RunnerHeadBinding, RunnerHeadBindingSummary};
use prefrontal_core_store::{PersonaActivationInput, PersonaPointerWrite, PersonaRevisionWrite};
use serde_json::{json, Map, Value};
use std::{future::Future, pin::Pin, sync::Mutex};

#[derive(Default)]
struct CountingCatalog(Mutex<Vec<Value>>);

#[derive(Default)]
struct DescribeScopes(Mutex<Vec<(String, std::path::PathBuf)>>);

impl PreflightPort for DescribeScopes {
    fn catalog<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        _: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        unreachable!("discovery probes only role.describe")
    }

    fn describe<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
    ) -> Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        Box::pin(async move {
            self.0.lock().unwrap().push((module.into(), cwd.into()));
            Ok(Value::Null)
        })
    }
}

impl PreflightPort for CountingCatalog {
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _cwd: &'a Path,
        request: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        Box::pin(async move {
            assert_eq!(module, "provider");
            self.0.lock().unwrap().push(request);
            Ok(json!({"tools":[{"name":"example"}]}))
        })
    }

    fn describe<'a>(
        &'a self,
        _module: &'a str,
        _cwd: &'a Path,
    ) -> Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        unreachable!("the fake refresh asks the provider for one catalog")
    }
}

fn store() -> AlfonsoCoreStore {
    let scratch = prefrontal_core_store::ScratchDir::new("head-catalog-refresh");
    prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
        "head-catalog-refresh",
        scratch.path().join("core.sqlite").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(scratch)
}

fn binding(n: usize, provider: &str) -> RunnerHeadBinding {
    RunnerHeadBinding {
        agent_id: format!("head-{n}"),
        runner_module: if n % 2 == 0 {
            "broca"
        } else {
            "thalamus-harness"
        }
        .into(),
        harness: "opencode".into(),
        native_session: format!("session-{n}"),
        project_root: "/project".into(),
        model: json!({}),
        plan: json!({
            "tool_items":[{"provider":"aft"},{"provider":provider}],
            "composition":{"providers":[{"provider":"aft","tools":[
                {"name":"read","capabilities":[REPOSITORY_READ]}
            ]},{"provider":provider,"tools":[]}]}
        }),
        plan_identity: format!("plan-{n}"),
        host_started_at_ms: Some(1),
        adopted_at_ms: Some(1),
    }
}

fn head(binding: RunnerHeadBinding) -> Arc<Head> {
    Arc::new(Head {
        plan: PlanUse::of(&binding.plan),
        summary: RunnerHeadBindingSummary {
            agent_id: binding.agent_id,
            runner_module: binding.runner_module,
            harness: binding.harness,
            native_session: binding.native_session,
            project_root: binding.project_root,
            model_json: binding.model.to_string(),
            plan_identity: binding.plan_identity,
            adopted_at_ms: binding.adopted_at_ms,
        },
    })
}

fn entry(id: &str, spawn: u64, provides: &[&str]) -> CatalogEntry {
    serde_json::from_value(json!({
        "module_id": id, "ready": true, "spawn": spawn, "incarnation": "daemon",
        "roles": [], "control_ops": [], "capabilities": {"provides": provides},
    }))
    .unwrap()
}

#[tokio::test]
async fn ready_candidate_is_described_from_first_head_that_does_not_use_it() {
    let using_provider = binding(0, "candidate");
    let mut missing_provider = binding(1, "unrelated");
    missing_provider.project_root = "/expected-project".into();
    let heads = [using_provider, missing_provider, binding(2, "unrelated")].map(head);
    let mut change =
        Changes::from_entries(&[], &[entry("candidate", 1, &["tool-provider/v1"])], 1).unwrap();
    let probe = DescribeScopes::default();
    change.describe_new_candidates(&probe, &heads).await;
    assert_eq!(
        *probe.0.lock().unwrap(),
        [("candidate".into(), "/expected-project".into())]
    );
}

async fn counted_pass(
    bindings: &[RunnerHeadBinding],
    change: Option<&Changes>,
    store: &AlfonsoCoreStore,
) -> (Vec<String>, Vec<Value>) {
    let agents = Mutex::new(Vec::new());
    let provider = Arc::new(CountingCatalog::default());
    let plans: Vec<_> = bindings
        .iter()
        .map(|binding| PlanUse::of(&binding.plan))
        .collect();
    let affected = change.map(|change| {
        let heads = bindings.iter().map(|binding| binding.agent_id.as_str());
        catalog_affected_heads(heads.zip(&plans), change, store)
    });
    for binding in bindings {
        if affected
            .as_ref()
            .is_none_or(|heads| heads.contains(&binding.agent_id))
        {
            agents.lock().unwrap().push(binding.agent_id.clone());
            // Each recompose uses a fresh preflighter and fetches one catalog.
            Preflighter::new(
                Arc::new(ManifestCache::new()),
                Arc::clone(&provider),
                "local",
            )
            .manifest(
                "provider",
                Path::new(&binding.project_root),
                "head",
                &Map::new(),
                false,
            )
            .await
            .unwrap();
        }
    }
    let requests = std::mem::take(&mut *provider.0.lock().unwrap());
    (agents.into_inner().unwrap(), requests)
}

#[tokio::test]
async fn dirty_module_changes_reach_dependents_once_after_the_active_pass() {
    let dirty = reactive::Dirty::default();
    let store = store();
    let bindings = [
        binding(0, "first"),
        binding(1, "unrelated"),
        binding(2, "second"),
        binding(3, "first"),
    ];
    let change = |id, from, to| {
        Changes::from_entries(
            &[entry(id, from, &["tool-provider/v1"])],
            &[entry(id, to, &["tool-provider/v1"])],
            to,
        )
    };
    dirty.record(reactive::Batch {
        catalog: change("first", 1, 2),
        ..Default::default()
    });
    dirty.ready.notified().await;
    let active = dirty.take();
    for (provider, from, to) in [("first", 2, 3), ("second", 1, 2), ("first", 3, 4)] {
        dirty.record(reactive::Batch {
            catalog: change(provider, from, to),
            ..Default::default()
        });
    }
    let (active_heads, _) = counted_pass(&bindings, active.catalog.as_ref(), &store).await;
    assert_eq!(active_heads, ["head-0", "head-3"]);
    dirty.ready.notified().await;
    let followup = dirty.take();
    assert_eq!(followup.catalog.as_ref().unwrap().sequence, 4);
    let (heads, requests) = counted_pass(&bindings, followup.catalog.as_ref(), &store).await;
    assert_eq!(heads, ["head-0", "head-2", "head-3"]);
    assert_eq!(requests.len(), 3);
    assert!(dirty.take().is_empty());
}

#[tokio::test]
async fn non_provider_restarts_recompose_no_runner_heads_and_fetch_no_catalogs() {
    let store = store();
    let heads: Vec<_> = (0..42).map(|n| binding(n, "provider")).collect();
    // An unfiltered pass, which every module restart used to start,
    // recomposes every head and fetches one catalog per head.
    let (agents, requests) = counted_pass(&heads, None, &store).await;
    assert_eq!(agents.len(), 42);
    assert_eq!(requests.len(), 42);
    assert!(requests.iter().all(|request| request == &requests[0]));

    for (module, capability) in [
        ("routing", "routing/v1"),
        ("broca", "llm-runner/v1"),
        ("thalamus-harness", "llm-runner/v1"),
    ] {
        let before = [entry(module, 1, &[capability])];
        let after = [entry(module, 2, &[capability])];
        for (old, new) in [
            (&before[..], &[][..]),
            (&[][..], &after[..]),
            (&before[..], &after[..]),
        ] {
            let change = Changes::from_entries(old, new, 1).expect("availability or spawn changed");
            let (agents, requests) = counted_pass(&heads, Some(&change), &store).await;
            assert!(agents.is_empty(), "{module} recomposed {agents:?}");
            assert_eq!(requests.len(), 0, "{module} caused catalog fetches");
        }
    }
}

#[tokio::test]
async fn tool_provider_restart_recomposes_only_runner_heads_using_it() {
    let store = store();
    let heads = [
        binding(0, "provider"),
        binding(1, "other"),
        binding(2, "provider"),
    ];
    let before = [entry("provider", 1, &["tool-provider/v1"])];
    let after = [entry("provider", 2, &["tool-provider/v1"])];
    let change = Changes::from_entries(&before, &after, 1).unwrap();
    let (agents, requests) = counted_pass(&heads, Some(&change), &store).await;
    assert_eq!(agents, ["head-0", "head-2"]);
    assert_eq!(requests.len(), 2);
}

#[tokio::test]
async fn new_capability_declarer_wakes_only_runner_heads_missing_that_capability() {
    let store = store();
    let mut served = binding(0, "other");
    served.plan["composition"]["providers"][1]["tools"] = json!([
        {"name":"existing_chat","capabilities":[CHAT_GATEWAY_CAPABILITY]}
    ]);
    let heads = [served, binding(1, "other")];
    let catalog = [entry(
        "provider",
        1,
        &["tool-provider/v1", CHAT_GATEWAY_CAPABILITY],
    )];
    let change = Changes::from_entries(&[], &catalog, 1).unwrap();
    let (agents, requests) = counted_pass(&heads, Some(&change), &store).await;
    assert_eq!(agents, ["head-1"]);
    assert_eq!(requests.len(), 1);
}

fn pin_catalog_persona(store: &AlfonsoCoreStore, head: &RunnerHeadBinding, tag: &str) {
    let payload = json!({"catalog_pin": {
        "head": {"name": "@test/persona-head", "version": "1.0.0",
            "manifest_sha256": "a".repeat(64), "archive_sha256": "b".repeat(64)},
        "chain": [], "skills": [], "flows": [], "memory_profile": null,
        "capabilities": {"required": [tag], "optional": []},
    }});
    let hash = prefrontal_core::rfc8785::canonical_digest(&payload).unwrap();
    let target = format!("agent:{}", head.agent_id);
    store
        .commit_persona_activation(&PersonaActivationInput {
            actor_subject: "operator".into(),
            actor_id: "test".into(),
            selector: target.clone(),
            reason: "seed catalog head".into(),
            created_at: 20,
            changes: vec![PersonaPointerWrite {
                target,
                role: "test.persona-head".into(),
                source_revision_hash: hash.clone(),
            }],
            expected_active: None,
            revisions: vec![PersonaRevisionWrite {
                source_revision_hash: hash,
                role: "test.persona-head".into(),
                payload_json: payload.to_string(),
                template_bundle_json: "{}".into(),
                created_at: 20,
            }],
            renders: vec![],
            fail_after_pointer_writes: None,
        })
        .unwrap();
}

#[tokio::test]
async fn catalog_v2_capability_provider_refreshes_only_the_persona_that_names_its_tag() {
    let store = store();
    let heads = [binding(0, "other"), binding(1, "other")];
    pin_catalog_persona(&store, &heads[0], "web.search/v1");
    pin_catalog_persona(&store, &heads[1], "code.edit/v1");
    let catalog = [entry("provider", 1, &["tool-provider/v1", "web.search/v1"])];
    let change = Changes::from_entries(&[], &catalog, 1).unwrap();
    let (agents, requests) = counted_pass(&heads, Some(&change), &store).await;
    assert_eq!(agents, ["head-0"]);
    assert_eq!(requests.len(), 1);
}

#[test]
fn runner_head_unchanged_refresh_logs_recorded_policy_not_a_new_override() {
    use crate::runner_head_refresh::{watcher_pass_line, RefreshAction, RefreshOutcome};
    let line = watcher_pass_line(
        "head",
        &Ok(RefreshOutcome {
            status: json!({"policy":"immediately","urgency_cause":"explicit_override"}),
            owner_notice: None,
            action: RefreshAction::Unchanged,
        }),
    );
    assert!(line.contains("reason=unchanged_plan"));
    assert!(line.contains(" recorded_policy=\"immediately\""));
    assert!(line.contains(" recorded_urgency_cause=explicit_override"));
    assert!(!line.contains(" urgency_cause="));
}
