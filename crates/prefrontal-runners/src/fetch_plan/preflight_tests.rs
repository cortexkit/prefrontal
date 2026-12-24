use super::*;
use sha2::{Digest, Sha256};

#[tokio::test]
async fn stopped_catalog_tool_provider_has_the_absent_plan_observation() {
    use crate::catalog_follower::{raw_probe_fixture::RawFallback, read_daemon_catalog_modules};

    let daemon = RawFallback::new().await;
    let path = daemon.path();
    let slot = Default::default();
    let module = "tools";
    let stopped = serde_json::json!({
        "module_id": module,
        "state": "stopped",
        "ready": false,
        "capabilities": {"provides": [cortexkit_role_tool_provider::PROVIDES]},
    });
    let (catalog, ()) = tokio::join!(
        read_daemon_catalog_modules(&path, &slot),
        daemon.reply(vec![stopped]),
    );
    let observation = |modules| {
        missing_tool_provider_claim(modules, module).map(MissingToolProviderClaim::observation)
    };
    assert_eq!(observation(&[]), Some(ProviderObservation::Absent));
    assert_eq!(observation(&catalog.unwrap()), observation(&[]));
}

#[test]
fn versioned_catalog_keeps_the_wire_entry_and_provider_fingerprint() {
    let sample: Value =
        serde_json::from_str(cortexkit_role_tool_provider::vectors::TOOL_VERSIONS_JSON).unwrap();
    let mut wire = sample["catalog"].clone();
    let versioned = manifest_from_answer("example.tools", &wire).unwrap();
    assert_eq!(versioned.catalog_tools, vec![wire["tools"][0].clone()]);
    assert_eq!(versioned.catalog_tools[0]["version"], "2.1.0");
    let tool: cortexkit_role_tool_provider::catalog::CatalogTool =
        serde_json::from_value(versioned.catalog_tools[0].clone()).unwrap();
    assert_eq!(tool.schema_pin().encode().unwrap(), sample["current_pin"]);
    wire["tools"][0].as_object_mut().unwrap().remove("version");
    let legacy = manifest_from_answer("example.tools", &wire).unwrap();
    assert_eq!(legacy.tools, versioned.tools);
    assert_eq!(legacy.fingerprint(), versioned.fingerprint());
    assert_eq!(
        legacy.fingerprint().unwrap().catalog_digest,
        "echo-catalog-2"
    );
}

#[test]
fn magic_context_live_mixed_role_describe_decodes_for_tool_discovery() {
    // Captured without role_versions; retain the mixed tool/compaction answer
    // rather than replacing it with a synthetic tool-provider-only describe.
    let bytes = include_bytes!(
        "../../../prefrontal-core-module/tests/fixtures/role_describe.magic_context.8dc42c6d.json"
    );
    assert_eq!(bytes.len(), 70_799);
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "df661a34dc93d5134db1487da5240b484fc5ca1f504deb66b866b4905e847af2"
    );
    let reply: Value = serde_json::from_slice(bytes).unwrap();
    let description: RoleDescribe = serde_json::from_value(reply)
        .expect("Magic Context's mixed-role describe must decode for tool discovery");
    assert!(describe_confirms_tool_provider(&description));
}

#[test]
fn provider_skip_logs_follow_spawns_across_private_head_caches() {
    let diagnostics = Arc::new(ManifestCache::new());
    let position = |seq| SpawnPosition {
        daemon_incarnation: "daemon".into(),
        seq,
    };
    diagnostics.resume_from(Some(position(1)));
    let first = Preflighter::new(Arc::new(ManifestCache::new()), UnusedPort, "machine")
        .with_diagnostics(Arc::clone(&diagnostics));
    let refreshed = Preflighter::new(Arc::new(ManifestCache::new()), UnusedPort, "machine")
        .with_diagnostics(Arc::clone(&diagnostics));
    let mut logs = Vec::new();
    let mut report = |preflighter: &Preflighter<UnusedPort>, module, stage, preset, error| {
        preflighter.log_provider_skip_with(module, stage, preset, error, |line| {
            logs.push(line.to_owned())
        });
    };
    report(
        &first,
        "magic-context",
        "role.describe",
        "",
        "decode failed: invalid type",
    );
    report(
        &refreshed,
        "magic-context",
        "role.describe",
        "",
        "decode failed: invalid type",
    );
    report(
        &first,
        "search",
        "tool.catalog",
        "head",
        "plan_param_refused: unavailable",
    );
    diagnostics.observe_spawn_event(position(2), "magic-context", true);
    report(
        &refreshed,
        "magic-context",
        "role.describe",
        "",
        "decode failed: invalid type",
    );
    report(
        &refreshed,
        "search",
        "tool.catalog",
        "head",
        "plan_param_refused: unavailable",
    );
    diagnostics.observe_spawn_event(position(4), "unrelated", false);
    report(
        &refreshed,
        "search",
        "tool.catalog",
        "head",
        "plan_param_refused: unavailable",
    );
    assert_eq!(logs, [
        "plan_tool_provider_skipped module=magic-context stage=role.describe preset=\"\" error=decode failed: invalid type",
        "plan_tool_provider_skipped module=search stage=tool.catalog preset=\"head\" error=plan_param_refused: unavailable",
        "plan_tool_provider_skipped module=magic-context stage=role.describe preset=\"\" error=decode failed: invalid type",
        "plan_tool_provider_skipped module=search stage=tool.catalog preset=\"head\" error=plan_param_refused: unavailable",
    ]);
}

#[test]
fn malformed_preset_declarations_follow_catalog_refusal_path() {
    for presets in [
        json!(null),
        json!("worker"),
        json!([1]),
        json!(["Worker"]),
        json!(["worker", "worker"]),
        json!(vec!["worker"; 17]),
    ] {
        let answer = json!({"tools": [], "presets": presets});
        assert!(matches!(
            manifest_from_answer("provider", &answer),
            Err(PreflightError::Malformed { module, message })
                if module == "provider" && message.contains("presets")
        ));
    }
    let answer = json!({"tools": [], "presets": ["head", "worker", "reader"]});
    assert!(manifest_from_answer("provider", &answer).is_ok());
    assert!(matches!(
        manifest_from_answer_for_preset("provider", &answer, Some("worker")),
        Err(PreflightError::Malformed { .. })
    ));
    for answer in [json!({"tools": []}), json!({"tools": [], "presets": []})] {
        assert!(manifest_from_answer_for_preset("provider", &answer, Some("worker")).is_ok());
    }
}

/// A launch's project root and the worker's own params are part of the key,
/// so a long-running process sees new keys all day.
#[test]
fn manifests_of_past_launches_are_dropped_and_equal_ones_shared() {
    let cache = ManifestCache::new();
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), UnusedPort, "machine");
    let answer = |digest: &str| {
        manifest_from_answer("aft", &json!({"tools": [], "catalog_digest": digest})).unwrap()
    };
    let key = |launch: usize| {
        let root = format!("/repo-{launch}");
        preflighter.key("aft", Path::new(&root), "worker", &Map::new())
    };
    cache.store(key(0), answer("same"));
    cache.store(key(1), answer("same"));
    {
        let state = cache.state();
        assert!(Arc::ptr_eq(
            &state.entries[&key(0)].manifest,
            &state.entries[&key(1)].manifest
        ));
    }
    for launch in 2..MANIFESTS_KEPT + 50 {
        cache.store(key(launch), answer(&launch.to_string()));
        // The project that keeps launching stays cached.
        assert_eq!(cache.fresh(&key(0)), Some(answer("same")));
    }
    assert_eq!(cache.state().entries.len(), MANIFESTS_KEPT);
    assert_eq!(cache.last(&key(1)), None);
    let newest = MANIFESTS_KEPT + 49;
    assert_eq!(cache.last(&key(newest)), Some(answer(&newest.to_string())));
}

struct UnusedPort;

#[test]
fn worker_plan_refresh_fingerprints_use_selected_catalog_and_require_digest() {
    use super::super::plan::{PlanItem, PlanSpec, ToolItem};
    let cache = Arc::new(ManifestCache::new());
    let preflighter = Preflighter::new(cache.clone(), UnusedPort, "machine");
    let cwd = Path::new("/repo");
    let item = PlanItem::new("provider", "worker", json!({"allow_paths":["src"]}));
    cache.store(
        preflighter.key("provider", cwd, "worker", &item.params),
        manifest_from_answer(
            "provider",
            &json!({
                "tools":[], "catalog_digest":"selected", "generation":"generation-2",
            }),
        )
        .unwrap(),
    );
    cache.store(
        preflighter.key("provider", cwd, "worker", &Map::new()),
        manifest_from_answer(
            "provider",
            &json!({"tools":[],"catalog_digest":"wrong-params"}),
        )
        .unwrap(),
    );
    let spec = PlanSpec {
        tool_items: vec![ToolItem {
            item,
            tools: vec![],
        }],
        ..Default::default()
    };
    let fingerprints = preflighter.catalog_fingerprints(&spec, cwd, false);
    assert_eq!(fingerprints.len(), 1);
    assert_eq!(fingerprints["provider"].catalog_digest, "selected");
    assert_eq!(
        fingerprints["provider"].generation,
        Some(json!("generation-2"))
    );
    assert!(
        manifest_from_answer("provider", &json!({"tools":[],"generation":"unknown"}))
            .unwrap()
            .fingerprint()
            .is_none()
    );
}

#[test]
fn system_text_default_skip_is_narrow_and_deduplicated_by_runner_and_provider() {
    use super::super::plan::{PlanItem, PlanSpec, ToolItem, CORE_PROVIDER};

    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), UnusedPort, "machine");
    let mut core = PlanItem::new(CORE_PROVIDER, "head", json!({}));
    core.preset = None;
    let mut external = PlanItem::new("teaching", "head", json!({}));
    external.preset = None;
    let mut another = external.clone();
    another.provider = "another-provider".into();
    let spec = PlanSpec {
        system_text_items: vec![
            core.clone(),
            PlanItem::new("named", "head", json!({})),
            external.clone(),
            another,
        ],
        tool_items: vec![ToolItem {
            item: external.clone(),
            tools: vec![],
        }],
        compaction_item: Some(external),
        ..Default::default()
    };
    let mut expected = spec.clone();
    expected.system_text_items.truncate(2);
    let mut logs = Vec::new();
    for runner in ["thalamus-harness", "broca"] {
        for _ in 0..2 {
            let mut actual = spec.clone();
            preflighter.omit_unsupported_system_text_with_log(&mut actual, &[], runner, |line| {
                logs.push(line.to_owned())
            });
            assert_eq!(actual, expected);
            preflighter.cache.invalidate_module("teaching");
            preflighter.cache.stream_lost();
        }
    }
    assert_eq!(logs.len(), 4, "{logs:?}");
    for runner in ["thalamus-harness", "broca"] {
        for provider in ["teaching", "another-provider"] {
            assert_eq!(
                logs.iter()
                    .filter(|line| line.contains(&format!("runner={runner} provider={provider} ")))
                    .count(),
                1
            );
        }
    }
    let mut supported = spec;
    supported.runner_capabilities.declares_system_text_default = true;
    let before = supported.clone();
    let modules = ["teaching", "another-provider"].map(|provider| {
        json!({"module_id":provider,"ready":true,"capabilities":{"provides":[
            cortexkit_role_tool_provider::SYSTEM_TEXT_DEFAULT
        ]}})
    });
    preflighter.omit_unsupported_system_text_with_log(
        &mut supported,
        &modules,
        "new-runner",
        |_| panic!("supported text must not warn"),
    );
    assert_eq!(supported, before);
}

impl PreflightPort for UnusedPort {
    fn catalog<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        _: Value,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        Box::pin(async { panic!("cached discovery must not fetch a catalog") })
    }

    fn describe<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        Box::pin(async { panic!("cached discovery must not describe the provider again") })
    }
}

#[tokio::test(start_paused = true)]
async fn verified_discovery_bypasses_a_saturated_preflight_gate() {
    let cache = Arc::new(ManifestCache::new());
    cache.mark_verified(
        "repository-provider",
        cortexkit_role_tool_provider::describe::RoleDescribe::new(
            vec![cortexkit_role_tool_provider::describe::Major {
                version: cortexkit_role_tool_provider::PROVIDES.into(),
                ops: vec![cortexkit_role_tool_provider::ops::TOOL_CATALOG.into()],
                stability: "alpha".into(),
            }],
            "test",
        ),
    );
    let mut preflighter = Preflighter::new(cache, UnusedPort, "machine");
    let gate = Arc::new(super::super::transport::PreflightGate::new(
        1,
        Duration::from_secs(1),
    ));
    preflighter.gate = Arc::clone(&gate);
    // Other launches can occupy every admission slot. An already confirmed
    // provider must remain discoverable without waiting for that queue.
    let _occupied = gate.acquire().await.unwrap();
    assert!(preflighter
        .discover(
            &[json!({"module_id":"repository-provider","capabilities":{"provides":["tool-provider/v1"]}})],
            "repository-provider",
            Path::new("/repo"),
        )
        .await
        .unwrap());
}

#[test]
fn unlisted_preset_diagnostic_is_deduplicated_by_provider_and_preset() {
    let cache = ManifestCache::new();
    assert!(cache.note_unlisted_preset("provider", "worker"));
    assert!(!cache.note_unlisted_preset("provider", "worker"));
    assert!(cache.note_unlisted_preset("provider", "reader"));
    assert!(cache.note_unlisted_preset("other", "worker"));
}

struct CatalogModelPort {
    advertises_model: bool,
    requests: Mutex<Vec<Value>>,
}

impl PreflightPort for CatalogModelPort {
    fn describe<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        Box::pin(async move {
            let mut capabilities = Vec::new();
            if self.advertises_model {
                capabilities.push("tool-catalog-model/v1");
            }
            Ok(json!({
                "implementation_version":"test",
                "majors":[{"version":"tool-provider/v1", "stability":"alpha", "ops":["tool.catalog"]}],
                "capabilities":capabilities,
                "tool_capabilities":["code.read/v1"],
            }))
        })
    }

    fn catalog<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        request: Value,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        Box::pin(async move {
            self.requests.lock().unwrap().push(request);
            Ok(json!({"tools":[]}))
        })
    }
}

fn catalog_model() -> super::super::plan::PlanModel {
    super::super::plan::PlanModel {
        provider: "openai".into(),
        id: "gpt-5.4".into(),
        variant: Some("high".into()),
    }
}

async fn catalog_model_preflighter(advertises_model: bool) -> Preflighter<CatalogModelPort> {
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        CatalogModelPort {
            advertises_model,
            requests: Mutex::new(Vec::new()),
        },
        "machine",
    )
    .with_catalog_model(catalog_model());
    assert!(preflighter
        .discover(
            &[json!({"module_id":"provider", "capabilities":{"provides":["tool-provider/v1"]}})],
            "provider",
            Path::new("/repo"),
        )
        .await
        .unwrap());
    preflighter
}

#[tokio::test]
async fn catalog_model_gate_preserves_known_model_and_variant_only_for_opted_in_provider() {
    let preflighter = catalog_model_preflighter(true).await;
    assert_eq!(
        preflighter.catalog_model_for("provider"),
        Some(&catalog_model())
    );
    assert!(preflighter.catalog_model_for("unconfirmed").is_none());
    preflighter.cache.invalidate_module("provider");
    assert!(preflighter.catalog_model_for("provider").is_none());
}

#[tokio::test]
async fn catalog_model_provider_without_token_keeps_exact_catalog_request_bytes() {
    let preflighter = catalog_model_preflighter(false).await;
    let params = json!({"behavior":"interactive", "scope":"all", "tool_descs":"full"});
    assert!(preflighter.catalog_model_for("provider").is_none());
    preflighter
        .manifest("provider", Path::new("/repo"), "", &Map::new(), false)
        .await
        .unwrap();
    preflighter
        .manifest(
            "provider",
            Path::new("/repo"),
            "head",
            params.as_object().unwrap(),
            false,
        )
        .await
        .unwrap();
    let bytes: Vec<_> = preflighter
        .port
        .requests
        .lock()
        .unwrap()
        .iter()
        .map(|request| serde_json::to_string(request).unwrap())
        .collect();
    assert_eq!(
        bytes,
        [
            r#"{"params":{}}"#,
            r#"{"params":{"behavior":"interactive","scope":"all","tool_descs":"full"},"preset":"head"}"#,
        ]
    );
}

#[tokio::test]
async fn direct_capability_preflight_never_sends_optional_catalog_model_params() {
    let preflighter = catalog_model_preflighter(true).await;
    let (_, preset) = preflighter
        .direct_catalog("provider", Path::new("/repo"), "head", false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(preset, None);
    assert_eq!(
        *preflighter.port.requests.lock().unwrap(),
        [json!({"params":{}})]
    );
}

#[tokio::test]
async fn catalog_model_unknown_worker_and_reader_models_keep_existing_requests() {
    let known = catalog_model_preflighter(true).await;
    let preflighter = Preflighter::new(known.cache, known.port, "machine");
    assert!(preflighter.catalog_model_for("provider").is_none());
    for preset in ["worker", "reader"] {
        preflighter
            .manifest("provider", Path::new("/repo"), preset, &Map::new(), false)
            .await
            .unwrap();
    }
    let bytes: Vec<_> = preflighter
        .port
        .requests
        .lock()
        .unwrap()
        .iter()
        .map(|request| serde_json::to_string(request).unwrap())
        .collect();
    assert_eq!(
        bytes,
        [
            r#"{"params":{},"preset":"worker"}"#,
            r#"{"params":{},"preset":"reader"}"#,
        ]
    );
}

#[tokio::test]
async fn catalog_model_opted_in_request_matches_two_member_wire_sample() {
    let preflighter = catalog_model_preflighter(true).await;
    preflighter
        .manifest("provider", Path::new("/repo"), "head", &Map::new(), false)
        .await
        .unwrap();
    // The routing reference excludes the runner's reasoning variant.
    let sample = br#"{"provider":"openai","model":"gpt-5.4"}"#;
    let requests = preflighter.port.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0]["params"]["model"],
        serde_json::from_slice::<Value>(sample).unwrap()
    );
    assert_eq!(
        serde_json::to_string(&requests[0]).unwrap(),
        r#"{"params":{"model":{"model":"gpt-5.4","provider":"openai"}},"preset":"head"}"#
    );
}

#[tokio::test]
async fn catalog_model_variant_only_change_reuses_catalog_request_and_cache() {
    let preflighter = catalog_model_preflighter(true).await;
    preflighter
        .manifest("provider", Path::new("/repo"), "head", &Map::new(), false)
        .await
        .unwrap();
    let original_params = preflighter.catalog_params("provider", &Map::new());
    let mut model = catalog_model();
    model.variant = Some("low".into());
    let preflighter = preflighter.with_catalog_model(model);
    assert_eq!(
        preflighter.catalog_params("provider", &Map::new()),
        original_params
    );
    preflighter
        .manifest("provider", Path::new("/repo"), "head", &Map::new(), false)
        .await
        .unwrap();
    let requests = preflighter.port.requests.lock().unwrap();
    assert_eq!(requests.len(), 1, "reasoning effort must not refetch tools");
    assert_eq!(
        requests[0]["params"]["model"],
        json!({"provider":"openai", "model":"gpt-5.4"})
    );
}

#[tokio::test]
async fn catalog_model_empty_routing_ids_omit_model_without_changing_request() {
    for empty_provider in [true, false] {
        let preflighter = catalog_model_preflighter(true).await;
        let mut model = catalog_model();
        if empty_provider {
            model.provider.clear();
        } else {
            model.id.clear();
        }
        let preflighter = preflighter.with_catalog_model(model);
        assert!(preflighter.catalog_model_for("provider").is_none());
        preflighter
            .manifest("provider", Path::new("/repo"), "head", &Map::new(), false)
            .await
            .unwrap();
        let requests = preflighter.port.requests.lock().unwrap();
        assert_eq!(requests.as_slice(), [json!({"preset":"head", "params":{}})]);
    }
}

/// A provider that follows the `catalog-tools.json` vectors: it serves the
/// vector's tools and selects them with the crate's own selection code.
struct OmitVectorPort {
    advertises_omit: bool,
    requests: Mutex<Vec<Value>>,
}

fn catalog_tools_vectors() -> Value {
    serde_json::from_str(cortexkit_role_tool_provider::vectors::CATALOG_TOOLS_JSON).unwrap()
}

impl PreflightPort for OmitVectorPort {
    fn describe<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        Box::pin(async move {
            let mut capabilities = vec![CATALOG_TOOLS];
            if self.advertises_omit {
                capabilities.push(CATALOG_TOOLS_OMIT);
            }
            Ok(json!({
                "implementation_version":"test",
                "majors":[{"version":"tool-provider/v1", "stability":"alpha", "ops":["tool.catalog"]}],
                "capabilities":capabilities,
            }))
        })
    }

    fn catalog<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        request: Value,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        use cortexkit_role_tool_provider::catalog::{self, CatalogTool};
        Box::pin(async move {
            self.requests.lock().unwrap().push(request.clone());
            let params = request["params"].as_object().unwrap();
            // A provider without the capability refuses the key as undocumented.
            assert!(self.advertises_omit || !params.contains_key(TOOLS_MISSING_PARAM));
            let schema = json!({"type":"object"});
            let served: Vec<_> = catalog_tools_vectors()["served"]
                .as_array()
                .unwrap()
                .iter()
                .map(|name| {
                    CatalogTool::new(
                        name.as_str().unwrap(),
                        catalog::schema_digest(&schema).unwrap(),
                        1,
                        schema.clone(),
                    )
                })
                .collect();
            let selection = catalog::select_tools_omitting(params, &served).unwrap();
            let direct = catalog::select_direct(params, &selection.tools).unwrap();
            let mut answer = json!({"tools": direct});
            if let Some(omitted) = selection.omitted {
                answer["omitted"] = json!(omitted);
            }
            Ok(answer)
        })
    }
}

async fn omit_vector_preflighter(advertises_omit: bool) -> Preflighter<OmitVectorPort> {
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        OmitVectorPort {
            advertises_omit,
            requests: Mutex::new(Vec::new()),
        },
        "machine",
    );
    assert!(preflighter
        .discover(
            &[json!({"module_id":"provider", "capabilities":{"provides":["tool-provider/v1"]}})],
            "provider",
            Path::new("/repo"),
        )
        .await
        .unwrap());
    preflighter
}

fn tool_names(manifest: &Manifest) -> Vec<&str> {
    manifest
        .tools
        .iter()
        .map(|tool| tool.name.as_str())
        .collect()
}

#[tokio::test]
async fn omitting_provider_gets_tools_missing_and_keeps_served_tools_per_vectors() {
    let preflighter = omit_vector_preflighter(true).await;
    let cases = catalog_tools_vectors()["omit"]["accept"].clone();
    assert!(!cases.as_array().unwrap().is_empty());
    for case in cases.as_array().unwrap() {
        // Compose the request the way a plan does: `tools` alone, then the key
        // for a provider that advertises it.
        let mut params = case["params"].as_object().unwrap().clone();
        assert_eq!(params.remove(TOOLS_MISSING_PARAM), Some(json!("omit")));
        preflighter
            .cache
            .omit_unserved_tools("provider", &mut params);
        assert_eq!(Value::Object(params.clone()), case["params"], "{case}");
        let manifest = preflighter
            .manifest("provider", Path::new("/repo"), "", &params, false)
            .await
            .unwrap();
        assert_eq!(json!(tool_names(&manifest)), case["selected"], "{case}");
        assert_eq!(json!(manifest.omitted), case["omitted"], "{case}");
    }
}

#[tokio::test]
async fn provider_without_omit_capability_keeps_exact_catalog_request_bytes() {
    let preflighter = omit_vector_preflighter(false).await;
    let mut params = Map::from_iter([("tools".into(), json!(["example_find"]))]);
    preflighter
        .cache
        .omit_unserved_tools("provider", &mut params);
    let manifest = preflighter
        .manifest("provider", Path::new("/repo"), "", &params, false)
        .await
        .unwrap();
    assert_eq!(tool_names(&manifest), ["example_find"]);
    assert!(manifest.omitted.is_empty());
    let requests = preflighter.port.requests.lock().unwrap();
    assert_eq!(
        serde_json::to_string(&requests[..]).unwrap(),
        r#"[{"params":{"tools":["example_find"]}}]"#
    );
    // Params without a tools list never get the key, whatever the provider.
    let mut untouched = Map::new();
    omit_unserved_tools(&mut untouched, true);
    assert!(untouched.is_empty());
}

#[derive(Clone, Default)]
struct WarnLog(Arc<Mutex<Vec<String>>>);

impl tracing::Subscriber for WarnLog {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Message(String);
        impl tracing::field::Visit for Message {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }
        let mut message = Message(String::new());
        event.record(&mut message);
        self.0.lock().unwrap().push(message.0);
    }
}

#[tokio::test]
async fn repeated_identical_omission_warns_once_per_provider() {
    let log = WarnLog::default();
    let _guard = tracing::subscriber::set_default(log.clone());
    let preflighter = &omit_vector_preflighter(true).await;
    let fetch = |names: Value| {
        let mut params = Map::from_iter([("tools".into(), names)]);
        preflighter
            .cache
            .omit_unserved_tools("provider", &mut params);
        async move {
            // `refresh` asks the provider again, as a periodic plan refresh does.
            preflighter
                .manifest("provider", Path::new("/repo"), "", &params, true)
                .await
                .unwrap()
        }
    };
    let stale = json!(["example_find", "example_unserved", "example_read"]);
    for _ in 0..3 {
        let manifest = fetch(stale.clone()).await;
        assert_eq!(tool_names(&manifest), ["example_read", "example_find"]);
    }
    fetch(json!(["example_read"])).await;
    let warnings = |log: &WarnLog| {
        log.0
            .lock()
            .unwrap()
            .iter()
            .filter(|line| line.contains("catalog_tools_omitted"))
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(
        warnings(&log),
        ["catalog_tools_omitted agent=- provider=provider omitted=example_unserved: the plan names tools this provider no longer serves; the rest of its tools are still used"]
    );
    // A different stale set is new information and warns again.
    fetch(json!(["example_retired", "example_read"])).await;
    assert_eq!(warnings(&log).len(), 2);
    assert_eq!(preflighter.port.requests.lock().unwrap().len(), 5);
}

#[test]
fn omitted_tool_warnings_are_keyed_by_agent_provider_and_names() {
    let warnings = OmittedToolWarnings::default();
    let stale = ["code_search".to_owned()];
    let mut lines = Vec::new();
    let mut warn = |agent: &str, provider: &str, omitted: &[String]| {
        warnings.warn_with(agent, provider, omitted, |line| lines.push(line.to_owned()))
    };
    assert!(warn("fonso-1", "plexus", &stale));
    assert!(!warn("fonso-1", "plexus", &stale));
    assert!(warn("fonso-2", "plexus", &stale));
    assert!(warn("fonso-1", "other", &stale));
    assert!(!warn("fonso-1", "plexus", &[]));
    let many: Vec<_> = (0..25).map(|index| format!("tool_{index:02}")).collect();
    assert!(warn("fonso-1", "plexus", &many));
    assert_eq!(lines.len(), 4);
    assert!(lines[3].contains("tool_19 (+5 more)"), "{}", lines[3]);
    assert!(!lines[3].contains("tool_20"));
}
