use crate::fetch_plan::preflight::{ManifestCache, PreflightError, PreflightPort, Preflighter};
use std::path::Path;

#[derive(Clone)]
struct ModelCatalog {
    advertises_model: bool,
    requests: Arc<Mutex<Vec<Value>>>,
}

impl PreflightPort for ModelCatalog {
    fn describe<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            Ok(json!({
                "implementation_version":"test",
                "majors":[{"version":"tool-provider/v1", "stability":"alpha", "ops":["tool.catalog"]}],
                "capabilities":if self.advertises_model { vec!["tool-catalog-model/v1"] } else { vec![] },
            }))
        })
    }

    fn catalog<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        request: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            self.requests.lock().unwrap().push(request.clone());
            let mut tools = vec![json!({"name":"read", "capabilities":["code.read/v1"]})];
            for name in if request["params"]["model"]["model"] == "gpt-5.4" {
                vec!["apply_patch"]
            } else {
                vec!["edit", "write"]
            } {
                tools.push(json!({"name":name, "capabilities":[]}));
            }
            let mut answer = json!({"tools":tools});
            if request.get("preset").is_none() {
                answer["presets"] = json!(["head"]);
            }
            Ok(answer)
        })
    }
}

async fn catalog_plan(
    model: &ModelRef,
    root: &Path,
    catalog: ModelCatalog,
    cache: Arc<ManifestCache>,
) -> plan::FetchPlan {
    let preflighter =
        Preflighter::new(cache, catalog, "machine").with_catalog_model(model.plan_model());
    let spec = crate::fetch_plan::production::compose_session_with_worker_params(
        "thalamus-harness",
        &preflighter,
        &[json!({"module_id":"repository", "capabilities":{"provides":["tool-provider/v1"]}})],
        root,
        plan::SessionKind::Head,
        plan::head_persona_item(&model.plan_model()),
        Default::default(),
        false,
        None,
        false,
        None,
    )
    .await
    .unwrap();
    let mut plan = plan::build_plan(&spec).unwrap();
    select_plan_model(&mut plan, &selection_describe(), model).unwrap();
    plan
}

struct CatalogSelectionBackend {
    inner: SelectionBackend,
    catalog: ModelCatalog,
    cache: Arc<ManifestCache>,
}

struct CatalogSelectionRunner(Arc<Mutex<Vec<(String, Value)>>>);

#[async_trait]
impl RunnerHeadPort for CatalogSelectionRunner {
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        self.0.lock().unwrap().push((method.into(), params.clone()));
        if method == "session.baseline" {
            return Ok(
                json!({"state":"ready", "baseline":{"accepted_generation":0,"applied_generation":0,"pending":null}}),
            );
        }
        assert_eq!(method, "session.refresh");
        Ok(
            json!({"accepted_generation":params["generation"],"pending":{"generation":params["generation"],"policy":params["policy"]},"run_in_progress":false,"applies_from_next_run":true}),
        )
    }
}

#[async_trait]
impl RunnerHeadStartBackend for CatalogSelectionBackend {
    async fn target(&self, request: &AdoptRequest) -> Result<RunnerHeadPlanTarget, ErrorBody> {
        let mut target = self.inner.target(request).await?;
        target.port = Box::new(CatalogSelectionRunner(self.inner.base.calls.clone()));
        Ok(target)
    }

    async fn compose(
        &self,
        request: &AdoptRequest,
        target: &RunnerHeadPlanTarget,
        _: bool,
    ) -> Result<plan::FetchPlan, ErrorBody> {
        Ok(catalog_plan(
            &request.model,
            &target.root,
            self.catalog.clone(),
            self.cache.clone(),
        )
        .await)
    }

    async fn sync_binding(&self) -> Result<(), ErrorBody> {
        Ok(())
    }

    async fn register(&self, _: &prefrontal_core_store::runner_head::RunnerHeadBinding) {}
}

#[tokio::test]
async fn catalog_model_variant_only_head_recomposition_keeps_tool_items_and_cached_catalogs() {
    let dir = prefrontal_test_support::ScratchDir::new("catalog-model-variant");
    let catalog = ModelCatalog {
        advertises_model: true,
        requests: Default::default(),
    };
    let cache = Arc::new(ManifestCache::new());
    let mut model = model();
    let old = catalog_plan(&model, dir.path(), catalog.clone(), cache.clone()).await;
    let before = catalog.requests.lock().unwrap().len();
    assert_eq!(before, 2);
    model.variant = Some("low".into());
    let new = catalog_plan(&model, dir.path(), catalog.clone(), cache).await;
    assert_eq!(catalog.requests.lock().unwrap().len(), before);
    assert_eq!(new.value["tool_items"], old.value["tool_items"]);
    assert_eq!(new.composition_digest, old.composition_digest);
    assert_ne!(new.value["model"], old.value["model"]);
    let requests = catalog.requests.lock().unwrap();
    assert_eq!(
        requests[0]["params"]["model"],
        json!({"provider":"anthropic", "model":"claude-opus-5-5"})
    );
}

#[tokio::test]
async fn catalog_model_legacy_provider_keeps_head_plan_item_and_catalog_bytes() {
    let dir = prefrontal_test_support::ScratchDir::new("catalog-model-legacy");
    let catalog = ModelCatalog {
        advertises_model: false,
        requests: Default::default(),
    };
    let plan = catalog_plan(
        &model(),
        dir.path(),
        catalog.clone(),
        Arc::new(ManifestCache::new()),
    )
    .await;
    let repository = plan.value["tool_items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["provider"] == "repository")
        .unwrap();
    assert_eq!(
        repository,
        &json!({"provider":"repository", "preset":"head", "params":{
            "behavior":"interactive", "scope":"all", "tool_descs":"full",
        }})
    );
    let bytes: Vec<_> = catalog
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


async fn catalog_selection_fixture() -> (
    crate::manager_runtime::ManagerRuntime,
    CatalogSelectionBackend,
    Value,
    prefrontal_test_support::ScratchDir,
    plan::FetchPlan,
) {
    let (runtime, inner, params, dir) = selection_fixture();
    let backend = CatalogSelectionBackend {
        inner,
        catalog: ModelCatalog {
            advertises_model: true,
            requests: Default::default(),
        },
        cache: Arc::new(ManifestCache::new()),
    };
    let old = catalog_plan(
        &model(),
        dir.path(),
        backend.catalog.clone(),
        backend.cache.clone(),
    )
    .await;
    let id = params["agent_id"].as_str().unwrap().to_owned();
    let mut binding = backend
        .inner
        .base
        .store
        .runner_head_binding(&id)
        .unwrap()
        .unwrap();
    binding.plan = old.value.clone();
    binding.plan_identity = old.identity.clone();
    backend
        .inner
        .base
        .store
        .record_runner_head_plan(&binding, 3)
        .unwrap();
    backend
        .inner
        .base
        .store
        .mark_runner_head_adopted(&id, &old.identity, 4)
        .unwrap();
    (runtime, backend, params, dir, old)
}

#[tokio::test]
async fn catalog_model_set_model_variant_only_does_not_refetch_tools() {
    let (runtime, backend, params, _dir, old) = catalog_selection_fixture().await;
    let before = backend.catalog.requests.lock().unwrap().clone();
    let id = params["agent_id"].as_str().unwrap().to_owned();
    let result = runtime
        .runner_head_set_model_using(params, true, &backend)
        .await
        .unwrap();
    assert_eq!(result["changed"], true);
    assert_eq!(backend.catalog.requests.lock().unwrap().as_slice(), before);
    let stored = backend
        .inner
        .base
        .store
        .runner_head_binding(&id)
        .unwrap()
        .unwrap();
    assert_eq!(stored.plan["tool_items"], old.value["tool_items"]);
    assert_eq!(stored.plan["composition"], old.value["composition"]);
    assert_eq!(
        stored.plan["system_text_items"][0]["params"]["model"]["variant"],
        "medium"
    );
    assert_ne!(stored.plan_identity, old.identity);
}

#[tokio::test]
async fn catalog_model_set_model_sends_new_ids_and_refreshes_changed_tool_set() {
    let (runtime, backend, mut params, _dir, old) = catalog_selection_fixture().await;
    let id = params["agent_id"].as_str().unwrap().to_owned();
    let before = backend.catalog.requests.lock().unwrap().len();
    params["model"] = json!({"provider":"openai", "model":"gpt-5.4", "variant":"high"});
    let result = runtime
        .runner_head_set_model_using(params, true, &backend)
        .await
        .unwrap();
    assert_eq!(result["changed"], true);
    assert_eq!(result["refresh"]["outcome"], "accepted");
    let requests = backend.catalog.requests.lock().unwrap();
    assert_eq!(
        requests.len() - before,
        2,
        "default and head catalog must use the new cache key"
    );
    for request in &requests[before..] {
        assert_eq!(
            request["params"]["model"],
            json!({"provider":"openai", "model":"gpt-5.4"})
        );
    }
    let stored = backend
        .inner
        .base
        .store
        .runner_head_binding(&id)
        .unwrap()
        .unwrap();
    let repository = stored.plan["tool_items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["provider"] == "repository")
        .unwrap();
    assert_eq!(
        repository["params"]["model"],
        json!({"provider":"openai", "model":"gpt-5.4"})
    );
    assert_ne!(stored.plan["composition"], old.value["composition"]);
    assert_ne!(stored.plan_identity, old.identity);
    let provider = stored.plan["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|provider| provider["provider"] == "repository")
        .unwrap();
    let names: Vec<_> = provider["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["apply_patch", "read"]);
    let calls = backend.inner.base.calls.lock().unwrap();
    let refresh = calls
        .iter()
        .find(|(method, _)| method == "session.refresh")
        .unwrap();
    assert_eq!(refresh.1["plan"]["composition"], stored.plan["composition"]);
    assert_eq!(refresh.1["policy"], "immediately");
}
