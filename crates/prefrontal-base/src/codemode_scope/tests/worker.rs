use super::*;

const WORKER_CHECKOUT: &str = test_absolute_path!("/worker-checkout");
use prefrontal_core::manager::RecordTaskInput;

impl Fixture {
    pub(super) fn worker_scope(&self, task_id: &str, role: &str) -> SessionScopeRow {
        let task = self
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task_id.into(),
                    agent: Some(role.into()),
                    parent_directory: Some(PROJECT_ROOT.into()),
                    parent_session_id: Some("ses_head".into()),
                    substrate: Some("broca".into()),
                    task_state: Some("running".into()),
                    worktree_json: Some(
                        json!({"path":WORKER_CHECKOUT,"repoRoot":PROJECT_ROOT}).to_string(),
                    ),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                NOW,
            )
            .unwrap();
        self.store
            .set_task_session(
                task_id,
                &format!("{task_id}-session"),
                task.row_version,
                NOW,
            )
            .unwrap();
        self.store.reconcile_session_scopes(NOW, 99_999).unwrap();
        let scope = self.store.session_scope_for_task(task_id).unwrap().unwrap();
        self.port.view.send_modify(|view| {
            view.scopes
                .insert(scope.scope_ref.clone(), scope.scope_epoch);
        });
        scope
    }

    pub(super) fn worker_request(&self, scope: &SessionScopeRow) -> Value {
        json!({"invoking_scope":{"ref":scope.scope_ref,"epoch":scope.scope_epoch},"run_id":"test-run","expires_at_ms":NOW + 100_000})
    }

    pub(super) fn grant_worker_codemode(&self, task_id: &str) {
        self.grant_worker_codemode_with(task_id, &[]);
    }

    /// Grant codemode plus aft's `read`, and also each of basal's `basal_tools`.
    pub(super) fn grant_worker_codemode_with(&self, task_id: &str, basal_tools: &[&str]) {
        let mut basal = vec![json!({
            "name":"codemode","capabilities":[crate::persona::tool_gate::CODEMODE_CAPABILITY]
        })];
        basal.extend(basal_tools.iter().map(|name| json!({"name": name})));
        let composition = json!({"providers":[{"provider":"basal","tools":basal},
            {"provider":"aft","tools":[{"name":"read","capabilities":["code.read/v1"]}]}]});
        let value = json!({"composition":composition,"tool_items":[
            {"provider":"basal","preset":"","params":{},"optional":true},
            {"provider":"aft","preset":"worker","params":{}}
        ]});
        self.grant_worker_plan(task_id, &value);
    }

    /// Record `value` as the plan the worker's runner admitted.
    pub(super) fn grant_worker_plan(&self, task_id: &str, value: &Value) {
        let mut plan = crate::fetch_plan::admission::PlanRecord {
            identity: crate::fetch_plan::plan::plan_identity(value).unwrap(),
            composition_digest: "".into(),
            send_id: "test-send".into(),
            baseline: None,
            granted_capabilities: vec![],
        };
        let composition = crate::fetch_plan::plan::jcs_digest(&value["composition"]).unwrap();
        plan.record_baseline(value, json!({"composition_digest": composition}))
            .unwrap();
        let mut state = crate::llm_runner_consumer::LlmRunnerRunState {
            plan: Some(plan),
            ..Default::default()
        };
        state.send_requests.insert(
            "test-send".into(),
            crate::llm_runner_consumer::RecordedSend {
                send_id: "test-send".into(),
                request: json!({"plan":value}).into(),
                project_root: None,
                scope: None,
            },
        );
        self.store
            .set_task_substrate_run_json(
                task_id,
                Some(&serde_json::to_string(&state).unwrap()),
                NOW,
            )
            .unwrap();
    }
}

#[tokio::test]
async fn mason_runs_are_task_owned_without_an_agent_and_close_normally() {
    let f = Fixture::new();
    let scope = f.worker_scope("mason-task", "mason");
    f.grant_worker_codemode("mason-task");
    let reply = f.open(f.worker_request(&scope)).await.unwrap();
    assert_eq!(reply["preset"], SessionKind::Worker.aft_preset());
    assert_eq!(
        reply["catalog"],
        json!([{"module":"aft","tool":"read","op":"read"}])
    );
    let row = f.store.owned_run_scope("test-run").unwrap().unwrap();
    assert_eq!(row.agent_id, None);
    assert_eq!(row.task_id.as_deref(), Some("mason-task"));
    let calls = f.port.calls.lock().unwrap();
    let RunScopeChange::Open(record) = &calls[0] else {
        panic!("expected open")
    };
    let wire = serde_json::to_value(record).unwrap();
    assert!(wire["attributes"].get("agent_id").is_none());
    assert_eq!(wire["attributes"]["run_id"], "test-run");
    assert_eq!(wire["attributes"]["on_behalf_of_agent"], "agent_head");
    assert!(wire["attributes"].get("flow_id").is_none());
    assert!(wire["attributes"].get("delegates").is_none());
    assert_eq!(record.parent.as_ref().unwrap().scope_ref, scope.scope_ref);
    drop(calls);
    f.close().await.unwrap();
    assert_eq!(
        f.store
            .owned_run_scope("test-run")
            .unwrap()
            .unwrap()
            .lifecycle,
        RunScopeLifecycle::Terminal
    );
}

#[tokio::test]
async fn worker_open_needs_no_head_registry_row() {
    let f = Fixture::new();
    let scope = f.worker_scope("mason-init", "mason");
    f.grant_worker_codemode("mason-init");
    f.sql("DELETE FROM agent");
    // No head registry row is needed to open in the worker's task checkout.
    f.open(f.worker_request(&scope)).await.unwrap();
}

#[tokio::test]
async fn worker_opens_reject_agent_ids_and_conflicting_task_owners() {
    let f = Fixture::new();
    let first = f.worker_scope("mason-first", "mason");
    f.grant_worker_codemode("mason-first");
    for agent in [json!("agent_head"), Value::Null] {
        let mut request = f.worker_request(&first);
        request["agent_id"] = agent;
        assert_eq!(
            f.open(request).await.unwrap_err().code,
            "scope_owner_mismatch"
        );
    }
    f.open(f.worker_request(&first)).await.unwrap();
    f.sql("UPDATE codemode_run_scope SET task_id='another-owner' WHERE run_id='test-run'");
    assert_eq!(
        f.open(f.worker_request(&first)).await.unwrap_err().code,
        "run_id_conflict"
    );
    f.sql("UPDATE codemode_run_scope SET task_id='mason-first' WHERE run_id='test-run'");
    let second = f.worker_scope("mason-second", "mason");
    f.grant_worker_codemode("mason-second");
    assert_eq!(
        f.open(f.worker_request(&second)).await.unwrap_err().code,
        "run_id_conflict"
    );
    assert_eq!(
        f.store
            .owned_run_scope("test-run")
            .unwrap()
            .unwrap()
            .task_id
            .as_deref(),
        Some("mason-first")
    );
}

#[tokio::test]
async fn a_non_mason_worker_explore_binding_grants_only_the_allowlist_not_direct_codemode() {
    let f = Fixture::new();
    let worker = f.worker_scope("reader-task", "sidekick.reader");
    assert_eq!(
        f.open(f.worker_request(&worker)).await.unwrap_err().code,
        "not_granted"
    );
    let scope = f
        .store
        .register_sidekick_session_scope(
            &prefrontal_core_store::session_scope::NewSidekickScope {
                session: "worker-explore".into(),
                request_id: "sk_worker".into(),
                task_position: 1,
                binding_root: WORKER_CHECKOUT.into(),
                tools_json: r#"{"read":"aft"}"#.into(),
                parent_ref: Some(worker.scope_ref.clone()),
                expires_at_ms: Some(NOW + 100_000),
            },
            NOW,
        )
        .unwrap()
        .unwrap();
    f.port.view.send_modify(|view| {
        view.scopes
            .insert(scope.scope_ref.clone(), scope.scope_epoch);
    });
    let reply = f
        .open_on(&super::sidekick::ModuleCatalog, f.worker_request(&scope))
        .await
        .unwrap();
    assert_eq!(reply["catalog"], super::sidekick::allowlist());
    assert_eq!(reply["preset"], SessionKind::Reader.role_preset());
    let stored = f.store.owned_run_scope("test-run").unwrap().unwrap();
    assert_eq!(stored.agent_id, None);
    assert_eq!(stored.task_id.as_deref(), Some("reader-task"));
    assert_eq!(stored.invoking_ref, scope.scope_ref);
    assert_eq!(
        answer(&stored, "reader", BTreeMap::new()).unwrap()["catalog"],
        super::sidekick::allowlist()
    );
}

#[tokio::test]
async fn an_ungranted_mason_and_a_non_mason_with_a_recorded_grant_cannot_open_directly() {
    let f = Fixture::new();
    let mason = f.worker_scope("old-mason", "mason");
    assert_eq!(
        f.open(f.worker_request(&mason)).await.unwrap_err().code,
        "not_granted"
    );
    let reader = f.worker_scope("non-mason", "sidekick.reader");
    f.grant_worker_codemode("non-mason");
    assert_eq!(
        f.open(f.worker_request(&reader)).await.unwrap_err().code,
        "not_granted"
    );
    assert!(f.store.active_owned_run_scopes().unwrap().is_empty());
}

#[tokio::test]
async fn a_mason_grant_requires_intact_plan_admission_evidence() {
    for damage in ["missing_send", "wrong_identity", "wrong_baseline"] {
        let f = Fixture::new();
        let worker = f.worker_scope("evidence-mason", "mason");
        f.grant_worker_codemode("evidence-mason");
        let task = f.store.get_task("evidence-mason").unwrap().unwrap();
        let mut state: crate::llm_runner_consumer::LlmRunnerRunState =
            serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap();
        match damage {
            "missing_send" => {
                state.send_requests.clear();
                state.last_send = Some(crate::llm_runner_consumer::RecordedSend {
                    send_id: "later-steer".into(),
                    request: json!({}).into(),
                    project_root: None,
                    scope: None,
                });
            }
            "wrong_identity" => state.plan.as_mut().unwrap().identity = "wrong".into(),
            _ => {
                state.plan.as_mut().unwrap().baseline.as_mut().unwrap()["composition_digest"] =
                    json!("wrong")
            }
        }
        f.store
            .set_task_substrate_run_json(
                "evidence-mason",
                Some(&serde_json::to_string(&state).unwrap()),
                NOW,
            )
            .unwrap();
        assert_eq!(
            f.open(f.worker_request(&worker)).await.unwrap_err().code,
            "not_granted",
            "{damage}"
        );
        assert!(f.store.active_owned_run_scopes().unwrap().is_empty());
    }
}

#[tokio::test]
async fn a_worker_run_requires_the_daemon_capability_before_storage_or_emission() {
    for daemon_capabilities in [
        vec![],
        vec!["scope-on-behalf-of/v1", "agent-run-scopes/v1"],
        vec![crate::scope_owner::WORKER_RUNS_CAPABILITY],
    ] {
        let mut f = Fixture::new();
        let worker = f.worker_scope("unsupported-worker", "mason");
        f.grant_worker_codemode("unsupported-worker");
        let supported = daemon_capabilities.contains(&crate::scope_owner::WORKER_RUNS_CAPABILITY);
        Arc::get_mut(&mut f.port).unwrap().worker_runs_supported = supported;
        let result = f.open(f.worker_request(&worker)).await;
        if supported {
            result.unwrap();
            let calls = f.port.calls.lock().unwrap();
            let RunScopeChange::Open(record) = &calls[0] else {
                panic!("expected open")
            };
            assert_eq!(record.attributes.agent_id, None);
            assert_eq!(
                record.attributes.on_behalf_of_agent.as_deref(),
                Some("agent_head")
            );
            assert_eq!(record.attributes.run_id.as_deref(), Some("test-run"));
        } else {
            let error = result.unwrap_err();
            assert_eq!(error.code, "codemode_unavailable");
            assert_eq!(error.detail.unwrap()["reason"], "worker_runs_unsupported");
            assert!(f.store.active_owned_run_scopes().unwrap().is_empty());
            assert!(f.port.calls.lock().unwrap().is_empty());
            f.open(f.request()).await.unwrap();
        }
    }
}

/// The fixture catalog with `worker-runs/v1` removed from the first
/// `unsupported` modules (aft, then basal).
struct UnsupportedWorkerProvider {
    unsupported: usize,
}
#[async_trait]
impl FlowCatalogPort for UnsupportedWorkerProvider {
    async fn run_catalog(
        &self,
        _root: Option<&std::path::Path>,
        scope: &crate::flow_relay::HeadScope,
    ) -> Result<Vec<Value>, String> {
        assert_ne!(scope.session_id, "preflight");
        self.flow_catalog().await
    }
    async fn flow_catalog(&self) -> Result<Vec<Value>, String> {
        let mut modules = Catalog.flow_catalog().await?;
        for module in modules.iter_mut().take(self.unsupported) {
            module["capabilities"]["provides"] = json!([CAPABILITY]);
        }
        Ok(modules)
    }
}

#[tokio::test]
async fn a_worker_run_leaves_out_tools_whose_provider_lacks_worker_runs() {
    let f = Fixture::new();
    let worker = f.worker_scope("unsupported-provider-worker", "mason");
    f.grant_worker_codemode_with("unsupported-provider-worker", &["model"]);
    f.open_on(
        &UnsupportedWorkerProvider { unsupported: 1 },
        f.worker_request(&worker),
    )
    .await
    .unwrap();
    let stored = f.store.owned_run_scope("test-run").unwrap().unwrap();
    let catalog: Value = serde_json::from_str(&stored.catalog_json).unwrap();
    let modules = catalog
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["module"].as_str().unwrap())
        .collect::<Vec<_>>();
    // The worker is granted aft's read and basal's model; only aft lacks the
    // capability, so only its tool is left out.
    assert_eq!(modules, vec!["basal"]);
}

#[tokio::test]
async fn a_worker_run_with_no_supported_provider_is_refused_naming_them() {
    let f = Fixture::new();
    let worker = f.worker_scope("unsupported-provider-worker", "mason");
    f.grant_worker_codemode_with("unsupported-provider-worker", &["model"]);
    let error = f
        .open_on(
            &UnsupportedWorkerProvider { unsupported: 2 },
            f.worker_request(&worker),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "target_agent_run_unsupported");
    assert!(error.message.contains("aft, basal"), "{}", error.message);
    assert_eq!(error.detail.unwrap()["providers"], json!(["aft", "basal"]));
    assert!(f.store.active_owned_run_scopes().unwrap().is_empty());
    assert!(f.port.calls.lock().unwrap().is_empty());
}
