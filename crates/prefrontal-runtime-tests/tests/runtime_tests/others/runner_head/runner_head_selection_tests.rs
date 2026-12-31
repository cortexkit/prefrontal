use cortexkit_role_llm_runner::{
    capabilities,
    describe::{Major, RoleDescribe},
    service_tier::{Served, ServiceTier, Support},
};

mod catalog_model {
    use crate::runner_head::AdoptRequest;
    use std::sync::Arc;
    use subc_protocol::ErrorBody;
    use crate::runner_head::ModelRef;
    use std::sync::Mutex;
    use crate::runner_head_runtime::RunnerHeadPlanTarget;
    use crate::runner_head::RunnerHeadPort;
    use crate::runner_head_runtime::RunnerHeadStartBackend;
    use crate::runtime_tests::others::runner_head::fresh_start::selection::SelectionBackend;
    use serde_json::Value;
    use async_trait::async_trait;
    use serde_json::json;
    use crate::runtime_tests::others::runner_head::model;
    use crate::fetch_plan::plan;
    use crate::runner_head::select_plan_model;
    use crate::runtime_tests::others::runner_head::fresh_start::selection::selection_describe;
    use crate::runtime_tests::others::runner_head::fresh_start::selection::selection_fixture;
    include!("runner_head_catalog_model_tests.rs");
}

fn details_with_runner_catalog(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    params: Value,
    now: i64,
) -> Result<Value, crate::op_error::ManagerOpError> {
    let catalog = serde_json::from_str(include_str!(
        "../../../../../../test-vectors/agent-details-runner-harness-v1/catalog-entry-roles.json"
    ))
    .unwrap();
    crate::agent_details::build(
        store,
        params,
        now,
        &crate::agent_details::runner_harnesses_from_catalog(&[catalog]),
        &Default::default(),
    )
}

fn selection_describe() -> Value {
    let groups = [
        capabilities::PLANS,
        capabilities::HEAD_SELECTION,
        capabilities::SESSION_CHANGE,
        capabilities::SERVICE_TIER,
    ];
    let mut ops = cortexkit_role_llm_runner::REQUIRED_OPS
        .iter()
        .map(|op| op.to_string())
        .collect::<Vec<_>>();
    for (group, group_ops) in cortexkit_role_llm_runner::capabilities::GROUPS {
        if groups.contains(group) {
            ops.extend(group_ops.iter().map(|op| op.to_string()));
        }
    }
    json!(RoleDescribe::new(
        vec![Major::new(
            cortexkit_role_llm_runner::PROVIDES,
            ops,
            "stable"
        )],
        "test"
    )
    .with_capabilities(groups.iter().map(|group| group.to_string()).collect())
    .with_session_capabilities_from("baseline")
    .with_service_tiers(std::collections::BTreeMap::from([(
        "anthropic.messages".into(),
        Support::new(vec![ServiceTier::Fast], Served::Reported)
    )])))
}

fn selected_plan(model: &ModelRef, describe: &Value) -> plan::FetchPlan {
    let spec = plan::PlanSpec {
        system_text_items: vec![plan::head_persona_item(&model.plan_model())],
        ..Default::default()
    };
    let mut plan = plan::build_plan(&spec).unwrap();
    select_plan_model(&mut plan, describe, model).unwrap();
    plan
}

#[test]
fn head_selection_plan_carries_explicit_tier_and_matching_persona() {
    let mut model = model();
    model.service_tier = Some(ServiceTier::Fast);
    let plan = selected_plan(&model, &selection_describe());
    assert_eq!(
        plan.value["model"],
        json!({"provider":"anthropic","model":"claude-opus-5-5","variant":"high","service_tier":"fast"})
    );
    assert_eq!(
        plan.value["system_text_items"][0]["params"]["model"],
        json!({"provider":"anthropic","id":"claude-opus-5-5","variant":"high"})
    );
    assert_eq!(plan.identity, plan::plan_identity(&plan.value).unwrap());
    model.service_tier = None;
    assert_eq!(
        selected_plan(&model, &selection_describe()).value["model"]["service_tier"],
        "standard"
    );
}

#[test]
fn head_selection_legacy_plan_and_send_bytes_are_unchanged() {
    let spec = plan::PlanSpec {
        system_text_items: vec![plan::head_persona_item(&model().plan_model())],
        ..Default::default()
    };
    let original = plan::build_plan(&spec).unwrap();
    let mut legacy = original.clone();
    select_plan_model(&mut legacy, &describe(&["plans"]), &model()).unwrap();
    assert_eq!(
        serde_json::to_vec(&legacy.value).unwrap(),
        serde_json::to_vec(&original.value).unwrap()
    );
    assert_eq!(legacy.identity, original.identity);
    let send = json!({"send_id":"notice","model":model(),"prompt":"notice","mode":"steer"});
    let mut projected = core_send_request(send.clone(), &describe(&["plans"]));
    // The alternate projection is journal metadata, not part of the runner wire.
    projected.as_object_mut().unwrap().remove(crate::message_marks::ALTERNATE);
    assert_eq!(
        serde_json::to_vec(&projected).unwrap(),
        serde_json::to_vec(&send).unwrap()
    );
}

#[test]
fn head_selection_core_sends_do_not_override_model() {
    let describe = selection_describe();
    for send in [
        json!({"send_id":"notice","model":model(),"prompt":"notice"}),
        json!({"send_id":"status","model":model(),"tool_result":"status"}),
        json!({"send_id":"follow-up","model":model(),"prompt":"next"}),
    ] {
        let mut expected = send.clone();
        expected.as_object_mut().unwrap().remove("model");
        let mut projected = core_send_request(send, &describe);
        // The alternate projection is journal metadata, not part of the runner wire.
        projected.as_object_mut().unwrap().remove(crate::message_marks::ALTERNATE);
        assert_eq!(projected, expected);
    }
}

pub(super) struct SelectionBackend {
    base: Backend,
    describe: Value,
    replies: Arc<Mutex<std::collections::VecDeque<Result<Value, ErrorBody>>>>,
    /// Routing's answer about the chosen model.
    offered: Option<bool>,
}

impl SelectionBackend {
    pub(super) fn new(base: Backend) -> Self {
        Self {
            base,
            describe: selection_describe(),
            replies: Default::default(),
            offered: None,
        }
    }
}

struct SelectionPort {
    calls: Arc<Mutex<Vec<(String, Value)>>>,
    store: Arc<prefrontal_core_store::AlfonsoCoreStore>,
    agent_id: String,
    replies: Arc<Mutex<std::collections::VecDeque<Result<Value, ErrorBody>>>>,
    describe: Value,
}

#[async_trait]
impl RunnerHeadPort for SelectionPort {
    fn declared_capabilities(&self) -> Option<Vec<String>> {
        crate::runner_head::declared_groups(&self.describe)
    }

    fn declared_service_tiers(&self, provider: &str) -> Option<Value> {
        crate::runner_head::declared_service_tiers(&self.describe, provider)
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        let binding = self
            .store
            .runner_head_binding(&self.agent_id)
            .unwrap()
            .unwrap();
        assert!(binding.adopted_at_ms.is_some());
        self.calls
            .lock()
            .unwrap()
            .push((method.into(), params.clone()));
        if let Some(reply) = self.replies.lock().unwrap().pop_front() {
            return reply;
        }
        if method == "session.baseline" {
            return Ok(
                json!({"state":"ready", "baseline":{"accepted_generation":0,"applied_generation":0,"pending":null}}),
            );
        }
        assert_eq!(method, "session.refresh");
        assert_ne!(
            binding_model(&binding).unwrap().selection(),
            params["plan"]["model"],
            "selection must not be written before acceptance"
        );
        let describe = cortexkit_role_llm_runner::describe::check_describe(&self.describe).unwrap();
        cortexkit_role_llm_runner::head_selection::check_plan(
            &params["plan"],
            &describe,
            |model| {
                (model.provider == "anthropic" && model.model == "claude-opus-5-5")
                    .then(|| "anthropic.messages".into())
            },
        )
        .map_err(|problem| {
            ErrorBody::new("invalid_params", "stand-in runner refusal")
                .with_detail(problem.detail())
        })?;
        Ok(
            json!({"accepted_generation":params["generation"],"pending":{"generation":params["generation"],"policy":params["policy"]},"run_in_progress":false,"applies_from_next_run":true}),
        )
    }
}

#[async_trait]
impl RunnerHeadStartBackend for SelectionBackend {
    async fn target(&self, request: &AdoptRequest) -> Result<RunnerHeadPlanTarget, ErrorBody> {
        let mut target = self.base.target(request).await?;
        target.describe = self.describe.clone();
        target.port = Box::new(SelectionPort {
            calls: self.base.calls.clone(),
            store: self.base.store.clone(),
            agent_id: request.agent_id.clone(),
            replies: self.replies.clone(),
            describe: self.describe.clone(),
        });
        Ok(target)
    }
    async fn compose(
        &self,
        request: &AdoptRequest,
        target: &RunnerHeadPlanTarget,
        _: bool,
    ) -> Result<plan::FetchPlan, ErrorBody> {
        self.base.compositions.fetch_add(1, Ordering::SeqCst);
        let mut plan = selected_plan(&request.model, &target.describe);
        let revision = self.base.plan_revision.load(Ordering::SeqCst);
        if revision != 0 {
            plan.value["system_text_items"][0]["params"]["fixture_revision"] = json!(revision);
            plan.identity = plan::plan_identity(&plan.value).unwrap();
            // Without a fresh provider observation, refresh retains the old text item.
            plan.provider_observations.insert(
                plan::CORE_PROVIDER.into(),
                crate::fetch_plan::provider::ProviderObservation::Available,
            );
        }
        Ok(plan)
    }
    async fn offers(
        &self,
        _: &prefrontal_core_store::runner_head::RunnerHeadBinding,
        _: &ModelRef,
    ) -> Option<bool> {
        self.offered
    }
    async fn sync_binding(&self) -> Result<(), ErrorBody> {
        Ok(())
    }
    async fn register(&self, _: &prefrontal_core_store::runner_head::RunnerHeadBinding) {}
}

fn selection_fixture() -> (
    crate::manager_runtime::ManagerRuntime,
    SelectionBackend,
    Value,
    prefrontal_test_support::ScratchDir,
) {
    let (runtime, base, params, dir) = fixture(ResidenceHarness::OpenCode2);
    let agent_id = params["agent_id"].as_str().unwrap().to_owned();
    let plan = selected_plan(&model(), &describe(&["plans"]));
    base.store
        .record_runner_head_plan(
            &prefrontal_core_store::runner_head::RunnerHeadBinding {
                agent_id: agent_id.clone(),
                runner_module: "thalamus-harness".into(),
                harness: "opencode2".into(),
                native_session: "ses_operator_chosen".into(),
                project_root: dir.path().to_string_lossy().into(),
                model: json!(model()),
                plan: plan.value,
                plan_identity: plan.identity.clone(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            1,
        )
        .unwrap();
    base.store
        .mark_runner_head_adopted(&agent_id, &plan.identity, 2)
        .unwrap();
    let params = json!({"agent_id":agent_id,"model":{"provider":"anthropic","model":"claude-opus-5-5","variant":"medium","service_tier":"fast"}});
    (runtime, SelectionBackend::new(base), params, dir)
}

#[tokio::test]
async fn head_selection_set_model_stores_refreshes_immediately_once_and_reads_back() {
    let (runtime, backend, params, _dir) = selection_fixture();
    let id = params["agent_id"].as_str().unwrap();
    let result = runtime
        .runner_head_set_model_using(params.clone(), true, &backend)
        .await
        .unwrap();
    assert_eq!(result["model"], params["model"]);
    assert_eq!(result["changed"], true);
    assert_eq!(result["refresh"]["outcome"], "accepted");
    let stored = backend.base.store.runner_head_binding(id).unwrap().unwrap();
    assert_eq!(binding_model(&stored).unwrap().selection(), params["model"]);
    assert_eq!(stored.plan["model"], params["model"]);
    assert_eq!(
        stored.plan["system_text_items"][0]["params"]["model"],
        json!({"provider":"anthropic","id":"claude-opus-5-5","variant":"medium"})
    );
    assert!(stored.adopted_at_ms.is_some());
    let details =
        details_with_runner_catalog(&backend.base.store, json!({"agentId":id}), 4).unwrap();
    assert_eq!(details["runnerHeadModel"], params["model"]);
    let repeated = runtime
        .runner_head_set_model_using(params, true, &backend)
        .await
        .unwrap();
    assert_eq!(repeated["changed"], false);
    assert!(repeated["refresh"].is_null());
    assert_eq!(backend.base.compositions.load(Ordering::SeqCst), 0);
    let calls = backend.base.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "session.refresh");
    assert_eq!(calls[0].1["policy"], "immediately");
}

#[tokio::test]
async fn head_selection_set_model_omitted_standard_is_a_noop_for_old_binding() {
    let (runtime, backend, mut params, _dir) = selection_fixture();
    params["model"] = json!(model());
    let result = runtime
        .runner_head_set_model_using(params, true, &backend)
        .await
        .unwrap();
    assert_eq!(result["changed"], false);
    assert_eq!(result["model"]["service_tier"], "standard");
    assert!(backend.base.calls.lock().unwrap().is_empty());
    assert_eq!(backend.base.compositions.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn head_selection_set_model_refuses_invalid_shape_tier_and_nonoperator_before_writes() {
    let (runtime, backend, params, _dir) = selection_fixture();
    let before = backend
        .base
        .store
        .runner_head_binding(params["agent_id"].as_str().unwrap())
        .unwrap();
    assert_eq!(
        runtime
            .runner_head_set_model_using(params.clone(), false, &backend)
            .await
            .unwrap_err()
            .code,
        "operator_required"
    );
    for malformed in [
        json!({"service_tier":"turbo"}),
        json!({"provider":"a","model":"b","service_tier":"turbo"}),
        json!({"provider":"a","model":"b","extra":true}),
        json!({"provider":"","model":"b"}),
        json!({"provider":"a","model":"b","variant":3}),
    ] {
        let mut request = params.clone();
        request["model"] = malformed;
        assert_eq!(
            runtime
                .runner_head_set_model_using(request, true, &backend)
                .await
                .unwrap_err()
                .code,
            "invalid_params"
        );
    }
    assert_eq!(
        backend
            .base
            .store
            .runner_head_binding(params["agent_id"].as_str().unwrap())
            .unwrap(),
        before
    );
    assert!(backend.base.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn head_selection_set_model_refuses_nonrunner_and_unadvertised_capabilities() {
    let (runtime, mut backend, params, _dir) = selection_fixture();
    let id = params["agent_id"].as_str().unwrap();
    let before = backend.base.store.runner_head_binding(id).unwrap();
    backend.describe = describe(&["plans", "session_change"]);
    assert_eq!(
        runtime
            .runner_head_set_model_using(params.clone(), true, &backend)
            .await
            .unwrap_err()
            .code,
        "runner_head_head_selection_unadvertised"
    );
    backend.describe = selection_describe();
    backend.describe["capabilities"]
        .as_array_mut()
        .unwrap()
        .retain(|group| group != "session_change");
    assert_eq!(
        runtime
            .runner_head_set_model_using(params.clone(), true, &backend)
            .await
            .unwrap_err()
            .code,
        "runner_head_session_change_unadvertised"
    );
    assert_eq!(backend.base.store.runner_head_binding(id).unwrap(), before);
    let (unbound_runtime, unbound_backend, mut unbound_params, _unbound_dir) =
        fixture(ResidenceHarness::OpenCode2);
    unbound_params
        .as_object_mut()
        .unwrap()
        .remove("project_root");
    let backend = SelectionBackend {
        base: unbound_backend,
        describe: selection_describe(),
        replies: Default::default(),
        offered: None,
    };
    assert_eq!(
        unbound_runtime
            .runner_head_set_model_using(unbound_params, true, &backend)
            .await
            .unwrap_err()
            .code,
        "runner_head_not_runner_head"
    );
    assert!(backend.base.calls.lock().unwrap().is_empty());
}

/// A runner can take a model that no sign-in here offers, and the next turn then
/// fails. So the choice is refused before anything is sent.
#[tokio::test]
async fn a_model_that_the_list_does_not_offer_is_refused_at_the_choice() {
    let (runtime, mut backend, same_model, _dir) = selection_fixture();
    let mut params = same_model.clone();
    params["model"]["model"] = json!("claude-sonnet-5-2");
    let id = params["agent_id"].as_str().unwrap();
    let before = backend.base.store.runner_head_binding(id).unwrap();
    backend.offered = Some(false);
    let refused = runtime
        .runner_head_set_model_using(params.clone(), true, &backend)
        .await
        .unwrap_err();
    assert_eq!(refused.code, "invalid_params");
    assert_eq!(
        refused.detail.unwrap(),
        json!({"field":"plan.model","reason":"unsupported_model"})
    );
    assert_eq!(backend.base.store.runner_head_binding(id).unwrap(), before);
    let sent = |backend: &SelectionBackend| {
        let calls = backend.base.calls.lock().unwrap();
        calls.iter().any(|(method, _)| method == "session.refresh")
    };
    assert!(!sent(&backend));

    // While routing can't answer, the runner decides.
    backend.offered = None;
    runtime
        .runner_head_set_model_using(params.clone(), true, &backend)
        .await
        .unwrap_err();
    assert!(sent(&backend));

    // Another effort of the same model is the runner's to judge as well.
    backend.offered = Some(false);
    let changed = runtime
        .runner_head_set_model_using(same_model, true, &backend)
        .await
        .unwrap();
    assert_eq!(changed["changed"], true);
}

#[tokio::test]
async fn head_selection_set_model_relays_runner_refusals_and_keeps_old_selection() {
    let (runtime, backend, params, _dir) = selection_fixture();
    let id = params["agent_id"].as_str().unwrap();
    let before = backend.base.store.runner_head_binding(id).unwrap();
    let mut request = params.clone();
    request["model"]["model"] = json!("missing-model");
    let unsupported = runtime
        .runner_head_set_model_using(request, true, &backend)
        .await
        .unwrap_err();
    assert_eq!(unsupported.code, "invalid_params");
    assert_eq!(
        unsupported.message,
        "The program that this Fonso runs in can't use this model, so the Fonso keeps its current one."
    );
    assert_eq!(
        unsupported.detail.unwrap(),
        json!({"field":"plan.model","reason":"unsupported_model"})
    );
    let mut request = params.clone();
    request["model"]["service_tier"] = json!("ultrafast");
    let unsupported = runtime
        .runner_head_set_model_using(request, true, &backend)
        .await
        .unwrap_err();
    assert_eq!(unsupported.code, "invalid_params");
    assert_eq!(
        unsupported.message,
        "The program that this Fonso runs in can't use this model at this service tier, so the Fonso keeps its current model and tier."
    );
    assert_eq!(
        unsupported.detail.unwrap(),
        json!({"field":"plan.model.service_tier","reason":"unsupported_tier"})
    );
    backend.replies.lock().unwrap().extend([
        Ok(json!({"state":"ready", "baseline":{"accepted_generation":0,"applied_generation":0,"pending":null}})),
        Err(ErrorBody::new("session_busy", "stand-in runner refusal")),
    ]);
    let refused = runtime
        .runner_head_set_model_using(params.clone(), true, &backend)
        .await
        .unwrap_err();
    assert_eq!(
        refused.message,
        "The change wasn't accepted (session_busy), so the Fonso keeps its current model. Try again."
    );
    assert_eq!(backend.base.store.runner_head_binding(id).unwrap(), before);
    assert_eq!(backend.base.compositions.load(Ordering::SeqCst), 1);
    assert_eq!(
        backend
            .base
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(method, _)| method == "session.refresh")
            .count(),
        3
    );
}

#[tokio::test]
async fn head_selection_refused_tier_is_sent_again_once_the_runner_declares_it() {
    let (runtime, mut backend, mut params, _dir) = selection_fixture();
    let id = params["agent_id"].as_str().unwrap().to_owned();
    params["model"]["service_tier"] = json!("ultrafast");
    let refreshes = |backend: &SelectionBackend| {
        let calls = backend.base.calls.lock().unwrap();
        calls.iter().filter(|(method, _)| method == "session.refresh").count()
    };
    for _ in 0..2 {
        let refusal = runtime
            .runner_head_set_model_using(params.clone(), true, &backend)
            .await
            .unwrap_err();
        assert_eq!(refusal.detail.unwrap()["reason"], "unsupported_tier");
        assert_eq!(refreshes(&backend), 1);
    }

    // The runner's capability groups stay the same.
    backend.describe["service_tiers"]["anthropic.messages"]["levels"] =
        json!(["fast", "ultrafast"]);
    let changed = runtime
        .runner_head_set_model_using(params.clone(), true, &backend)
        .await
        .unwrap();
    assert_eq!(changed["changed"], true);
    assert_eq!(refreshes(&backend), 2);
    let stored = backend.base.store.runner_head_binding(&id).unwrap().unwrap();
    assert_eq!(binding_model(&stored).unwrap().selection(), params["model"]);
}

#[tokio::test]
async fn head_selection_unknown_refresh_reconciles_after_restart_without_resending() {
    let (runtime, backend, params, dir) = selection_fixture();
    let id = params["agent_id"].as_str().unwrap();
    let before = backend.base.store.runner_head_binding(id).unwrap().unwrap();
    backend
        .replies
        .lock()
        .unwrap()
        .push_back(Err(ErrorBody::new(
            "runner_head_outcome_unknown",
            "lost refresh reply",
        )));
    let lost = runtime
        .runner_head_set_model_using(params.clone(), true, &backend)
        .await
        .unwrap_err();
    assert_eq!(lost.code, "runner_head_outcome_unknown");
    assert_eq!(
        lost.message,
        "It isn't known yet whether the change arrived (runner_head_outcome_unknown). The Fonso may already use the new model. Look at it again in a minute before you try once more."
    );
    assert_eq!(
        backend.base.store.runner_head_binding(id).unwrap().unwrap(),
        before
    );
    assert_eq!(
        backend.base.store.typed_runner_head_journal(id, 1).unwrap().unwrap().outcome,
        Some(prefrontal_core_store::runner_head_typed::Outcome::Unknown)
    );
    drop(runtime);
    let runtime = crate::manager_runtime::ManagerRuntime::new_for_tests(
        backend.base.store.clone(),
        dir.path().join("subc.json"),
        dir.path().join("store.sqlite"),
        dir.path().to_owned(),
    );
    backend.replies.lock().unwrap().push_back(Ok(json!({"state":"ready", "baseline":{"accepted_generation":1,"applied_generation":1,"pending":null}})));
    let repeated = runtime
        .runner_head_set_model_using(params.clone(), true, &backend)
        .await
        .unwrap();
    assert_eq!(repeated["changed"], false);
    assert_eq!(repeated["model"], params["model"]);
    let binding = backend.base.store.runner_head_binding(id).unwrap().unwrap();
    assert_eq!(
        binding_model(&binding).unwrap().selection(),
        params["model"]
    );
    let inherited = resolve_prepare_request(
        &PrepareRequest {
            agent_id: id.into(),
            runner_module: None,
            project_root: None,
            model: None,
            hold_notices_minutes: None,
        },
        Some(&binding),
    )
    .unwrap();
    assert_eq!(inherited.model.selection(), params["model"]);
    assert_eq!(backend.base.compositions.load(Ordering::SeqCst), 0);
    let calls = backend.base.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .map(|(method, _)| method.as_str())
            .collect::<Vec<_>>(),
        ["session.refresh", "session.baseline"]
    );
}

mod vectors {
    include!("runner_head_plan_change_vectors.rs");
    mod flush_batch {
        use super::*;

        include!("runner_head_flush_batch_tests.rs");
    }
    mod model_moment {
        use super::*;

        include!("runner_head_model_moment_tests.rs");
    }
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use crate::runtime_tests::others::runner_head::fresh_start::Backend;
    use crate::runner_head::ModelRef;
    use crate::runner_head::OP_FLUSH;
    use crate::runner_head::OP_PENDING_CHANGES;
    use crate::runner_head::OP_SET_MODEL;
    use std::sync::atomic::Ordering;
    use crate::runtime_tests::others::runner_head::fresh_start::selection::SelectionBackend;
    use serde_json::Value;
    use crate::runner_head::binding_model;
    use crate::runtime_tests::others::runner_head::describe;
    use crate::runtime_tests::others::runner_head::fresh_start::selection::details_with_runner_catalog;
    use serde_json::json;
    use crate::runtime_tests::others::runner_head::model;


    use crate::runtime_tests::others::runner_head::fresh_start::selection::selected_plan;
    use crate::runtime_tests::others::runner_head::fresh_start::selection::selection_describe;

    use sha2::{Digest, Sha256};
    use std::collections::BTreeMap;
    use prefrontal_core_store::runner_head_typed::{Acknowledgement, Baseline, JournalEntry, Outcome, Policy, PreparedPlan, PreparedText, RefreshRequest};

    const HEAD: &str = "agent_00000011";
    const PLUGIN_HEAD: &str = "agent_00000022";

    fn pin_requested_time(dir: &prefrontal_test_support::ScratchDir, generation: i64) {
        assert_eq!(rusqlite::Connection::open(dir.join("store.sqlite")).unwrap()
            .execute("UPDATE runner_head_journal SET requested_at_ms=3 WHERE agent_id=?1 AND generation=?2", rusqlite::params![HEAD, generation]).unwrap(), 1);
    }

    fn accept_pending(
        store: &prefrontal_core_store::AlfonsoCoreStore,
        plan: &Value,
        text: Option<&PreparedText>,
    ) -> i64 {
        accept_pending_for(store, HEAD, plan, text)
    }

    fn accept_pending_for(
        store: &prefrontal_core_store::AlfonsoCoreStore,
        agent_id: &str,
        plan: &Value,
        text: Option<&PreparedText>,
    ) -> i64 {
        let binding = store.runner_head_binding(agent_id).unwrap().unwrap();
        let head = store.typed_runner_head_for(&binding).unwrap().unwrap();
        let identity = if plan == &binding.plan { binding.plan_identity.clone() } else {
            crate::fetch_plan::plan::plan_identity(plan).unwrap()
        };
        let plan = PreparedPlan::new(&identity, plan).unwrap();
        let policy = Policy::NotesUntilRebuild;
        let row = JournalEntry {
            policy: Some(policy), original_send_policy: Some(policy), requested_at_ms: Some(3),
            request: Some(RefreshRequest { urgency_cause: Some("explicit_override".into()), ..Default::default() }),
            snapshot: text.map(PreparedText::snapshot).unwrap_or_default(),
            ..Default::default()
        };
        let generation = store.reserve_typed_runner_head_refresh(&binding, &head, &head.state, &plan, row, text, 3).unwrap().unwrap();
        assert!(store.acknowledge_typed_runner_head_refresh(&binding, generation, Acknowledgement {
            outcome: Outcome::Accepted, reply: None, refused_runner_capabilities: None,
            accepted_plan: Some(&plan), head_change: None,
        }, 3).unwrap());
        generation
    }

    fn set_applied_text(store: &prefrontal_core_store::AlfonsoCoreStore, text: &PreparedText) {
        let binding = store.runner_head_binding(HEAD).unwrap().unwrap();
        let head = store.typed_runner_head_for(&binding).unwrap().unwrap();
        let mut next = head.state.clone();
        next.applied_system_text = text.snapshot();
        assert!(store.record_typed_runner_head_state(&binding, &head.state, &next, Some(text), 3).unwrap());
    }

    fn fixture() -> (
        crate::manager_runtime::ManagerRuntime,
        SelectionBackend,
        Value,
        prefrontal_test_support::ScratchDir,
    ) {
        let dir = prefrontal_test_support::ScratchDir::new("runner-head-selection-vectors");
        let path = dir.path().join("store.sqlite");
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "runner-head-selection-vectors",
                path.to_string_lossy(),
            ))
            .unwrap(),
        );
        let machine = store.ensure_local_machine_binding().unwrap();
        // Seed fixed identities before calling the handlers; captured replies keep their IDs.
        let conn = rusqlite::Connection::open(&path).unwrap();
        for (id, project, harness, address) in [
            (
                HEAD,
                "project-runner",
                "opencode2",
                r#"{"session":"ses_operator_chosen"}"#,
            ),
            (
                PLUGIN_HEAD,
                "project-plugin",
                "opencode",
                r#"{"server":"local","session":"plugin-head","version":1}"#,
            ),
        ] {
            conn.execute(
                    "INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
                     VALUES(?1,?1,'selection-head','head',?2,?3,?4,?5,3,'live',1,1)",
                    rusqlite::params![id, project, machine.machine_id, harness, address],
                ).unwrap();
        }
        drop(conn);
        let previous = ModelRef {
            model: "claude-sonnet-4-6".into(),
            variant: None,
            ..model()
        };
        let plan = selected_plan(&previous, &describe(&["plans"]));
        store
            .record_runner_head_plan(
                &prefrontal_core_store::runner_head::RunnerHeadBinding {
                    agent_id: HEAD.into(),
                    runner_module: "thalamus-harness".into(),
                    harness: "opencode2".into(),
                    native_session: "ses_operator_chosen".into(),
                    project_root: dir.path().to_string_lossy().into(),
                    model: json!(previous),
                    plan: plan.value,
                    plan_identity: plan.identity.clone(),
                    host_started_at_ms: None,
                    adopted_at_ms: None,
                },
                1,
            )
            .unwrap();
        store
            .mark_runner_head_adopted(HEAD, &plan.identity, 2)
            .unwrap();
        let runtime = crate::manager_runtime::ManagerRuntime::new_for_tests(
            store.clone(),
            dir.path().join("subc.json"),
            path,
            dir.path().to_owned(),
        );
        let backend = SelectionBackend {
            base: Backend {
                store,
                calls: Default::default(),
                fail_adopt_once: Default::default(),
                refusal_once: Default::default(),
                plan_revision: AtomicUsize::new(0),
                compositions: AtomicUsize::new(0),
                syncs: AtomicUsize::new(0),
                broca_describe: None,
                changing_transform: None,
                aft_calls: None,
                context_catalog_late: None,
                fail_sync_once: AtomicBool::new(false),
                registered: Default::default(),
            },
            describe: selection_describe(),
            replies: Default::default(),
            offered: None,
        };
        let params = json!({"agent_id":HEAD,"model":{"provider":"anthropic","model":"claude-opus-5-5","variant":"medium","service_tier":"fast"}});
        (runtime, backend, params, dir)
    }

    fn capture(
        vectors: &mut BTreeMap<String, Value>,
        name: &str,
        method: &str,
        params: Value,
        operator: bool,
        mut reply: Value,
    ) {
        // A head's working root is the fixture's scratch folder, which differs on
        // every run, so the sample names it by placeholder.
        if let Some(root) = reply.pointer_mut("/project/working_root") {
            *root = json!("$FIXTURE_ROOT");
        }
        assert!(vectors
            .insert(
                format!("{name}.json"),
                json!({"request":{"method":method,"params":params},"operator":operator,"reply":reply}),
            )
            .is_none());
    }

    #[tokio::test]
    async fn runner_head_set_model_vectors_match_real_handlers() {
        let mut vectors = BTreeMap::new();
        let (runtime, backend, params, _dir) = fixture();
        let previous = backend
            .base
            .store
            .runner_head_binding(HEAD)
            .unwrap()
            .unwrap();
        assert_ne!(
            binding_model(&previous).unwrap().model,
            params["model"]["model"]
        );
        assert_eq!(
            binding_model(&previous).unwrap().selection()["service_tier"],
            "standard"
        );
        let changed = runtime
            .runner_head_set_model_using(params.clone(), true, &backend)
            .await
            .unwrap();
        assert_eq!(changed["changed"], true);
        assert_eq!(changed["model"], params["model"]);
        // The reply carries the refresh's outcome only, never core's internal
        // refresh record, so the sample needs no normalized fields.
        assert_eq!(
            changed["refresh"],
            json!({"generation": 1, "outcome": "accepted", "policy": "immediately", "applies_from_next_run": true})
        );
        assert_eq!(backend.base.calls.lock().unwrap()[0].1["policy"], "immediately");
        assert_eq!(
            runtime.runner_head_pending_changes(json!({"agent_id":HEAD}), true).await.unwrap(),
            json!({"agent_id":HEAD,"pending":false,"tools_added":[],"tools_removed":[],"tools_changed":[],"system_text":[],"applied_generation":0})
        );
        capture(
            &mut vectors,
            "changed",
            OP_SET_MODEL,
            params.clone(),
            true,
            changed,
        );

        let unchanged = runtime
            .runner_head_set_model_using(params.clone(), true, &backend)
            .await
            .unwrap();
        assert_eq!(unchanged["changed"], false);
        assert_eq!(unchanged["refresh"], Value::Null);
        capture(
            &mut vectors,
            "unchanged",
            OP_SET_MODEL,
            params.clone(),
            true,
            unchanged,
        );
        assert_eq!(backend.base.calls.lock().unwrap().len(), 1);

        pin_requested_time(&_dir, 1);

        for (name, id) in [
            ("details-runner-head", HEAD),
            ("details-plugin-head", PLUGIN_HEAD),
        ] {
            let params = json!({"agentId":id});
            let details =
                details_with_runner_catalog(&backend.base.store, params.clone(), 4).unwrap();
            assert!(details.get("appliedRunnerHeadModel").is_none());
            if id == HEAD {
                assert_eq!(
                    details["runnerHeadModel"],
                    vectors["changed.json"]["reply"]["model"]
                );
                assert_eq!(details["runnerModule"], "thalamus-harness");
            } else {
                assert!(details.get("runnerHeadModel").is_none());
                assert!(details.get("runnerModule").is_none());
            }
            capture(
                &mut vectors,
                name,
                crate::agent_details::OP,
                params,
                true,
                details,
            );
        }

        {
            let (runtime, backend, params, _dir) = fixture();
            let store = &backend.base.store;
            let mut binding = store.runner_head_binding(HEAD).unwrap().unwrap();
            // Newer runners retain the model in the plan, unlike the legacy
            // binding used by the original details sample above.
            let applied = selected_plan(&binding_model(&binding).unwrap(), &selection_describe());
            binding.plan = applied.value;
            binding.plan_identity = applied.identity;
            store.record_runner_head_plan(&binding, 2).unwrap();
            store
                .mark_runner_head_adopted(HEAD, &binding.plan_identity, 2)
                .unwrap();

            runtime
                .runner_head_set_model_using(params.clone(), true, &backend)
                .await
                .unwrap();
            pin_requested_time(&_dir, 1);
            let details_params = json!({"agentId":HEAD});
            let details = details_with_runner_catalog(store, details_params.clone(), 4).unwrap();
            assert_eq!(details["pendingPlanChanges"], 0);
            assert_eq!(details["runnerHeadModel"], params["model"]);
            assert!(details.get("appliedRunnerHeadModel").is_none());
            assert!(details.get("pendingPlanChangesSince").is_none());
            capture(
                &mut vectors,
                "details-pending-model",
                crate::agent_details::OP,
                details_params.clone(),
                true,
                details,
            );

            let binding = store.runner_head_binding(HEAD).unwrap().unwrap();
            let head = store.typed_runner_head_for(&binding).unwrap().unwrap();
            let mut next = head.state.clone();
            next.details.baseline = Some(Baseline { applied_generation: 1, accepted_generation: Some(1), pending: None, pending_failure: None, extensions: Default::default() });
            assert!(store.record_typed_runner_head_state(&binding, &head.state, &next, None, 4).unwrap());
            let details = details_with_runner_catalog(store, details_params.clone(), 4).unwrap();
            assert_eq!(details["pendingPlanChanges"], 0);
            assert!(details.get("appliedRunnerHeadModel").is_none());

            let item = &binding.plan["system_text_items"][0];
            let text_entry = |text: &str| json!({"item":item,"text":text,"sha256":crate::persona::revision::sha256_hex_bytes(text.as_bytes())});
            set_applied_text(store, &PreparedText::new(&[text_entry("Old instruction.\n")]).unwrap());
            let pending = PreparedText::new(&[text_entry("New instruction.\n")]).unwrap();
            assert_eq!(accept_pending(store, &binding.plan, Some(&pending)), 2);
            let details = details_with_runner_catalog(store, details_params.clone(), 4).unwrap();
            assert_eq!(details["pendingPlanChanges"], 1);
            assert_eq!(details["runnerHeadModel"], params["model"]);
            assert_eq!(details["appliedRunnerHeadModel"], params["model"]);
            capture(
                &mut vectors,
                "details-pending-non-model",
                crate::agent_details::OP,
                details_params,
                true,
                details,
            );
        }

        for (name, code) in [
            ("refused-operator-required", "operator_required"),
            ("refused-invalid-shape", "invalid_params"),
            ("refused-blank-field", "invalid_params"),
            ("refused-bad-tier", "invalid_params"),
            ("refused-not-runner-head", "runner_head_not_runner_head"),
            ("refused-scope-mismatch", "runner_head_scope_mismatch"),
            (
                "refused-head-selection-unadvertised",
                "runner_head_head_selection_unadvertised",
            ),
            (
                "refused-session-change-unadvertised",
                "runner_head_session_change_unadvertised",
            ),
            ("refused-unsupported-model", "invalid_params"),
            ("refused-unsupported-tier", "invalid_params"),
        ] {
            let (runtime, mut backend, mut params, _dir) = fixture();
            let operator = name != "refused-operator-required";
            match name {
                "refused-invalid-shape" => params["model"]["extra"] = json!(true),
                "refused-blank-field" => params["model"]["provider"] = json!(" "),
                "refused-bad-tier" => params["model"]["service_tier"] = json!("turbo"),
                "refused-not-runner-head" => params["agent_id"] = json!(PLUGIN_HEAD),
                "refused-scope-mismatch" => {
                    let mut binding = backend
                        .base
                        .store
                        .runner_head_binding(HEAD)
                        .unwrap()
                        .unwrap();
                    binding.native_session = "ses_stale".into();
                    backend
                        .base
                        .store
                        .record_runner_head_plan(&binding, 3)
                        .unwrap();
                    backend
                        .base
                        .store
                        .mark_runner_head_adopted(HEAD, &binding.plan_identity, 3)
                        .unwrap();
                }
                "refused-head-selection-unadvertised" => {
                    backend.describe = describe(&["plans", "session_change"])
                }
                "refused-session-change-unadvertised" => backend.describe["capabilities"]
                    .as_array_mut()
                    .unwrap()
                    .retain(|group| group != "session_change"),
                "refused-unsupported-model" => params["model"]["model"] = json!("missing-model"),
                "refused-unsupported-tier" => params["model"]["service_tier"] = json!("ultrafast"),
                "refused-operator-required" => {}
                _ => unreachable!(),
            }
            let before = backend.base.store.runner_head_binding(HEAD).unwrap();
            let refusal = runtime
                .runner_head_set_model_using(params.clone(), operator, &backend)
                .await
                .unwrap_err();
            assert_eq!(refusal.code, code, "{name}");
            if name == "refused-unsupported-model" {
                assert_eq!(
                    refusal.detail,
                    Some(json!({"field":"plan.model","reason":"unsupported_model"}))
                );
            }
            if name == "refused-unsupported-tier" {
                assert_eq!(
                    refusal.detail,
                    Some(json!({"field":"plan.model.service_tier","reason":"unsupported_tier"}))
                );
            }
            assert_eq!(
                backend.base.store.runner_head_binding(HEAD).unwrap(),
                before,
                "{name}"
            );
            capture(
                &mut vectors,
                name,
                OP_SET_MODEL,
                params,
                operator,
                serde_json::to_value(refusal).unwrap(),
            );
        }
        model_moment::samples(&mut vectors).await;
        assert_eq!(vectors.len(), 22);

        let update = std::env::var_os("UPDATE_RUNNER_HEAD_SET_MODEL_VECTORS").is_some();
        let root = update.then(|| std::env::var_os("RUNNER_HEAD_SET_MODEL_VECTORS_OUTPUT")).flatten()
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors/runner-head-set-model-v1"));
        if update {
            std::fs::create_dir_all(&root).unwrap();
        }
        let mut sums = String::new();
        for (name, value) in vectors {
            let bytes = format!("{}\n", serde_json::to_string_pretty(&value).unwrap()).into_bytes();
            if update && std::fs::read(root.join(&name)).ok().as_deref() != Some(bytes.as_slice()) {
                std::fs::write(root.join(&name), &bytes).unwrap();
            }
            // Compared as text so a mismatch prints a readable diff, not byte arrays.
            assert_eq!(
                String::from_utf8_lossy(&std::fs::read(root.join(&name)).unwrap()),
                String::from_utf8_lossy(&bytes),
                "{name}"
            );
            sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
        }
        if update && std::fs::read_to_string(root.join("SHA256SUMS")).ok().as_deref() != Some(&sums) {
            std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
            sums
        );
    }

    #[tokio::test]
    async fn runner_head_flush_vectors_match_real_handlers() {
        let mut vectors = BTreeMap::new();
        let (runtime, backend, _, _dir) = fixture();
        let binding = backend.base.store.runner_head_binding(HEAD).unwrap().unwrap();
        assert_eq!(accept_pending(&backend.base.store, &binding.plan, None), 1);
        let details_params = json!({"agentId":HEAD});
        let details = details_with_runner_catalog(&backend.base.store, details_params.clone(), 4).unwrap();
        assert_eq!(details["pendingPlanChanges"], 1);
        assert_eq!(details["pendingPlanChangesSince"], 3);
        capture(&mut vectors, "details-pending", crate::agent_details::OP, details_params, true, details);
        backend.replies.lock().unwrap().extend([
            Ok(json!({"state":"ready","baseline":{"accepted_generation":1,"applied_generation":0,"pending":{"generation":1,"policy":"notes_until_rebuild"}}})),
            Ok(json!({"accepted_generation":2,"pending":{"generation":2,"policy":"immediately"},"run_in_progress":false,"applies_from_next_run":true})),
        ]);
        let params = json!({"agent_id":HEAD});
        let reply = runtime.runner_head_flush_using(params.clone(), true, &backend).await.unwrap();
        assert_eq!(reply, json!({"agent_id":HEAD,"generation":2,"applied_generation":0,"outcome":"accepted","run_in_progress":false,"applies_from_next_run":true}));
        let calls = backend.base.calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].0, "session.baseline");
        assert_eq!(calls[1].0, "session.refresh");
        assert_eq!(calls[1].1["policy"], "immediately");
        assert_eq!(calls[1].1["plan"], binding.plan);
        assert!(calls[1].1.get("system_note").is_none());
        drop(calls);
        assert_eq!(backend.base.compositions.load(Ordering::SeqCst), 0);
        capture(&mut vectors, "changed", OP_FLUSH, params.clone(), true, reply);

        let (runtime, backend, _, dir) = fixture();
        let store = &backend.base.store;
        let mut binding = store.runner_head_binding(HEAD).unwrap().unwrap();
        binding.plan["system_text_items"][0]["params"]["fixture_revision"] = json!("applied");
        binding.plan_identity = crate::fetch_plan::plan::plan_identity(&binding.plan).unwrap();
        store.record_runner_head_plan(&binding, 2).unwrap();
        store.mark_runner_head_adopted(HEAD, &binding.plan_identity, 2).unwrap();
        crate::persona_selection_test_support::publish_picker_catalog(&runtime, dir.path()).await;
        let selected = runtime.agent_set_persona(json!({"agent_id":HEAD,"persona":"@example/persona"}), Some("test:operator")).await.unwrap();
        assert_eq!(selected["plan_sent"], false);
        assert!(store.catalog_plan_is_pending(HEAD).unwrap());
        backend.replies.lock().unwrap().extend([
            Ok(json!({"accepted_generation":1,"pending":{"generation":1,"policy":"immediately"},"applies_from_next_run":true,"run_in_progress":false})),
            Ok(json!({"pending_generation":1})),
        ]);
        let reply = runtime.runner_head_flush_using(params.clone(), true, &backend).await.unwrap();
        assert_eq!(backend.base.compositions.load(Ordering::SeqCst), 1);
        assert_eq!(reply["outcome"], "accepted");
        capture(&mut vectors, "configured-persona", OP_FLUSH, params.clone(), true, reply);

        backend.base.calls.lock().unwrap().clear();
        backend.replies.lock().unwrap().extend([
            Ok(json!({"state":"ready","baseline":{"accepted_generation":1,"applied_generation":0,"pending":{"generation":1,"policy":"immediately"}}})),
            Ok(json!({"accepted_generation":2,"pending":{"generation":2,"policy":"immediately"},"applies_from_next_run":true,"run_in_progress":false})),
            Ok(json!({"pending_generation":2})),
        ]);
        let conditional = json!({"agent_id":HEAD,"pending_generation":1});
        let reply = runtime.runner_head_flush_using(conditional.clone(), true, &backend).await.unwrap();
        assert_eq!(reply, json!({"agent_id":HEAD,"generation":1,"applied_generation":0,"outcome":"already_pending","run_in_progress":false,"applies_from_next_run":true}));
        assert_eq!(backend.base.compositions.load(Ordering::SeqCst), 2);
        let calls = backend.base.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "session.baseline");
        drop(calls);
        capture(&mut vectors, "already_pending", OP_FLUSH, conditional, true, reply);

        {
            let (runtime, backend, _, _dir) = fixture();
            let binding = backend.base.store.runner_head_binding(HEAD).unwrap().unwrap();
            assert_eq!(accept_pending(&backend.base.store, &binding.plan, None), 1);
            backend.replies.lock().unwrap().extend([
                Ok(json!({"state":"ready","baseline":{"accepted_generation":1,"applied_generation":0,
                    "pending":{"generation":1,"policy":"notes_until_rebuild"},
                    "rungs":{"tools":["immediately","on_next_view"],"system_text":["immediately","on_next_view"]}}})),
                Ok(json!({"pending":{"generation":1,"policy":"on_next_view"}})),
            ]);
            let next_view_params = json!({"agent_id":HEAD,"when":"next_view","pending_generation":1});
            let first = runtime.runner_head_flush_using(next_view_params.clone(), true, &backend).await.unwrap();
            assert_eq!(first["outcome"], "accepted");
            assert_eq!(first["generation"], 1);
            assert_eq!(first["applies_from_next_run"], false);
            let mut baseline = next_view_baseline(true, true);
            baseline["baseline"]["pending"]["policy"] = json!("on_next_view");
            backend.replies.lock().unwrap().push_back(Ok(baseline));
            let repeated = runtime.runner_head_flush_using(next_view_params.clone(), true, &backend).await.unwrap();
            assert_eq!(repeated, json!({"agent_id":HEAD,"generation":1,"applied_generation":0,"outcome":"already_pending","run_in_progress":false,"applies_from_next_run":false}));
            let calls = backend.base.calls.lock().unwrap();
            assert_eq!(calls.last().unwrap().0, "session.baseline");
            drop(calls);
            capture(&mut vectors, "already_pending_next_view", OP_FLUSH, next_view_params, true, repeated);
        }

        let (runtime, backend, _, _dir) = fixture();
        let reply = runtime.runner_head_flush_using(params.clone(), true, &backend).await.unwrap();
        assert_eq!(reply, json!({"agent_id":HEAD,"generation":0,"applied_generation":0,"outcome":"unchanged","run_in_progress":false,"applies_from_next_run":false}));
        assert!(backend.base.calls.lock().unwrap().is_empty());
        capture(&mut vectors, "unchanged", OP_FLUSH, params, true, reply);
        for (name, agent, operator, code) in [
            ("refused-plugin-head", PLUGIN_HEAD, true, "runner_head_not_runner_head"),
            ("refused-non-operator", HEAD, false, "operator_required"),
        ] {
            let params = json!({"agent_id":agent});
            let refusal = runtime.runner_head_flush_using(params.clone(), operator, &backend).await.unwrap_err();
            assert_eq!(refusal.code, code);
            assert!(backend.base.calls.lock().unwrap().is_empty());
            capture(&mut vectors, name, OP_FLUSH, params, operator, serde_json::to_value(refusal).unwrap());
        }
        let plugin = details_with_runner_catalog(&backend.base.store, json!({"agentId":PLUGIN_HEAD}), 4).unwrap();
        assert!(plugin.get("pendingPlanChanges").is_none());
        assert!(plugin.get("pendingPlanChangesSince").is_none());
        for (name, text_changed, hash_only) in [
            ("pending-tools-and-text", true, false),
            ("pending-tools-only", false, false),
            ("pending-hash-only", true, true),
        ] {
            let (runtime, backend, _, _dir) = fixture();
            let binding = backend.base.store.runner_head_binding(HEAD).unwrap().unwrap();
            let mut applied = binding.plan.clone();
            applied["tool_items"] = json!([{"provider":"tools-provider","preset":"head","params":{}}]);
            applied["composition"]["providers"].as_array_mut().unwrap().push(json!({"provider":"tools-provider","tools":[{"name":"kept","capabilities":[]},{"name":"old_tool","capabilities":[]}]}));
            let mut pending = applied.clone();
            pending["composition"]["providers"].as_array_mut().unwrap().last_mut().unwrap()["tools"][1]["name"] = json!("new_tool");
            let item = &applied["system_text_items"][0];
            let text_entry = |text: &str| json!({"item":item,"text":text,"sha256":crate::persona::revision::sha256_hex_bytes(text.as_bytes())});
            let before = text_entry("Keep this line.\nOld instruction.\n");
            let mut after = if text_changed { text_entry("Keep this line.\nNew instruction.\n") } else { before.clone() };
            if hash_only {
                after = text_entry(&"x".repeat(65537));
                after.as_object_mut().unwrap().remove("text");
            }
            let mut applied_binding = binding;
            applied_binding.plan = applied;
            applied_binding.plan_identity = crate::fetch_plan::plan::plan_identity(&applied_binding.plan).unwrap();
            let store = &backend.base.store;
            store.record_runner_head_plan(&applied_binding, 2).unwrap();
            store.mark_runner_head_adopted(HEAD, &applied_binding.plan_identity, 2).unwrap();
            set_applied_text(store, &PreparedText::new(&[before]).unwrap());
            assert_eq!(accept_pending(store, &pending, Some(&PreparedText::new(&[after]).unwrap())), 1);
            let params = json!({"agent_id":HEAD});
            let reply = runtime.runner_head_pending_changes(params.clone(), true).await.unwrap();
            assert_eq!(reply["pending"], true);
            assert_eq!(reply["tools_added"], json!(["new_tool"]));
            assert_eq!(reply["tools_removed"], json!(["old_tool"]));
            if text_changed {
                assert_eq!(reply["system_text"][0]["change"], "changed");
                assert_eq!(reply["system_text"][0].get("diff").is_none(), hash_only);
                if !hash_only { assert_eq!(reply["system_text"][0]["diff"], "--- applied\n+++ pending\n@@ -1,2 +1,2 @@\n Keep this line.\n-Old instruction.\n+New instruction.\n"); }
            } else { assert_eq!(reply["system_text"], json!([])); }
            assert!(backend.base.calls.lock().unwrap().is_empty(), "query must not fetch providers");
            capture(&mut vectors, name, OP_PENDING_CHANGES, params, true, reply);
        }
        let (runtime, backend, _, _dir) = fixture();
        let params = json!({"agent_id":HEAD});
        let reply = runtime.runner_head_pending_changes(params.clone(), true).await.unwrap();
        assert_eq!(reply, json!({"agent_id":HEAD,"pending":false,"tools_added":[],"tools_removed":[],"tools_changed":[],"system_text":[],"applied_generation":0}));
        capture(&mut vectors, "pending-none", OP_PENDING_CHANGES, params.clone(), true, reply);
        assert_eq!(runtime.runner_head_pending_changes(params, false).await.unwrap_err().code, "operator_required");
        assert_eq!(runtime.runner_head_pending_changes(json!({"agent_id":PLUGIN_HEAD}), true).await.unwrap_err().code, "runner_head_not_runner_head");
        assert!(backend.base.calls.lock().unwrap().is_empty());
        flush_batch::capture_batch_vectors(&mut vectors).await;
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/runner-head-flush-v1");
        let destination = std::env::var_os("UPDATE_RUNNER_HEAD_FLUSH_VECTORS");
        let update = destination.is_some();
        let root = destination.filter(|value| value != "1").map_or(root, std::path::PathBuf::from);
        if update { std::fs::create_dir_all(&root).unwrap(); }
        let mut sums = String::new();
        for (name, value) in vectors {
            let bytes = format!("{}\n", serde_json::to_string_pretty(&value).unwrap()).into_bytes();
            if update { std::fs::write(root.join(&name), &bytes).unwrap(); }
            let recorded = std::fs::read(root.join(&name)).unwrap();
            let historical: Value = serde_json::from_slice(&recorded).unwrap();
            assert_eq!(crate::test_paths::current_sample_identity(&historical), crate::test_paths::current_sample_identity(&value), "{name}");
            sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&recorded)));
        }
        if update { std::fs::write(root.join("SHA256SUMS"), &sums).unwrap(); }
        assert_eq!(std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(), sums);
    }
}
