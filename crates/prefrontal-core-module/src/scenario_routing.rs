use prefrontal_core::manager::substrate::WorkerSubstrate;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use crate::{
    manager_runtime::ManagerRuntime,
    routing_cooldown::{RouteSelectInput, RouteSelectResult},
    routing_wire::RouteOutcome,
    scenario::Auth,
};

fn refuse(code: &str) -> ErrorBody {
    let message = match code {
        "scenario_routing_unavailable" => {
            "Core couldn't get a routing decision for this paid-key probe, so nothing was sent. Try again."
        }
        "scenario_routing_invalid" => {
            "Routing's answer for this paid-key probe wasn't a live pinned decision for the probe's model, so nothing was sent. Reset the probe to select again."
        }
        "scenario_store" => {
            "Core couldn't read or write this probe's routing decision, so nothing was sent. Try again."
        }
        _ => "The paid-key probe's routing step was refused.",
    };
    ErrorBody::new(code, message)
}

// Serializes reading, selecting and replacing a probe's stored decision, so a
// send and a reset never select two decisions for one probe at once. It is
// held only around that bookkeeping, never across a start, a fresh session or
// a runner send: those can reach a probe send again (a first send after a
// start), and a lock held across them deadlocks every later reset and send.
pub(crate) static ROUTING_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn scenario_route_input(
    agent: &str,
    root: &str,
    model: &crate::runner_head::ModelRef,
    pool: &str,
) -> RouteSelectInput {
    RouteSelectInput {
        project_root: Some(root.into()),
        tier_consumer: None,
        service_tier: None,
        target_agent: agent.into(),
        consumer: Some(prefrontal_core::module_name!(".scenario").into()),
        executor: Some(WorkerSubstrate::Broca),
        workload: None,
        completion: None,
        pin: Some(json!(format!("{pool}/{}", model.model))),
        pin_origin: Some(cortexkit_role_routing::select::PinOrigin::User),
        pin_fallback: None,
        requirements: json!({"iq":30,"eq":0}),
        available_models: Vec::new(),
        substrate: Some(WorkerSubstrate::Broca),
        exclude_route_keys: Vec::new(),
        required_capabilities: None,
        subscription_keys: Vec::new(),
        prefer_prompt_cache: false,
        task_id: None,
        task_ref: None,
        parent_session_id: None,
        send_id: None,
        concurrency_slots: None,
    }
}

/// Routing names the upstream provider and model; the variant and service tier
/// the probe was reset with stay unless routing names its own.
fn use_runner_model(target: &mut Value, runner_model: &Value) {
    let mut model = runner_model.clone();
    for key in ["variant", "service_tier"] {
        if model.get(key).is_none() {
            if let Some(value) = target.get(key).cloned() {
                model[key] = value;
            }
        }
    }
    *target = model;
}

/// The model a paid-key probe starts on: routing's upstream provider and model
/// (a pool such as `anthropic-platform` names an `anthropic` model), with the
/// variant and tier the reset asked for. Broca runs a first send on the plan's
/// model and refuses it (`plan_model_mismatch`) unless every item that names a
/// model names the same one, so the plan is composed with this model rather
/// than patched at send time.
pub(crate) fn runner_model(
    route: &Value,
    requested: &crate::runner_head::ModelRef,
) -> Result<crate::runner_head::ModelRef, ErrorBody> {
    let runner = &route["runner_model"];
    let text = |key: &str| {
        runner[key]
            .as_str()
            .filter(|value| !value.trim().is_empty())
            .map(str::to_owned)
    };
    Ok(crate::runner_head::ModelRef {
        provider: text("provider").ok_or_else(|| refuse("scenario_routing_invalid"))?,
        model: text("model").ok_or_else(|| refuse("scenario_routing_invalid"))?,
        variant: text("variant").or_else(|| requested.variant.clone()),
        service_tier: requested.service_tier,
    })
}

fn selection_error(error: String) -> ErrorBody {
    if let Some(body) = crate::routing_cooldown::v1_select_refusal(&error) {
        return ErrorBody::new(body.code.as_str(), body.message)
            .with_detail(Value::Object(body.detail));
    }
    refuse("scenario_routing_unavailable")
}

fn decision_record(selection: RouteSelectResult) -> Result<Value, ErrorBody> {
    let mut record = selection.selected.prompt_params;
    if record["pin_outcome"] != "pinned"
        || !record["expires_at_ms"]
            .as_i64()
            .is_some_and(|expiry| expiry > crate::clock::now_ms())
        || record["runner_model"]["provider"].as_str().is_none()
        || record["runner_model"]["model"].as_str().is_none()
        || record["providerID"].as_str().is_none()
        || record["modelID"].as_str().is_none()
    {
        return Err(refuse("scenario_routing_invalid"));
    }
    record["decisionID"] = json!(selection.decision_id);
    Ok(record)
}

impl ManagerRuntime {
    pub(crate) async fn project_scenario_route(
        &self,
        binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
        send: &mut Value,
        allow_selection: bool,
    ) -> Result<(), ErrorBody> {
        if binding.runner_module != crate::session_ref::BROCA_RUNNER {
            return Ok(());
        }
        let Some(auth) = self
            .store
            .runner_head_auth(&binding.agent_id)
            .map_err(|_| refuse("scenario_store"))?
        else {
            return Ok(());
        };
        let parsed: Auth =
            serde_json::from_value(auth.clone()).map_err(|_| refuse("scenario_store"))?;
        if parsed.routing_pool()?.is_none() {
            return Ok(());
        }
        let _routing = ROUTING_LOCK.lock().await;
        let route = self
            .store
            .scenario_route(&binding.agent_id)
            .map_err(|_| refuse("scenario_store"))?;
        let route = match route {
            Some(route)
                if route["expires_at_ms"]
                    .as_i64()
                    .is_some_and(|expiry| expiry > crate::clock::now_ms()) =>
            {
                route
            }
            _ if !allow_selection => return Err(refuse("scenario_routing_invalid")),
            _ => {
                let selected = self
                    .select_scenario_route(
                        binding,
                        &crate::runner_head::binding_model(binding)?,
                        Some(&parsed),
                    )
                    .await;
                match selected {
                    Ok(Some(route)) => {
                        self.replace_scenario_route(&binding.agent_id, Some(&route), None)
                            .await?;
                        route
                    }
                    Ok(None) => return Err(refuse("scenario_routing_invalid")),
                    Err(error) => {
                        self.replace_scenario_route(&binding.agent_id, None, Some(&error))
                            .await?;
                        return Err(error);
                    }
                }
            }
        };
        crate::llm_runner_consumer::attach_routing_send(
            send,
            route["decisionID"]
                .as_str()
                .ok_or_else(|| refuse("scenario_routing_invalid"))?,
            route["providerID"]
                .as_str()
                .ok_or_else(|| refuse("scenario_routing_invalid"))?,
            route["modelID"]
                .as_str()
                .ok_or_else(|| refuse("scenario_routing_invalid"))?,
        );
        if let Some(pool) = route["runner"].get("pool") {
            send["auth"]["pool"] = pool.clone();
        }
        // A first send carries the plan the probe was reset with, which already
        // names routing's upstream model (see `runner_model`); it must go out as
        // stored. A runner that takes the head's model from its plan has had
        // `model` removed from the send, and the plan's model already names
        // routing's model with the reset's variant. Writing one back would
        // override the plan with a model that has no variant. Only a send that
        // still names its own model has it replaced.
        if send.get("plan").is_none() && send.get("model").is_some_and(Value::is_object) {
            use_runner_model(&mut send["model"], &route["runner_model"]);
        }
        Ok(())
    }

    pub(crate) async fn select_scenario_route(
        &self,
        binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
        model: &crate::runner_head::ModelRef,
        auth: Option<&Auth>,
    ) -> Result<Option<Value>, ErrorBody> {
        if binding.runner_module != crate::session_ref::BROCA_RUNNER {
            return Ok(None);
        }
        let Some(pool) = auth.map(Auth::routing_pool).transpose()?.flatten() else {
            return Ok(None);
        };
        let selected = self
            .routing_recorder()
            .select_route(scenario_route_input(
                &binding.agent_id,
                &binding.project_root,
                model,
                pool,
            ))
            .await
            .map_err(selection_error)?;
        decision_record(selected).map(Some)
    }

    pub(crate) async fn replace_scenario_route(
        &self,
        agent: &str,
        route: Option<&Value>,
        failure: Option<&ErrorBody>,
    ) -> Result<(), ErrorBody> {
        let old = self
            .store
            .scenario_route(agent)
            .map_err(|_| refuse("scenario_store"))?;
        if old.is_none() && route.is_none() {
            return Ok(());
        }
        let end = old.as_ref().map(|old| {
            let mut end = crate::routing_report::end_report(
                old["decisionID"].as_str().unwrap_or_default(),
                RouteOutcome::Completed,
                None,
            );
            if let Some(failure) = failure {
                end.report.outcome = cortexkit_role_routing::report::Outcome::Failed;
                end.report.runner_code = Some(failure.code.clone());
            }
            serde_json::to_string(&end).expect("routing report serializes")
        });
        self.store
            .replace_scenario_route(agent, route, end.as_deref(), crate::clock::now_ms())
            .map_err(|_| refuse("scenario_store"))?;
        if old.is_none() {
            return Ok(());
        }
        let context = old.as_ref().map(Value::to_string);
        let recorder =
            crate::routing_cooldown::context_recorder(&self.routing_recorder(), context.as_deref());
        // Delivery retries use the durable worker report outbox, never a new
        // per-run report. Broca owns the runs and their usage.
        crate::routing_report::sweep(&self.store, &recorder, crate::clock::now_ms())
            .await
            .map_err(|_| refuse("scenario_store"))
    }
}
