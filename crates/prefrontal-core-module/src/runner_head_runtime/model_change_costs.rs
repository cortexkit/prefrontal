use super::{
    declares_group, refuse, ManagerRuntime, PlanControl, RunnerHeadPlanTarget,
    RunnerHeadStartBackend,
};
use crate::runner_head::{model_moment, AdoptRequest, ModelRef};
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

pub(super) fn invalid_params() -> ErrorBody {
    refuse("invalid_params", "Send agent_id and model: {provider, model, variant?, service_tier?}, with no other fields. service_tier is standard, fast or ultrafast.")
}

pub(super) fn blank_model() -> ErrorBody {
    refuse(
        "invalid_params",
        "agent_id, provider and model can't be blank, and neither can variant when it's sent.",
    )
}

pub(super) fn check_target(
    binding: &RunnerHeadBinding,
    target: &RunnerHeadPlanTarget,
) -> Result<(), ErrorBody> {
    if target.native_session != binding.native_session {
        return Err(refuse(
            "runner_head_scope_mismatch",
            "This head moved to another session since core recorded its runner, so the change wasn't sent. Try again.",
        ));
    }
    Ok(())
}

impl ManagerRuntime {
    pub async fn runner_head_model_change_costs(
        &self,
        params: Value,
        operator: bool,
    ) -> Result<Value, ErrorBody> {
        self.runner_head_model_change_costs_using(params, operator, self)
            .await
    }

    pub async fn runner_head_model_change_costs_using(
        &self,
        params: Value,
        operator: bool,
        backend: &dyn RunnerHeadStartBackend,
    ) -> Result<Value, ErrorBody> {
        if !operator {
            return Err(refuse(
                "operator_required",
                "Only the operator can read what another model would cost a head.",
            ));
        }
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            agent_id: String,
            model: ModelRef,
        }
        let request: Request = serde_json::from_value(params).map_err(|_| invalid_params())?;
        if request.agent_id.trim().is_empty() || !request.model.is_valid() {
            return Err(blank_model());
        }
        let binding = self.plan_control_binding(&request.agent_id, PlanControl::InspectOrFlush)?;
        let target = backend
            .target(&AdoptRequest {
                agent_id: request.agent_id.clone(),
                runner_module: binding.runner_module.clone(),
                project_root: binding.project_root.clone(),
                model: request.model.clone(),
            })
            .await?;
        if target.native_session != binding.native_session {
            return Err(refuse(
                "runner_head_scope_mismatch",
                "This head moved to another session since core recorded its runner, so its costs couldn't be read. Try again.",
            ));
        }
        let mut reply = if declares_group(&target.describe, model_moment::GROUP)
            && model_moment::session_supports(
                &target.port.call(model_moment::BASELINE, json!({})).await?,
            ) {
            target
                .port
                .call(
                    model_moment::COSTS,
                    json!({"model": request.model.selection()}),
                )
                .await?
        } else {
            let current = crate::runner_head::binding_model(&binding)?;
            model_moment::unsupported_costs(&current, &request.model)
        };
        if !reply.is_object() {
            return Err(refuse(
                "runner_head_reply_invalid",
                "The runner's answer about the costs of another model couldn't be read. Nothing was changed. Try again.",
            ));
        }
        reply["agent_id"] = json!(request.agent_id);
        Ok(reply)
    }
}
