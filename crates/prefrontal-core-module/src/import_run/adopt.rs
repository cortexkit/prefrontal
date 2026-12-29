use std::path::Path;
use std::time::Duration;

use prefrontal_base::agent_hire::catalog::{fresh_install, INSTALL_WAIT};
use prefrontal_base::import_run::{OwnerCall, OwnerRequest};
use prefrontal_base::persona::catalog::loader::head_persona_package;
use prefrontal_core_store::{import_run::ImportBinding, runner_head::RunnerHeadBinding};
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use crate::entorhinal_sessions::{self, Registration};
use crate::runner_head::{self, RunnerHeadPort, OP_HOST_START, OP_SESSION_ADOPT};

use super::super::{
    check_runner_head_describe, runner_capabilities, RunnerHeadStartBackend, SubcRunnerHeadPort,
    RUNNER_HEAD_CALL_TIMEOUT,
};
use super::wire::{self, Result, WireError};
use super::{agent, binding, prior, Clients, BROCA, MAGIC_CONTEXT};

const PERSONA_READ_POLL: Duration = Duration::from_secs(2);

pub(super) fn runner_binding(req: &OwnerRequest<'_>) -> Result<RunnerHeadBinding> {
    binding(req)?
        .runner_binding(agent(req)?)
        .ok_or(WireError::MissingCheckpoint("native session"))
}

// The driver journals these effects separately, including the local effects.
// In particular, record success commits the binding before sync can begin.
#[async_trait::async_trait]
trait Effects: Send + Sync {
    async fn compose_plan(&self, binding: &RunnerHeadBinding) -> Result<ImportPlan>;
    async fn approve(&self, root: &str, project: &str) -> Result<()>;
    async fn sync(&self) -> Result<()>;
    async fn runner_call(
        &self,
        binding: &RunnerHeadBinding,
        op: &str,
        params: Value,
    ) -> Result<Value>;
    async fn await_first_send(&self, binding: &RunnerHeadBinding) -> Result<()>;
    async fn register(&self, binding: &RunnerHeadBinding) -> Result<()>;
    async fn adopt_imported_chat(
        &self,
        binding: &RunnerHeadBinding,
    ) -> std::result::Result<(), ErrorBody>;
}

struct ImportPlan {
    value: Value,
    identity: String,
    routes: Option<prefrontal_core_store::runner_head_typed::RouteProjection>,
    catalog_guard: Option<prefrontal_core_store::catalog_plan::Guard>,
    declares_adopt: bool,
}

async fn compose(effects: &dyn Effects, req: &OwnerRequest<'_>) -> Result<(ImportBinding, Value)> {
    let plan = effects.compose_plan(&runner_binding(req)?).await?;
    let mut binding = binding(req)?.clone();
    binding.plan = plan.value;
    binding.plan_identity = plan.identity;
    binding.route_projection = plan.routes;
    binding.catalog_guard = plan.catalog_guard;
    Ok((binding, json!({"declares_adopt": plan.declares_adopt})))
}

async fn adopt(effects: &dyn Effects, req: &OwnerRequest<'_>) -> Result<Value> {
    use OwnerCall::*;
    let binding = runner_binding(req)?;
    match req.call {
        Record => {
            effects
                .approve(&binding.project_root, &req.row.project_id)
                .await?
        }
        SyncBinding => effects.sync().await?,
        HostStart | SessionAdopt => {
            let (op, params) = runner_request(req, &binding)?;
            let reply = effects.runner_call(&binding, op, params).await?;
            runner_head::check_applied(op, &reply, &binding.plan_identity)
                .map_err(runtime_error)?;
            return Ok(reply);
        }
        AwaitFirstSend => effects.await_first_send(&binding).await?,
        RegisterSession => {
            effects.register(&binding).await?;
            if binding.runner_module == BROCA {
                // AwaitFirstSend is already journaled. If adoption fails or
                // its reply is lost, the completed import can be retried later.
                if let Err(error) = effects.adopt_imported_chat(&binding).await {
                    super::super::imported_chat::log_adopt_failure(&binding.agent_id, &error);
                }
            }
        }
        _ => unreachable!("not an adopt effect"),
    }
    Ok(Value::Null)
}

pub(super) fn runner_request(
    req: &OwnerRequest<'_>,
    binding: &RunnerHeadBinding,
) -> Result<(&'static str, Value)> {
    if binding.runner_module == BROCA {
        return Err(WireError::MissingCheckpoint("Thalamus binding"));
    }
    let (op, mut params) = match req.call {
        OwnerCall::HostStart => {
            if binding.plan["compaction_item"]["provider"] != MAGIC_CONTEXT {
                // A plain plan cannot start the imported view. Retrying a stale plan recomposes it.
                return Err(WireError::refusal("plan_stale"));
            }
            let model = runner_head::binding_model(binding).map_err(WireError::module)?;
            (
                OP_HOST_START,
                runner_head::host_start_request(&binding.plan, &binding.plan_identity, &model),
            )
        }
        OwnerCall::SessionAdopt => {
            if prior(req, OwnerCall::Compose)?["declares_adopt"] != true {
                return Err(WireError::refusal("adopt_pending"));
            }
            (
                OP_SESSION_ADOPT,
                runner_head::adopt_request(&binding.plan, &binding.plan_identity),
            )
        }
        _ => unreachable!("not a Thalamus runner request"),
    };
    // These operations call their idempotency key send_id, not request_key.
    params["send_id"] = json!(req.request_key);
    Ok((op, params))
}

impl Clients {
    pub(super) async fn compose(&self, req: &OwnerRequest<'_>) -> Result<(ImportBinding, Value)> {
        compose(self, req).await
    }

    pub(super) async fn adopt(&self, req: &OwnerRequest<'_>) -> Result<Value> {
        adopt(self, req).await
    }

    pub(super) async fn bound(
        &self,
        req: &OwnerRequest<'_>,
        op: &str,
        params: Value,
    ) -> Result<Value> {
        let binding = runner_binding(req)?;
        let (port, _) = self
            .runtime
            .staged_runner_port(&binding, true)
            .await
            .map_err(|_| WireError::Transport)?;
        bound_call(&port, op, params).await
    }
}

async fn bound_call(port: &SubcRunnerHeadPort, op: &str, params: Value) -> Result<Value> {
    let mut options = wire::options();
    if op == OP_HOST_START {
        options.timeout = RUNNER_HEAD_CALL_TIMEOUT;
    }
    wire::decode_call(
        port.request_staged_history(op, wire::body("method", op, params), options)
            .await,
    )
}

impl Clients {
    async fn persona_is_installed(&self, agent_id: &str) -> bool {
        let Ok(Some(agent)) = self.runtime.store.get_agent_row(agent_id) else {
            return false;
        };
        let package = head_persona_package(agent.persona_ref.as_deref());
        fresh_install(self.runtime.persona.catalog_consumer(), INSTALL_WAIT)
            .await
            .is_ok_and(|target| target.locked.iter().any(|pin| pin.name == package))
    }
}

#[async_trait::async_trait]
impl Effects for Clients {
    async fn compose_plan(&self, binding: &RunnerHeadBinding) -> Result<ImportPlan> {
        // History can be retried before the project has a confirmed folder.
        // Plan composition must wait until the restored head has a confirmed folder.
        match self
            .runtime
            .store
            .restored_head_waits_for_folder(&binding.agent_id)
        {
            Ok(false) => {}
            Ok(true) => return Err(WireError::Running(PERSONA_READ_POLL, None)),
            Err(_) => return Err(WireError::Transport),
        }
        // Agent creation can record only a project root, without a session.
        // Compose against the session installed and staged on this import row.
        let (mut port, scope) = self
            .runtime
            .staged_runner_port(binding, true)
            .await
            .map_err(|_| WireError::Transport)?;
        port.forget_cached_describe();
        let describe = port.describe().await.map_err(runtime_error)?;
        let describe = check_runner_head_describe(&binding.runner_module, Ok(describe))
            .map_err(WireError::module)?;
        if !crate::fetch_plan::admission::describe_advertises_plans(&describe) {
            return Err(WireError::refusal("runner_head_plans_unadvertised"));
        }
        let model = serde_json::from_value(binding.model.clone())
            .map_err(|_| WireError::MissingCheckpoint("model"))?;
        let plan = self
            .runtime
            .compose_runner_head_plan(
                Path::new(&binding.project_root),
                &binding.runner_module,
                &model,
                runner_capabilities(&describe),
                scope,
                true,
                &describe,
            )
            .await;
        let plan = match plan {
            Ok(plan) => plan,
            // The Fonso's creation installed the persona a moment ago, and this
            // program is still reading it.
            Err(error)
                if error.code == "persona_not_ready"
                    && self.persona_is_installed(&binding.agent_id).await =>
            {
                return Err(WireError::Running(PERSONA_READ_POLL, None));
            }
            Err(error) => return Err(runtime_error(error)),
        };
        Ok(ImportPlan {
            value: plan.value,
            identity: plan.identity,
            routes: plan.head_route_projection,
            catalog_guard: plan.catalog_guard,
            declares_adopt: runner_head::declares_group(&describe, runner_head::ADOPT_GROUP),
        })
    }

    async fn approve(&self, root: &str, project: &str) -> Result<()> {
        self.runtime
            .require_head_folder_approval(root, Some(project))
            .await
            .map_err(WireError::module)?;
        Ok(())
    }

    async fn sync(&self) -> Result<()> {
        RunnerHeadStartBackend::sync_binding(&self.runtime)
            .await
            .map_err(runtime_error)
    }

    async fn runner_call(
        &self,
        binding: &RunnerHeadBinding,
        op: &str,
        params: Value,
    ) -> Result<Value> {
        let (port, _) = self
            .runtime
            .staged_runner_port(binding, true)
            .await
            .map_err(|_| WireError::Transport)?;
        let reply = bound_call(&port, op, params).await?;
        if op == OP_SESSION_ADOPT && reply["applied_plan_digest"] == binding.plan_identity {
            port.plan_accepted();
        }
        Ok(reply)
    }

    async fn await_first_send(&self, binding: &RunnerHeadBinding) -> Result<()> {
        let awaiting = self
            .runtime
            .store
            .await_typed_runner_head_first_send(binding, crate::clock::now_ms())
            .map_err(|_| WireError::Transport)?;
        if !awaiting {
            return Err(WireError::refusal("runner_head_binding_changed"));
        }
        Ok(())
    }

    async fn register(&self, binding: &RunnerHeadBinding) -> Result<()> {
        // Entorhinal takes no request key for registration: the same session
        // binding tuple re-registers in place if its reply was lost.
        entorhinal_sessions::register(
            &self.runtime.session_service(),
            &Registration::runner_head(binding),
        )
        .await
        .map_err(runtime_error)
    }

    async fn adopt_imported_chat(
        &self,
        binding: &RunnerHeadBinding,
    ) -> std::result::Result<(), ErrorBody> {
        self.runtime.adopt_imported_chat(binding).await
    }
}

fn runtime_error(error: ErrorBody) -> WireError {
    match error.code.as_str() {
        "runner_head_not_sent"
        | "runner_head_outcome_unknown"
        | "send_scope_not_synced"
        | "entorhinal_unavailable"
        | "transport_failure"
        | "timeout" => WireError::Transport,
        "runner_head_reply_invalid" | "invalid_reply" => WireError::InvalidReply,
        _ => WireError::module(error),
    }
}

#[cfg(test)]
mod tests;
