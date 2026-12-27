//! Apply a Fonso's plan to an imported Model Runner chat without sending a message.

use super::{refuse, ManagerRuntime, ProviderWait, RunnerHeadPort};
use crate::fetch_plan::{
    admission::OP_SESSION_BASELINE,
    plan::{plan_identity, FetchPlan},
};
use crate::runner_head::{self, ModelRef, ADOPT_IMPORT_GROUP, OP_ROLE_DESCRIBE, OP_SESSION_ADOPT};
use crate::session_ref::BROCA_RUNNER;
use prefrontal_core_store::{
    agent_registry::AgentResidence, runner_head::RunnerHeadBinding,
    runner_head_typed::ImportAdoptionFilter, AlfonsoCoreStore, CoreStoreError,
};
use serde_json::{json, Value};
use std::future::Future;
use subc_protocol::ErrorBody;

const COMPACTION_WAIT: &str = "import_compaction_wait";

impl ManagerRuntime {
    pub(super) async fn adopt_imported_chat(
        &self,
        binding: &RunnerHeadBinding,
    ) -> Result<(), ErrorBody> {
        if binding.runner_module != BROCA_RUNNER || binding.harness != BROCA_RUNNER {
            return Ok(());
        }
        // A previous attempt can replace the plan before the import journals
        // registration. Use the live plan, but never follow a different session.
        let Some(binding) = self
            .store
            .runner_head_binding(&binding.agent_id)
            .map_err(store_error)?
            .filter(|live| {
                live.runner_module == binding.runner_module
                    && live.harness == binding.harness
                    && live.native_session == binding.native_session
            })
        else {
            return Ok(());
        };
        if !self
            .store
            .imported_chat_can_adopt(&binding)
            .map_err(store_error)?
        {
            return Ok(());
        }
        let Some(agent) = self
            .store
            .get_agent_row(&binding.agent_id)
            .map_err(store_error)?
            .filter(|agent| agent.role.is_fonso())
        else {
            return Ok(());
        };
        let head_project = (agent.role
            == prefrontal_core_store::agent_registry::AgentRole::WorkspaceHead)
            .then_some(agent.project_id.as_deref())
            .flatten();
        if self
            .store
            .runner_head_has_unfinished_hire(&binding.agent_id, head_project)
            .map_err(store_error)?
        {
            return Ok(());
        }
        self.require_head_folder_approval(&binding.project_root, agent.project_id.as_deref())
            .await?;
        let (port, scope) = self
            .staged_runner_port(&binding, false)
            .await
            .map_err(|error| refuse("runner_head_not_sent", error.message))?;
        let previous = &binding;
        let sealed = sealed_import_model(&self.store, &binding)?;
        adopt_import_with(
            &self.store,
            &binding,
            &port,
            sealed,
            |describe, model| async move {
                let Some(residence) = agent.residence.as_ref() else {
                    return Ok(None);
                };
                let plan = self
                    .compose_runner_head_plan_mode(
                        std::path::Path::new(&previous.project_root),
                        BROCA_RUNNER,
                        &model,
                        super::runner_capabilities(&describe),
                        scope,
                        true,
                        &describe,
                        false,
                        ProviderWait::NeededOnly,
                    )
                    .await?;
                replace_plan(&self.store, previous, residence, plan, &model)
            },
        )
        .await
    }
}

pub(super) fn log_adopt_failure(agent: &str, error: &ErrorBody) {
    tracing::warn!(agent_id = agent, code = %error.code, "Imported chat plan adoption did not complete");
}

fn store_error(error: impl std::fmt::Display) -> ErrorBody {
    refuse("runner_head_store", error.to_string())
}

pub(super) fn sealed_import_model(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
) -> Result<ModelRef, ErrorBody> {
    let raw = store
        .imported_chat_sealed_model(binding)
        .map_err(store_error)?
        .ok_or_else(|| store_error("missing imported model"))?;
    serde_json::from_value(raw).map_err(store_error)
}

fn matches_sealed_model(plan: &Value, model: &ModelRef) -> bool {
    plan.get("model").is_some_and(|selection| {
        serde_json::from_value::<ModelRef>(selection.clone())
            .is_ok_and(|selection| selection.plan_model() == model.plan_model())
    })
}

fn matches_import_preset(plan: &Value) -> bool {
    plan["compaction_item"]["preset"] == super::import_run::BROCA_MOVE_LIST_PRESET
}

pub(super) fn replace_plan(
    store: &AlfonsoCoreStore,
    previous: &RunnerHeadBinding,
    residence: &AgentResidence,
    mut plan: FetchPlan,
    model: &ModelRef,
) -> Result<Option<RunnerHeadBinding>, ErrorBody> {
    if !matches_import_preset(&plan.value) {
        return Err(refuse(
            COMPACTION_WAIT,
            "import compaction preset not available",
        ));
    }
    if !matches_sealed_model(&plan.value, model) {
        // The import adopt must name the sealed model even on a runner that
        // doesn't advertise changing an adopted head's model.
        plan.value["model"] = model.selection();
        plan.identity = plan_identity(&plan.value).map_err(store_error)?;
    }
    let mut next = previous.clone();
    next.plan = plan.value;
    next.plan_identity = plan.identity;
    let replaced = store
        .replace_typed_broca_import_plan(
            previous,
            &next,
            residence,
            &plan.app_server_state,
            crate::clock::now_ms(),
            plan.catalog_guard.as_ref(),
            plan.head_route_projection,
            plan.left_out_providers,
        )
        .map_err(store_error)?;
    Ok(replaced.then_some(next))
}

pub(super) async fn adopt_import_with<F>(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    port: &dyn RunnerHeadPort,
    mut sealed: ModelRef,
    recompose: impl FnOnce(Value, ModelRef) -> F,
) -> Result<(), ErrorBody>
where
    F: Future<Output = Result<Option<RunnerHeadBinding>, ErrorBody>> + Send,
{
    let describe = port.call(OP_ROLE_DESCRIBE, json!({})).await?;
    if !runner_head::declares_group(&describe, ADOPT_IMPORT_GROUP) {
        return Ok(());
    }
    // Install didn't seal a service tier. Keep the one the plan already uses.
    sealed.service_tier = runner_head::binding_model(binding)?.service_tier;
    let outdated = store
        .catalog_plan_is_pending(&binding.agent_id)
        .map_err(store_error)?
        || super::option_delivery::plan_predates_cutover(store, &binding.plan)?
        || !matches_sealed_model(&binding.plan, &sealed)
        || !matches_import_preset(&binding.plan);
    let stale = if outdated {
        None
    } else {
        match apply(store, binding, port, &describe).await {
            Err(error) if runner_head::plan_stale(&error) => Some(error),
            result => return result,
        }
    };
    let next = match recompose(describe.clone(), sealed).await {
        Ok(Some(next)) => next,
        Ok(None) => return Ok(()),
        Err(error) if error.code == COMPACTION_WAIT => {
            // Catalog changes can make the sealed preset available. The
            // ten-minute retry skips these waits while the provider is out.
            return if store
                .defer_imported_chat_compaction(binding)
                .map_err(store_error)?
            {
                Err(error)
            } else {
                Ok(())
            };
        }
        Err(error) => return Err(error),
    };
    if let Some(error) = stale.filter(|_| next.plan_identity == binding.plan_identity) {
        // The rejected id is tied to these plan bytes. Only a new plan can retry.
        return Err(error);
    }
    apply(store, &next, port, &describe).await
}

async fn apply(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    port: &dyn RunnerHeadPort,
    describe: &Value,
) -> Result<(), ErrorBody> {
    if !store
        .imported_chat_can_adopt(binding)
        .map_err(store_error)?
    {
        return Ok(());
    }
    let mut request = runner_head::adopt_request(&binding.plan, &binding.plan_identity);
    super::send::project_first_send_retention(store, binding, &mut request, describe)?;
    let reply = match port.call(OP_SESSION_ADOPT, request).await {
        Err(error) if error.code == "move_model_mismatch" => {
            if store
                .refuse_imported_chat_adopt(binding)
                .map_err(store_error)?
            {
                return Err(error);
            }
            return Ok(());
        }
        Err(error) if error.code == "plan_drift" => {
            let baseline = port.call(OP_SESSION_BASELINE, json!({})).await?;
            if baseline["state"] == "ready"
                && baseline["baseline"]["composition_digest"]
                    .as_str()
                    .is_some_and(|digest| !digest.is_empty())
            {
                // A different plan is already in force. Don't record the
                // import's proposed plan as the one that was applied.
                return Ok(());
            }
            return Err(error);
        }
        result => result?,
    };
    runner_head::check_applied(OP_SESSION_ADOPT, &reply, &binding.plan_identity)?;
    if store
        .accept_imported_chat_adopt(binding, crate::clock::now_ms())
        .map_err(store_error)?
    {
        port.plan_accepted();
        // The startup refresh may already have passed over this head while it
        // was still awaiting its first send. Let it pick up catalog changes now.
        crate::plan_refresh_requests::REQUESTS.enqueue(&binding.agent_id);
    }
    Ok(())
}

pub(super) async fn adopt_waiting_imports<F>(
    store: &AlfonsoCoreStore,
    filter: ImportAdoptionFilter,
    adopt: impl Fn(RunnerHeadBinding) -> F,
) -> Result<(), CoreStoreError>
where
    F: Future<Output = Result<(), ErrorBody>> + Send,
{
    for agent in store.imported_chats_awaiting_adoption(filter)? {
        if let Some(binding) = store.runner_head_binding(&agent)? {
            if let Err(error) = adopt(binding).await {
                log_adopt_failure(&agent, &error);
            }
        }
    }
    Ok(())
}
