use super::{
    option_store_error, refuse, HeadPersonaOptions, ManagerRuntime, RunnerHeadStartBackend,
};
use crate::fetch_plan::plan::{jcs_digest, HeadReplyFields, PlanSpec, RunnerCapabilities};
use crate::forwarding_provider::{
    self,
    system_text::{MESSAGE_TOOL_PARAM, OPTIONS_PARAM, OPTIONS_REVISION_PARAM},
    ServedTools,
};
use crate::runner_head::{declares_group, AdoptRequest, RunnerHeadPort};
use crate::runner_head_refresh;
use async_trait::async_trait;
use cortexkit_role_llm_runner::capabilities::SESSION_CHANGE;
use prefrontal_core_store::{
    agent_configuration::PersonaOptionValues, local_persona::is_retired_head_role as is_retired,
    runner_head::RunnerHeadBinding, runner_head_typed::Outcome, session_scope::SessionScopeRow,
    AlfonsoCoreStore,
};
use serde_json::{json, Value};
use std::{collections::BTreeSet, path::Path};
use subc_protocol::ErrorBody;

impl HeadPersonaOptions {
    pub(crate) fn into_route_projection(
        self,
        confined: bool,
    ) -> prefrontal_core_store::runner_head_typed::RouteProjection {
        use crate::fetch_plan::head_tool_groups::HEAD_PROGRAM_TOOLS;
        let selected = self.tool_groups;
        prefrontal_core_store::runner_head_typed::RouteProjection {
            protected: selected.protected,
            head_program_tools: !confined && selected.selected.contains(HEAD_PROGRAM_TOOLS),
            selected_groups: selected
                .selected
                .into_iter()
                .filter(|_| !confined)
                .map(str::to_owned)
                .collect(),
            unticked_tools: selected.unticked.into_iter().map(str::to_owned).collect(),
        }
    }
}

fn is_self(item: &Value) -> bool {
    item["provider"]
        .as_str()
        .is_some_and(prefrontal_core::is_self)
}

fn self_params(plan: &Value) -> Option<&Value> {
    plan["system_text_items"]
        .as_array()?
        .iter()
        .find(|item| is_self(item))?
        .get("params")
}

fn stamp_values(plan: &Value) -> Option<PersonaOptionValues> {
    serde_json::from_value(self_params(plan)?.get(OPTIONS_PARAM)?.clone()).ok()
}

pub(crate) fn stamped_revision(plan: &Value) -> Option<&str> {
    self_params(plan)?[OPTIONS_REVISION_PARAM].as_str()
}

pub(super) fn has_options(plan: &Value) -> bool {
    self_params(plan)
        .and_then(|params| params[OPTIONS_PARAM].as_object())
        .is_some_and(|values| !values.is_empty())
}

pub(super) fn plan_predates_cutover(
    store: &AlfonsoCoreStore,
    plan: &Value,
) -> Result<bool, ErrorBody> {
    if stamp_values(plan).is_none() {
        return Ok(true);
    }
    let Some(hash) = stamped_revision(plan) else {
        return Ok(false);
    };
    Ok(store
        .persona_revision_role(hash)
        .map_err(option_store_error)?
        .as_deref()
        .is_some_and(is_retired))
}

pub(crate) fn applied_values(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    revision: &str,
) -> Result<Option<PersonaOptionValues>, ErrorBody> {
    if binding.adopted_at_ms.is_none() {
        return Ok(None);
    }
    if store
        .persona_revision(revision)
        .map_err(option_store_error)?
        .is_some_and(|revision| !is_retired(&revision.role))
    {
        Ok(stamp_values(&binding.plan))
    } else {
        Ok(None)
    }
}

pub(crate) fn stamp(spec: &mut PlanSpec, persona: &HeadPersonaOptions) {
    super::core_tools::stamp_persona_options(spec, persona);
    if let Some(revision) = &persona.revision {
        if let Some(item) = spec
            .system_text_items
            .iter_mut()
            .find(|item| prefrontal_core::is_self(&item.provider))
        {
            item.params
                .insert(OPTIONS_REVISION_PARAM.into(), json!(revision));
        }
    }
}

fn desired(
    runtime: &ManagerRuntime,
    binding: &RunnerHeadBinding,
) -> Result<Option<HeadPersonaOptions>, ErrorBody> {
    if binding.adopted_at_ms.is_none() || stamp_values(&binding.plan).is_none() {
        return Ok(None);
    }
    let Some(hash) = stamped_revision(&binding.plan) else {
        // An unstamped plan does not identify which persona it applied.
        return Ok(None);
    };
    let input = match runtime
        .capture_head_plan_input(&binding.agent_id, Path::new(&binding.project_root))
    {
        Ok(Some(input)) => input,
        Ok(None) => return Ok(None),
        Err(error)
            if matches!(
                error.code.as_str(),
                "configuration_changed"
                    | "persona_not_ready"
                    | "persona_unavailable"
                    | "persona_dependency_missing"
            ) =>
        {
            return Ok(None)
        }
        Err(error) => return Err(error),
    };
    let Some(revision) = input.guard.persona.as_ref().filter(|revision| {
        revision.source_revision_hash == hash
            && !is_retired(&revision.role)
            && input.guard.inputs.applied_revision.as_deref() == Some(hash)
    }) else {
        // A pending persona is allowed to save options, but only its full
        // rebuild can apply them.
        return Ok(None);
    };
    if let Some(digest) = &input.guard.inputs.local_digest {
        let applied = runtime
            .store
            .applied_catalog_plan(&binding.agent_id)
            .map_err(option_store_error)?;
        if applied
            .as_ref()
            .and_then(|signature| signature.material_key.as_ref())
            != Some(digest)
        {
            return Ok(None);
        }
    }
    HeadPersonaOptions::resolve(Some(&revision.payload_json), &input.saved_options).map(Some)
}

fn uncertain_plan(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
) -> Result<Option<Value>, ErrorBody> {
    Ok(uncertain_change(store, binding)?.map(|(_, plan)| plan))
}

/// The generation and plan of the change whose answer is outstanding.
fn uncertain_change(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
) -> Result<Option<(i64, Value)>, ErrorBody> {
    let Some(reservation) = store
        .typed_runner_head_for(binding)
        .map_err(option_store_error)?
        .and_then(|head| head.state.reservation)
        .filter(|reservation| reservation.outcome == Outcome::Unknown)
    else {
        return Ok(None);
    };
    Ok(store
        .typed_runner_head_reserved_refresh(binding, reservation.generation)
        .map_err(option_store_error)?
        .map(|reserved| (reservation.generation, reserved.plan)))
}

/// The persona, with its options, of a plan change whose answer is outstanding.
///
/// A runner fetches a new plan's text before it accepts the plan, and only the
/// acceptance makes the new persona the active one. Served from the active
/// persona, that fetch would freeze the old instructions beside the new tools.
/// The echoed revision only selects this journaled plan; the text comes from the
/// revision that core stored with it.
pub(crate) fn reserved_persona(
    store: &AlfonsoCoreStore,
    agent: &str,
    row: &SessionScopeRow,
    echoed_revision: Option<&str>,
    echoed_options: Option<&PersonaOptionValues>,
) -> Result<
    Option<(
        prefrontal_core_store::PersonaRevisionWrite,
        Option<PersonaOptionValues>,
    )>,
    ErrorBody,
> {
    let Some(echoed) = echoed_revision else {
        return Ok(None);
    };
    let active = store
        .active_persona_revision(&format!("agent:{agent}"))
        .map_err(option_store_error)?;
    if active.as_deref() == Some(echoed) {
        return Ok(None);
    }
    let Some(binding) = scoped_binding(store, agent, row)? else {
        return Ok(None);
    };
    let Some((generation, plan)) = uncertain_change(store, &binding)? else {
        return Ok(None);
    };
    let options = stamp_values(&plan);
    if stamped_revision(&plan) != Some(echoed) || options.as_ref() != echoed_options {
        return Ok(None);
    }
    Ok(store
        .reserved_plan_persona(agent, generation)
        .map_err(option_store_error)?
        .filter(|persona| persona.source_revision_hash == echoed)
        .map(|persona| (persona, options)))
}

/// The agent's binding, if `row` is the scope of the session it names.
fn scoped_binding(
    store: &AlfonsoCoreStore,
    agent: &str,
    row: &SessionScopeRow,
) -> Result<Option<RunnerHeadBinding>, ErrorBody> {
    Ok(store
        .runner_head_binding(agent)
        .map_err(option_store_error)?
        .filter(|binding| {
            binding.adopted_at_ms.is_some()
                && row.native_session() == Some(binding.native_session.as_str())
                && row.harness.as_str() == binding.harness
        }))
}

fn option_stamps_differ(left: &Value, right: &Value) -> bool {
    stamp_values(left) != stamp_values(right)
        || self_params(left).map(|p| &p[MESSAGE_TOOL_PARAM])
            != self_params(right).map(|p| &p[MESSAGE_TOOL_PARAM])
        || stamped_revision(left) != stamped_revision(right)
}

/// A runner can fetch the new text before its refresh reply reaches core. The
/// echoed options can identify a plan core has journaled for this session, but
/// they never supply render input on their own.
pub(crate) fn reserved_render_options(
    store: &AlfonsoCoreStore,
    agent: &str,
    row: &SessionScopeRow,
    echoed: Option<&PersonaOptionValues>,
) -> Result<Option<PersonaOptionValues>, ErrorBody> {
    let Some(echoed) = echoed else {
        return Ok(None);
    };
    let Some(binding) = scoped_binding(store, agent, row)? else {
        return Ok(None);
    };
    let Some(plan) = uncertain_plan(store, &binding)? else {
        return Ok(None);
    };
    let Some(proposed) = stamped_revision(&plan) else {
        return Ok(None);
    };
    if plan_predates_cutover(store, &plan)? {
        return Ok(None);
    }
    if stamped_revision(&binding.plan) != Some(proposed) {
        // A cutover refresh replaces the source as well as the option stamp.
        // Only a reservation for the already activated replacement may render it.
        let active = store
            .active_persona_revision(&format!("agent:{agent}"))
            .map_err(option_store_error)?;
        if active.as_deref() != Some(proposed) || !plan_predates_cutover(store, &binding.plan)? {
            return Ok(None);
        }
    }
    Ok(stamp_values(&plan).filter(|options| options == echoed))
}

impl ManagerRuntime {
    pub(crate) fn bound_head_uses_say(
        &self,
        binding: &RunnerHeadBinding,
    ) -> Result<bool, ErrorBody> {
        let Some(params) =
            self_params(&binding.plan).filter(|params| params[MESSAGE_TOOL_PARAM] == "say")
        else {
            return Ok(false);
        };
        let Some(desired) = desired(self, binding)? else {
            return Ok(false);
        };
        Ok(params[OPTIONS_PARAM] == json!(desired.values)
            && !uncertain_plan(&self.store, binding)?
                .is_some_and(|plan| option_stamps_differ(&plan, &binding.plan)))
    }

    pub(crate) async fn refresh_saved_head_options(
        &self,
        agent_id: &str,
        backend: &dyn RunnerHeadStartBackend,
    ) -> Result<(), ErrorBody> {
        let _guard = runner_head_refresh::head_lock(agent_id).await;
        let Some(binding) = self
            .store
            .runner_head_binding(agent_id)
            .map_err(option_store_error)?
        else {
            return Ok(());
        };
        let Some(options) = desired(self, &binding)? else {
            return Ok(());
        };
        if stamp_values(&binding.plan).as_ref() == Some(&options.values)
            && !uncertain_plan(&self.store, &binding)?
                .is_some_and(|plan| option_stamps_differ(&plan, &binding.plan))
        {
            return Ok(());
        }
        self.check_binding_residence(&binding)?;
        let target = backend
            .target(&AdoptRequest {
                agent_id: agent_id.into(),
                runner_module: binding.runner_module.clone(),
                project_root: binding.project_root.clone(),
                model: crate::runner_head::binding_model(&binding)?,
            })
            .await?;
        if target.native_session != binding.native_session || target.harness != binding.harness {
            return Ok(());
        }
        self.deliver_head_options_locked(binding, target.port.as_ref(), &target.describe)
            .await?;
        Ok(())
    }

    pub(super) async fn deliver_head_options_locked(
        &self,
        mut binding: RunnerHeadBinding,
        port: &dyn RunnerHeadPort,
        describe: &Value,
    ) -> Result<RunnerHeadBinding, ErrorBody> {
        if !declares_group(describe, SESSION_CHANGE) {
            return Ok(binding);
        }
        let capabilities = super::runner_capabilities(describe);
        let mut options = desired(self, &binding)?;
        let mut reply = HeadReplyFields::from_composition(&binding.plan, &capabilities);
        let changed = options
            .as_ref()
            .is_some_and(|options| stamp_values(&binding.plan).as_ref() != Some(&options.values));
        let repair_reply = reply.names_other_tool(&binding.plan);
        if options.is_none() && !repair_reply {
            return Ok(binding);
        }
        if uncertain_plan(&self.store, &binding)?.is_some_and(|plan| {
            changed || repair_reply || option_stamps_differ(&plan, &binding.plan)
        }) {
            // Reconcile before editing the plan: the lost reply may have
            // been for another refresh, whose accepted changes must survive.
            let result = runner_head_refresh::reconcile_status_only(
                &self.store,
                &binding,
                &InPlacePort(port),
                crate::clock::now_ms(),
            )
            .await;
            binding = self.reload_option_binding(&binding)?;
            if let Err(error) = result {
                log_delivery_error(&binding.agent_id, &error);
                return Ok(binding);
            }
            self.recompose_if_refresh_given_up(&binding.agent_id);
            options = desired(self, &binding)?;
            reply = HeadReplyFields::from_composition(&binding.plan, &capabilities);
        }
        let options =
            options.filter(|options| stamp_values(&binding.plan).as_ref() != Some(&options.values));
        // A saved choice can already match a plan whose reply fields are stale.
        if options.is_none() && !reply.names_other_tool(&binding.plan) {
            return Ok(binding);
        }
        let mut plan = binding.plan.clone();
        let result = async {
            if let Some(options) = options {
                let tool = options.message_tool.as_str();
                let params = plan["system_text_items"]
                    .as_array_mut()
                    .and_then(|items| items.iter_mut().find(|item| is_self(item)))
                    .and_then(|item| item["params"].as_object_mut())
                    .ok_or_else(invalid_plan)?;
                let tool_changed = options.has_reply_option
                    && params.get(MESSAGE_TOOL_PARAM).and_then(Value::as_str) != Some(tool);
                params.insert(OPTIONS_PARAM.into(), json!(options.values));
                if tool_changed {
                    params.insert(MESSAGE_TOOL_PARAM.into(), json!(tool));
                    let served = self
                        .runner_core_tools(
                            ServedTools::from_catalog_modules(&[]),
                            Path::new(&binding.project_root),
                        )
                        .await?;
                    if desired(self, &binding)?
                        .is_none_or(|current| current.values != options.values)
                    {
                        return Ok(());
                    }
                    replace_message_tool(&mut plan, tool, &served, &capabilities)?;
                } else {
                    reply.write_to(plan.as_object_mut().ok_or_else(invalid_plan)?);
                }
            } else {
                reply.write_to(plan.as_object_mut().ok_or_else(invalid_plan)?);
            }
            runner_head_refresh::refresh_options(
                &self.store,
                &binding,
                port,
                &plan,
                crate::clock::now_ms(),
            )
            .await
        }
        .await;
        if let Err(error) = result {
            log_delivery_error(&binding.agent_id, &error);
        }
        self.reload_option_binding(&binding)
    }

    pub(super) fn reload_option_binding(
        &self,
        binding: &RunnerHeadBinding,
    ) -> Result<RunnerHeadBinding, ErrorBody> {
        let current = self
            .store
            .runner_head_binding(&binding.agent_id)
            .map_err(option_store_error)?
            .filter(|current| {
                current.harness == binding.harness
                    && current.native_session == binding.native_session
                    && current.runner_module == binding.runner_module
            })
            .ok_or_else(|| refuse("runner_head_residence_changed", super::RESIDENCE_CHANGED))?;
        self.check_binding_residence(&current)?;
        Ok(current)
    }
}

// Replaying a lost refresh can ask the port to recompose on a stale-plan
// refusal. Option delivery may not fold in unrelated waiting changes.
struct InPlacePort<'a>(&'a dyn RunnerHeadPort);

#[async_trait]
impl RunnerHeadPort for InPlacePort<'_> {
    fn plan_accepted(&self) {
        self.0.plan_accepted();
    }

    fn declares_plan_notes(&self) -> bool {
        self.0.declares_plan_notes()
    }

    fn declares_refresh_relaunch(&self) -> bool {
        self.0.declares_refresh_relaunch()
    }

    fn declared_capabilities(&self) -> Option<Vec<String>> {
        self.0.declared_capabilities()
    }

    fn declared_service_tiers(&self, provider: &str) -> Option<Value> {
        self.0.declared_service_tiers(provider)
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        self.0.call(method, params).await
    }
}

fn log_delivery_error(agent: &str, error: &ErrorBody) {
    tracing::debug!(
        agent_id = agent,
        code = error.code,
        "could not deliver committed head options"
    );
}

fn invalid_plan() -> ErrorBody {
    refuse(
        "runner_head_plan_unavailable",
        "This Fonso's bound plan is missing the parts needed to apply the saved reply style. The change applies when its plan is next rebuilt.",
    )
}

fn replace_message_tool(
    plan: &mut Value,
    tool: &str,
    served: &ServedTools,
    capabilities: &RunnerCapabilities,
) -> Result<(), ErrorBody> {
    let item = plan["tool_items"]
        .as_array_mut()
        .and_then(|items| {
            items
                .iter_mut()
                .find(|item| is_self(item) && item["preset"] == crate::runner_head_tools::PRESET)
        })
        .ok_or_else(invalid_plan)?;
    let params = item["params"].as_object_mut().ok_or_else(invalid_plan)?;
    if tool == "say" {
        params.insert(MESSAGE_TOOL_PARAM.into(), json!(tool));
    } else {
        params.remove(MESSAGE_TOOL_PARAM);
    }
    let catalog = forwarding_provider::answer_catalog_offering(
        &json!({"preset": crate::runner_head_tools::PRESET, "params": params}),
        served,
        None,
        true,
    )?;
    let message = catalog["tools"]
        .as_array()
        .and_then(|tools| tools.iter().find(|entry| entry["name"] == tool));
    let providers = plan["composition"]["providers"]
        .as_array_mut()
        .ok_or_else(invalid_plan)?;
    if message.is_some()
        && providers
            .iter()
            .filter(|provider| !is_self(provider))
            .any(|provider| {
                provider["tools"]
                    .as_array()
                    .is_some_and(|tools| tools.iter().any(|entry| entry["name"] == tool))
            })
    {
        return Err(invalid_plan());
    }
    let tools = providers
        .iter_mut()
        .find(|provider| is_self(provider))
        .and_then(|provider| provider["tools"].as_array_mut())
        .ok_or_else(invalid_plan)?;
    // Keep every other accepted tool, even if a separate configuration change
    // would now compose a different catalog.
    tools.retain(|entry| !matches!(entry["name"].as_str(), Some("say" | "notify")));
    if let Some(message) = message {
        let capabilities = message["capabilities"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect::<BTreeSet<_>>();
        tools.push(json!({"name": tool, "capabilities": capabilities}));
        tools.sort_by(|left, right| left["name"].as_str().cmp(&right["name"].as_str()));
    }
    let names = providers
        .iter()
        .filter_map(|provider| provider["tools"].as_array())
        .flatten()
        .filter_map(|entry| entry["name"].as_str())
        .collect::<BTreeSet<_>>();
    let names = json!(names);
    for item in plan["system_text_items"]
        .as_array_mut()
        .into_iter()
        .flatten()
    {
        if let Some(facts) = item
            .get_mut("facts")
            .and_then(|facts| facts.get_mut("tools"))
        {
            *facts = names.clone();
        }
    }
    plan["composition_digest"] =
        json!(jcs_digest(&plan["composition"]).map_err(|_| invalid_plan())?);
    HeadReplyFields::from_composition(plan, capabilities)
        .write_to(plan.as_object_mut().ok_or_else(invalid_plan)?);
    Ok(())
}

#[cfg(test)]
mod tests;
