use std::future::Future;

use prefrontal_base::agent_hire::persona::{self, Package};
use prefrontal_base::catalog_install::InstalledPackages;
use prefrontal_base::persona::catalog::loader::{
    head_persona_package, legacy_swe_head_package, local_parent_package, DEFAULT_HEAD_PERSONA,
};
use prefrontal_core_store::agent_configuration::{AgentConfiguration, AgentConfigurationError};
use prefrontal_core_store::catalog_plan::Inputs;
use prefrontal_core_store::catalog_reconcile::SwitchAgentPersona;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::{refuse, ManagerRuntime};
use crate::agent_configuration::{refusal, refuse_held_elsewhere, write_refusal};
use crate::runner_head_refresh::{head_lock, Policy, RefreshAction, RefreshOutcome};

pub(crate) fn default_apply() -> Value {
    json!("next_refresh")
}

/// When the chat gets a changed persona: now, or with its next refresh.
pub(crate) fn refresh_policy(apply: &Value) -> Result<Option<Policy>, ErrorBody> {
    match apply.as_str() {
        Some("now") => Ok(Some(Policy::Immediately)),
        Some("next_refresh") => Ok(None),
        _ => Err(refuse(
            "invalid_request",
            "apply must be \"now\" or \"next_refresh\"",
        )),
    }
}

/// The automations of the Catalog persona that a Fonso leaves, by both names.
pub(crate) fn outgoing_flows<'a>(
    installed: &'a InstalledPackages,
    current: &Inputs,
    configuration: Option<&AgentConfiguration>,
) -> Vec<(&'a str, &'a str)> {
    if current.local_digest.is_some() {
        return Vec::new();
    }
    configuration
        .filter(|row| !row.autonomy_only)
        .and_then(|row| installed.persona(&row.persona_id))
        .map(|material| {
            material
                .flows
                .iter()
                .map(|flow| (flow.mapped_id.as_str(), flow.package.as_str()))
                .collect()
        })
        .unwrap_or_default()
}

pub(crate) fn switch_refusal(error: AgentConfigurationError) -> ErrorBody {
    match error.configuration_code() {
        "agent_not_head" => refuse(
            "agent_not_head",
            "That agent isn't a head, and only heads take a persona. Nothing changed.",
        ),
        _ => write_refusal(error),
    }
}

const INVALID_PERSONA_PARAMS: &str =
    "Send `agent_id` and a persona name or package, or null for the default persona.";

impl ManagerRuntime {
    pub async fn agent_set_persona(
        &self,
        params: Value,
        operator: Option<&str>,
    ) -> Result<Value, ErrorBody> {
        self.agent_set_persona_using(params, operator, |agent_id, policy| async move {
            self.refresh_runner_head(&agent_id, policy, true, false)
                .await
        })
        .await
    }

    pub async fn agent_set_persona_using<F>(
        &self,
        params: Value,
        operator: Option<&str>,
        refresh: impl FnMut(String, Option<Policy>) -> F,
    ) -> Result<Value, ErrorBody>
    where
        F: Future<Output = Result<RefreshOutcome, ErrorBody>>,
    {
        operator.ok_or_else(|| refuse("operator_required", "agent.set_persona needs an operator route, such as the desktop or a local operator script. Nothing changed."))?;
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            agent_id: String,
            persona: Value,
            #[serde(default = "default_apply")]
            apply: Value,
        }
        let request: Request = serde_json::from_value(params)
            .map_err(|_| refuse("invalid_params", INVALID_PERSONA_PARAMS))?;
        let policy = refresh_policy(&request.apply)?;
        let package = match &request.persona {
            Value::Null | Value::String(_) => None,
            Value::Object(_) => Some(
                serde_json::from_value::<Package>(request.persona.clone())
                    .map_err(|_| refuse("invalid_params", INVALID_PERSONA_PARAMS))?,
            ),
            _ => return Err(refuse("invalid_params", INVALID_PERSONA_PARAMS)),
        };
        let agent_id = &request.agent_id;
        let _guard = head_lock(agent_id).await;
        refuse_held_elsewhere(&self.store, agent_id)?;
        if self
            .store
            .agent_hire_in_progress(agent_id)
            .map_err(|_| refusal("store_error"))?
        {
            return Err(refusal("hire_in_progress"));
        }
        let (changed, local_digest) =
            self.record_agent_persona(agent_id, request.persona.as_str(), package.as_ref())?;
        let plan_sent = self
            .send_stored_persona(agent_id, policy, changed, refresh)
            .await?;
        let persona = if let (Some(digest), Some(selector)) = (local_digest, package) {
            json!({"package": selector.package, "version": digest})
        } else {
            request.persona
        };
        Ok(json!({"agent_id": agent_id, "persona": persona, "plan_sent": plan_sent}))
    }

    /// Give the chat the plan with the persona that is stored for its Fonso, and
    /// return whether it got one. An error leaves the persona stored.
    pub(crate) async fn send_stored_persona<F>(
        &self,
        agent_id: &str,
        policy: Option<Policy>,
        changed: bool,
        mut refresh: impl FnMut(String, Option<Policy>) -> F,
    ) -> Result<bool, ErrorBody>
    where
        F: Future<Output = Result<RefreshOutcome, ErrorBody>>,
    {
        let mut plan_sent = false;
        if policy.is_some()
            && self
                .store
                .runner_head_binding(agent_id)
                .map_err(|_| {
                    refuse(
                        "store_error",
                        "The persona is saved, but the chat couldn't be checked, so it didn't get the new persona yet. Choose the persona again to retry.",
                    )
                    .with_detail(json!({"stored": true}))
                })?
                .is_some_and(|binding| binding.adopted_at_ms.is_some())
            && (changed
                || self
                    .store
                    .catalog_plan_is_pending(agent_id)
                    .map_err(|_| refusal("store_error").with_detail(json!({"stored": true})))?
                || self
                    .chosen_persona_waits(agent_id)
                    .map_err(|error| error.with_detail(json!({"stored": true})))?)
        {
            let mut composed = 1;
            let outcome = loop {
                match refresh(agent_id.to_owned(), policy).await {
                    Ok(outcome) => break outcome,
                    Err(error)
                        if error.code == "runner_head_refresh_changed"
                            && composed < super::start_plan::COMPOSITIONS =>
                    {
                        composed += 1;
                    }
                    Err(error) => {
                        return Err(refuse(
                            &error.code,
                            "The persona is saved, but the chat didn't get it yet. Choose the persona again to retry.",
                        )
                        .with_detail(json!({"stored": true})));
                    }
                }
            };
            match outcome.action {
                RefreshAction::FixedMemberPending | RefreshAction::FixedMemberChanged => {
                    return Err(refuse(
                        "runner_head_plan_unavailable",
                        "The persona is saved, but the chat hasn't taken it yet. Choose the persona again to retry.",
                    )
                    .with_detail(json!({"stored": true})));
                }
                RefreshAction::Sent => plan_sent = true,
                RefreshAction::Unchanged
                | RefreshAction::AlreadyPending
                | RefreshAction::Reconciled => {}
            }
        }
        Ok(plan_sent)
    }

    fn chosen_persona_waits(&self, agent_id: &str) -> Result<bool, ErrorBody> {
        let agent = crate::agent_configuration::target(&self.store, agent_id)?;
        prefrontal_base::agent_persona::chosen_is_waiting(
            &self.store,
            &agent,
            &self.installed_packages(),
        )
        .map_err(|_| refusal("store_error"))
    }

    fn record_agent_persona(
        &self,
        agent_id: &str,
        requested: Option<&str>,
        selector: Option<&Package>,
    ) -> Result<(bool, Option<String>), ErrorBody> {
        let id = selector
            .map(|selector| selector.package.as_str())
            .or(requested)
            .unwrap_or(DEFAULT_HEAD_PERSONA);
        let id = legacy_swe_head_package(id).unwrap_or_else(|| local_parent_package(id));
        let (_, projection_version) = self.store.catalog_projection_version();
        let installed = self.installed_packages();
        let local = selector
            .filter(|selector| selector.package.starts_with("local:"))
            .map(|selector| persona::resolve_private(&self.store, selector))
            .transpose()?;
        let local_digest = local.as_ref().map(|(bytes, _)| bytes.digest.clone());
        let incoming_flows = if let Some((_, package)) = &local {
            prefrontal_base::persona::private::verify_dependencies(package, &installed)?;
            crate::agent_configuration::listed_private_flows(package)?
        } else {
            crate::agent_configuration::listed_catalog_flows(&installed, id)
        };
        let incarnation = if local.is_some() {
            None
        } else {
            Some(
                    installed
                        .persona_pin(id)
                        .filter(|_| installed.persona(id).is_some())
                        .filter(|pin| {
                            selector
                                .and_then(|selector| selector.version.as_deref())
                                .is_none_or(|version| version == pin.version)
                        })
                        .and_then(|pin| pin.incarnation.as_deref())
                        .ok_or_else(|| {
                            if id == DEFAULT_HEAD_PERSONA {
                                refuse(
                                    "persona_not_ready",
                                    "The default persona, @cortexkit/persona-swe-head, isn't installed on this computer. Install it from the catalog first.",
                                )
                            } else {
                                refusal("unknown_persona")
                            }
                        })?,
                )
        };
        let expected = self
            .store
            .catalog_plan_inputs(agent_id)
            .map_err(|_| refusal("store_error"))?;
        let fallback_persona = head_persona_package(expected.persona_ref.as_deref());
        let configuration = self
            .store
            .agent_configuration(agent_id)
            .map_err(|_| refusal("store_error"))?;
        let flows = outgoing_flows(&installed, &expected, configuration.as_ref());
        self.store
            .switch_agent_persona(SwitchAgentPersona {
                agent_id,
                expected: &expected,
                fallback_persona,
                persona: id,
                incarnation,
                local_digest: local_digest.as_deref(),
                builtin_ref: None,
                outgoing_flows: &flows,
                incoming_flows: &incoming_flows,
                projection_version,
                now: crate::clock::now_ms(),
            })
            .map_err(|error| match error.configuration_code() {
                "private_persona_missing" => persona::private_persona_missing(&Package {
                    package: id.to_owned(),
                    version: local_digest.clone(),
                }),
                _ => switch_refusal(error),
            })
            .map(|changed| (changed, local_digest))
    }
}

#[cfg(test)]
#[path = "agent_persona_tests.rs"]
pub(crate) mod tests;
