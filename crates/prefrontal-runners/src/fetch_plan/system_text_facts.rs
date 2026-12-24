//! Freeze rendering inputs only for providers that explicitly accept them.

use super::plan::{FetchPlan, PlanError, PlanModel};
use cortexkit_role_tool_provider::{
    SystemTextFacts, SystemTextHarness, SystemTextModel, SYSTEM_TEXT_FACTS_V1,
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// The `role.describe` capability group by which a runner says it accepts a
/// `facts` member on system-text plan items. Runners decode plan items strictly
/// and refuse a whole plan that carries an unknown member, so a runner that
/// doesn't list this group never receives `facts`, whatever the providers declare.
pub const RUNNER_READS_FACTS: &str = "plan_facts";

/// Discovery inputs retained off-wire until the session's model is selected.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Context {
    providers: BTreeSet<String>,
    harness: Option<SystemTextHarness>,
}

impl Context {
    pub fn is_empty(&self) -> bool {
        self.providers.is_empty()
    }

    pub fn from_modules(modules: &[Value]) -> Self {
        Self {
            providers: modules
                .iter()
                .filter(|module| {
                    module["capabilities"]["provides"]
                        .as_array()
                        .is_some_and(|provides| {
                            provides.iter().any(|token| token == SYSTEM_TEXT_FACTS_V1)
                        })
                })
                .filter_map(|module| module["module_id"].as_str().map(str::to_owned))
                .collect(),
            harness: None,
        }
    }

    pub fn set_harness(
        &mut self,
        runner: &str,
        harness: &str,
        describe: &Value,
    ) -> Result<(), PlanError> {
        if self.is_empty() || !crate::runner_head::declares_group(describe, RUNNER_READS_FACTS) {
            return Ok(());
        }
        let placement =
            prefrontal_core::manager::substrate::WorkerPlacement::new(runner, Some(harness));
        let id = placement.harness.as_str();
        let harnesses = describe
            .get("harnesses")
            .map(|value| {
                serde_json::from_value::<
                    BTreeMap<String, cortexkit_role_llm_runner::describe::HarnessDescribe>,
                >(value.clone())
            })
            .transpose()
            .map_err(|_| PlanError::Mode3Field("harnesses.host_facts"))?
            .unwrap_or_default();
        let facts = harnesses
            .get(id)
            .map(|harness| harness.host_facts().to_vec())
            .unwrap_or_default();
        self.harness = Some(
            SystemTextHarness::new(id, facts)
                .map_err(|_| PlanError::Mode3Field("harnesses.host_facts"))?,
        );
        Ok(())
    }

    pub fn decorate(
        &self,
        plan: &mut FetchPlan,
        model: Option<&PlanModel>,
    ) -> Result<(), PlanError> {
        let Some(model) = model.filter(|model| !model.provider.is_empty() && !model.id.is_empty())
        else {
            return Ok(());
        };
        let Some(harness) = &self.harness else {
            return Ok(());
        };
        if !plan.value["system_text_items"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|item| {
                self.providers
                    .contains(item["provider"].as_str().unwrap_or_default())
            })
        {
            return Ok(());
        }
        let idle_start = plan.value["senders"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|sender| sender["idle_start"] == true)
            .filter_map(|sender| sender["module"].as_str().map(str::to_owned))
            .collect();
        let facts = SystemTextFacts::new(
            SystemTextModel::new(&model.provider, &model.id),
            harness.clone(),
            plan.tool_names.clone(),
            idle_start,
        )
        .map_err(|_| PlanError::Mode3Field("facts"))?;
        // Use the contract's bytes, rather than maintaining a second facts serializer.
        let canonical = facts
            .canonical_json()
            .map_err(|error| PlanError::Canonical(error.to_string()))?;
        let facts: Value = serde_json::from_slice(&canonical)
            .map_err(|error| PlanError::Canonical(error.to_string()))?;
        for item in plan.value["system_text_items"]
            .as_array_mut()
            .into_iter()
            .flatten()
        {
            if self
                .providers
                .contains(item["provider"].as_str().unwrap_or_default())
            {
                item["facts"] = facts.clone();
            }
        }
        plan.identity = super::plan::plan_identity(&plan.value)?;
        Ok(())
    }
}

/// Accept either `provider`/`model` or `providerID`/`modelID` selector keys.
pub fn selected_model(value: &Value) -> Option<PlanModel> {
    let provider = value
        .get("provider")
        .or_else(|| value.get("providerID"))?
        .as_str()?;
    let id = value
        .get("model")
        .or_else(|| value.get("modelID"))?
        .as_str()?;
    if provider.is_empty() || id.is_empty() {
        return None;
    }
    Some(PlanModel {
        provider: provider.into(),
        id: id.into(),
        variant: None,
    })
}

/// Admission replaces the payload selector with the task's current model when present.
pub fn worker_model(model_json: Option<&str>, payload_model: &Value) -> Option<PlanModel> {
    let stored = model_json.and_then(|model| serde_json::from_str::<Value>(model).ok());
    selected_model(stored.as_ref().unwrap_or(payload_model))
}
