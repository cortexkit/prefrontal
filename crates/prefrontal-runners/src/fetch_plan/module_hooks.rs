//! A module that isn't CortexKit's own is in no chat before the person allowed
//! it, and then only with what both the yes and its present manifest name.
//!
//! [`list`] compares what modules ask for, [`card`] says it to the person,
//! [`policy`] decides whose hooks a plan may hold, [`PlanHooks`] keeps a
//! finished plan inside that decision, and [`problems`] knows why an allowed
//! module isn't in the plans.

use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex, OnceLock},
};

use serde_json::{json, Value};

use super::{
    head_selection::HeadSelection, plan::PlanError, provider::refresh_composition_digest,
    required::Unserved,
};
use policy::Verdict;

pub mod card;
pub mod list;
pub mod policy;
pub mod problems;
pub(super) mod wire;

pub use policy::HookPolicy;
pub use wire::{HOOK_STRUCTURED, PRE_USER_REPLACE, USER_GRANTS};

/// The tool that runs programs, and with them tools the model isn't shown.
const PROGRAMS: &str = "codemode";

/// Modules that last declared more to a runner than their manifest says. Plans
/// leave the rest out, and `diagnostics.findings` names the module.
fn exceeded() -> &'static Mutex<BTreeSet<String>> {
    static EXCEEDED: OnceLock<Mutex<BTreeSet<String>>> = OnceLock::new();
    EXCEEDED.get_or_init(Mutex::default)
}

pub(super) fn note_exceeded(module: &str, exceeds: bool) {
    let mut modules = exceeded().lock().expect("exceeding modules poisoned");
    if exceeds {
        modules.insert(module.to_owned());
    } else {
        modules.remove(module);
    }
}

pub fn declares_more_than_its_manifest(module: &str) -> bool {
    let modules = exceeded().lock().expect("exceeding modules poisoned");
    modules.contains(module)
}

/// The decision about modules' hooks that one plan was composed under.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PlanHooks {
    /// `None` for a plan that no composition with modules made.
    pub policy: Option<Arc<HookPolicy>>,
    /// What the runner declares about hooks.
    pub(super) runner: wire::HookGroups,
    /// Tools that programs can call, whether or not the plan names them.
    pub(super) program_tools: BTreeSet<String>,
    /// A module that the persona needs and the person hasn't allowed. The plan
    /// is composed without it, and its Fonso takes no new turn.
    pub missing: Option<Unserved>,
}

/// Every tool that a module of the service's list offers to programs.
pub(super) fn program_tools(modules: &[Value]) -> BTreeSet<String> {
    let array = |value: &Value| value.as_array().cloned().unwrap_or_default();
    modules
        .iter()
        .flat_map(|module| array(&module["roles"]))
        .filter(|role| role["role"] == "tool_provider")
        .flat_map(|role| array(&role["tools"]))
        .filter(|tool| array(&tool["modes"]).iter().any(|mode| mode == PROGRAMS))
        .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
        .filter(|name| name != PROGRAMS)
        .collect()
}

impl PlanHooks {
    fn allowed(&self, module: &str) -> bool {
        let policy = self.policy.as_ref();
        policy.is_some_and(|policy| matches!(policy.verdict(module), Verdict::Allowed { .. }))
    }

    /// Whether the plan may let `module` replace a person's message.
    pub(super) fn grants_pre_user(&self, module: &str) -> bool {
        self.runner.pre_user_replace && self.allowed(module)
    }

    /// Write what the person allowed modules to replace. No other member of a
    /// plan grants anything.
    pub(super) fn write_grants(&self, plan: &mut Value) {
        let tools = self.tools(plan);
        let grants: Vec<Value> = plan["step_transform_items"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|item| {
                Some((
                    item["provider"].as_str()?,
                    item["subscriptions"].as_array()?,
                ))
            })
            .filter(|(module, _)| self.allowed(module))
            .flat_map(|(module, subscriptions)| wire::grants(module, subscriptions, &tools))
            .collect();
        if grants.is_empty() {
            if let Some(plan) = plan.as_object_mut() {
                plan.remove(USER_GRANTS);
            }
        } else {
            plan[USER_GRANTS] = json!(grants);
        }
    }

    /// The names of all tools of `plan`, also those that only a program can call.
    fn tools(&self, plan: &Value) -> Vec<String> {
        let mut names: BTreeSet<String> = plan["composition"]["providers"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|provider| provider["tools"].as_array())
            .flatten()
            .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
            .collect();
        if let Some(selection) = HeadSelection::from_plan(plan).ok().flatten() {
            let selected = selection.capabilities.into_values();
            names.extend(selected.flat_map(|capability| capability.tools));
        }
        if names.contains(PROGRAMS) {
            names.extend(self.program_tools.iter().cloned());
        }
        names.into_iter().collect()
    }

    /// Bring a refreshed plan back inside the decision. A refresh keeps the
    /// items of a provider that doesn't answer from the accepted plan, and
    /// those can hold hooks of a module whose yes is gone or covers less now.
    pub fn enforce(&self, plan: &mut Value) -> Result<(), PlanError> {
        let Some(policy) = &self.policy else {
            return Ok(());
        };
        let items = plan["step_transform_items"].as_array();
        let Some(items) = items.filter(|items| !items.is_empty()) else {
            self.write_grants(plan);
            return Ok(());
        };
        let kept: Vec<Value> = items
            .iter()
            .filter_map(|item| match policy.verdict(item["provider"].as_str()?) {
                Verdict::Own => Some(item.clone()),
                Verdict::Out(_) => None,
                Verdict::Allowed { yes, manifest, .. } => {
                    let subscriptions: Vec<_> = item["subscriptions"]
                        .as_array()?
                        .iter()
                        .flat_map(|subscription| yes.keep(manifest, subscription))
                        .filter(|kept| self.runner.missing(kept).is_empty())
                        .collect();
                    let mut item = item.clone();
                    item["subscriptions"] = json!(subscriptions);
                    (!subscriptions.is_empty()).then_some(item)
                }
            })
            .collect();
        if kept != *items {
            self.replace_items(plan, kept)?;
        }
        self.write_grants(plan);
        Ok(())
    }

    fn replace_items(&self, plan: &mut Value, kept: Vec<Value>) -> Result<(), PlanError> {
        plan["step_transform_items"] = json!(kept);
        plan["composition"]["step_transform_items"] = json!(kept);
        // The composition names a module as long as the plan has anything of it.
        // A module can have a tool item without a tool, when all of its tools
        // are for programs.
        let mut named: BTreeSet<String> =
            ["tool_items", "system_text_items", "step_transform_items"]
                .into_iter()
                .filter_map(|list| plan[list].as_array())
                .flatten()
                .filter_map(|item| item["provider"].as_str().map(str::to_owned))
                .collect();
        named.extend(
            plan["compaction_item"]["provider"]
                .as_str()
                .map(str::to_owned),
        );
        if let Some(providers) = plan["composition"]["providers"].as_array_mut() {
            providers.retain(|provider| {
                provider["provider"]
                    .as_str()
                    .is_some_and(|module| named.contains(module))
            });
        }
        refresh_composition_digest(plan)
    }
}

#[cfg(test)]
#[path = "module_hooks/plan_tests.rs"]
mod tests;
