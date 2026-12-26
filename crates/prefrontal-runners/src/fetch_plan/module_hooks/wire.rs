//! Catalog hook discovery and the plan composer's capability and grant checks.

use cortexkit_role_step_transform_provider::{
    grant::UserGrant,
    subscription::{check_reduction, Hook, Op, Subscription},
};
use serde_json::{json, Value};
use subc_protocol::hooks::ModuleHooks;

pub use cortexkit_role_llm_runner::capabilities::{HOOK_STRUCTURED, PRE_USER_REPLACE};
pub use cortexkit_role_step_transform_provider::grant::USER_GRANTS_FIELD as USER_GRANTS;

/// The `hooks` list of a module's manifest, as `catalog.list` serves it.
const HOOKS: &str = "hooks";
/// The service says with it that it started the running program itself.
const STARTED_BY_SERVICE: &str = "nonce_verified";
/// The number of the service's own start that this program was matched to. It is also there
/// for a module whose name the person's settings don't reserve, which has no other mark.
const START: &str = "spawn";
const FIRST_PARTY: &str = "first_party";

/// Which of the groups that hooks can need a runner declares.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(in crate::fetch_plan) struct HookGroups {
    pub pre_user_replace: bool,
    pub hook_structured: bool,
}

impl HookGroups {
    /// The groups that this subscription needs and the runner doesn't declare.
    pub fn missing(self, subscription: &Value) -> Vec<&'static str> {
        let reads_only = answers_with_ops(subscription)
            && subscription["ops"].as_array().is_some_and(Vec::is_empty);
        let replaces_message =
            subscription["hook"] == "pre_user" && has_op(subscription, "replace");
        let structured =
            subscription["reads_structured"] == true || has_op(subscription, "replace_structured");
        [
            (
                PRE_USER_REPLACE,
                self.pre_user_replace,
                reads_only || replaces_message,
            ),
            (HOOK_STRUCTURED, self.hook_structured, structured),
        ]
        .into_iter()
        .filter(|(_, declared, needed)| *needed && !declared)
        .map(|(group, ..)| group)
        .collect()
    }
}

/// The module's `hooks` list: `None` when its manifest has none, an error when
/// the service couldn't read it.
pub(in crate::fetch_plan) fn hooks(entry: &Value) -> Option<Result<&Value, String>> {
    let hooks = entry.get(HOOKS)?;
    Some(
        ModuleHooks::from_value(hooks.clone())
            .entries()
            .map(|_| hooks)
            .map_err(|error| error.reason().to_owned()),
    )
}

/// What the service itself says about a module, never the module.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::fetch_plan) struct ServiceFacts {
    pub first_party: bool,
    /// `None` when the entry doesn't say, as for a module that is starting.
    pub started_by_service: Option<bool>,
}

pub(in crate::fetch_plan) fn service_facts(entry: &Value) -> ServiceFacts {
    ServiceFacts {
        first_party: entry[FIRST_PARTY] == true,
        started_by_service: if entry[START].is_u64() {
            Some(true)
        } else {
            entry[STARTED_BY_SERVICE].as_bool()
        },
    }
}

/// Repeat for a restarting module what the service said while it last ran.
pub(in crate::fetch_plan) fn mark_started(entry: &mut Value) {
    entry[STARTED_BY_SERVICE] = json!(true);
}

fn has_op(subscription: &Value, wanted: &str) -> bool {
    subscription["ops"]
        .as_array()
        .is_some_and(|ops| ops.iter().any(|op| op == wanted))
}

fn answers_with_ops(subscription: &Value) -> bool {
    subscription["hook"] != "pre_tool"
}

fn checked_subscription(subscription: &Value) -> Option<Subscription> {
    // The typed check sees the value only; even an explicit false is a
    // post_tool-only member in a module's declaration.
    if subscription.get("reads_structured").is_some() && subscription["hook"] != "post_tool" {
        return None;
    }
    let subscription: Subscription = serde_json::from_value(subscription.clone()).ok()?;
    subscription.check().ok()?;
    Some(subscription)
}

/// Whether a subscription that a module declared follows the contract.
/// `on_unavailable` is filled in already.
pub(in crate::fetch_plan) fn is_well_formed(subscription: &Value) -> bool {
    checked_subscription(subscription).is_some()
}

/// Whether a plan may carry this subscription of `provider`. `granted` says
/// whether the plan's grants let the provider replace a person's message; that
/// is otherwise for `owner` alone, the module that keeps the chat's memory.
pub(in crate::fetch_plan) fn may_be_planned(
    subscription: &Value,
    provider: &str,
    owner: Option<&str>,
    granted: bool,
) -> bool {
    let grant = granted.then(|| UserGrant::pre_user(provider));
    checked_subscription(subscription)
        .is_some_and(|known| check_reduction(&known, provider, owner, grant.as_slice()).is_ok())
}

/// The grants for one module's kept subscriptions, for a plan that offers
/// `tools`: the runner reads each tool by name, so "every tool" becomes all of
/// them.
pub(in crate::fetch_plan) fn grants(
    module: &str,
    subscriptions: &[Value],
    tools: &[String],
) -> Vec<UserGrant> {
    subscriptions
        .iter()
        .filter_map(checked_subscription)
        .filter_map(|subscription| match subscription.hook {
            Hook::PostTool
                if subscription.ops.contains(&Op::Replace)
                    || subscription.ops.contains(&Op::ReplaceStructured) =>
            {
                Some(UserGrant::post_tool(
                    module,
                    subscription.tools.unwrap_or_else(|| tools.to_vec()),
                ))
            }
            Hook::PreUser if subscription.ops.contains(&Op::Replace) => {
                Some(UserGrant::pre_user(module))
            }
            _ => None,
        })
        .collect()
}
