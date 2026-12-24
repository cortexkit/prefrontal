//! Shapes that the pinned contract libraries don't have yet: the members of a
//! module in `catalog.list`, the grants of a plan, and the subscriptions that
//! step-transform-provider/v2 allows since it knows grants on `pre_user`. Their
//! types can take the place of this file once those libraries are published.

use cortexkit_role_step_transform_provider::subscription::{check_reduction, Subscription};
use serde_json::{json, Value};

/// The `hooks` list of a module's manifest, as `catalog.list` serves it.
const HOOKS: &str = "hooks";
/// `{"malformed": "‹reason›"}` stands in place of a list the service can't read.
const MALFORMED: &str = "malformed";
/// The service says with it that it started the running program itself.
const STARTED_BY_SERVICE: &str = "nonce_verified";
const FIRST_PARTY: &str = "first_party";

/// The plan member with what the person allowed modules to replace.
pub const USER_GRANTS: &str = "user_grants";

/// A runner with this group takes a grant to replace a person's message, and a
/// hook that only reads. One without it refuses the whole plan.
pub const PRE_USER_REPLACE: &str = "pre_user_replace";
/// A runner with this group gives a `post_tool` hook a result's structured data
/// and lets it replace that. One without it refuses the whole plan.
pub const HOOK_STRUCTURED: &str = "hook_structured";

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
    let hooks = entry.get(HOOKS).filter(|hooks| !hooks.is_null())?;
    Some(match hooks.get(MALFORMED) {
        Some(reason) => Err(reason.as_str().unwrap_or("no reason given").to_owned()),
        None => Ok(hooks),
    })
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
        started_by_service: entry[STARTED_BY_SERVICE].as_bool(),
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

/// The published check doesn't know an empty `ops` or `replace_structured`.
/// Give it the nearest subscription that it does know, so that every other rule
/// is still checked.
fn for_published_check(subscription: &Value) -> Value {
    let mut known = subscription.clone();
    if let Some(ops) = known["ops"].as_array_mut() {
        ops.retain(|op| op != "replace_structured");
        if ops.is_empty() && answers_with_ops(subscription) {
            ops.push(json!("append"));
        }
    }
    known
}

/// Whether a subscription that a module declared follows the contract.
/// `on_unavailable` is filled in already.
pub(in crate::fetch_plan) fn is_well_formed(subscription: &Value) -> bool {
    let structured = subscription.get("reads_structured").map(Value::as_bool);
    let reads_structured = match structured {
        None => false,
        Some(Some(reads)) if subscription["hook"] == "post_tool" => reads,
        Some(_) => return false,
    };
    if has_op(subscription, "replace_structured")
        && !(reads_structured && subscription["hook"] == "post_tool")
    {
        return false;
    }
    serde_json::from_value::<Subscription>(for_published_check(subscription))
        .is_ok_and(|known| known.check().is_ok())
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
    if !is_well_formed(subscription) {
        return false;
    }
    let by_grant = granted && subscription["hook"] == "pre_user";
    serde_json::from_value::<Subscription>(for_published_check(subscription))
        .is_ok_and(|known| by_grant || check_reduction(&known, provider, owner).is_ok())
}

/// The grants for one module's kept subscriptions, for a plan that offers
/// `tools`: the runner reads each tool by name, so "every tool" becomes all of
/// them.
pub(in crate::fetch_plan) fn grants(
    module: &str,
    subscriptions: &[Value],
    tools: &[String],
) -> Vec<Value> {
    subscriptions
        .iter()
        .filter_map(|subscription| match subscription["hook"].as_str() {
            Some("post_tool")
                if has_op(subscription, "replace")
                    || has_op(subscription, "replace_structured") =>
            {
                let named = subscription.get("tools").filter(|tools| tools.is_array());
                let tools = named.cloned().unwrap_or_else(|| json!(tools));
                Some(json!({"module": module, "hook": "post_tool", "tools": tools}))
            }
            Some("pre_user") if has_op(subscription, "replace") => {
                Some(json!({"module": module, "hook": "pre_user"}))
            }
            _ => None,
        })
        .collect()
}
