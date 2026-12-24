//! Step-transform providers in a session plan (step-transform-provider/v2).
//!
//! A step-transform provider changes a session's newest message at write
//! time through hooks the runner calls, for example Magic Context prepending
//! a time marker to each user message. Its plan item carries the hook
//! subscriptions it declared for the item's preset, frozen when the plan is
//! composed; the runner checks them again at admission and calls only the
//! hooks the plan names.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use serde_json::{json, Value};

use super::plan::{PlanItem, SessionKind, StepHooks, StepItem};
use super::preflight::{PreflightError, PreflightPort, Preflighter};
use super::required::UnservedReason;

/// The capability a module lists in its manifest's `capabilities.provides`
/// to offer step transforms.
pub const STEP_TRANSFORM_PROVIDES: &str = cortexkit_role_step_transform_provider::PROVIDES;
/// The provider's declaration op, answered per preset.
pub const TRANSFORM_DECLARE: &str = "transform.declare";

/// Modules the daemon catalog lists as step-transform providers, in catalog
/// order.
pub(super) fn providers(modules: &[Value]) -> Vec<&str> {
    modules
        .iter()
        .filter(|entry| lists(entry, STEP_TRANSFORM_PROVIDES))
        .filter_map(|entry| entry["module_id"].as_str())
        .collect()
}

fn lists(entry: &Value, capability: &str) -> bool {
    entry
        .pointer("/capabilities/provides")
        .and_then(Value::as_array)
        .is_some_and(|provides| {
            provides
                .iter()
                .any(|role| role.as_str() == Some(capability))
        })
}

/// The module that a persona's capability names, and the manifest entry with
/// which that module offers to meet it with hooks. The two are written under
/// different rules: a persona's tag separates words with `_`, a manifest entry
/// with `-` and without the namespace. A name with a `.` has no manifest entry,
/// so only tools can serve it.
pub fn hook_tag(tag: &str) -> Option<(&str, String)> {
    let (module, name) = tag.split_once(':')?;
    (!name.contains('.')).then(|| (module, name.replace('_', "-")))
}

/// The step-transform provider whose hooks can meet a persona's mandatory
/// capability: the module that the capability names, when it lists it.
pub fn offering<'a>(modules: &'a [Value], tag: &str) -> Option<&'a str> {
    let (module, entry) = hook_tag(tag)?;
    modules
        .iter()
        .find(|listed| listed["module_id"] == module)
        .filter(|listed| lists(listed, STEP_TRANSFORM_PROVIDES) && lists(listed, &entry))?
        ["module_id"]
        .as_str()
}

/// Whether `declared` holds everything that `accepted`, one subscription of a
/// running session's plan, does: the same hook and phase for every tool, with
/// its operations, and no `pass` where the plan refuses.
fn holds(declared: &[Value], accepted: &Value) -> bool {
    let covers = |tool: Option<&Value>| {
        declared.iter().any(|new| {
            let listed = |field: &str| new[field].as_array().map(Vec::as_slice);
            new["hook"] == accepted["hook"]
                && new["phase"] == accepted["phase"]
                && listed("tools").is_none_or(|tools| tool.is_some_and(|tool| tools.contains(tool)))
                && accepted["ops"].as_array().is_none_or(|ops| {
                    ops.iter()
                        .all(|op| listed("ops").is_some_and(|new| new.contains(op)))
                })
                && (accepted["on_unavailable"] != "refuse" || new["on_unavailable"] == "refuse")
        })
    };
    match accepted["tools"].as_array() {
        Some(tools) => tools.iter().all(|tool| covers(Some(tool))),
        None => covers(None),
    }
}

/// The planned subscriptions for a declaration: each declared subscription
/// as declared, with `on_unavailable` filled in. A declaration may omit it,
/// which means `refuse`, except on `post_assistant`, which always passes.
/// The composer copies `on_unavailable` and `budget_ms` into every planned
/// subscription so they are frozen with the plan.
pub(super) fn planned_subscriptions(declaration: &Value) -> Vec<Value> {
    let Ok(typed) = serde_json::from_value::<
        cortexkit_role_step_transform_provider::subscription::Declaration,
    >(declaration.clone()) else {
        return Vec::new();
    };
    if !typed.check().is_empty() {
        return Vec::new();
    }
    declaration["subscriptions"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|subscription| {
            let mut planned = subscription.as_object()?.clone();
            if !planned.contains_key("on_unavailable") {
                let default =
                    if planned.get("hook").and_then(Value::as_str) == Some("post_assistant") {
                        "pass"
                    } else {
                        "refuse"
                    };
                planned.insert("on_unavailable".into(), json!(default));
            }
            Some(Value::Object(planned))
        })
        .collect()
}

/// Log a step-transform outcome once per provider, preset and outcome in this
/// process. The shared provider-skip log keeps one line per provider and
/// stage, so a provider already skipped for its tools would hide why its
/// hooks were left out.
fn log_once(module: &str, preset: &str, outcome: &str) {
    static SEEN: OnceLock<Mutex<std::collections::HashSet<String>>> = OnceLock::new();
    let key = format!("{module}\u{1f}{preset}\u{1f}{outcome}");
    if SEEN
        .get_or_init(Mutex::default)
        .lock()
        .expect("step-transform log poisoned")
        .insert(key)
    {
        tracing::warn!("plan_step_transform module={module} preset={preset:?} outcome={outcome}");
    }
}

/// The last declaration each provider answered for a preset in this process.
/// A transient failure on a later composition reuses it, so a provider that
/// is briefly unreachable does not drop its hooks from a refreshed plan.
fn last_declarations() -> &'static Mutex<HashMap<(String, String), Vec<Value>>> {
    static LAST: OnceLock<Mutex<HashMap<(String, String), Vec<Value>>>> = OnceLock::new();
    LAST.get_or_init(Mutex::default)
}

/// Forget the declarations, as a restart does.
#[cfg(any(test, feature = "test-support"))]
pub fn forget_declarations() {
    last_declarations().lock().unwrap().clear();
}

/// What a session needs from the step-transform providers.
#[derive(Default)]
pub(super) struct Needs<'a> {
    /// Mandatory capabilities that no tool of the plan meets.
    pub tags: Vec<&'a str>,
    /// Wait for a module whose hooks one of `tags` depends on.
    pub wait: bool,
    /// The step-transform items of the plan a refreshed session runs on.
    pub accepted: &'a [Value],
    /// Modules whose declaration a new session waits for because it needs them
    /// for something else: its context provider, and the providers whose tools
    /// meet a mandatory capability.
    pub awaited: BTreeSet<String>,
    /// How long one call may take when the session doesn't depend on it.
    pub limit: Option<Duration>,
}

/// The step-transform items of a plan, and the providers left out of it.
#[derive(Debug, Default)]
pub(super) struct Composed {
    pub items: Vec<StepItem>,
    pub omissions: BTreeMap<String, UnservedReason>,
}

/// Providers that didn't answer although the session doesn't depend on them.
/// Later attempts at the same plan leave them out without asking again.
pub(super) type LeftOut = Mutex<BTreeSet<String>>;

/// The step-transform items for a session of `kind`: one per provider that
/// declares subscriptions for the session's preset, when the runner lists
/// every hook they name in its `step_hooks`. Anything left out is logged and
/// named in `omissions`, never a plan failure here. A provider that `needs`
/// names is recorded as a pending fetch while it doesn't answer, so that the
/// composition is tried again.
pub(super) async fn compose<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    kind: SessionKind,
    step_hooks: StepHooks,
    needs: &Needs<'_>,
    left_out: &LeftOut,
) -> Composed {
    let preset = kind.role_preset();
    let mut composed = Composed::default();
    let listed = providers(modules);
    if step_hooks == StepHooks::default() {
        for module in listed {
            log_once(module, preset, "skipped rule=runner_lists_no_step_hooks");
            composed
                .omissions
                .insert(module.to_owned(), UnservedReason::RunnerHasNoHooks);
        }
        return composed;
    }
    let offers = |module: &str| {
        needs
            .tags
            .iter()
            .any(|tag| offering(modules, tag) == Some(module))
    };
    let dependent = |module: &str| needs.wait && offers(module);
    // Together, so that several modules that don't answer cost one deadline.
    let answers = futures_util::future::join_all(listed.into_iter().map(|module| async move {
        let awaited = needs.awaited.contains(module) || dependent(module);
        if awaited {
            preflighter.begin_fetch(module, TRANSFORM_DECLARE);
        } else if preflighter.left_out.contains(module) || left_out.lock().unwrap().contains(module)
        {
            return (module, None);
        }
        let limit = needs.limit.filter(|_| !awaited);
        let answer = preflighter
            .transform_declare(module, cwd, preset, limit)
            .await;
        (module, Some(answer))
    }))
    .await;
    for (module, answer) in answers {
        let unanswered = matches!(&answer, Some(Err(error)) if error.is_retryable());
        let subscriptions = if answer.is_none() && preflighter.left_out.contains(module) {
            // The plan goes without this module, so not even hooks that it
            // declared before are planned.
            Err(UnservedReason::NotAnswering)
        } else {
            declared(module, preset, answer)
        };
        let missing = subscriptions == Err(UnservedReason::NotAnswering);
        if needs.awaited.contains(module) {
            preflighter.finish_fetch(module, TRANSFORM_DECLARE, unanswered);
        } else if dependent(module) {
            preflighter.finish_fetch(module, TRANSFORM_DECLARE, missing);
        } else if unanswered {
            left_out.lock().unwrap().insert(module.to_owned());
        }
        let planned = subscriptions.and_then(|subscriptions| {
            if subscriptions.is_empty() {
                return Err(UnservedReason::NothingDeclared);
            }
            if !step_hooks.covers(&subscriptions) {
                log_once(
                    module,
                    preset,
                    "skipped rule=runner_does_not_run_a_subscribed_hook",
                );
                return Err(UnservedReason::HookNotRun);
            }
            let weaker = offers(module)
                && needs
                    .accepted
                    .iter()
                    .filter(|item| item["provider"] == module && item["preset"] == preset)
                    .filter_map(|item| item["subscriptions"].as_array())
                    .flatten()
                    .any(|accepted| !holds(&subscriptions, accepted));
            if weaker {
                log_once(
                    module,
                    preset,
                    "skipped rule=declares_less_than_the_accepted_plan",
                );
                return Err(UnservedReason::DeclaresLess);
            }
            Ok(subscriptions)
        });
        match planned {
            Ok(subscriptions) => {
                log_once(module, preset, "added");
                composed.items.push(StepItem {
                    item: PlanItem::new(module, preset, json!({})),
                    subscriptions,
                });
            }
            Err(reason) => {
                composed.omissions.insert(module.to_owned(), reason);
            }
        }
    }
    composed
}

/// The subscriptions to plan for a provider's answer, or why it has none. `None`
/// is a provider that wasn't asked again.
fn declared(
    module: &str,
    preset: &str,
    answer: Option<Result<Value, PreflightError>>,
) -> Result<Vec<Value>, UnservedReason> {
    let key = (module.to_owned(), preset.to_owned());
    let mut last = last_declarations()
        .lock()
        .expect("step-transform declarations poisoned");
    match answer {
        Some(Ok(declaration)) => {
            let planned = planned_subscriptions(&declaration);
            last.insert(key, planned.clone());
            Ok(planned)
        }
        Some(Err(error)) if !error.is_retryable() && !error.is_temporary_refusal() => {
            last.remove(&key);
            log_once(module, preset, &format!("skipped declare_refused {error}"));
            Err(match error {
                PreflightError::Malformed { .. } => UnservedReason::NothingDeclared,
                _ => UnservedReason::DeclarationRefused,
            })
        }
        unanswered => last.get(&key).cloned().ok_or_else(|| {
            if let Some(Err(error)) = unanswered {
                log_once(
                    module,
                    preset,
                    &format!("skipped declare_unavailable {error}"),
                );
            }
            UnservedReason::NotAnswering
        }),
    }
}

#[cfg(any(test, feature = "test-support"))]
#[path = "step_transform_tests.rs"]
pub mod tests;
