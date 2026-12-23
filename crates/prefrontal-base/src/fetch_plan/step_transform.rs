//! Step-transform providers in a session plan (step-transform-provider/v2).
//!
//! A step-transform provider changes a session's newest message at write
//! time through hooks the runner calls, for example Magic Context prepending
//! a time marker to each user message. Its plan item carries the hook
//! subscriptions it declared for the item's preset, frozen when the plan is
//! composed; the runner checks them again at admission and calls only the
//! hooks the plan names.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Mutex, OnceLock};

use serde_json::{json, Value};

use super::plan::{PlanItem, SessionKind, StepHooks, StepItem};
use super::preflight::{PreflightPort, Preflighter};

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
        .filter(|entry| {
            entry
                .pointer("/capabilities/provides")
                .and_then(Value::as_array)
                .is_some_and(|provides| {
                    provides
                        .iter()
                        .any(|role| role.as_str() == Some(STEP_TRANSFORM_PROVIDES))
                })
        })
        .filter_map(|entry| entry["module_id"].as_str())
        .collect()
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

/// The step-transform items for a session of `kind`: one per provider that
/// declares subscriptions for the session's preset, when the runner lists
/// every hook they name in its `step_hooks`. Anything left out is logged,
/// never a plan failure.
pub(super) async fn compose<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    kind: SessionKind,
    step_hooks: StepHooks,
) -> Vec<StepItem> {
    let preset = kind.role_preset();
    let mut items = Vec::new();
    for module in providers(modules) {
        if step_hooks == StepHooks::default() {
            log_once(module, preset, "skipped rule=runner_lists_no_step_hooks");
            continue;
        }
        let key = (module.to_owned(), preset.to_owned());
        let subscriptions = match preflighter.transform_declare(module, cwd, preset).await {
            Ok(declaration) => {
                let planned = planned_subscriptions(&declaration);
                last_declarations()
                    .lock()
                    .expect("step-transform declarations poisoned")
                    .insert(key, planned.clone());
                planned
            }
            Err(error) if error.is_retryable() => {
                let last = last_declarations()
                    .lock()
                    .expect("step-transform declarations poisoned")
                    .get(&key)
                    .cloned();
                match last {
                    Some(planned) => planned,
                    None => {
                        log_once(
                            module,
                            preset,
                            &format!("skipped declare_unavailable {error}"),
                        );
                        continue;
                    }
                }
            }
            Err(error) => {
                last_declarations()
                    .lock()
                    .expect("step-transform declarations poisoned")
                    .remove(&key);
                log_once(module, preset, &format!("skipped declare_refused {error}"));
                continue;
            }
        };
        if subscriptions.is_empty() {
            continue;
        }
        if !step_hooks.covers(&subscriptions) {
            log_once(
                module,
                preset,
                "skipped rule=runner_does_not_run_a_subscribed_hook",
            );
            continue;
        }
        log_once(module, preset, "added");
        items.push(StepItem {
            item: PlanItem::new(module, preset, json!({})),
            subscriptions,
        });
    }
    items
}

#[cfg(any(test, feature = "test-support"))]
#[path = "step_transform_tests.rs"]
pub mod tests;
