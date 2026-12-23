use super::{mode3_capability_advertised, msg, LlmRunnerConsumerError};
use cortexkit_role_llm_runner::{
    cache::{Cache, KeepWarm},
    capabilities,
};
use prefrontal_core::manager::WorkerSubstrate;
use serde_json::{json, Map, Value};
use std::path::Path;

const FALLBACK: &str = "core_worker_cache_fallback";

pub(super) fn declares_cache_policy(description: &Value) -> bool {
    mode3_capability_advertised(description, capabilities::CACHE_POLICY)
}

pub(super) fn declares_tool_waits(description: &Value) -> bool {
    declares_cache_policy(description)
        && mode3_capability_advertised(description, capabilities::CACHE_TOOL_WAITS)
}

/// A worker that already requests warming should stop warming when its run ends.
/// An explicit off policy stays off, including when there is no cache to warm.
pub(super) fn prefer_tool_waits(policy: &mut Cache, description: &Value) {
    if matches!(
        policy.keep_warm,
        Some(KeepWarm::Auto | KeepWarm::Always | KeepWarm::Hours)
    ) && declares_tool_waits(description)
    {
        policy.keep_warm = Some(KeepWarm::ToolWaits);
        policy.hours = None;
    }
}

pub(super) fn normalize_worker_policy(policy: &mut Cache) {
    if policy.keep_warm == Some(KeepWarm::ToolWaits) {
        policy.keep_warm = Some(KeepWarm::Auto);
    }
}

pub(super) async fn project(
    root: &Path,
    request: &mut Value,
    description: Option<&Value>,
    opening: bool,
    substrate: WorkerSubstrate,
    mason: bool,
) -> Result<(), LlmRunnerConsumerError> {
    let declared = description.is_some_and(declares_cache_policy);
    if substrate != WorkerSubstrate::Broca && declared {
        // Validate legacy fields before site settings can replace them.
        crate::cache_policy::project_internal_request(&mut request.clone()).map_err(msg)?;
    }
    let mut policy = if opening && declared {
        crate::cache_policy::for_root(root)
            .await
            .map_err(|error| msg(error.message()))?
    } else {
        Cache::new()
    };
    let warming_worker = mason && request["keep_warm"] == "auto";
    if warming_worker {
        normalize_worker_policy(&mut policy);
    }
    let upgrade = warming_worker && opening && description.is_some_and(declares_tool_waits);
    let legacy_cache = upgrade.then(|| request.get("cache").cloned()).flatten();
    crate::cache_policy::project_send(request, description, opening, policy);
    if let Some(description) = description.filter(|_| upgrade) {
        if let Some(cache) = request.pointer_mut(cache_pointer(request["plan"].is_object())) {
            let mut policy: Cache =
                serde_json::from_value(cache.clone()).map_err(|e| msg(e.to_string()))?;
            prefer_tool_waits(&mut policy, description);
            if policy.keep_warm == Some(KeepWarm::ToolWaits) {
                let fallback = json!({"policy": &*cache, "legacy_cache": legacy_cache});
                *cache = json!(policy);
                // Preserve both old wire shapes for a refusal after runner restart.
                request[FALLBACK] = fallback;
            }
        }
    }
    Ok(())
}

fn cache_pointer(planned: bool) -> &'static str {
    if planned {
        "/plan/cache"
    } else {
        "/cache"
    }
}

pub(super) fn strip_fallback(request: &mut Value) {
    if let Some(object) = request.as_object_mut() {
        object.remove(FALLBACK);
    }
}

pub(super) fn refused_tool_waits(request: &Value, refusal: &subc_protocol::ErrorBody) -> bool {
    let planned = request["plan"].is_object();
    request.get(FALLBACK).is_some()
        && cache_refused(refusal, if planned { "plan.cache" } else { "cache" })
        && request
            .pointer(cache_pointer(planned))
            .is_some_and(|cache| cache["keep_warm"] == "tool_waits")
}

pub(super) fn cache_refused(refusal: &subc_protocol::ErrorBody, field: &str) -> bool {
    refusal.code == "invalid_params"
        && refusal
            .detail
            .as_ref()
            .is_some_and(|detail| detail["field"] == field)
}

pub(super) fn plan_uses_tool_waits(plan: &Map<String, Value>) -> bool {
    plan.get("cache")
        .is_some_and(|cache| cache["keep_warm"] == "tool_waits")
}

/// A tool refetch reuses the admitted plan rather than composing a new one.
/// Refit only the warming mode if a runner no longer accepts it.
pub(super) async fn fit_reused_plan(
    root: &Path,
    plan: &mut Map<String, Value>,
    description: &Value,
) -> Result<(), subc_protocol::ErrorBody> {
    if !plan_uses_tool_waits(plan) || declares_tool_waits(description) {
        return Ok(());
    }
    if declares_cache_policy(description) {
        let mut settings = crate::cache_policy::for_root(root)
            .await
            .map_err(|error| subc_protocol::ErrorBody::new(error.token(), error.message()))?;
        normalize_worker_policy(&mut settings);
        let mut policy: Cache = serde_json::from_value(plan["cache"].clone()).map_err(|error| {
            subc_protocol::ErrorBody::new("worker_plan_composition_failed", error.to_string())
        })?;
        policy.keep_warm = settings.keep_warm;
        policy.hours = settings.hours;
        plan.insert("cache".into(), json!(policy));
    } else {
        plan.remove("cache");
    }
    Ok(())
}

pub(super) fn apply_fallback(
    request: &mut Value,
    description: &Value,
    substrate: WorkerSubstrate,
    admitting: bool,
) {
    let fallback = request[FALLBACK].clone();
    strip_fallback(request);
    let declared = declares_cache_policy(description);
    let policy = (declared && admitting).then_some(&fallback["policy"]);
    replace_cache(request, policy);
    if let Some(snapshot) = request.get_mut(super::send_policy::POLICY_KEY) {
        snapshot["admitting"] = json!(admitting);
        replace_cache(&mut snapshot["parameters"], policy);
    }
    if !declared && substrate == WorkerSubstrate::Broca {
        request["keep_warm"] = json!("auto");
        if !fallback["legacy_cache"].is_null() {
            request["cache"] = fallback["legacy_cache"].clone();
        }
    }
}

fn replace_cache(request: &mut Value, policy: Option<&Value>) {
    let target = if request["plan"].is_object() {
        &mut request["plan"]
    } else {
        request
    };
    if let Some(object) = target.as_object_mut() {
        if let Some(policy) = policy {
            object.insert("cache".into(), policy.clone());
        } else {
            object.remove("cache");
        }
    }
}
