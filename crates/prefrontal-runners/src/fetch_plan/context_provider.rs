//! The optional session-context provider is selected by its daemon capability.

use std::collections::BTreeSet;

use serde_json::Value;

use super::preflight::{CacheKey, ManifestCache};

pub(super) const PROVIDES: &str = cortexkit_role_compaction::COMPACTION_PROVIDES;

pub fn claims(entry: &Value) -> bool {
    entry
        .pointer("/capabilities/provides")
        .and_then(Value::as_array)
        .is_some_and(|provides| provides.iter().any(|role| role.as_str() == Some(PROVIDES)))
}

/// Refuse ambiguity rather than picking whichever provider the catalog lists first.
/// The diagnostic key includes the claimants as well as the session's composition inputs.
pub fn select<'a>(
    modules: &'a [Value],
    cache: &ManifestCache,
    mut key: CacheKey,
    mut log: impl FnMut(&str),
) -> Option<&'a str> {
    let claimants: BTreeSet<_> = modules
        .iter()
        .filter(|entry| claims(entry))
        .filter_map(|entry| entry["module_id"].as_str())
        .collect();
    match claimants.len() {
        0 => {
            for module in modules.iter().filter(|module| {
                module
                    .pointer("/capabilities/provides")
                    .and_then(Value::as_array)
                    .is_some_and(|roles| roles.iter().any(|role| role == "compaction-provider/v1"))
            }) {
                log(&format!("[preflight] context provider {} skipped: missing {PROVIDES}; compaction-provider/v1 is not supported", module["module_id"]));
            }
            None
        }
        1 => claimants.into_iter().next(),
        _ => {
            key.params = serde_json::json!({
                "composition": key.params,
                "claimants": claimants,
            })
            .to_string();
            if cache.mark_context_provider_conflict(key) {
                log(&format!(
                    "[preflight] context providers skipped: multiple {PROVIDES} claimants: {}",
                    claimants.into_iter().collect::<Vec<_>>().join(", ")
                ));
            }
            None
        }
    }
}
