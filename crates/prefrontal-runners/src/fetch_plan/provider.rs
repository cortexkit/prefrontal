//! Provider observations are local composition metadata, never part of a plan's wire identity.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{json, Value};

use super::plan::{jcs_digest, PlanError};
use super::preflight::PreflightError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProviderObservation {
    Available,
    Absent,
    DependencyAbsent { module: &'static str },
    Unavailable { stage: &'static str, error: String },
    Refused { stage: &'static str, error: String },
}

pub type ProviderObservations = BTreeMap<String, ProviderObservation>;

pub use prefrontal_core_store::runner_head_typed::{CatalogFingerprint, CatalogFingerprints};

/// Whether a provider's catalog changed between two compositions. A provider
/// missing from either side, or a generation only one side knows, is unknown,
/// and unknown is not a change.
pub use prefrontal_core_store::runner_head_typed::catalog_fingerprints_changed;

impl ProviderObservation {
    pub fn failed(stage: &'static str, error: &PreflightError) -> Self {
        if let PreflightError::RetryExhausted { last_cause, .. } = error {
            return Self::failed(stage, last_cause);
        }
        let definite = matches!(
            error,
            PreflightError::PlanParamRefused { .. } | PreflightError::Refused { .. }
        ) && !error.is_temporary_refusal();
        let error = error.to_string();
        if definite {
            Self::Refused { stage, error }
        } else {
            Self::Unavailable { stage, error }
        }
    }

    /// Whether the provider still doesn't say what it serves. Composition
    /// records the same variants when it can't use a provider that did answer;
    /// then `error` holds composition's own reason, not the failed request.
    pub fn is_unanswered(&self) -> bool {
        match self {
            Self::Unavailable { error, .. } => {
                !error.starts_with("rule=")
                    || error == super::preflight::TOOL_PROVIDER_CLAIM_REQUIRED
            }
            Self::Refused { error, .. } => error.contains(super::preflight::REFUSED_PREFLIGHT),
            Self::Available | Self::Absent | Self::DependencyAbsent { .. } => false,
        }
    }
}

/// `new` with the entries of the `retained` providers from `old`. Each goes
/// after the entry that preceded it in `old`, so removing an earlier provider
/// doesn't change the order of the others.
fn retain_list(old: &Value, new: &Value, retained: &BTreeSet<String>) -> Value {
    let mut items: Vec<Value> = new
        .as_array()
        .into_iter()
        .flatten()
        .filter(|item| {
            !item["provider"]
                .as_str()
                .is_some_and(|id| retained.contains(id))
        })
        .cloned()
        .collect();
    let mut next = 0;
    for item in old.as_array().into_iter().flatten() {
        if item["provider"]
            .as_str()
            .is_some_and(|id| retained.contains(id))
        {
            items.insert(next, item.clone());
            next += 1;
        } else if let Some(index) = items
            .iter()
            .position(|kept| kept["provider"] == item["provider"])
        {
            next = index + 1;
        }
    }
    Value::Array(items)
}

/// [`retain_list`], except that a provider in `composed` keeps its entry from
/// `new`, at the position its old entry had.
fn retain_composed_list(
    old: &Value,
    new: &Value,
    retained: &BTreeSet<String>,
    composed: &BTreeSet<String>,
) -> Value {
    let entries = |list: &Value| list.as_array().cloned().unwrap_or_default();
    let fresh = entries(new);
    let current: Vec<Value> = entries(old)
        .into_iter()
        .filter_map(|entry| {
            let id = entry["provider"].as_str()?;
            if composed.contains(id) {
                return fresh.iter().find(|fresh| fresh["provider"] == id).cloned();
            }
            Some(entry)
        })
        .collect();
    let recorded: BTreeSet<String> = current
        .iter()
        .filter_map(|entry| entry["provider"].as_str())
        .filter(|id| retained.contains(*id))
        .map(str::to_owned)
        .collect();
    // An entry that only `new` has stays where it is.
    let replaced = retained
        .iter()
        .filter(|id| !composed.contains(*id) || recorded.contains(*id))
        .cloned()
        .collect();
    retain_list(&Value::Array(current), new, &replaced)
}

/// Keep the last admitted items on an inconclusive refresh, not a newly fetched
/// approximation. Recompute the composition digest and reject tool-name
/// collisions; the refresh caller computes the final plan identity.
///
/// `new` can already carry the tools of an unavailable provider, narrowed to
/// what the head's configuration still allows. Those providers are in
/// `composed`: their tools come from `new`, and everything else they had in the
/// plan comes from `old`.
pub fn retain_items(
    old: &Value,
    new: &Value,
    retained: &BTreeSet<String>,
    composed: &BTreeSet<String>,
) -> Result<Value, PlanError> {
    if retained.is_empty() {
        return Ok(new.clone());
    }
    let mut plan = new.clone();
    plan["tool_items"] =
        retain_composed_list(&old["tool_items"], &new["tool_items"], retained, composed);
    let has_tools = |plan: &Value, id: &str| {
        plan["tool_items"]
            .as_array()
            .is_some_and(|items| items.iter().any(|item| item["provider"] == id))
    };
    // Without its tool item, a provider's text would describe its full catalog.
    let with_text: BTreeSet<String> = retained
        .iter()
        .filter(|id| {
            !composed.contains(*id) || !has_tools(old, id.as_str()) || has_tools(&plan, id.as_str())
        })
        .cloned()
        .collect();
    plan["system_text_items"] = retain_list(
        &old["system_text_items"],
        &new["system_text_items"],
        &with_text,
    );
    plan["step_transform_items"] = retain_list(
        &old["step_transform_items"],
        &new["step_transform_items"],
        retained,
    );
    let mut senders: Vec<Value> = new["senders"].as_array().cloned().unwrap_or_default();
    senders.retain(|sender| {
        !sender["module"]
            .as_str()
            .is_some_and(|id| retained.contains(id))
    });
    for (index, sender) in old["senders"].as_array().into_iter().flatten().enumerate() {
        if sender["module"]
            .as_str()
            .is_some_and(|id| retained.contains(id))
        {
            senders.insert(index.min(senders.len()), sender.clone());
        }
    }
    if old.get("senders").is_some() || new.get("senders").is_some() {
        plan["senders"] = json!(senders);
    }
    let mut readers: Vec<Value> = new["readers"].as_array().cloned().unwrap_or_default();
    readers.retain(|reader| !reader.as_str().is_some_and(|id| retained.contains(id)));
    for (index, reader) in old["readers"].as_array().into_iter().flatten().enumerate() {
        if reader.as_str().is_some_and(|id| retained.contains(id)) {
            readers.insert(index.min(readers.len()), reader.clone());
        }
    }
    if old.get("readers").is_some() || new.get("readers").is_some() {
        plan["readers"] = json!(readers);
    }
    let mut providers = retain_composed_list(
        &old["composition"]["providers"],
        &new["composition"]["providers"],
        retained,
        composed,
    );
    let entries = providers.as_array_mut().expect("retained providers");
    for id in composed.intersection(retained) {
        // The composition names every provider of the plan, also one that is
        // left with only its text or its step transforms.
        let named = ["system_text_items", "step_transform_items"]
            .into_iter()
            .filter_map(|list| plan[list].as_array())
            .flatten()
            .any(|item| item["provider"] == *id)
            || old["compaction_item"]["provider"] == *id;
        if named && !entries.iter().any(|entry| entry["provider"] == *id) {
            entries.push(json!({"provider": id, "tools": []}));
        }
    }
    entries.sort_by(|a, b| a["provider"].as_str().cmp(&b["provider"].as_str()));
    plan["composition"]["providers"] = providers;
    plan["composition"]["step_transform_items"] = plan["step_transform_items"].clone();
    if old["compaction_item"]["provider"]
        .as_str()
        .is_some_and(|id| retained.contains(id))
    {
        plan["compaction_item"] = old["compaction_item"].clone();
        plan["composition"]["compaction"] = old["composition"]["compaction"].clone();
    }
    refresh_composition_digest(&mut plan)?;
    Ok(plan)
}

/// Restore omitted text without rolling back tools or other items from the same provider.
pub fn retain_system_text(
    accepted: &Value,
    plan: &mut Value,
    unavailable: &BTreeSet<String>,
) -> Result<BTreeSet<String>, PlanError> {
    let retained: BTreeSet<_> = accepted["system_text_items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|item| item["provider"].as_str())
        .filter(|provider| unavailable.contains(*provider))
        .filter(|provider| {
            !plan["system_text_items"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|item| item["provider"] == *provider)
        })
        .map(str::to_owned)
        .collect();
    if !retained.is_empty() {
        plan["system_text_items"] = retain_list(
            &accepted["system_text_items"],
            &plan["system_text_items"],
            &retained,
        );
        let mut providers = plan["composition"]["providers"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        for provider in &retained {
            if !providers.iter().any(|entry| entry["provider"] == *provider) {
                providers.push(json!({"provider":provider, "tools":[]}));
            }
        }
        providers.sort_by(|a, b| a["provider"].as_str().cmp(&b["provider"].as_str()));
        plan["composition"]["providers"] = json!(providers);
        refresh_composition_digest(plan)?;
    }
    Ok(retained)
}

pub fn refresh_composition_digest(plan: &mut Value) -> Result<(), PlanError> {
    let mut owners: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for provider in plan["composition"]["providers"]
        .as_array()
        .into_iter()
        .flatten()
    {
        for tool in provider["tools"].as_array().into_iter().flatten() {
            if let (Some(name), Some(module)) =
                (tool["name"].as_str(), provider["provider"].as_str())
            {
                owners
                    .entry(name.to_owned())
                    .or_default()
                    .push(module.to_owned());
            }
        }
    }
    if let Some((name, providers)) = owners.into_iter().find(|(_, owners)| owners.len() > 1) {
        return Err(PlanError::ToolNameCollision { name, providers });
    }
    plan["composition_digest"] = json!(jcs_digest(&plan["composition"])?);
    Ok(())
}

#[cfg(test)]
#[test]
fn a_damaged_database_is_no_withdrawal_of_the_tools() {
    let refused = |code: &str| {
        let error = PreflightError::Refused {
            module: "plexus".into(),
            code: code.into(),
            message: "refused".into(),
            temporary: Some(false),
        };
        matches!(
            ProviderObservation::failed("tool.catalog", &error),
            ProviderObservation::Refused { .. }
        )
    };
    assert!(!refused("store_damaged"));
    assert!(refused("not_permitted"));
}
