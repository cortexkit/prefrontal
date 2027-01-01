use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use serde_json::{json, Map, Value};

use super::{
    head_selection::{HeadSelection, PARAM},
    plan::PlanSpec,
    preflight::{catalog_claims_tool_provider, Manifest, PreflightPort, Preflighter},
    provider::ProviderObservation,
};
use crate::runner_head_tools::{CEREBELLUM_HEAD_PROVIDER, PLEXUS_HEAD_PROVIDER};

pub const CAPABILITY: &str = "mail.read/v1";
// The daemon rejects module IDs containing a slash. Keep Mail probe results
// separate so they cannot affect unrelated tools from the same module.
pub(crate) const OBSERVATION_PREFIX: &str = "/mail/";
const CATALOG_STAGE: &str = "mail/tool.catalog";

pub(crate) fn observation_key(module: &str) -> String {
    format!("{OBSERVATION_PREFIX}{module}")
}

pub fn guide_id(module: &str) -> String {
    let name = match module {
        PLEXUS_HEAD_PROVIDER => "gmail",
        CEREBELLUM_HEAD_PROVIDER => "apple",
        other => other,
    };
    format!("tool-mail-{name}-v1")
}

pub fn is_guide_id(id: &str) -> bool {
    id.starts_with("tool-mail-") && id.ends_with("-v1")
}

fn preset(module: &str) -> &'static str {
    match module {
        PLEXUS_HEAD_PROVIDER => "head",
        _ => "",
    }
}

pub fn is_mail_tool(tool: &Value) -> bool {
    tool["capabilities"]
        .as_array()
        .is_some_and(|tags| tags.iter().any(|tag| tag == CAPABILITY))
}

/// Mail grants never reach the rendered text. A program reads the newest plan
/// when it starts, so these grants do not need a relaunch or a prompt rebuild.
pub(crate) fn same_text_item(a: &Value, b: &Value) -> bool {
    fn without_mail(item: &Value, keep_selection: bool) -> Cow<'_, Value> {
        if !item["provider"]
            .as_str()
            .is_some_and(prefrontal_core::is_self)
            || item["params"][PARAM].get("mail").is_none()
        {
            return Cow::Borrowed(item);
        }
        let mut item = item.clone();
        let params = item["params"]
            .as_object_mut()
            .expect("Mail selection has params");
        let selection = params.get_mut(PARAM).expect("Mail selection exists");
        selection
            .as_object_mut()
            .expect("Mail selection is an object")
            .remove("mail");
        // An otherwise unconfigured Fonso records an empty selection just to
        // carry the Mail grants. That envelope has no effect without them.
        if !keep_selection
            && *selection == json!({"version":1,"capabilities":{},"runner_providers_only":true})
        {
            params.remove(PARAM);
        }
        Cow::Owned(item)
    }
    a == b
        || without_mail(a, b["params"].get(PARAM).is_some())
            == without_mail(b, a["params"].get(PARAM).is_some())
}

fn tool_names(manifest: &Manifest) -> impl Iterator<Item = &str> {
    manifest
        .catalog_tools
        .iter()
        .filter(|tool| {
            is_mail_tool(tool)
                && tool["modes"]
                    .as_array()
                    .is_some_and(|modes| modes.iter().any(|mode| mode == "codemode"))
        })
        .filter_map(|tool| tool["name"].as_str())
}

async fn observe<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    root: &Path,
    module: &str,
) -> (ProviderObservation, BTreeSet<String>) {
    let observation = match modules.iter().find(|entry| entry["module_id"] == module) {
        None => ProviderObservation::Absent,
        Some(entry)
            if entry["ready"] == false
                || entry.get("state").is_some_and(|state| state != "running") =>
        {
            ProviderObservation::Unavailable {
                stage: CATALOG_STAGE,
                error: "rule=daemon_module_unready".into(),
            }
        }
        Some(entry)
            if entry["ready"] == true
                && !catalog_claims_tool_provider(modules, module)
                && !entry["roles"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|role| role["role"] == "tool_provider") =>
        {
            ProviderObservation::Refused {
                stage: CATALOG_STAGE,
                error: "rule=daemon_tool_provider_claim_withdrawn".into(),
            }
        }
        Some(_) => match preflighter
            .persona_tool_manifest(module, root, preset(module), &Map::new(), false)
            .await
        {
            Ok(manifest) => {
                return (
                    ProviderObservation::Available,
                    tool_names(&manifest).map(str::to_owned).collect(),
                );
            }
            Err(error) => ProviderObservation::failed(CATALOG_STAGE, &error),
        },
    };
    (observation, BTreeSet::new())
}

pub async fn add_to_plan<P: PreflightPort>(
    spec: &mut PlanSpec,
    preflighter: &Preflighter<P>,
    modules: &[Value],
    root: &Path,
    assigned: &BTreeSet<String>,
) -> Result<(), subc_protocol::ErrorBody> {
    if assigned.is_empty() {
        return Ok(());
    }
    let found = futures_util::future::join_all(assigned.iter().map(|module| async move {
        let (observation, names) = observe(preflighter, modules, root, module).await;
        (module, observation, names)
    }))
    .await;
    for (module, observation, _) in &found {
        spec.provider_observations
            .insert(observation_key(module), observation.clone());
    }
    let accepted = preflighter.accepted_head.as_ref();
    let retained = accepted.map(|head| head.retained(&spec.provider_observations));
    let previous = accepted.and_then(|head| head.selection());
    let mut mail = BTreeMap::new();
    for (module, observation, names) in found {
        let earlier = previous.and_then(|selection| selection.mail.get(module));
        let selected = match observation {
            ProviderObservation::Available => match names.len() {
                0 => None,
                1 => names.first(),
                _ => {
                    tracing::warn!(module = %module, names = ?names, event = "mail_catalog_ambiguous");
                    earlier.filter(|name| names.contains(*name))
                }
            },
            _ => {
                let key = observation_key(module);
                if earlier.is_some() && retained.as_ref().is_some_and(|keys| keys.contains(&key)) {
                    spec.retained_providers.insert(key);
                    earlier
                } else {
                    None
                }
            }
        };
        if let Some(tool) = selected {
            mail.insert(module.clone(), tool.clone());
        }
    }
    let Some(system) = spec
        .system_text_items
        .iter_mut()
        .find(|item| prefrontal_core::is_self(&item.provider))
    else {
        return Ok(());
    };
    if !mail.is_empty() {
        let mut selection = HeadSelection::parse(system.params.get(PARAM))?.unwrap_or_else(|| {
            let mut selection = HeadSelection::default();
            selection.runner_providers_only = true;
            selection
        });
        selection.mail = mail;
        system.params.insert(PARAM.into(), json!(selection));
    }
    Ok(())
}

pub async fn guide_manifest<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    root: &Path,
    module: &str,
    tool: &str,
) -> Option<cortexkit_role_tool_provider::catalog::CapabilityGuide> {
    let mut manifest = preflighter
        .guide_manifest(module, root, preset(module), &Map::new())
        .await?;
    if !tool_names(&manifest).any(|name| name == tool) {
        return None;
    }
    manifest.capability_guides.remove(CAPABILITY)
}
