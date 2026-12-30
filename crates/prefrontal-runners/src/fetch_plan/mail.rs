use std::{borrow::Cow, collections::BTreeSet, path::Path};

use serde_json::{json, Map, Value};

use super::{
    head_selection::{HeadSelection, PARAM},
    plan::PlanSpec,
    preflight::{Manifest, PreflightPort, Preflighter},
};
use crate::runner_head_tools::{CEREBELLUM_HEAD_PROVIDER, PLEXUS_HEAD_PROVIDER};

pub const CAPABILITY: &str = "mail.read/v1";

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

fn tool_name(manifest: &Manifest) -> Option<&str> {
    let mut matching = manifest.catalog_tools.iter().filter(|tool| {
        is_mail_tool(tool)
            && tool["modes"]
                .as_array()
                .is_some_and(|modes| modes.iter().any(|mode| mode == "codemode"))
    });
    let name = matching.next()?["name"].as_str()?;
    matching.next().is_none().then_some(name)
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
    let found = futures_util::future::join_all(
        assigned
            .iter()
            .filter(|module| {
                modules.iter().any(|entry| {
                    entry["module_id"] == module.as_str()
                        && entry["ready"] != false
                        && entry.get("state").is_none_or(|state| state == "running")
                })
            })
            .map(|module| async move {
                let manifest = preflighter
                    .persona_tool_manifest(module, root, preset(module), &Map::new(), false)
                    .await
                    .ok()?;
                Some((module.clone(), tool_name(&manifest)?.to_owned()))
            }),
    )
    .await;
    let Some(system) = spec
        .system_text_items
        .iter_mut()
        .find(|item| prefrontal_core::is_self(&item.provider))
    else {
        return Ok(());
    };
    let mail: std::collections::BTreeMap<_, _> = found.into_iter().flatten().collect();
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
    if tool_name(&manifest)? != tool {
        return None;
    }
    manifest.capability_guides.remove(CAPABILITY)
}
