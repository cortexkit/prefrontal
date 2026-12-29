use std::collections::BTreeMap;

use prefrontal_core_store::local_persona::{digest, local_name, LocalPersona, LocalPersonaBytes};
use prefrontal_ground::skill_inventory::is_folder_skill_name;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::install::InstalledPersona;
use super::{
    body, options,
    package::MANIFEST_BYTES_LIMIT,
    private::{AuthoredLayer, OptionProvenance},
};
use crate::catalog_install::InstalledPackages;
use crate::flow_package_resolve::embedded;
use crate::persona::catalog::loader::{
    local_parent_package, BASE_HEAD_PERSONA, DEFAULT_HEAD_PERSONA,
};
use crate::persona::manifest::{
    merge_need, revision_options, CapabilityDelivery, CatalogTier, PersonaCapability, PersonaNeed,
    PersonaSkill, SkillDelivery, RECOMMENDED_CAPABILITY_DELIVERY,
};
use crate::persona::revision::{
    PreparedSourceRevision, SourceLayerDigest, SourceLayerKind, SourceRevisionPayload,
    StoredTemplateBundle,
};
use crate::persona::template::catalog_prompt;

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Compose {
    pub name: String,
    pub title: String,
    pub summary: String,
    pub extends: String,
    pub prompt: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capabilities: Vec<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skills: Vec<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub flows: Vec<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<Value>,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Closure {
    pub(super) requires: BTreeMap<String, String>,
    pub(super) source: SourceRevisionPayload,
    pub(super) templates: StoredTemplateBundle,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) resolved: Option<super::private::ResolvedDependencies>,
}

fn refused(reason: impl std::fmt::Display) -> ErrorBody {
    ErrorBody::new(
        "hire_compose_refused",
        format!("The composed persona was refused, so no hire was proposed: {reason}"),
    )
}

pub fn compose(
    input: &Compose,
    installed: &InstalledPackages,
) -> Result<LocalPersonaBytes, ErrorBody> {
    let name = local_name(&input.name).ok_or_else(|| refused("name"))?;
    if input.title.trim().is_empty()
        || input.summary.trim().is_empty()
        || input.prompt.trim().is_empty()
    {
        return Err(refused("title, summary and prompt must not be empty"));
    }
    let parent = local_parent_package(&input.extends);
    if !matches!(parent, BASE_HEAD_PERSONA | DEFAULT_HEAD_PERSONA) {
        return Err(ErrorBody::new(
            "hire_compose_refused",
            "A composed persona can extend only @cortexkit/persona-base or @cortexkit/persona-swe-head.",
        ));
    }
    let base = installed.composition_parent(parent).ok_or_else(|| {
        ErrorBody::new(
            "persona_not_ready",
            "The persona you extend isn't installed on this computer, so nothing was composed. Extend an installed persona.",
        )
    })?;
    let mut body = json!({
        "extends": parent,
        "prompt": "prompt.md",
        "capabilities": input.capabilities,
        "skills": input.skills,
        "flows": input.flows,
    });
    if !input.options.is_empty() {
        body["options"] = json!(input.options);
    }
    let layer = AuthoredLayer {
        slug: input.name.clone(),
        title: input.title.clone(),
        summary: input.summary.clone(),
        prompt: input.prompt.clone(),
        body,
        requires: None,
    };
    let (package, _) = compose_layer(&layer, name, parent, base, false)?;
    LocalPersonaBytes::from_package(&package).map_err(refused)
}

pub(super) fn compose_layer(
    input: &AuthoredLayer,
    name: String,
    parent: &str,
    base: &InstalledPersona,
    authoring: bool,
) -> Result<(LocalPersona, BTreeMap<String, OptionProvenance>), ErrorBody> {
    let mut source = base.revision().payload.clone();
    let pin = source
        .catalog_pin
        .take()
        .expect("installed persona has a pin");
    if crate::fetch_plan::head_tool_groups::protected_catalog_pin(&pin) {
        source.manifest["protected_head_tools"] = json!(true);
    }
    let mut body = input.body.clone();
    body["extends"] = json!(parent);
    let mut requires: BTreeMap<_, _> = pin
        .chain
        .iter()
        .chain([&pin.head])
        .chain(&pin.skills)
        .map(|pin| (pin.name.clone(), pin.version.clone()))
        .collect();
    let mut flow_versions = BTreeMap::new();
    for (list, key) in [("flows", "flow"), ("skills", "skill")] {
        for id in body[list]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|item| item.get(key).and_then(Value::as_str))
        {
            if authoring && key == "skill" && is_folder_skill_name(id) {
                if input
                    .requires
                    .as_ref()
                    .is_some_and(|pins| pins.contains_key(id))
                {
                    return Err(refused("requires.packages"));
                }
                continue;
            }
            if id.starts_with('@') {
                return Err(refused(format!(
                    "A composed persona can add only built-in skills and automations, and {id} is a catalog package. Use a catalog persona that includes it, or leave it out."
                )));
            }
            let version = if key == "flow" {
                let version = embedded::latest_version(id)
                    .ok_or_else(|| refused(format!("embedded flow not found: {id}")))?;
                flow_versions.insert(id.to_owned(), version);
                version.to_string()
            } else {
                source
                    .skills
                    .iter()
                    .find(|skill| skill.name == id)
                    .map(|skill| skill.version.clone())
                    .ok_or_else(|| refused(format!("embedded skill not found: {id}")))?
            };
            requires.insert(id.into(), version);
        }
    }
    let manifest = json!({"name":name,"title":input.title,"summary":input.summary,"body":body,"requires":requires});
    let manifest_bytes = serde_json::to_vec(&manifest).map_err(refused)?;
    if manifest_bytes.len() > MANIFEST_BYTES_LIMIT {
        return Err(refused("manifest size"));
    }
    let lists = body::persona_with_refs(&body, &|id| requires.contains_key(id), authoring)
        .map_err(refused)?;
    let flows: Vec<_> = lists
        .flows
        .iter()
        .map(|(id, need)| json!({"package":id,"version":flow_versions[id],"need":need,"winning_tier":"registry"}))
        .collect();
    if !flows.is_empty() {
        source.manifest["flows"] = json!(flows);
    }
    source.manifest["display_name"] = json!(input.title);
    let mut capabilities: BTreeMap<_, _> = super::install::revision_capabilities(&source)
        .map_err(refused)?
        .into_iter()
        .map(|item| (item.capability.clone(), item))
        .collect();
    for item in lists.capabilities {
        let prior = capabilities.get(&item.capability);
        let need =
            merge_need(prior.map(|item| item.need), item.need).map_err(|e| refused(e.message))?;
        let default_delivery = match need {
            PersonaNeed::Mandatory => CapabilityDelivery::Direct,
            _ => item
                .default_delivery
                .or_else(|| prior.map(|item| item.default_delivery))
                .unwrap_or_else(|| {
                    if need == PersonaNeed::Recommended {
                        RECOMMENDED_CAPABILITY_DELIVERY
                    } else {
                        CapabilityDelivery::default()
                    }
                }),
        };
        capabilities.insert(
            item.capability.clone(),
            PersonaCapability {
                capability: item.capability,
                need,
                default_delivery,
            },
        );
    }
    source.manifest["capabilities"] = json!(capabilities.into_values().collect::<Vec<_>>());
    let inherited: Vec<PersonaSkill> = source
        .manifest
        .get("skill_settings")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(refused)?
        .unwrap_or_default();
    let mut skills: BTreeMap<_, _> = inherited
        .into_iter()
        .map(|item| (item.skill.clone(), item))
        .collect();
    for item in lists.skills {
        let prior = skills.get(&item.skill);
        let need =
            merge_need(prior.map(|item| item.need), item.need).map_err(|e| refused(e.message))?;
        let default_delivery = match need {
            PersonaNeed::Mandatory => SkillDelivery::Pinned,
            _ => item
                .default_delivery
                .or_else(|| prior.map(|item| item.default_delivery))
                .unwrap_or_default(),
        };
        skills.insert(
            item.skill.clone(),
            PersonaSkill {
                skill: item.skill,
                need,
                default_delivery,
            },
        );
    }
    source.manifest["skill_settings"] = json!(skills.into_values().collect::<Vec<_>>());
    let base_options = revision_options(&source.manifest).map_err(refused)?;
    let mut options = base_options
        .iter()
        .map(|option| (option.id.as_str(), option))
        .collect();
    let mut option_provenance = base_options
        .iter()
        .map(|option| {
            (
                option.id.clone(),
                OptionProvenance {
                    declared_by: Some(parent.into()),
                    default_from: Some(parent.into()),
                    local: false,
                },
            )
        })
        .collect();
    options::merge_layer_with_provenance(
        &mut options,
        &lists.options,
        &name,
        true,
        &mut option_provenance,
    )
    .map_err(|error| {
        if authoring {
            return super::private::option_changed(error);
        }
        let (code, message, _) = error.parts();
        ErrorBody::new(code, message)
    })?;
    source.manifest["options"] = json!(options.into_values().collect::<Vec<_>>());
    catalog_prompt(input.prompt.clone()).map_err(|error| refused(error.message))?;
    let layer_bytes = json!({"manifest":manifest,"prompt":input.prompt});
    let tier = CatalogTier::ORDERED
        .get(source.layers.len())
        .ok_or_else(|| refused("too many persona layers"))?;
    source.layers.push(SourceLayerDigest {
        tier: tier.as_str().into(),
        logical_path: name.clone(),
        sha256: digest(&serde_json::to_vec(&layer_bytes).map_err(refused)?),
        source_kind: Some(SourceLayerKind::LocalPackage),
    });
    let mut templates = base.revision().templates.clone();
    let base_entry = std::mem::replace(&mut templates.entry, "_composed".into());
    templates
        .allowed_includes
        .extend([base_entry.clone(), "_local_prompt".into()]);
    templates.add_source("_local_prompt", input.prompt.clone());
    templates.add_source(
        "_composed",
        format!("{{% include {base_entry:?} %}}\n{{% include \"_local_prompt\" %}}"),
    );
    templates
        .validate()
        .map_err(|error| refused(error.message))?;
    let closure = Closure {
        requires,
        source,
        templates: StoredTemplateBundle::from(&templates),
        resolved: None,
    };
    Ok((
        LocalPersona {
            name,
            title: input.title.clone(),
            summary: input.summary.clone(),
            prompt: input.prompt.clone(),
            body: body.clone(),
            closure: serde_json::to_value(closure).map_err(refused)?,
        },
        option_provenance,
    ))
}

pub fn revision(package: &LocalPersona) -> Result<PreparedSourceRevision, ErrorBody> {
    let closure: Closure = serde_json::from_value(package.closure.clone()).map_err(refused)?;
    let parent = package.body["extends"].as_str().map(local_parent_package);
    if closure.resolved.is_none()
        && !matches!(parent, Some(BASE_HEAD_PERSONA | DEFAULT_HEAD_PERSONA))
    {
        return Err(ErrorBody::new(
            "hire_compose_refused",
            "This local persona extends a persona prefrontal no longer supports. Compose it again on @cortexkit/persona-base or @cortexkit/persona-swe-head.",
        ));
    }
    let own_prompt_matches = if closure.resolved.is_some() {
        closure
            .templates
            .sources
            .get(&closure.templates.entry)
            .is_some_and(|source| source.ends_with(&package.prompt))
    } else {
        closure.templates.sources.get("_local_prompt") == Some(&package.prompt)
    };
    if !own_prompt_matches {
        return Err(refused("stored prompt does not match the compiled layer"));
    }
    Ok(PreparedSourceRevision {
        source_revision_hash: closure.source.source_revision_hash(),
        payload: closure.source,
        templates: closure.templates.into(),
    })
}
