use std::collections::BTreeMap;

use prefrontal_core_store::local_persona::{digest, local_name, LocalPersona, LocalPersonaBytes};
use prefrontal_ground::skill_inventory::is_folder_skill_name;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::{body, local, manifest_layer, options, persona_layer};
use crate::catalog_blob::BlobCache;
use crate::catalog_install::InstalledPackages;
use crate::persona::catalog::loader::local_parent_package;
use crate::persona::manifest::{
    compose_catalog_manifest, CatalogTier, PersonaNeed, PersonaOption, SkillDelivery,
};
use crate::persona::revision::{
    PreparedSourceRevision, ResolvedSkillDigest, SourceLayerDigest, SourceLayerKind,
    SourceRevisionPayload,
};
use crate::persona::template::{analyze_prompt, TemplateBundle, TemplateDiagnostic};

mod dependencies;
pub use dependencies::{
    base_updates, read_catalog_layer, resolved_dependencies, verify_dependencies, BaseUpdate,
    CatalogLayer, GitHubSkill, ResolvedDependencies,
};
use dependencies::{catalog_chain, catalog_flows, resolve, ActivePins};
pub use options::OptionProvenance;

pub fn embedded_package_name(role: &str) -> Option<&'static str> {
    match role {
        "base" => Some("@cortexkit/persona-base"),
        "swe-head" => Some("@cortexkit/persona-swe-head"),
        _ => None,
    }
}

#[cfg(test)]
mod tests;

#[derive(Debug, Clone)]
pub struct AuthoredLayer {
    pub slug: String,
    pub title: String,
    pub summary: String,
    pub prompt: String,
    pub body: Value,
    /// `None` for a create, which derives direct pins from the active snapshot.
    /// Edits and forks supply the authored map with bare exact versions.
    pub requires: Option<BTreeMap<String, String>>,
}

/// A resolved layer ready for template analysis. Preview can check selected
/// option values and its context before inspecting or rendering the template.
#[derive(Debug)]
pub struct Draft {
    package: LocalPersona,
    revision: PreparedSourceRevision,
    option_provenance: BTreeMap<String, OptionProvenance>,
}

impl Draft {
    pub fn revision(&self) -> &PreparedSourceRevision {
        &self.revision
    }

    pub fn prompt(&self) -> &str {
        &self.package.prompt
    }

    pub fn into_parts(
        self,
    ) -> (
        PreparedSourceRevision,
        String,
        BTreeMap<String, OptionProvenance>,
    ) {
        (self.revision, self.package.prompt, self.option_provenance)
    }

    pub fn finish(self) -> Result<LocalPersonaBytes, ErrorBody> {
        let options: Vec<PersonaOption> = self
            .revision
            .payload
            .manifest
            .get("options")
            .map(|value| serde_json::from_value(value.clone()))
            .transpose()
            .map_err(|_| invalid("body.options"))?
            .unwrap_or_default();
        let declared = options.iter().map(|option| option.id.as_str()).collect();
        let analysis = analyze_prompt(self.prompt(), &declared);
        if !analysis.errors.is_empty() {
            return Err(template_invalid(analysis.errors));
        }
        self.revision
            .templates
            .validate()
            .map_err(|error| template_invalid(vec![TemplateDiagnostic::from_validation(error)]))?;
        LocalPersonaBytes::from_package(&self.package).map_err(|_| invalid("body"))
    }
}

pub fn compile(
    input: &AuthoredLayer,
    installed: &InstalledPackages,
    cache: &BlobCache,
) -> Result<LocalPersonaBytes, ErrorBody> {
    prepare(input, installed, cache)?.finish()
}

pub fn prepare(
    input: &AuthoredLayer,
    installed: &InstalledPackages,
    cache: &BlobCache,
) -> Result<Draft, ErrorBody> {
    let pins = ActivePins::new(installed);
    let name = local_name(&input.slug).ok_or_else(|| invalid("slug"))?;
    if !crate::catalog_skill::display_title(&input.title, 64) {
        return Err(invalid("title"));
    }
    if input.summary.trim().is_empty() {
        return Err(invalid("summary"));
    }
    let extends = match input.body.get("extends") {
        None => None,
        Some(value) => Some(value.as_str().ok_or_else(|| invalid("body.extends"))?),
    };
    if input.body.get("delegates_to").is_some() {
        return Err(delegates_unsupported(&name));
    }
    let (package, option_provenance) = if let Some(base @ ("base" | "swe-head")) = extends {
        let parent = local_parent_package(base);
        let loaded = installed
            .composition_parent(parent)
            .ok_or_else(|| delegates_unsupported(base))?;
        local::compose_layer(input, name, parent, loaded, true).map_err(|error| {
            if error.code == "hire_compose_refused" {
                invalid("body")
            } else {
                error
            }
        })?
    } else {
        build(input, name, extends, &pins, cache)?
    };
    let revision = local::revision(&package).map_err(|_| invalid("body"))?;
    Ok(Draft {
        package,
        revision,
        option_provenance,
    })
}

fn build(
    input: &AuthoredLayer,
    name: String,
    extends: Option<&str>,
    pins: &ActivePins<'_>,
    cache: &BlobCache,
) -> Result<(LocalPersona, BTreeMap<String, OptionProvenance>), ErrorBody> {
    let role = name.replace(':', ".");
    let lists = body::private_persona(&input.body, &body_bindings(input))
        .map_err(|field| invalid(&field))?;
    let mut resolved = ResolvedDependencies::default();
    let requires = resolve(
        &input.body,
        &lists,
        input.requires.as_ref(),
        pins,
        &mut resolved,
    )?;
    let chain = catalog_chain(
        extends,
        &requires,
        pins,
        cache,
        &mut resolved,
        CatalogTier::ORDERED.len() - 2,
    )?;
    let mut layers = Vec::new();
    let mut digests = Vec::new();
    let mut effective_options = BTreeMap::new();
    let mut option_provenance = BTreeMap::new();
    let mut flows = BTreeMap::new();
    let mut prompt = String::new();
    for (layer, tier) in chain.iter().zip(CatalogTier::ORDERED) {
        layers.push(manifest_layer(layer, tier).map_err(|_| invalid("body.extends"))?);
        digests.push(SourceLayerDigest {
            tier: tier.as_str().into(),
            logical_path: layer.pin.name.clone(),
            sha256: layer.pin.archive_sha256.clone(),
            source_kind: Some(SourceLayerKind::Catalog),
        });
        options::merge_layer_with_provenance(
            &mut effective_options,
            &layer.lists.options,
            &layer.pin.name,
            false,
            &mut option_provenance,
        )
        .map_err(option_changed)?;
        catalog_flows(&mut flows, &layer.lists)?;
        append_prompt(
            &mut prompt,
            std::str::from_utf8(&layer.prompt_bytes)
                .map_err(|_| dependencies::missing(&layer.pin.name, Some(&layer.pin.version)))?,
        );
    }
    let tier = CatalogTier::ORDERED[layers.len()];
    layers.push(persona_layer(
        role.clone(),
        input.title.clone(),
        1,
        &lists,
        tier,
    ));
    options::merge_layer_with_provenance(
        &mut effective_options,
        &lists.options,
        &name,
        true,
        &mut option_provenance,
    )
    .map_err(option_changed)?;
    catalog_flows(&mut flows, &lists)?;
    let mut manifest = compose_catalog_manifest(&role, &layers).map_err(|_| invalid("body"))?;
    manifest.options = effective_options.into_values().cloned().collect();
    let layer_bytes = json!({"manifest": {"name": name, "title": input.title,
        "summary": input.summary, "body": input.body, "requires": requires}, "prompt": input.prompt});
    digests.push(SourceLayerDigest {
        tier: tier.as_str().into(),
        logical_path: name.clone(),
        sha256: digest(&serde_json::to_vec(&layer_bytes).map_err(|_| invalid("body"))?),
        source_kind: Some(SourceLayerKind::LocalPackage),
    });
    append_prompt(&mut prompt, &input.prompt);
    let mut templates = TemplateBundle::new("_composed");
    templates.add_source(templates.entry.clone(), prompt);
    let skills = manifest
        .skill_settings
        .iter()
        .filter(|skill| !is_folder_skill_name(&skill.skill))
        .filter(|skill| {
            skill.default_delivery == SkillDelivery::Pinned || skill.need == PersonaNeed::Mandatory
        })
        .map(|skill| {
            let pin = pins.get(&skill.skill, None)?;
            Ok(ResolvedSkillDigest {
                name: pin.name.clone(),
                version: pin.version.clone(),
                sha256: pin.github.as_ref().map_or_else(
                    || pin.archive_sha256.clone(),
                    |git| git.content_sha256().into(),
                ),
            })
        })
        .collect::<Result<Vec<_>, ErrorBody>>()?;
    let mut source = SourceRevisionPayload::new(role, digests, &manifest, Vec::new(), skills)
        .map_err(|_| invalid("body"))?;
    if !flows.is_empty() {
        source.manifest["catalog_flows"] = json!(flows.into_values().collect::<Vec<_>>());
    }
    let closure = local::Closure {
        requires,
        source,
        templates: (&templates).into(),
        resolved: Some(resolved),
    };
    Ok((
        LocalPersona {
            name,
            title: input.title.clone(),
            summary: input.summary.clone(),
            prompt: input.prompt.clone(),
            body: input.body.clone(),
            closure: serde_json::to_value(closure).map_err(|_| invalid("body"))?,
        },
        option_provenance,
    ))
}

fn append_prompt(composed: &mut String, prompt: &str) {
    if !composed.is_empty() && !composed.ends_with('\n') {
        composed.push('\n');
    }
    composed.push_str(prompt);
}

fn body_bindings(input: &AuthoredLayer) -> BTreeMap<String, String> {
    // Validate syntax separately from whether the referenced pins are installed.
    let mut names = BTreeMap::new();
    if let Some(extends) = input.body["extends"].as_str() {
        names.insert(extends.into(), String::new());
    }
    for skill in input.body["skills"].as_array().into_iter().flatten() {
        if let Some(name) = skill["skill"].as_str() {
            names.insert(name.into(), String::new());
        }
    }
    names
}

fn refusal(code: &str, message: &str, detail: Value) -> ErrorBody {
    let mut error = ErrorBody::new(code, message);
    error.detail = Some(detail);
    error
}

fn invalid(field: &str) -> ErrorBody {
    refusal(
        "invalid_params",
        "A persona field is invalid; `field` names it.",
        json!({"field":field}),
    )
}

fn delegates_unsupported(package: &str) -> ErrorBody {
    refusal(
        "persona_base_unsupported",
        "A private persona can't build on this persona (`package`).",
        json!({"package":package}),
    )
}

pub(super) fn option_changed(error: options::LayerRefusal<'_>) -> ErrorBody {
    let (_, _, option) = error.parts();
    refusal(
        "persona_option_changed",
        "This option conflicts with the base persona's option of the same name (`option`).",
        json!({"option":option}),
    )
}

fn template_invalid(errors: Vec<TemplateDiagnostic>) -> ErrorBody {
    refusal(
        "persona_template_invalid",
        "The persona prompt has errors; `errors` lists them.",
        json!({"errors":errors}),
    )
}
