//! Compile catalog persona chains from verified package bytes, without local overrides.

pub(crate) mod activation;
mod body;
pub(crate) use body::display_title;
mod chain;
pub(crate) mod install;
pub(crate) mod local;
mod options;
mod package;
pub(crate) mod private;
mod references;
mod refusal;
pub(crate) use refusal::CAPABILITY_UNSERVED;

use std::collections::{BTreeMap, BTreeSet};

use crate::catalog_generation::CatalogPin;
use crate::catalog_version::check_catalog_version_core;
use crate::persona::manifest::{
    compose_catalog_manifest, ActivationContext, ActivationTarget, CatalogManifestLayer,
    CatalogTier, Lifecycle, PersonaActivation, PersonaIdentity, PersonaIdentitySource, PersonaNeed,
    Routing, SkillDelivery,
};
use crate::persona::revision::{
    CatalogRevisionCapabilities, CatalogRevisionPin, PreparedSourceRevision, SourceRevisionPayload,
};
use crate::persona::template::{catalog_prompt, TemplateBundle};

use chain::role_id;
pub use package::validate_release_manifest;
use package::Package;
pub(crate) use package::{
    cached_persona_body, cached_role_package, cached_summary, fetch_objects, install_extends,
    verified_role_package, RoleRefusal,
};
use references::References;
use refusal::{Reason, Refusal};

fn compile(
    pins: &[CatalogPin],
    packages: &[Package<'_>],
    references: &References,
    blocked: &BTreeSet<&str>,
    allow_removed_roles: bool,
) -> Result<Option<PreparedSourceRevision>, Refusal> {
    let pins: BTreeMap<_, _> = pins.iter().map(|pin| (pin.name.as_str(), pin)).collect();
    let Some(chain) = chain::resolve(packages, &pins, references, allow_removed_roles)? else {
        return Ok(None);
    };
    let (head, bases) = chain
        .layers
        .split_last()
        .expect("a persona chain has a head");
    let role = role_id(&head.pin.name);
    let mut layers = Vec::new();
    for (&package, tier) in chain.layers.iter().zip(CatalogTier::ORDERED) {
        layers.push(manifest_layer(package, tier)?);
    }
    let mut manifest = compose_catalog_manifest(&role, &layers)
        .map_err(|_| head.refuse(Reason::ManifestInvalid("manifest")))?;
    manifest.options = chain.options;
    let mut prompt = String::new();
    for package in &chain.layers {
        if !prompt.is_empty() && !prompt.ends_with('\n') {
            prompt.push('\n');
        }
        prompt.push_str(
            std::str::from_utf8(&package.prompt_bytes)
                .map_err(|_| package.refuse(Reason::PromptInvalid(package.prompt())))?,
        );
    }
    let templates: TemplateBundle = catalog_prompt(prompt).map_err(|error| {
        let reason = if error.code == crate::persona::template::CATALOG_PROMPT_EXTENDS {
            Reason::PromptExtends(head.prompt())
        } else {
            Reason::PromptInvalid(head.prompt())
        };
        head.refuse(reason)
    })?;
    let tokens = |mandatory| {
        chain
            .layers
            .iter()
            .flat_map(|package| &package.lists.capabilities)
            .filter(move |item| (item.need == PersonaNeed::Mandatory) == mandatory)
            .map(|item| item.capability.clone())
            .collect()
    };
    let skills = manifest
        .skill_settings
        .iter()
        .filter(|skill| {
            skill.need == PersonaNeed::Mandatory || skill.default_delivery == SkillDelivery::Pinned
        })
        .filter(|skill| !blocked.contains(skill.skill.as_str()))
        .map(|skill| pins[skill.skill.as_str()]);
    let pin = CatalogRevisionPin::new(
        head.pin,
        bases.iter().map(|package| package.pin),
        None,
        skills,
        [],
        CatalogRevisionCapabilities::new(tokens(true), tokens(false)),
        chain
            .layers
            .iter()
            .rev()
            .find_map(|package| package.memory_profile())
            .map(str::to_owned),
    )
    .map_err(|_| head.refuse(Reason::ManifestInvalid("manifest")))?;
    let payload = SourceRevisionPayload::new_catalog(role, None, &manifest, Vec::new(), pin)
        .map_err(|_| head.refuse(Reason::ManifestInvalid("manifest")))?;
    Ok(Some(PreparedSourceRevision {
        source_revision_hash: payload.source_revision_hash(),
        payload,
        templates,
    }))
}

fn manifest_layer(
    package: &Package<'_>,
    tier: CatalogTier,
) -> Result<CatalogManifestLayer, Refusal> {
    let version = semver::Version::parse(&package.pin.version)
        .map_err(|_| package.refuse(Reason::ManifestInvalid("version")))?;
    if check_catalog_version_core(version.major, version.minor, version.patch).is_err() {
        return Err(package.refuse(Reason::ManifestInvalid("version")));
    }
    Ok(persona_layer(
        role_id(&package.pin.name),
        package.pin.name.clone(),
        version.major,
        &package.lists,
        tier,
    ))
}

fn persona_layer(
    role: String,
    display_name: String,
    major_version: u64,
    lists: &body::Lists,
    tier: CatalogTier,
) -> CatalogManifestLayer {
    CatalogManifestLayer {
        tier,
        name: Some(role),
        routing: Some(Routing { iq: 0, eq: 0 }),
        activation: Some(PersonaActivation {
            target: ActivationTarget::Agent,
            contexts: vec![ActivationContext {
                model_family: "any".into(),
                harness: "any".into(),
            }],
            name: None,
        }),
        flows: Some(Vec::new()),
        version: Some(major_version),
        display_name: Some(display_name),
        lifecycle: Some(Lifecycle::Both),
        tools: Some(Vec::new()),
        options: Vec::new(),
        model_recommendations: None,
        skills: None,
        skill_settings: lists.skills.clone(),
        capabilities: lists.capabilities.clone(),
        identity: Some(PersonaIdentity {
            source: PersonaIdentitySource::Registry,
        }),
        fragments: None,
        requires: None,
        extends: None,
        release: None,
        disabled_blocks: None,
        flows_remove: None,
    }
}
