use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::super::{
    body,
    install::InstallPersonaFlow,
    local::Closure,
    package::{cached_persona_package, Package},
};
use super::{delegates_unsupported, invalid, is_folder_skill_name, refusal};
use crate::catalog_blob::BlobCache;
use crate::catalog_consumer::InstalledFlows;
use crate::catalog_generation::{CatalogPin, PackageKind};
use crate::catalog_install::InstalledPackages;
use crate::catalog_skill::mapped_id;
use crate::fetch_plan::head_tool_groups::protected_catalog_pin;
use crate::persona::manifest::{merge_need, CatalogTier};
use crate::persona::revision::{CatalogRevisionCapabilities, CatalogRevisionPin, SourceLayerKind};
use prefrontal_core_store::local_persona::LocalPersona;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedDependencies {
    pub packages: BTreeMap<String, String>,
    pub github_skills: Vec<GitHubSkill>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitHubSkill {
    pub name: String,
    pub commit: String,
    pub content_sha256: String,
}

/// Authored fields of the exact installed catalog package, without inherited fields.
#[derive(Debug)]
pub struct CatalogLayer {
    pub title: String,
    pub summary: String,
    pub prompt: String,
    pub body: Value,
    pub requires: BTreeMap<String, String>,
    pub legacy_persona_base: bool,
}

/// Read from the active dependency set as well as installed roots. This does
/// not make dependency-only packages eligible for hire, switches or slots.
pub fn read_catalog_layer(
    name: &str,
    version: &str,
    installed: &InstalledPackages,
    cache: &BlobCache,
) -> Result<CatalogLayer, ErrorBody> {
    let pins = ActivePins::new(installed);
    read_layer(name, version, &pins, cache)
}

fn read_layer(
    name: &str,
    version: &str,
    pins: &ActivePins<'_>,
    cache: &BlobCache,
) -> Result<CatalogLayer, ErrorBody> {
    let mut resolved = ResolvedDependencies::default();
    let chain = catalog_chain(
        Some(name),
        &BTreeMap::from([(name.into(), version.into())]),
        pins,
        cache,
        &mut resolved,
        CatalogTier::ORDERED.len() - 1,
    )?;
    let (head, bases) = chain.split_last().expect("a named package has a head");
    let legacy_persona_base = name == "@cortexkit/persona-base"
        && protected_catalog_pin(
            &CatalogRevisionPin::new(
                head.pin,
                bases.iter().map(|layer| layer.pin),
                None,
                [],
                [],
                CatalogRevisionCapabilities::new(vec![], vec![]),
                None,
            )
            .map_err(|_| invalid("body.extends"))?,
        );
    Ok(CatalogLayer {
        title: head.title.clone().unwrap_or_else(|| name.into()),
        summary: head.summary.clone(),
        prompt: std::str::from_utf8(&head.prompt_bytes)
            .map_err(|_| missing(name, Some(version)))?
            .into(),
        body: head.body.clone(),
        requires: exact_requirements(head, pins)?,
        legacy_persona_base,
    })
}

pub fn resolved_dependencies(
    package: &LocalPersona,
) -> Result<Option<ResolvedDependencies>, ErrorBody> {
    package
        .closure
        .get("resolved")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| invalid("closure.resolved"))
}

/// A persona that a stored persona builds on and that is installed in a newer
/// version than the one the stored persona was compiled with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BaseUpdate {
    pub package: String,
    pub from: String,
    pub to: String,
    /// The same major version, as `^` accepts it.
    pub compatible: bool,
}

/// The updates of the personas in `package`'s `extends` chain, nearest first.
///
/// Flows and skills are left out, because their content isn't part of the
/// compiled persona. A persona that was removed or went back to an older version
/// has no update to take over.
pub fn base_updates(
    package: &LocalPersona,
    installed: &InstalledPackages,
) -> Result<Vec<BaseUpdate>, ErrorBody> {
    let closure: Closure =
        serde_json::from_value(package.closure.clone()).map_err(|_| invalid("closure"))?;
    // A persona composed in a hire records its whole chain as direct requirements.
    let saved = closure
        .resolved
        .map_or(closure.requires, |resolved| resolved.packages);
    let pins = ActivePins::new(installed);
    let update = |name: &String| {
        let from = saved.get(name)?;
        let to = &pins.pins.get(name.as_str())?.version;
        let old = semver::Version::parse(from).ok()?;
        let new = semver::Version::parse(to).ok()?;
        (new > old).then(|| BaseUpdate {
            package: name.clone(),
            from: from.clone(),
            to: to.clone(),
            compatible: compatible(&old, &new),
        })
    };
    Ok(closure
        .source
        .layers
        .iter()
        .rev()
        .filter(|layer| layer.source_kind == Some(SourceLayerKind::Catalog))
        .filter_map(|layer| update(&layer.logical_path))
        .collect())
}

fn compatible(old: &semver::Version, new: &semver::Version) -> bool {
    // `^` refuses each prerelease of a later version. Compared by its release
    // numbers, a prerelease isn't mistaken for another major version.
    let release = semver::Version::new(new.major, new.minor, new.patch);
    semver::Comparator {
        op: semver::Op::Caret,
        major: old.major,
        minor: Some(old.minor),
        patch: Some(old.patch),
        pre: old.pre.clone(),
    }
    .matches(&release)
}

/// Whether everything `package` names is installed, for choosing it.
///
/// A newer version than the one it was saved with counts: installed packages
/// update by themselves, and a persona that a person made must not stop being
/// usable each time its base or a flow does. A Fonso that already runs it isn't
/// checked, so that it still gets plan changes after a package was removed.
pub fn verify_dependencies(
    package: &LocalPersona,
    installed: &InstalledPackages,
) -> Result<(), ErrorBody> {
    let Some(resolved) = resolved_dependencies(package)? else {
        return Ok(());
    };
    let pins = ActivePins::new(installed);
    verify(&resolved, &pins)
}

fn verify(resolved: &ResolvedDependencies, pins: &ActivePins<'_>) -> Result<(), ErrorBody> {
    for (name, version) in &resolved.packages {
        pins.installed_version(name, version)?;
    }
    for skill in &resolved.github_skills {
        pins.github(skill, false)?;
    }
    Ok(())
}

/// What a persona can name on this computer. `pins` holds the kinds that
/// Prefrontal consumes; flows are known only by name and version.
pub(super) struct ActivePins<'a> {
    pins: BTreeMap<&'a str, &'a CatalogPin>,
    flows: Option<Arc<InstalledFlows>>,
    installed: &'a InstalledPackages,
}

impl<'a> ActivePins<'a> {
    pub(super) fn new(installed: &'a InstalledPackages) -> Self {
        Self {
            pins: installed
                .cache_pins()
                .iter()
                .map(|pin| (pin.name.as_str(), pin))
                .collect(),
            flows: installed.flows(),
            installed,
        }
    }

    pub(super) fn get(
        &self,
        name: &str,
        version: Option<&str>,
    ) -> Result<&'a CatalogPin, ErrorBody> {
        self.pins
            .get(name)
            .copied()
            .filter(|pin| version.is_none_or(|version| version == pin.version))
            .ok_or_else(|| missing(name, version))
    }

    /// The installed version of flow `name`. `requirement` is what the refusal
    /// names when no installed flow is `accepted`.
    fn flow(
        &self,
        name: &str,
        requirement: Option<&str>,
        accepted: impl FnOnce(&str) -> bool,
    ) -> Result<String, ErrorBody> {
        let flows = self.flows.as_ref().ok_or_else(|| {
            refusal(
                "catalog_read_pending",
                "The list of installed automations hasn't been read yet. Try again in a moment.",
                json!({"package": name, "retry_after_ms": 1000}),
            )
        })?;
        flows
            .get(name)
            .filter(|flow| accepted(&flow.version))
            .map(|flow| flow.version.clone())
            .ok_or_else(|| missing(name, requirement))
    }

    /// The installed version of a package that was last seen at `saved`.
    fn installed_version(&self, name: &str, saved: &str) -> Result<String, ErrorBody> {
        match self.pins.get(name) {
            Some(pin) => Ok(pin.version.clone()),
            None => self.flow(name, Some(saved), |_| true),
        }
    }

    fn github(&self, skill: &GitHubSkill, exact: bool) -> Result<(), ErrorBody> {
        if self.pins.get(skill.name.as_str()).is_some_and(|pin| {
            pin.kind == PackageKind::Skill
                && pin.github.as_ref().is_some_and(|entry| {
                    entry.name() == skill.name
                        && (!exact
                            || (entry.commit() == skill.commit
                                && entry.content_sha256() == skill.content_sha256))
                })
        }) && self
            .installed
            .skill_placement_failure(&skill.name)
            .is_none_or(|failure| failure.code == crate::catalog_github_skill::REPLACED)
        {
            Ok(())
        } else {
            Err(missing(&skill.name, Some(&skill.commit)))
        }
    }
}

fn exact_requirements(
    layer: &Package<'_>,
    pins: &ActivePins<'_>,
) -> Result<BTreeMap<String, String>, ErrorBody> {
    layer
        .requires
        .iter()
        .map(|(name, requirement)| {
            let exact = requirement
                .strip_prefix('=')
                .filter(|v| semver::Version::parse(v).is_ok());
            let request =
                semver::VersionReq::parse(requirement).map_err(|_| invalid("requires.packages"))?;
            let accepted = |version: &str| match exact {
                Some(exact) => version == exact,
                None => {
                    semver::Version::parse(version).is_ok_and(|version| request.matches(&version))
                }
            };
            let shown = exact.unwrap_or(requirement);
            let version = match pins.pins.get(name.as_str()) {
                Some(pin) if accepted(&pin.version) => pin.version.clone(),
                Some(_) => return Err(missing(name, Some(shown))),
                None => pins.flow(name, Some(shown), accepted)?,
            };
            Ok((name.clone(), version))
        })
        .collect()
}

pub(super) fn catalog_chain<'a>(
    extends: Option<&str>,
    requires: &BTreeMap<String, String>,
    pins: &ActivePins<'a>,
    cache: &BlobCache,
    resolved: &mut ResolvedDependencies,
    max_depth: usize,
) -> Result<Vec<Package<'a>>, ErrorBody> {
    let mut seen = BTreeSet::new();
    let mut layers = Vec::new();
    let bind = |name: &str, requires: &BTreeMap<String, String>| {
        (name.to_owned(), requires.get(name).cloned())
    };
    let mut next = extends.map(|name| bind(name, requires));
    while let Some((name, version)) = next {
        if !seen.insert(name.clone()) {
            return Err(delegates_unsupported(&name));
        }
        let pin = pins.get(&name, version.as_deref())?;
        match pin.kind {
            PackageKind::Role => return Err(delegates_unsupported(&name)),
            PackageKind::Persona => {}
            _ => return Err(missing(&name, version.as_deref())),
        }
        let layer =
            cached_persona_package(pin, cache).map_err(|_| missing(&name, Some(&pin.version)))?;
        if layer.body.get("delegates_to").is_some() {
            return Err(delegates_unsupported(&name));
        }
        if layers.len() == max_depth {
            return Err(refusal(
                "persona_chain_too_deep",
                "The persona builds on too many layers of catalog personas.",
                json!({"depth": layers.len() + 1}),
            ));
        }
        resolved
            .packages
            .insert(pin.name.clone(), pin.version.clone());
        let layer_requires = exact_requirements(&layer, pins)?;
        resolve(
            &layer.body,
            &layer.lists,
            Some(&layer_requires),
            pins,
            resolved,
        )?;
        next = layer.extends().map(|name| bind(name, &layer_requires));
        layers.push(layer);
    }
    layers.reverse();
    Ok(layers)
}

pub(super) fn resolve(
    body: &Value,
    lists: &body::Lists,
    requested: Option<&BTreeMap<String, String>>,
    pins: &ActivePins<'_>,
    resolved: &mut ResolvedDependencies,
) -> Result<BTreeMap<String, String>, ErrorBody> {
    let mut direct = requested.cloned().unwrap_or_default();
    if direct
        .values()
        .any(|version| semver::Version::parse(version).is_err())
        || lists
            .skills
            .iter()
            .any(|skill| is_folder_skill_name(&skill.skill) && direct.contains_key(&skill.skill))
    {
        return Err(invalid("requires.packages"));
    }
    // An edit names the versions installed when the persona was last saved. Its
    // new version gets today's.
    for (name, version) in &mut direct {
        if pins
            .pins
            .get(name.as_str())
            .is_some_and(|pin| pin.github.is_some())
        {
            return Err(invalid("requires.packages"));
        }
        *version = pins.installed_version(name, version)?;
        resolved.packages.insert(name.clone(), version.clone());
    }
    for name in lists.flows.keys() {
        if pins.pins.contains_key(name.as_str()) {
            return Err(missing(name, direct.get(name).map(String::as_str)));
        }
        let version = pins.flow(name, direct.get(name).map(String::as_str), |_| true)?;
        // Catalog flows may be declared without a direct pin.
        if requested.is_none() {
            direct.insert(name.clone(), version.clone());
        }
        resolved.packages.insert(name.clone(), version);
    }
    let refs = body["extends"]
        .as_str()
        .map(|name| (name, PackageKind::Persona))
        .into_iter()
        .chain(
            lists
                .skills
                .iter()
                .filter(|skill| {
                    !skill.skill.starts_with("github:") && !is_folder_skill_name(&skill.skill)
                })
                .map(|skill| (skill.skill.as_str(), PackageKind::Skill)),
        );
    for (name, kind) in refs {
        let version = direct.get(name).map(String::as_str);
        let pin = pins.get(name, version)?;
        if kind == PackageKind::Persona && pin.kind == PackageKind::Role {
            return Err(delegates_unsupported(name));
        }
        if pin.kind != kind || pin.github.is_some() {
            return Err(missing(name, version));
        }
        resolved.packages.insert(name.into(), pin.version.clone());
        if requested.is_none() {
            direct.insert(name.into(), pin.version.clone());
        } else if version.is_none() {
            // Extends and catalog skills require a direct pin, both here and in
            // the catalog reader.
            return Err(invalid("requires.packages"));
        }
    }
    for skill in body["skills"].as_array().into_iter().flatten() {
        if let Some(name) = skill["skill"]
            .as_str()
            .filter(|name| name.starts_with("github:"))
        {
            let skill = GitHubSkill {
                name: name.into(),
                commit: skill["commit"]
                    .as_str()
                    .ok_or_else(|| invalid("body.skills"))?
                    .into(),
                content_sha256: skill["content_sha256"]
                    .as_str()
                    .ok_or_else(|| invalid("body.skills"))?
                    .into(),
            };
            pins.github(&skill, true)?;
            match resolved
                .github_skills
                .binary_search_by(|entry| entry.name.cmp(&skill.name))
            {
                Ok(_) => {} // The active pin has already verified the full triple.
                Err(index) => resolved.github_skills.insert(index, skill),
            }
        }
    }
    Ok(direct)
}

pub(super) fn catalog_flows(
    flows: &mut BTreeMap<String, InstallPersonaFlow>,
    lists: &body::Lists,
) -> Result<(), ErrorBody> {
    for (name, need) in &lists.flows {
        let need = merge_need(flows.get(name).map(|flow| flow.need), *need)
            .map_err(|_| invalid("body.flows"))?;
        flows.insert(
            name.clone(),
            InstallPersonaFlow {
                package: name.clone(),
                mapped_id: mapped_id(name).map_err(|_| invalid("body.flows"))?,
                need,
            },
        );
    }
    Ok(())
}

pub(super) fn missing(name: &str, version: Option<&str>) -> ErrorBody {
    let message = version.map_or_else(
        || format!("The persona needs `{name}`, which isn't installed on this computer."),
        |version| {
            format!("The persona needs `{name}` at `{version}`, which isn't installed on this computer.")
        },
    );
    refusal(
        "persona_dependency_missing",
        &message,
        json!({"package": name, "version": version}),
    )
}
