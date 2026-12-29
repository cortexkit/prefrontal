use std::collections::{BTreeMap, BTreeSet};

use prefrontal_base::catalog_install::InstalledPackages;
use prefrontal_base::fetch_plan::head_tool_groups::{extends_builtin, protected_catalog_pin};
use prefrontal_base::persona::catalog::loader::head_persona_package;
use prefrontal_base::persona::manifest::{
    revision_options, PersonaNeed, PersonaSkillRef, SkillDelivery,
};
use prefrontal_base::persona::revision::SourceRevisionPayload;
use prefrontal_core_store::agent_configuration::{AgentConfiguration, ConfigurationItemKind};
use prefrontal_core_store::agent_registry::AgentRow;
use prefrontal_core_store::AlfonsoCoreStore;
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::model::page_capabilities;
use super::{refusal, store_refusal, ManagerRuntime, PersonaId, PersonaLists};

pub(super) fn current(
    store: &AlfonsoCoreStore,
    agent: &AgentRow,
    installed: &InstalledPackages,
) -> Result<(PersonaId, PersonaLists), ErrorBody> {
    if let Some(local) = local(store, agent)? {
        return Ok(local);
    }
    let active = store
        .active_persona_metadata(&format!("agent:{}", agent.agent_id))
        .map_err(store_refusal)?;
    let Some((_, raw)) = active else {
        let configured = catalog(
            head_persona_package(agent.persona_ref.as_deref()),
            installed,
        )?
        .ok_or_else(|| refusal("persona_not_ready"))?;
        return Ok((configured.persona, configured.lists));
    };
    let payload: Value = serde_json::from_str(&raw).map_err(store_refusal)?;
    let payload: SourceRevisionPayload = serde_json::from_value(payload).map_err(store_refusal)?;
    let lists = from_revision(&payload)?;
    let persona = match payload.catalog_pin {
        Some(catalog) => PersonaId {
            id: catalog.head.name,
            version: Some(catalog.head.version),
        },
        None => PersonaId {
            id: payload.role,
            version: Some(payload.manifest["version"].to_string()),
        },
    };
    Ok((persona, lists))
}

/// Where the configured persona's lists come from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Source {
    Local,
    /// A served root catalog persona package, with the material key and root
    /// pin incarnation its lists were read from.
    Catalog {
        material_key: String,
        incarnation: Option<String>,
    },
    /// A configured catalog persona with no material served here yet. It has no
    /// version and no lists, and its configuration can't be changed.
    Unready,
}

pub(super) struct Configured {
    pub persona: PersonaId,
    pub lists: PersonaLists,
    pub source: Source,
}

/// Resolves the configured persona: the Alfonso's local persona when one is
/// pinned, else an unfinished catalog hire, else the configuration row, then
/// the registry's catalog selection. The applied persona of the last plan plays no part.
pub(super) fn configured(
    store: &AlfonsoCoreStore,
    agent: &AgentRow,
    installed: &InstalledPackages,
    row: Option<&AgentConfiguration>,
) -> Result<Configured, ErrorBody> {
    if let Some((persona, lists)) = local(store, agent)? {
        return Ok(Configured {
            persona,
            lists,
            source: Source::Local,
        });
    }
    if let Some(package) = store
        .catalog_hire_persona(&agent.agent_id)
        .map_err(store_refusal)?
    {
        return Ok(unready(package));
    }
    let id = head_persona_package(
        row.filter(|row| !row.autonomy_only)
            .map(|row| row.persona_id.as_str())
            .or(agent.persona_ref.as_deref()),
    );
    Ok(catalog(id, installed)?.unwrap_or_else(|| unready(id.into())))
}

/// The lists of a persona whose package isn't installed any more, read from the revision that
/// the Fonso's chat still runs on. Without them the page would show its abilities as off.
pub(super) fn kept_lists(
    store: &AlfonsoCoreStore,
    agent: &AgentRow,
    configured: &Configured,
) -> Result<Option<PersonaLists>, ErrorBody> {
    if configured.source != Source::Unready {
        return Ok(None);
    }
    let applied = store
        .applied_catalog_plan(&agent.agent_id)
        .map_err(store_refusal)?;
    if applied.is_none_or(|plan| plan.persona != configured.persona.id) {
        return Ok(None);
    }
    let Some(revision) =
        prefrontal_base::persona::ledger::applied_head_revision(store, &agent.agent_id)
            .map_err(|error| store_refusal(error.message))?
    else {
        return Ok(None);
    };
    let Some(revision) = store.persona_revision(&revision).map_err(store_refusal)? else {
        return Ok(None);
    };
    let payload = serde_json::from_str(&revision.payload_json).map_err(store_refusal)?;
    from_revision(&payload).map(Some)
}

fn unready(id: String) -> Configured {
    Configured {
        persona: PersonaId { id, version: None },
        lists: PersonaLists::default(),
        source: Source::Unready,
    }
}

/// The lists of a served root catalog persona package, or `None` when no such
/// package is served.
pub(super) fn catalog(
    id: &str,
    installed: &InstalledPackages,
) -> Result<Option<Configured>, ErrorBody> {
    let Some(material) = installed.persona(id) else {
        return Ok(None);
    };
    let Some(pin) = installed.persona_pin(id) else {
        return Ok(None);
    };
    Ok(Some(Configured {
        persona: PersonaId {
            id: id.to_owned(),
            version: Some(pin.version.clone()),
        },
        lists: from_revision(&material.revision().payload)?,
        source: Source::Catalog {
            material_key: material.material_key().to_owned(),
            incarnation: pin.incarnation.clone(),
        },
    }))
}

fn local(
    store: &AlfonsoCoreStore,
    agent: &AgentRow,
) -> Result<Option<(PersonaId, PersonaLists)>, ErrorBody> {
    let Some(local) = store
        .agent_local_persona(&agent.agent_id)
        .map_err(store_refusal)?
    else {
        return Ok(None);
    };
    let copied = copied(store, &local.digest)?;
    let package = local
        .checked_package()
        .ok_or_else(|| refusal("persona_unavailable"))?;
    private_lists(&package, local.digest, copied).map(Some)
}

/// Whether this private persona version was copied from a Catalog persona.
fn copied(store: &AlfonsoCoreStore, digest: &str) -> Result<bool, ErrorBody> {
    let row = store.private_persona(digest).map_err(store_refusal)?;
    Ok(row.is_some_and(|row| row.forked_from.is_some()))
}

/// What a just compiled private persona offers the Fonso that gets it.
pub(crate) fn private_offer(
    package: &prefrontal_core_store::local_persona::LocalPersona,
    copied: bool,
) -> Result<prefrontal_core_store::local_persona::Offer, ErrorBody> {
    let (_, lists) = private_lists(package, String::new(), copied)?;
    Ok(prefrontal_core_store::local_persona::Offer {
        flows: super::listed_private_flows(package)?,
        uses_ability: Box::new(move |id| super::plan::uses_ability(&lists, id)),
    })
}

/// A stored private persona version and its lists, named the way a
/// `persona.list` row gives its `slot`: `local:persona-<slug>@<digest>`.
/// Returns `None` when `slot` isn't in that form, and refuses
/// `persona_not_found` when no private persona has that name and digest.
pub(super) fn private(
    store: &AlfonsoCoreStore,
    slot: &str,
) -> Result<Option<(PersonaId, PersonaLists, String)>, ErrorBody> {
    use prefrontal_base::agent_hire::persona::{resolve_private, Package};

    let Some((name, Some(digest))) = prefrontal_core_store::quick_sessions::private_slot(slot)
    else {
        return Ok(None);
    };
    let selector = Package {
        package: name.to_owned(),
        version: Some(digest.to_owned()),
    };
    let (version, package) = resolve_private(store, &selector).map_err(|error| {
        if error.code == "private_persona_missing" {
            refusal("persona_not_found")
        } else {
            refusal("store_error")
        }
    })?;
    let copied = copied(store, &version.digest)?;
    let (persona, lists) = private_lists(&package, version.digest, copied)?;
    Ok(Some((persona, lists, package.title)))
}

/// An installed persona that only came with another package. It can't be hired
/// or picked, but it can be read before someone forks it.
pub(super) fn came_along(
    id: &str,
    installed: &InstalledPackages,
    sqlite_path: &std::path::Path,
) -> Result<(PersonaId, PersonaLists), ErrorBody> {
    let not_found = |error: ErrorBody| match error.code.as_str() {
        "persona_dependency_missing" => refusal("persona_not_found"),
        _ => error,
    };
    let (package, digest) = empty_on(Some(id), installed, sqlite_path).map_err(not_found)?;
    let version = package.closure["requires"][id].as_str().map(str::to_owned);
    let (_, lists) = private_lists(&package, digest, false)?;
    let persona = PersonaId {
        id: id.to_owned(),
        version,
    };
    Ok((persona, lists))
}

/// The lists of a private persona that adds nothing to `extends`. The base may
/// be any installed persona, also one that only came with another package.
pub(super) fn on_base(
    extends: Option<&str>,
    installed: &InstalledPackages,
    sqlite_path: &std::path::Path,
) -> Result<PersonaLists, ErrorBody> {
    let (package, digest) = empty_on(extends, installed, sqlite_path)?;
    Ok(private_lists(&package, digest, false)?.1)
}

fn empty_on(
    extends: Option<&str>,
    installed: &InstalledPackages,
    sqlite_path: &std::path::Path,
) -> Result<(prefrontal_core_store::local_persona::LocalPersona, String), ErrorBody> {
    let mut body =
        json!({"prompt":"prompt.md","capabilities":[],"skills":[],"flows":[],"options":[]});
    if let Some(extends) = extends {
        body["extends"] = json!(extends);
    }
    let bytes = prefrontal_base::persona::private::compile(
        &prefrontal_base::persona::private::AuthoredLayer {
            slug: "new".into(),
            title: "New".into(),
            summary: "New".into(),
            prompt: String::new(),
            body,
            requires: None,
        },
        installed,
        &prefrontal_base::catalog_blob::BlobCache::for_database(sqlite_path),
    )?;
    let package = bytes
        .checked_package()
        .ok_or_else(|| refusal("persona_unavailable"))?;
    Ok((package, bytes.digest))
}

/// A private persona's lists: its own capability, skill and flow lists over
/// its `extends` base, read from the revision compiled into its closure.
fn private_lists(
    package: &prefrontal_core_store::local_persona::LocalPersona,
    digest: String,
    copied: bool,
) -> Result<(PersonaId, PersonaLists), ErrorBody> {
    // A pin can change before the new revision is activated, even for an
    // embedded base whose closure has no catalog dependency list.
    let payload = prefrontal_base::persona::private::revision(package)?.payload;
    let mut lists = from_revision(&payload)?;
    local_defaults(package, copied, &mut lists)?;
    Ok((
        PersonaId {
            id: package.name.clone(),
            version: Some(digest),
        },
        lists,
    ))
}

fn local_defaults(
    package: &prefrontal_core_store::local_persona::LocalPersona,
    copied: bool,
    lists: &mut PersonaLists,
) -> Result<(), ErrorBody> {
    let parent = package.body["extends"].as_str();
    let embedded = extends_builtin(parent);
    lists.protected_head_tools |= embedded;
    lists.private_catalog_defaults = !embedded;
    // Whoever changes the words of a Catalog persona keeps its tools: the copy treats
    // the Fonso's own abilities as the original does, also if it builds on no other.
    lists.private_catalog_base = copied || parent.is_some_and(super::model::is_catalog);
    if let Some(resolved) = prefrontal_base::persona::private::resolved_dependencies(package)? {
        lists.protected_head_tools |= resolved.packages.iter().any(|(name, version)| {
            prefrontal_base::fetch_plan::head_tool_groups::protected_catalog_base(name, version)
        });
    }
    Ok(())
}

impl ManagerRuntime {
    pub(super) fn initial_local_persona_lists(
        &self,
        digest: &str,
        source: &SourceRevisionPayload,
    ) -> Result<PersonaLists, ErrorBody> {
        let mut lists = from_revision(source)?;
        match self.store.private_persona(digest).map_err(store_refusal)? {
            Some(row) => {
                let package = row
                    .bytes
                    .checked_package()
                    .ok_or_else(|| refusal("persona_unavailable"))?;
                local_defaults(&package, row.forked_from.is_some(), &mut lists)?;
            }
            // `agent.hire` validates new composed bytes before storing them.
            None => lists.private_catalog_defaults = true,
        }
        Ok(lists)
    }
}

pub(super) fn from_revision(payload: &SourceRevisionPayload) -> Result<PersonaLists, ErrorBody> {
    #[derive(Deserialize)]
    struct ManifestLists {
        #[serde(default)]
        capabilities: Vec<super::PersonaCapability>,
        #[serde(default)]
        protected_head_tools: bool,
        #[serde(default)]
        embedded_capability_defaults: std::collections::BTreeSet<String>,
        #[serde(default)]
        flows: Vec<super::CatalogFlowRef>,
        #[serde(default)]
        catalog_flows: Vec<prefrontal_core_store::catalog_flow::ListedFlow>,
        #[serde(default)]
        skill_settings: Vec<super::PersonaSkill>,
        #[serde(default)]
        skills: Vec<LegacySkill>,
    }
    #[derive(Deserialize)]
    struct LegacySkill {
        id: String,
        injection: u8,
    }
    let manifest: ManifestLists =
        serde_json::from_value(payload.manifest.clone()).map_err(store_refusal)?;
    let mut skills = Vec::new();
    let mut declared = BTreeSet::new();
    let inherited = manifest.skills.into_iter().map(|skill| PersonaSkillRef {
        id: skill.id,
        injection: skill.injection,
    });
    for skill in inherited {
        let (need, default_delivery) = if skill.injection == 0 {
            (PersonaNeed::Recommended, SkillDelivery::Search)
        } else {
            (PersonaNeed::Mandatory, SkillDelivery::Pinned)
        };
        declared.insert(skill.id.clone());
        skills.push(super::PersonaSkill {
            skill: skill.id,
            need,
            default_delivery,
        });
    }
    let explicit_skills: BTreeSet<_> = manifest
        .skill_settings
        .iter()
        .map(|skill| skill.skill.clone())
        .collect();
    skills.retain(|skill| !explicit_skills.contains(&skill.skill));
    declared.extend(
        manifest
            .skill_settings
            .iter()
            .map(|skill| skill.skill.clone()),
    );
    skills.extend(manifest.skill_settings);
    let mut catalog_skill_defaults = BTreeSet::new();
    if let Some(pin) = &payload.catalog_pin {
        for skill in &pin.skills {
            if declared.insert(skill.name.clone()) {
                catalog_skill_defaults.insert(skill.name.clone());
                skills.push(super::PersonaSkill {
                    skill: skill.name.clone(),
                    need: PersonaNeed::Recommended,
                    default_delivery: SkillDelivery::Search,
                });
            }
        }
    }
    Ok(PersonaLists {
        capabilities: manifest.capabilities,
        protected_head_tools: manifest.protected_head_tools
            || payload
                .catalog_pin
                .as_ref()
                .is_some_and(protected_catalog_pin),
        private_catalog_defaults: false,
        private_catalog_base: false,
        embedded_capability_defaults: manifest.embedded_capability_defaults,
        flows: manifest.flows,
        catalog_flows: manifest.catalog_flows,
        skills,
        explicit_skills,
        catalog_skill_defaults,
        options: revision_options(&payload.manifest).map_err(store_refusal)?,
    })
}

pub(super) fn offer(lists: &PersonaLists, next: &PersonaLists, version: Option<&str>) -> Value {
    let before_capabilities = page_capabilities(lists);
    let after_capabilities = page_capabilities(next);
    let before = keyed(
        lists,
        before_capabilities
            .as_deref()
            .unwrap_or(&lists.capabilities),
    );
    let after = keyed(
        next,
        after_capabilities.as_deref().unwrap_or(&next.capabilities),
    );
    let mut mandatory = Vec::new();
    let mut suggested = Vec::new();
    let mut dropped = Vec::new();
    for (item, need) in &after {
        if *need == PersonaNeed::Mandatory && before.get(item) != Some(need) {
            mandatory.push(item_json(*item));
        } else if *need == PersonaNeed::Recommended
            && before
                .get(item)
                .is_none_or(|old| *old == PersonaNeed::Optional)
        {
            suggested.push(item_json(*item));
        }
    }
    for item in before.keys().copied() {
        if !after.contains_key(&item) {
            dropped.push(item_json(item));
        }
    }
    json!({"version": version, "mandatory": mandatory, "suggested": suggested, "dropped": dropped})
}

fn item_json((_, kind, id): (u8, &'static str, &str)) -> Value {
    json!({"kind": kind, "id": id})
}

fn keyed<'a>(
    lists: &'a PersonaLists,
    capabilities: &'a [super::PersonaCapability],
) -> BTreeMap<(u8, &'static str, &'a str), PersonaNeed> {
    capabilities
        .iter()
        .map(|item| {
            (
                (
                    ConfigurationItemKind::Capability as u8,
                    "capability",
                    item.capability.as_str(),
                ),
                item.need,
            )
        })
        .chain(lists.flows.iter().map(|item| {
            (
                (
                    ConfigurationItemKind::Flow as u8,
                    "flow",
                    item.package.as_str(),
                ),
                item.need,
            )
        }))
        .chain(lists.skills.iter().map(|item| {
            (
                (
                    ConfigurationItemKind::Skill as u8,
                    "skill",
                    item.skill.as_str(),
                ),
                item.need,
            )
        }))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_base::persona::manifest::CapabilityDelivery;

    fn capability(tag: &str, need: PersonaNeed) -> super::super::PersonaCapability {
        super::super::PersonaCapability {
            capability: tag.into(),
            need,
            default_delivery: CapabilityDelivery::Direct,
        }
    }

    #[test]
    fn offer_suggests_new_recommended_prefrontal_group() {
        let before = PersonaLists::default();
        let after = PersonaLists {
            capabilities: vec![capability("prefrontal:work/v1", PersonaNeed::Recommended)],
            ..PersonaLists::default()
        };
        assert_eq!(
            offer(&before, &after, Some("2")),
            json!({"version":"2", "mandatory":[], "suggested":[
                {"kind":"capability", "id":"prefrontal:work/v1"}
            ], "dropped":[]})
        );
    }

    #[test]
    fn offer_does_not_drop_hidden_mandatory_prefrontal_group() {
        let before = PersonaLists {
            capabilities: vec![capability("prefrontal:work/v1", PersonaNeed::Mandatory)],
            ..PersonaLists::default()
        };
        assert_eq!(
            offer(&before, &PersonaLists::default(), None),
            json!({"version":null, "mandatory":[], "suggested":[], "dropped":[]})
        );
    }
}
