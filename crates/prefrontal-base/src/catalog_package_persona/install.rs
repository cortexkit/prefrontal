use std::collections::{BTreeMap, BTreeSet};

use super::{compile, fetch_objects, package::validate_install_package, References};
use crate::catalog_blob::{BlobCache, CatalogWire};
use crate::catalog_generation::{CatalogPin, CatalogRefusal, PackageKind};
use crate::catalog_skill::mapped_id;
use crate::persona::manifest::{merge_need, PersonaCapability, PersonaNeed};
use crate::persona::revision::{CatalogRevisionPin, PreparedSourceRevision};
use serde_json::json;

/// A catalog flow's package name is its configuration identity; only Basal calls use the mapped ID.
#[derive(Debug, serde::Serialize)]
pub struct InstallPersonaFlow {
    pub package: String,
    pub mapped_id: String,
    pub need: PersonaNeed,
}

#[derive(Debug)]
pub struct InstalledPersona {
    pub summary: String,
    title: Option<String>,
    pub(crate) revision: PreparedSourceRevision,
    pub(crate) material_key: String,
    pub flows: Vec<InstallPersonaFlow>,
    pub(crate) persona_blobs: BTreeSet<String>,
}

impl InstalledPersona {
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn test_fixture(
        revision: PreparedSourceRevision,
        material_key: String,
        title: &str,
    ) -> Self {
        Self {
            summary: String::new(),
            title: Some(title.into()),
            revision,
            material_key,
            flows: vec![],
            persona_blobs: BTreeSet::new(),
        }
    }

    pub fn display_title(&self) -> &str {
        self.title.as_deref().unwrap_or(&self.pin().head.name)
    }

    pub fn listed_flows(&self) -> Vec<prefrontal_core_store::catalog_flow::ListedFlow> {
        use prefrontal_core_store::catalog_flow::{ListedFlow, Need};
        self.flows
            .iter()
            .map(|flow| ListedFlow {
                package: flow.package.clone(),
                need: match flow.need {
                    PersonaNeed::Mandatory => Need::Mandatory,
                    PersonaNeed::Recommended => Need::Recommended,
                    PersonaNeed::Optional => Need::Optional,
                },
            })
            .collect()
    }

    pub fn revision(&self) -> &PreparedSourceRevision {
        &self.revision
    }

    pub fn material_key(&self) -> &str {
        &self.material_key
    }

    pub(crate) fn pin(&self) -> &CatalogRevisionPin {
        self.revision
            .payload
            .catalog_pin
            .as_ref()
            .expect("catalog revision")
    }
}

pub fn revision_capabilities(
    revision: &crate::persona::revision::SourceRevisionPayload,
) -> serde_json::Result<Vec<PersonaCapability>> {
    match revision.manifest.get("capabilities") {
        Some(capabilities) => serde_json::from_value(capabilities.clone()),
        None => Ok(Vec::new()),
    }
}

#[derive(Debug)]
pub(crate) struct StagedPersonas {
    pub roots: Vec<InstalledPersona>,
    pub review_lines: BTreeMap<String, String>,
}

pub(crate) async fn stage(
    closure: &[CatalogPin],
    unavailable: &BTreeSet<&str>,
    cache: &BlobCache,
    wire: &dyn CatalogWire,
    active: bool,
    is_root: impl Fn(&CatalogPin) -> bool,
) -> Result<StagedPersonas, CatalogRefusal> {
    let pins: BTreeMap<_, _> = closure.iter().map(|pin| (pin.name.as_str(), pin)).collect();
    let mut personas = BTreeMap::new();
    for pin in closure
        .iter()
        .filter(|pin| pin.kind == PackageKind::Persona)
    {
        if !unavailable.contains(pin.name.as_str()) {
            let (manifest, archive) = fetch_objects(pin, cache, wire).await?;
            personas.insert(
                pin.name.as_str(),
                validate_install_package(pin, &manifest, &archive)?,
            );
        }
    }
    // A changed base may be the only package in a review. Describe it from
    // its verified manifest without making it a selectable root persona.
    let mut review_lines = BTreeMap::new();
    let mut staged = Vec::new();
    for (name, package) in &personas {
        let kind = if is_root(pins[name]) {
            "Persona"
        } else {
            "Persona dependency"
        };
        review_lines.insert(
            (*name).to_owned(),
            package.pin.install_card_line(kind, &package.summary),
        );
    }
    'root: for &head in personas.keys().filter(|name| is_root(pins[*name])) {
        let mut layers = Vec::new();
        let mut names = BTreeSet::new();
        let mut next = head;
        loop {
            if !names.insert(next) {
                return Err(personas[head].refuse(super::Reason::ExtendsCycle).into());
            }
            if active && unavailable.contains(next) {
                continue 'root;
            }
            match personas.get(next) {
                Some(package) => {
                    layers.push(package);
                    let Some(base) = package.extends() else { break };
                    next = base;
                }
                None => break,
            }
        }
        let base_role =
            if let Some(pin) = pins.get(next).filter(|pin| pin.kind == PackageKind::Role) {
                let (manifest, archive) = fetch_objects(pin, cache, wire).await?;
                Some(validate_install_package(pin, &manifest, &archive)?)
            } else {
                None
            };
        layers.extend(base_role.as_ref());
        layers.reverse();

        let mut dependencies = BTreeSet::new();
        let mut refs = References::default();
        let mut flows = BTreeMap::new();
        for layer in &layers {
            dependencies.insert(layer.pin.name.as_str());
            dependencies.extend(layer.skill_references());
            for (_, name) in layer
                .delegates()
                .filter(|(_, name)| !unavailable.contains(name))
            {
                dependencies.insert(name);
                if let Some(pin) = pins.get(name).filter(|pin| pin.kind == PackageKind::Role) {
                    let (manifest, archive) = fetch_objects(pin, cache, wire).await?;
                    refs.add(pin, &manifest, &archive)?;
                }
            }
            for (name, need) in &layer.lists.flows {
                let need = merge_need(flows.get(name).copied(), *need).map_err(|_| {
                    layer.refuse(super::Reason::LowersMandatory("body.flows[].need", name))
                })?;
                flows.insert(name, need);
            }
        }
        let pins: Vec<_> = dependencies
            .into_iter()
            .filter_map(|name| pins.get(name).map(|pin| (*pin).clone()))
            .collect();
        let packages = layers.into_iter().cloned().collect::<Vec<_>>();
        let persona_blobs = packages
            .iter()
            .filter(|package| package.pin.kind == PackageKind::Persona)
            .flat_map(|package| {
                [
                    package.pin.manifest_sha256.clone(),
                    package.pin.archive_sha256.clone(),
                ]
            })
            .collect();
        let mut revision = compile(&pins, &packages, &refs, unavailable, active)
            .map_err(CatalogRefusal::from)?
            .expect("a root persona has a chain");
        let flows: Vec<_> = flows
            .into_iter()
            .map(|(name, need)| {
                Ok(InstallPersonaFlow {
                    package: name.clone(),
                    mapped_id: mapped_id(name)?,
                    need,
                })
            })
            .collect::<Result<_, CatalogRefusal>>()?;
        if !flows.is_empty() {
            // Catalog references travel with the revision but are not versioned
            // template references in the manifest's `flows` list.
            revision.payload.manifest["catalog_flows"] = json!(flows);
            revision.source_revision_hash = revision.payload.source_revision_hash();
        }
        let material_key = revision
            .payload
            .catalog_pin
            .as_ref()
            .expect("catalog revision")
            .material_key();
        staged.push(InstalledPersona {
            summary: personas[head].summary.clone(),
            title: personas[head].title.clone(),
            revision,
            material_key,
            flows,
            persona_blobs,
        });
    }
    Ok(StagedPersonas {
        roots: staged,
        review_lines,
    })
}

impl From<super::Refusal> for CatalogRefusal {
    fn from(error: super::Refusal) -> Self {
        let mut detail = error.detail;
        detail["name"] = serde_json::json!(error.package);
        detail["version"] = serde_json::json!(error.version);
        Self {
            code: error.code.into(),
            message: error.message.into(),
            detail,
        }
    }
}

pub(crate) fn check_refusal(refusal: CatalogRefusal) -> serde_json::Value {
    json!({"package": refusal.detail["name"], "version": refusal.detail["version"],
        "code": refusal.code, "message": refusal.message, "detail": refusal.detail})
}
