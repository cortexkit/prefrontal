use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::catalog_blob::{BlobCache, CatalogWire};
use crate::catalog_generation::{CatalogPin, PackageKind};
use crate::catalog_install::InstallTarget;
use crate::catalog_skill::load_skill;

#[derive(Default)]
struct ManifestFacts {
    required_capabilities: BTreeSet<String>,
    capabilities: BTreeMap<String, u8>,
    flows: BTreeMap<String, u8>,
    skills: BTreeMap<String, u8>,
    packages: BTreeMap<String, String>,
    message_tools: BTreeSet<String>,
}

fn string_set(value: &Value) -> Result<BTreeSet<String>, ()> {
    value
        .as_array()
        .ok_or(())?
        .iter()
        .map(|item| item.as_str().map(str::to_owned).ok_or(()))
        .collect()
}

fn needs(value: &Value, id: &str) -> Result<BTreeMap<String, u8>, ()> {
    value
        .as_array()
        .ok_or(())?
        .iter()
        .map(|item| {
            let item = item.as_object().ok_or(())?;
            let name = item.get(id).ok_or(())?.as_str().ok_or(())?.to_owned();
            let need = match item.get("need").ok_or(())?.as_str().ok_or(())? {
                "optional" => 0,
                "recommended" => 1,
                "mandatory" => 2,
                _ => return Err(()),
            };
            Ok((name, need))
        })
        .collect()
}

fn manifest_facts(pin: &CatalogPin, manifest: &Value) -> Result<ManifestFacts, ()> {
    let kind = match pin.kind {
        PackageKind::Persona => "persona",
        PackageKind::Role => "role",
        _ => return Err(()),
    };
    if manifest["schema"] != "ck-package/v1"
        || manifest["name"] != pin.name
        || manifest["version"] != pin.version
        || manifest["kind"] != kind
    {
        return Err(());
    }
    let requires = manifest["requires"].as_object().ok_or(())?;
    let required_capabilities = string_set(requires.get("capabilities").ok_or(())?)?;
    let packages = requires
        .get("packages")
        .ok_or(())?
        .as_object()
        .ok_or(())?
        .iter()
        .map(|(name, range)| {
            range
                .as_str()
                .map(|range| (name.clone(), range.to_owned()))
                .ok_or(())
        })
        .collect::<Result<_, _>>()?;
    let body = manifest["body"].as_object().ok_or(())?;
    let mut facts = ManifestFacts {
        required_capabilities,
        packages,
        ..Default::default()
    };
    match pin.kind {
        PackageKind::Persona => {
            facts.capabilities = needs(body.get("capabilities").ok_or(())?, "capability")?;
            facts.flows = needs(body.get("flows").ok_or(())?, "flow")?;
            facts.skills = needs(body.get("skills").ok_or(())?, "skill")?;
            if let Some(options) = body.get("options") {
                for option in options.as_array().ok_or(())? {
                    for value in option["values"].as_array().ok_or(())? {
                        if let Some(tool) = value.get("message_tool") {
                            let tool = tool.as_str().ok_or(())?;
                            if !matches!(tool, "say" | "notify") {
                                return Err(());
                            }
                            facts.message_tools.insert(tool.to_owned());
                        }
                    }
                }
            }
        }
        PackageKind::Role => {
            facts.capabilities = string_set(body.get("capabilities").ok_or(())?)?
                .into_iter()
                .map(|capability| (capability, 2))
                .collect();
        }
        _ => return Err(()),
    }
    Ok(facts)
}

fn stronger_need(new: &BTreeMap<String, u8>, old: &BTreeMap<String, u8>) -> bool {
    new.iter()
        .any(|(name, need)| old.get(name).is_none_or(|old| need > old))
}

fn changed_dependencies_ask(
    new: &BTreeMap<String, String>,
    old: &BTreeMap<String, String>,
    installed: &BTreeMap<String, String>,
) -> bool {
    new.iter().any(|(name, new_range)| {
        let Some(old_range) = old.get(name) else {
            return true;
        };
        if new_range == old_range {
            return false;
        }
        let Ok(requirement) = semver::VersionReq::parse(new_range) else {
            return true;
        };
        installed
            .get(name)
            .and_then(|version| semver::Version::parse(version).ok())
            .is_none_or(|version| !requirement.matches(&version))
    })
}

impl ManifestFacts {
    fn asks(&self, old: &Self, installed: &BTreeMap<String, String>) -> bool {
        !self
            .required_capabilities
            .is_subset(&old.required_capabilities)
            || !self.message_tools.is_subset(&old.message_tools)
            || stronger_need(&self.capabilities, &old.capabilities)
            || stronger_need(&self.flows, &old.flows)
            || stronger_need(&self.skills, &old.skills)
            || changed_dependencies_ask(&self.packages, &old.packages, installed)
    }
}

async fn manifest_update_asks(
    pin: &CatalogPin,
    old: &CatalogPin,
    installed: &BTreeMap<String, String>,
    cache: &BlobCache,
    wire: &dyn CatalogWire,
) -> Result<bool, ()> {
    let new_bytes = cache
        .fetch(wire, &pin.manifest_sha256)
        .await
        .map_err(|_| ())?;
    let old_bytes = cache
        .fetch(wire, &old.manifest_sha256)
        .await
        .map_err(|_| ())?;
    let new_manifest: Value = serde_json::from_slice(&new_bytes).map_err(|_| ())?;
    let old_manifest: Value = serde_json::from_slice(&old_bytes).map_err(|_| ())?;
    let new = manifest_facts(pin, &new_manifest)?;
    let old = manifest_facts(old, &old_manifest)?;
    Ok(new.asks(&old, installed))
}

async fn registry_skill_update_asks(
    pin: &CatalogPin,
    old: &CatalogPin,
    cache: &BlobCache,
    wire: &dyn CatalogWire,
) -> Result<bool, ()> {
    let new = load_skill(pin, cache, wire).await.map_err(|_| ())?;
    let old = load_skill(old, cache, wire).await.map_err(|_| ())?;
    let new_tools = crate::knowhow::skill_allowed_tools(&new.text).map_err(|_| ())?;
    let old_tools = crate::knowhow::skill_allowed_tools(&old.text).map_err(|_| ())?;
    Ok(!new_tools.is_subset(&old_tools))
}

fn github_skill_update_asks(
    cache: &BlobCache,
    pin: &CatalogPin,
    old: &CatalogPin,
) -> Result<bool, ()> {
    let source = cache.github_skills();
    let new_entry = pin.github.as_ref().ok_or(())?;
    let old_entry = old.github.as_ref().ok_or(())?;
    let new = source.skill_text(new_entry).map_err(|_| ())?;
    let old = source.skill_text(old_entry).map_err(|_| ())?;
    let new_tools = crate::knowhow::skill_allowed_tools(&new).map_err(|_| ())?;
    let old_tools = crate::knowhow::skill_allowed_tools(&old).map_err(|_| ())?;
    Ok(!new_tools.is_subset(&old_tools))
}

fn same_release(pin: &CatalogPin, old: &CatalogPin) -> bool {
    pin.kind == old.kind
        && pin.version == old.version
        && pin.manifest_sha256 == old.manifest_sha256
        && pin.archive_sha256 == old.archive_sha256
        && pin.github == old.github
}

/// One updated package's automatic-update decision, sent to the reader as an
/// entry of the check reply's top-level `package_asks` array.
pub(super) struct PackageAsk {
    package: String,
    version: String,
    asks: bool,
}

impl PackageAsk {
    pub(super) fn to_json(&self) -> Value {
        serde_json::json!({"package": self.package, "version": self.version, "asks": self.asks})
    }
}

/// Decide, for each persona, role or skill that this check updates, whether
/// the new release asks for any new permission, dependency or stronger need.
/// First installs and identical releases get no entry. An unreadable old
/// package, or a name installed more than once, is deliberately treated as
/// asking. When the installed generation itself can't be read, updates can't
/// be told apart from first installs, so every non-present persona, role or
/// skill gets an asking entry: the reader accepts entries for any added or
/// updated package in the check, and `asks: true` is the same answer it
/// assumes for a package with no entry.
pub(super) async fn package_asks(
    pins: &[CatalogPin],
    present: &BTreeSet<&str>,
    previous_install: Option<&InstallTarget>,
    install_read_failed: bool,
    cache: &BlobCache,
    wire: &dyn CatalogWire,
) -> Vec<PackageAsk> {
    let candidates = pins.iter().filter(|pin| {
        !present.contains(pin.name.as_str())
            && matches!(
                &pin.kind,
                PackageKind::Persona | PackageKind::Role | PackageKind::Skill
            )
    });
    // Keyed by (package, version) so a package listed twice in the check still
    // produces one entry; the reader refuses duplicates.
    let mut decisions = BTreeMap::<(String, String), bool>::new();
    let mut decide = |pin: &CatalogPin, asks: bool| {
        *decisions
            .entry((pin.name.clone(), pin.version.clone()))
            .or_default() |= asks;
    };
    // A ready generation is still a candidate, and `locked` follows that
    // candidate. Only the active closure is the version installed now.
    let installed_generation = previous_install.and_then(|target| target.active.as_ref());
    if install_read_failed {
        candidates.for_each(|pin| decide(pin, true));
    } else if let Some(installed_generation) = installed_generation {
        let installed = installed_generation
            .closure
            .iter()
            .map(|pin| (pin.name.clone(), pin.version.clone()))
            .collect::<BTreeMap<_, _>>();
        for pin in candidates {
            let mut old_pins = installed_generation
                .closure
                .iter()
                .filter(|old| old.name == pin.name);
            let Some(old) = old_pins.next() else {
                continue;
            };
            if old_pins.next().is_some() {
                decide(pin, true);
                continue;
            }
            if same_release(pin, old) {
                continue;
            }
            let result = match (&pin.kind, &pin.github) {
                (PackageKind::Skill, Some(_)) => {
                    let cache = cache.clone();
                    let pin = pin.clone();
                    let old = old.clone();
                    tokio::task::spawn_blocking(move || {
                        github_skill_update_asks(&cache, &pin, &old)
                    })
                    .await
                    .unwrap_or(Err(()))
                }
                (PackageKind::Skill, None) => {
                    registry_skill_update_asks(pin, old, cache, wire).await
                }
                (PackageKind::Persona | PackageKind::Role, _) => {
                    manifest_update_asks(pin, old, &installed, cache, wire).await
                }
                _ => continue,
            };
            decide(pin, result.unwrap_or(true));
        }
    }
    decisions
        .into_iter()
        .map(|((package, version), asks)| PackageAsk {
            package,
            version,
            asks,
        })
        .collect()
}
