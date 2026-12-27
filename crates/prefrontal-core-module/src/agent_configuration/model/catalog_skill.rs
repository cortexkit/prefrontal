//! Catalog skill items: skills whose id is a catalog package name (`@scope/name`).
//!
//! Only these can be `off`, are capped at [`PIN_LIMIT`] effective pins, and are
//! read from the published install projection. Every other skill (file skills,
//! `tool-*` skills) keeps the plain `checked` and `pinned`/`search` behaviour.

use std::collections::{BTreeMap, BTreeSet};

use prefrontal_base::catalog_generation::{CatalogPin, PackageKind};
use prefrontal_base::catalog_install::InstalledPackages;
use prefrontal_base::persona::manifest::PersonaSkill;
use prefrontal_base::skill_inventory::{self, PackagePin, ReasonCode};
use prefrontal_core_store::agent_configuration::AgentConfigurationItem;

use super::PersonaLists;
use crate::agent_configuration::skills;

#[cfg(test)]
mod tests;

/// The most catalog skills one Alfonso pins. Each pin is reported as one use,
/// and one Alfonso's uses (a persona plus its pins) must fit one `use_sync`
/// page, so pins past this count are delivered as `search` instead.
pub(in crate::agent_configuration) use skill_inventory::PIN_LIMIT;

pub(in crate::agent_configuration) fn is_catalog(id: &str) -> bool {
    id.starts_with('@') && prefrontal_base::catalog_skill::mapped_id(id).is_ok()
}

/// A catalog skill served by the published projection on this computer.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(in crate::agent_configuration) struct ServedSkill {
    pub title: Option<String>,
    /// The package's one sentence for people, empty when it isn't known.
    pub summary: String,
    pub incarnation: Option<String>,
    /// Installed in its own right (`root: true`), not only as another package's
    /// dependency. Such a skill is reachable whatever the persona lists.
    pub standalone: bool,
}

#[derive(Debug, Clone, Default)]
pub(in crate::agent_configuration) struct CatalogSkills {
    pub served: BTreeMap<String, ServedSkill>,
    /// Persona-listed skills that are not served because a revoked or
    /// tombstoned status blocked them.
    pub blocked: BTreeSet<String>,
    /// GitHub references an installed package stands in for, with that package.
    replaced: Vec<(String, String)>,
    packages: Vec<PackagePin>,
    pub local: skills::LocalSources,
}

impl CatalogSkills {
    pub fn add_reviewed(&mut self, name: &str, revision: skill_inventory::PackageRevision) {
        if self.served.contains_key(name) {
            return;
        }
        self.packages.retain(
            |pin| !matches!(pin, PackagePin::Member { member, .. } if member.package == name),
        );
        self.packages.push(PackagePin::Member {
            member: skill_inventory::PackageMember {
                package: name.into(),
                member_key: skills::PACKAGE_MEMBER.into(),
            },
            installation: skill_inventory::PackageInstallation::Installed {
                revision,
                metadata: Default::default(),
                display: Default::default(),
            },
        });
        self.served.insert(name.into(), ServedSkill::default());
    }

    /// Reads the served catalog skills from the published projection. `name` is the skill's own
    /// name, for a package without a title; the writer's recheck passes one that returns `None`
    /// because it may not read the blob cache.
    pub fn from_installed(
        installed: &InstalledPackages,
        lists: &PersonaLists,
        name: impl Fn(&CatalogPin) -> Option<String>,
    ) -> Self {
        let mut skills = Self::default();
        skills.packages = skills::packages(installed, lists);
        skills.replaced = installed
            .replaced_skills()
            .map(|(reference, package)| (reference.to_owned(), package.to_owned()))
            .collect();
        for pin in installed
            .pins()
            .filter(|pin| pin.kind == PackageKind::Skill)
        {
            if installed
                .status(pin)
                .is_some_and(|status| status.state.blocked())
            {
                continue;
            }
            skills.served.insert(
                pin.name.clone(),
                ServedSkill {
                    title: (installed.skill_title(&pin.name).map(str::to_owned))
                        .or_else(|| name(pin)),
                    summary: installed
                        .skill_description(&pin.name)
                        .unwrap_or_default()
                        .to_owned(),
                    incarnation: pin.incarnation.clone(),
                    standalone: pin.root,
                },
            );
        }
        skills.blocked = lists
            .skills
            .iter()
            .map(|skill| skill.skill.as_str())
            .filter(|name| is_catalog(name) && !skills.served.contains_key(*name))
            .filter(|name| installed.blocked_package(name))
            .map(str::to_owned)
            .collect();
        skills
    }

    /// Offers every installed skill, whatever the persona lists and whichever
    /// package brought it.
    pub fn offer_all(&mut self, installed: &InstalledPackages, lists: &PersonaLists) {
        self.packages = skills::all_packages(installed, lists);
        for skill in self.served.values_mut() {
            skill.standalone = true;
        }
    }

    /// A served skill is reachable for an Alfonso when it is standalone or its
    /// configured persona lists it. A stored row for any other catalog skill is
    /// kept but has no effect.
    pub fn reachable(&self, lists: &PersonaLists, id: &str) -> bool {
        self.served
            .get(id)
            .is_some_and(|skill| skill.standalone || listed(lists, id).is_some())
            || self
                .replaced
                .iter()
                .any(|(reference, package)| package == id && listed(lists, reference).is_some())
    }

    /// Applies the effective delivery rule to every reachable catalog skill and
    /// ranks the pins: the persona's mandatory pins in list order, then the
    /// person's explicit pins in byte order of the package name, then the
    /// persona's default pins in list order. Only the first [`PIN_LIMIT`] stay
    /// pinned.
    pub fn effective(
        &self,
        lists: &PersonaLists,
        stored: &[AgentConfigurationItem],
    ) -> CatalogPins {
        let inventory = skills::resolve_local(
            None,
            self.local.clone(),
            self.packages
                .iter()
                .filter(|pin| match pin {
                    PackagePin::Member {
                        member,
                        installation: skill_inventory::PackageInstallation::Installed { .. },
                    } => self.reachable(lists, &member.package),
                    PackagePin::Github { package, .. } => self.reachable(lists, package),
                    PackagePin::Member { .. } | PackagePin::Replaced { .. } => true,
                })
                .cloned()
                .collect(),
            lists,
            stored,
        );
        Self::effective_rows(&inventory)
    }

    pub fn effective_rows(inventory: &skill_inventory::Inventory) -> CatalogPins {
        use skill_inventory::Delivery as Resolved;
        let mut pins = CatalogPins::default();
        for row in inventory.rows() {
            let (Some(name), Some(effective)) = (&row.catalog_package, row.view.effective) else {
                continue;
            };
            let overflowed = row.view.reason_code == Some(ReasonCode::PinLimit)
                || (row.view.saved_override == Some(Resolved::Pinned)
                    && effective == Resolved::Search);
            if !row.mandatory() && row.view.saved_override == Some(Resolved::Pinned) {
                pins.explicit += 1;
            }
            pins.deliveries.insert(
                name.clone(),
                match effective {
                    Resolved::Off => Delivery::Off,
                    Resolved::Pinned => Delivery::Pinned,
                    Resolved::Search if overflowed => Delivery::Pinned,
                    Resolved::Search => Delivery::Search,
                },
            );
        }
        pins.surviving = inventory
            .catalog_pins()
            .filter_map(|row| row.catalog_package.clone())
            .collect();
        pins
    }

    /// How a catalog skill item reads for one Alfonso, or `None` when it is not
    /// an item at all (a dormant or unserved row the persona doesn't list).
    pub fn item(&self, pins: &CatalogPins, lists: &PersonaLists, id: &str) -> Option<CatalogItem> {
        if let Some(&delivery) = pins.deliveries.get(id) {
            return Some(CatalogItem::Reachable {
                delivery,
                over_limit: delivery == Delivery::Pinned && !pins.pinned(id),
            });
        }
        listed(lists, id).map(|_| CatalogItem::Missing {
            blocked: self.blocked.contains(id),
        })
    }
}

fn listed<'a>(lists: &'a PersonaLists, id: &str) -> Option<&'a PersonaSkill> {
    lists.skills.iter().find(|skill| skill.skill == id)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::agent_configuration) enum Delivery {
    Pinned,
    Search,
    Off,
}

impl Delivery {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pinned => "pinned",
            Self::Search => "search",
            Self::Off => "off",
        }
    }
}

/// The effective deliveries of an Alfonso's reachable catalog skills.
#[derive(Debug, Default)]
pub(in crate::agent_configuration) struct CatalogPins {
    deliveries: BTreeMap<String, Delivery>,
    /// Effective pins in rank order, at most [`PIN_LIMIT`]. These are the
    /// prompt pins and the skill uses.
    pub surviving: Vec<String>,
    /// Stored `pinned` rows of reachable, non-mandatory skills. Only a write
    /// raising this past [`PIN_LIMIT`] is refused.
    pub explicit: usize,
}

impl CatalogPins {
    pub fn pinned(&self, id: &str) -> bool {
        self.surviving.iter().any(|pinned| pinned == id)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::agent_configuration) enum CatalogItem {
    /// Served and reachable. `over_limit` marks a pin past [`PIN_LIMIT`] that is
    /// delivered as `search`.
    Reachable {
        delivery: Delivery,
        over_limit: bool,
    },
    /// Listed by the persona but not served on this computer.
    Missing { blocked: bool },
}
