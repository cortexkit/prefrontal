use std::collections::{BTreeMap, BTreeSet};

use super::options;
use super::package::Package;
use super::references::References;
use super::refusal::{Reason, Refusal};
use crate::catalog_generation::{CatalogPin, PackageKind};
use crate::persona::manifest::{is_valid_persona_id, merge_need, PersonaOption};

impl Package<'_> {
    pub(super) fn refuse(&self, reason: Reason<'_>) -> Refusal {
        Refusal::new(&self.pin.name, &self.pin.version, reason)
    }

    pub(super) fn prompt(&self) -> &str {
        self.body["prompt"].as_str().unwrap_or_default()
    }

    pub(super) fn extends(&self) -> Option<&str> {
        self.body["extends"].as_str()
    }

    pub(super) fn skill_references(&self) -> BTreeSet<&str> {
        self.lists
            .skills
            .iter()
            .map(|skill| skill.skill.as_str())
            .collect()
    }

    pub(super) fn memory_profile(&self) -> Option<&str> {
        self.body["memory_profile"].as_str()
    }

    pub(super) fn delegates(&self) -> impl Iterator<Item = (&str, &str)> {
        self.body["delegates_to"]
            .as_object()
            .into_iter()
            .flatten()
            .filter_map(|(contract, name)| name.as_str().map(|name| (contract.as_str(), name)))
    }
}

pub(super) fn role_id(name: &str) -> String {
    name.strip_prefix('@').unwrap_or(name).replace('/', ".")
}

pub(super) struct Chain<'a> {
    /// Catalog packages in bottom-up layer order, including the head.
    pub(super) layers: Vec<&'a Package<'a>>,
    pub(super) options: Vec<PersonaOption>,
}

pub(super) fn resolve<'a>(
    packages: &'a [Package<'a>],
    pins: &BTreeMap<&str, &CatalogPin>,
    references: &References,
    allow_removed_roles: bool,
) -> Result<Option<Chain<'a>>, Refusal> {
    if packages.is_empty() {
        return Ok(None);
    }
    let personas: BTreeMap<_, _> = packages
        .iter()
        .map(|package| (package.pin.name.as_str(), package))
        .collect();
    for package in personas.values() {
        check_pin(package, pins, references, allow_removed_roles)?;
    }

    let mut checked = BTreeSet::new();
    let mut extended = BTreeSet::new();
    for &start in personas.values() {
        let mut package = start;
        let mut seen = BTreeSet::new();
        while !checked.contains(package.pin.name.as_str()) {
            if !seen.insert(package.pin.name.as_str()) {
                return Err(package.refuse(Reason::ExtendsCycle));
            }
            let Some(base) = package.extends() else {
                break;
            };
            let next = personas
                .get(base)
                .ok_or_else(|| package.refuse(Reason::BaseUnknown(base)))?;
            extended.insert(base);
            package = next;
        }
        checked.extend(seen);
    }

    let heads: Vec<_> = personas
        .keys()
        .copied()
        .filter(|name| !extended.contains(name))
        .collect();
    // The walks have ruled out cycles, so the nonempty set has a head.
    let head = personas[heads[0]];
    if heads.len() > 1 {
        return Err(head.refuse(Reason::HeadAmbiguous(heads)));
    }

    let mut layers = vec![head];
    let mut package = head;
    while let Some(base) = package.extends().and_then(|base| personas.get(base)) {
        layers.push(base);
        package = base;
    }
    if layers.len() > 4 {
        return Err(head.refuse(Reason::ChainTooDeep(layers.len())));
    }
    layers.reverse();
    // Blocked dependencies still participate in declaration validation.
    let mut needs = BTreeMap::new();
    let mut options = BTreeMap::new();
    for package in &layers {
        let lists = &package.lists;
        let claims = lists
            .capabilities
            .iter()
            .map(|item| {
                (
                    "body.capabilities[].need",
                    item.capability.as_str(),
                    item.need,
                )
            })
            .chain(
                lists
                    .flows
                    .iter()
                    .map(|(name, need)| ("body.flows[].need", name.as_str(), *need)),
            )
            .chain(
                lists
                    .skills
                    .iter()
                    .map(|item| ("body.skills[].need", item.skill.as_str(), item.need)),
            );
        for (field, name, need) in claims {
            let key = (field, name);
            let need = merge_need(needs.get(&key).copied(), need)
                .map_err(|_| package.refuse(Reason::LowersMandatory(field, name)))?;
            needs.insert(key, need);
        }
        options::merge_layer(&mut options, &lists.options)
            .map_err(|error| package.refuse(Reason::Options(error)))?;
    }
    Ok(Some(Chain {
        layers,
        options: options.into_values().cloned().collect(),
    }))
}

fn check_pin(
    package: &Package<'_>,
    pins: &BTreeMap<&str, &CatalogPin>,
    bodies: &References,
    allow_removed_roles: bool,
) -> Result<(), Refusal> {
    let role = role_id(&package.pin.name);
    if !is_valid_persona_id(&role) {
        return Err(package.refuse(Reason::RoleInvalid(&role)));
    }
    let references = [
        (
            package.extends().into_iter().collect(),
            PackageKind::Persona,
            "body.extends",
        ),
        (
            package.skill_references(),
            PackageKind::Skill,
            "body.skills[].skill",
        ),
        (
            package.delegates().map(|(_, name)| name).collect(),
            PackageKind::Role,
            "body.delegates_to",
        ),
    ];
    for (names, kind, field) in references {
        for name in names {
            if pins.get(name).is_some_and(|pin| {
                (kind == PackageKind::Skill && pin.github.is_some() != name.starts_with("github:"))
                    || (pin.kind != kind
                        && !(kind == PackageKind::Persona && pin.kind == PackageKind::Role))
            }) {
                return Err(package.refuse(Reason::ReferenceKind(field, name)));
            }
            if !pins.contains_key(name) {
                // A role can be removed after activation. Its declaration still
                // overrides the base layer, but no longer binds a launch role.
                if allow_removed_roles && kind == PackageKind::Role {
                    continue;
                }
                let reason = if kind == PackageKind::Persona {
                    Reason::BaseUnknown(name)
                } else {
                    Reason::ReferenceUnbound(field, name)
                };
                return Err(package.refuse(reason));
            }
        }
    }
    for (contract, name) in package.delegates() {
        if let Some(pin) = pins.get(name) {
            bodies.roles[name]
                .0
                .check(Some(contract))
                .map_err(|failure| Refusal::delegate(package.pin, pin, contract, failure))?;
        }
    }
    Ok(())
}
