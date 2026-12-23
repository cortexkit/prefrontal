//! Which skill references a head's prompt gets, and whether they differ from
//! the plan it already has.

use std::collections::{BTreeMap, BTreeSet};

use prefrontal_base::fetch_plan::head_selection::{applied_head_plan, HeadSelection};
use prefrontal_base::persona::manifest::SkillDelivery;
use prefrontal_base::skill_inventory::{is_row_id_key, Inventory, SkillRow};
use prefrontal_core_store::catalog_plan::Signature;
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use prefrontal_core_store::AlfonsoCoreStore;
use subc_protocol::ErrorBody;

use super::super::plugin_delivery::PluginPins;
use super::super::{model, store_refusal, PersonaLists};

/// The skill references in the plans a head already has: knowhow key to text.
#[derive(Default)]
pub(super) struct PlanSkillPins {
    /// In the prompt the head runs with.
    applied: BTreeMap<String, String>,
    /// In the newest plan its runner accepted, which may not be applied yet.
    accepted: BTreeMap<String, String>,
}

impl PlanSkillPins {
    pub(super) fn read(
        store: &AlfonsoCoreStore,
        binding: &RunnerHeadBinding,
    ) -> Result<Self, ErrorBody> {
        let pins = |plan| {
            HeadSelection::from_plan(plan)
                .ok()
                .flatten()
                .unwrap_or_default()
                .pinned_skills
        };
        let applied = applied_head_plan(store, binding).map_err(store_refusal)?;
        Ok(Self {
            applied: pins(&applied),
            accepted: pins(&binding.plan),
        })
    }

    /// The prompt's file and package pins. A key the running prompt uses stays
    /// while it still opens the same skill, so its line doesn't change.
    /// `packages` holds the text of each pinned package.
    pub(super) fn local(
        &self,
        skills: &Inventory,
        packages: &BTreeMap<String, String>,
    ) -> Result<BTreeMap<String, String>, ErrorBody> {
        let selected = model::Inventory::default()
            .head_selection_using_skills(&PersonaLists::default(), &[], Some(skills))?
            .pinned_skills;
        Ok(selected
            .into_iter()
            .filter_map(|(key, title)| {
                let row = skills.alias_owner(&key)?;
                let text = row
                    .catalog_package
                    .as_ref()
                    .and_then(|package| packages.get(package))
                    .cloned()
                    .unwrap_or(title);
                let opens_row = |used: &&String| {
                    skills
                        .alias_owner(used)
                        .is_some_and(|owner| owner.view.id == row.view.id)
                };
                let key = if self.applied.contains_key(&key) {
                    key
                } else {
                    self.applied.keys().find(opens_row).cloned().unwrap_or(key)
                };
                Some((key, text))
            })
            .collect())
    }

    pub(super) fn plugins(&self, pins: &PluginPins) -> BTreeMap<String, String> {
        pins.skills
            .iter()
            .filter_map(|(id, pin)| {
                let title = pin
                    .title
                    .as_ref()
                    .or_else(|| self.accepted.get(id))
                    .or_else(|| self.applied.get(id))?;
                Some((id.clone(), title.clone()))
            })
            .collect()
    }

    /// Adjust `wanted` so that it equals `current`, the accepted plan's
    /// signature, exactly when the prompt would name the same skills. The
    /// result is only for comparing: a stored signature lists package pins, so
    /// other pins are compared with the accepted plan itself.
    ///
    /// `plugins` is `None` when the plugin skills aren't known, which is no
    /// evidence of a change.
    pub(super) fn comparable(
        &self,
        mut wanted: Signature,
        current: &Signature,
        skills: &Inventory,
        plugins: Option<&PluginPins>,
    ) -> Result<Signature, ErrorBody> {
        let mut pins = self.local(skills, &wanted.pins)?;
        if let Some(plugins) = plugins {
            pins.extend(self.plugins(plugins));
            wanted.plugin_pins = plugins.signature();
        } else {
            wanted.plugin_pins = current.plugin_pins.clone();
        }
        // The persona's own text delivers these, so they add no prompt line.
        let withheld = skills
            .rows()
            .filter(|row| row.mandatory() && !row.explicit_in_persona)
            .filter_map(|row| row.catalog_package.as_ref());
        for package in withheld {
            match current.pins.get(package) {
                Some(text) => wanted.pins.insert(package.clone(), text.clone()),
                None => wanted.pins.remove(package),
            };
        }
        let keys: BTreeSet<_> = pins.keys().chain(self.accepted.keys()).collect();
        for key in keys.into_iter().filter(|key| !model::is_catalog(key)) {
            if plugins.is_none() && is_row_id_key(key) && skills.row(key).is_none() {
                continue;
            }
            let text = pins.get(key);
            if text != self.accepted.get(key) {
                // A stored signature never has such a key, so this one entry
                // makes the two unequal.
                wanted
                    .pins
                    .insert(key.clone(), text.cloned().unwrap_or_default());
            }
        }
        Ok(wanted)
    }
}

/// Whether a pin counts when the head's tools are chosen. A pin the persona
/// makes, or one saved under an older key, always has. One the person makes on
/// the Skills page adds a line to the prompt and changes no tools.
pub(super) fn shapes_tools(row: &SkillRow) -> bool {
    row.mandatory()
        || (row.view.persona_need.is_some() && row.view.default == SkillDelivery::Pinned)
        || !row.bound_legacy_choices.is_empty()
}
