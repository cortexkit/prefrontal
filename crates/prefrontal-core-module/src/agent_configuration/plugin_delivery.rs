use std::{collections::BTreeMap, path::Path};

use cortexkit_role_tool_provider::plugin_capability_tag;
use prefrontal_base::catalog_install::InstalledPackages;
use prefrontal_base::fetch_plan::head_selection::{capability_knowhow_id, skill_pin_text};
use prefrontal_base::persona::manifest::{PersonaNeed, SkillDelivery};
use prefrontal_base::skill_inventory::{
    is_row_id_key, Delivery, Inventory, Location, SkillRow, Source,
};
use prefrontal_core_store::agent_configuration::{
    AgentConfiguration, AgentConfigurationItem, ConfigurationDelivery, ConfigurationItemKind,
};
use subc_protocol::ErrorBody;

use super::{
    choices, persona, refusal,
    skills::{self, UnreadPlugins},
    store_refusal, ManagerRuntime, PersonaLists,
};

pub(super) fn has_pins(row: Option<&AgentConfiguration>) -> bool {
    row.is_some_and(|row| {
        row.items.iter().any(|item| {
            (item.kind == ConfigurationItemKind::Plugin
                || (item.kind == ConfigurationItemKind::Skill && is_row_id_key(&item.item_id)))
                && item.delivery == Some(ConfigurationDelivery::Pinned)
        })
    })
}

/// The persona pins `key` whatever the person saved.
fn persona_requires(lists: &PersonaLists, key: &str) -> bool {
    lists.explicit_skills.contains(key)
        && lists
            .skills
            .iter()
            .any(|entry| entry.skill == key && entry.need == PersonaNeed::Mandatory)
}

fn persona_defaults_to_pin(lists: &PersonaLists, key: &str) -> bool {
    lists.skills.iter().any(|entry| {
        entry.skill == key
            && entry.need != PersonaNeed::Mandatory
            && entry.default_delivery == SkillDelivery::Pinned
    })
}

pub(super) fn can_pin(lists: &PersonaLists, row: Option<&AgentConfiguration>) -> bool {
    has_pins(row)
        || lists.skills.iter().any(|entry| {
            let key = entry.skill.as_str();
            (key.starts_with("tool-plugin-") || is_row_id_key(key))
                && (persona_requires(lists, key) || persona_defaults_to_pin(lists, key))
        })
}

/// The plugin skills a prompt names.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct PluginPins {
    /// Guides matched to a plugin's capability tag: knowhow key to title.
    pub guides: BTreeMap<String, String>,
    /// All other plugin skills, by row ID.
    pub skills: BTreeMap<String, PluginSkillPin>,
    /// The person pinned a skill of a plugin that couldn't be read, and no
    /// prompt names it yet, so the pin is missing here.
    pub incomplete: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct PluginSkillPin {
    package: String,
    /// `None` when the skill couldn't be listed. The plan that already names
    /// it has its text.
    pub text: Option<String>,
}

impl PluginPins {
    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.guides.is_empty() && self.skills.is_empty()
    }

    pub(super) fn set(&mut self, row: &SkillRow, pinned: bool) {
        let title = row.view.title.clone();
        if let Some(key) = &row.guide_key {
            if pinned {
                self.guides.insert(key.clone(), title);
            } else {
                self.guides.remove(key);
            }
        } else if let Source::PluginPackage { package, .. } = &row.view.source {
            let id = row.view.id.as_str();
            if pinned {
                let pin = PluginSkillPin {
                    package: package.clone(),
                    text: Some(skill_pin_text(&title, &row.view.description)),
                };
                self.skills.insert(id.to_owned(), pin);
            } else {
                self.skills.remove(id);
            }
        }
    }

    /// The form [`prefrontal_core_store::catalog_plan::Signature`] keeps.
    pub(super) fn signature(&self) -> BTreeMap<String, String> {
        let mut pins = self.guides.clone();
        pins.extend(
            self.skills
                .iter()
                .map(|(id, pin)| (id.clone(), pin.package.clone())),
        );
        pins
    }
}

/// What the pending mark knows about the plugin skills to pin.
pub(super) enum PluginUpdate {
    /// Nothing yet: list them now.
    List,
    Listed(PluginPins),
    /// They changed while they were listed. Leave them out of the comparison;
    /// the change itself causes another one.
    Changed,
}

/// Whether `key` is the guide key of `package`, at any version of its tag.
fn is_guide_of(package: &str, key: &str) -> bool {
    key.rsplit_once("-v")
        .and_then(|(_, version)| version.parse().ok())
        .and_then(|version| plugin_capability_tag(package, version))
        .is_some_and(|tag| capability_knowhow_id(&tag) == key)
}

fn unmatched_guide(row: &SkillRow) -> bool {
    row.guide_key.is_none() && matches!(row.location, Some(Location::Plugin { guide: true, .. }))
}

impl ManagerRuntime {
    /// The plugin skills the prompt should name, from one listing. Refuses
    /// only when the plugins changed while they were listed.
    pub(super) async fn resolve_plugin_pins(
        &self,
        agent: &str,
        configured: &persona::Configured,
        installed: &InstalledPackages,
        row: Option<&AgentConfiguration>,
        root: &Path,
    ) -> Result<PluginPins, ErrorBody> {
        let lists = &configured.lists;
        if !can_pin(lists, row) {
            return Ok(PluginPins::default());
        }
        let Some(agent_row) = self.store.get_agent_row(agent).map_err(store_refusal)? else {
            return Ok(PluginPins::default());
        };
        let stored = row.cloned();
        let items = choices(&configured.persona, &stored);
        let resolved = self
            .resolved_skills(&agent_row, Some(root), installed, lists, items)
            .await;
        let unread = resolved
            .unread_plugins
            .ok_or_else(|| refusal("plugin_delivery_unavailable"))?;
        self.desired_plugin_pins(agent, &resolved.inventory, lists, items, &unread)
    }

    /// A pin the applied plan names stays while its package can't be read:
    /// dropping it would rewrite the prompt now, and again when the package is
    /// back. The person's saved choice and the persona still decide.
    pub(super) fn desired_plugin_pins(
        &self,
        agent: &str,
        inventory: &Inventory,
        lists: &PersonaLists,
        items: &[AgentConfigurationItem],
        unread: &UnreadPlugins,
    ) -> Result<PluginPins, ErrorBody> {
        let applied = self
            .store
            .applied_catalog_plan(agent)
            .map_err(store_refusal)?
            .map(|plan| plan.plugin_pins)
            .unwrap_or_default();
        let mut pins = PluginPins::default();
        for row in inventory.rows().filter(|row| row.pin_in_prompt()) {
            // Without the grants, a guide can't be matched to its key. Don't
            // name it a second time as an ordinary skill.
            if *unread == UnreadPlugins::All
                && unmatched_guide(row)
                && !applied.contains_key(row.view.id.as_str())
            {
                continue;
            }
            pins.set(row, true);
        }
        let saved = skills::choices::stored(items);
        let stays = |key: &str, choice: Option<Delivery>, without_choice: bool| {
            persona_requires(lists, key)
                || choice.map_or(
                    without_choice || persona_defaults_to_pin(lists, key),
                    |choice| choice == Delivery::Pinned,
                )
        };
        for (key, value) in &applied {
            if inventory.alias_owner(key).is_some() {
                continue;
            }
            if is_row_id_key(key) {
                let choice = saved.skills.get(key).copied();
                if unread.may_hide(value) && stays(key, choice, false) {
                    let pin = PluginSkillPin {
                        package: value.clone(),
                        text: None,
                    };
                    pins.skills.insert(key.clone(), pin);
                }
                continue;
            }
            let hidden = match unread {
                UnreadPlugins::All => true,
                UnreadPlugins::Packages(packages) => {
                    packages.iter().any(|package| is_guide_of(package, key))
                }
            };
            let choice = saved
                .plugin_guides
                .iter()
                .find(|(package, _)| is_guide_of(package, key))
                .map(|(_, choice)| *choice);
            // A guide saved under its row ID can't be told apart while it's
            // unlisted. Any pinned row ID that nothing else explains may be it.
            let may_be_pinned = || {
                saved.skills.iter().any(|(id, choice)| {
                    *choice == Delivery::Pinned
                        && is_row_id_key(id)
                        && !applied.contains_key(id)
                        && inventory.row(id).is_none_or(unmatched_guide)
                })
            };
            if hidden && stays(key, choice, may_be_pinned()) {
                pins.guides.insert(key.clone(), value.clone());
            }
        }
        pins.incomplete = !unread.is_empty()
            && (saved.skills.iter().any(|(id, choice)| {
                *choice == Delivery::Pinned
                    && is_row_id_key(id)
                    && !applied.contains_key(id)
                    && inventory.row(id).is_none_or(unmatched_guide)
            }) || saved.plugin_guides.iter().any(|(package, choice)| {
                *choice == Delivery::Pinned
                    && !pins.guides.keys().any(|key| is_guide_of(package, key))
            }));
        Ok(pins)
    }
}

pub(crate) fn access_changed(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    agent: &str,
    _package: &str,
) -> Result<(), crate::bus::event_readers::ReadFailure> {
    let row = store
        .agent_configuration(agent)
        .map_err(|error| crate::bus::event_readers::ReadFailure::Retry(error.to_string()))?;
    // A grant can change which guide identities are available, even when the
    // saved pin uses an opaque row ID rather than the package name.
    if has_pins(row.as_ref()) {
        crate::plan_refresh_requests::REQUESTS.enqueue(agent);
    }
    Ok(())
}
