use prefrontal_base::fetch_plan::head_tool_groups::{is_coarse_tag, COARSE_GROUPS};
use prefrontal_base::skill_inventory::is_row_id_key;
use prefrontal_core_store::agent_configuration::{
    AgentConfiguration, AgentConfigurationItem, ConfigurationItemKind, PersonaOptionValues,
};

use super::super::PersonaLists;

/// Whether a Fonso with this persona can use an ability that it chose itself.
pub(in crate::agent_configuration) fn uses_ability(lists: &PersonaLists, id: &str) -> bool {
    // The Tools page can save a capability the private persona did not name.
    !lists.private_catalog_defaults
        || lists.private_catalog_base
        || lists.capabilities.iter().any(|item| {
            item.capability == id
                || is_coarse_tag(id) && COARSE_GROUPS.contains(&item.capability.as_str())
        })
        || is_coarse_tag(id) && lists.protected_head_tools
}

pub(super) fn filter_saved_rows(lists: &PersonaLists, saved: &mut Option<AgentConfiguration>) {
    if !lists.private_catalog_defaults {
        return;
    }
    if let Some(saved) = saved {
        saved.items.retain(|row| {
            let id = row.item_id.as_str();
            match row.kind {
                ConfigurationItemKind::Capability => uses_ability(lists, id),
                ConfigurationItemKind::Flow => {
                    lists.flows.iter().any(|item| item.package == id)
                        || lists.catalog_flows.iter().any(|item| item.package == id)
                }
                ConfigurationItemKind::Skill => {
                    is_row_id_key(id) || lists.skills.iter().any(|item| item.skill == id)
                }
                ConfigurationItemKind::Plugin => true,
            }
        });
    }
}

pub(super) fn has_choice(
    lists: &PersonaLists,
    rows: &[AgentConfigurationItem],
    options: &PersonaOptionValues,
) -> bool {
    rows.iter().any(|row| row.kind.chooses_tools(&row.item_id))
        || lists.options.iter().any(|option| {
            options
                .get(&option.id)
                .is_some_and(|id| option.values.iter().any(|value| &value.id == id))
        })
}
