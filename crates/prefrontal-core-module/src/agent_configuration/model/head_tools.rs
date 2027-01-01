use std::collections::BTreeMap;

use prefrontal_base::fetch_plan::head_tool_groups::{
    self, COARSE_GROUPS, GROUPS, MEETINGS, NOTIFY, SAY,
};
use prefrontal_base::persona::manifest::{CapabilityDelivery, PersonaCapability, PersonaNeed};
use prefrontal_core::MODULE_ID;
use prefrontal_core_store::agent_configuration::{
    AgentConfigurationItem, ConfigurationDelivery::Direct, ConfigurationItemChange,
    ConfigurationItemKind::Capability,
};

use super::{Candidate, Inventory, PersonaLists, State, Tool};

#[cfg(test)]
mod tests;

pub(in crate::agent_configuration) fn declares_head_tool_row(
    lists: &PersonaLists,
    tag: &str,
) -> bool {
    head_tool_groups::is_group(tag)
        && page_capabilities(lists).is_some_and(|rows| rows.iter().any(|row| row.capability == tag))
}

pub(super) fn native_group(lists: &PersonaLists, tag: &str) -> bool {
    if lists.protected_head_tools {
        // Unlike the legacy groups, meetings are opt-in even on a protected head.
        tag == MEETINGS
            && lists
                .capabilities
                .iter()
                .any(|row| row.capability == tag && row.need != PersonaNeed::Mandatory)
    } else {
        head_tool_groups::is_group(tag)
    }
}

pub(in crate::agent_configuration) fn page_capabilities(
    lists: &PersonaLists,
) -> Option<Vec<PersonaCapability>> {
    if !lists
        .capabilities
        .iter()
        .any(|row| head_tool_groups::is_prefrontal_tag(&row.capability))
    {
        return None;
    }
    let reply = lists.options.iter().any(|option| {
        option
            .values
            .iter()
            .any(|value| value.message_tool.is_some())
    });
    let mut rows: Vec<PersonaCapability> = Vec::new();
    for row in &lists.capabilities {
        let tag = row.capability.as_str();
        if !head_tool_groups::is_prefrontal_tag(tag) {
            rows.push(row.clone());
            continue;
        }
        if lists.protected_head_tools && !native_group(lists, tag) {
            if head_tool_groups::has_legacy_selection(tag) {
                rows.push(row.clone());
            }
            continue;
        }
        let tags = if head_tool_groups::is_coarse_tag(tag) {
            COARSE_GROUPS
        } else if head_tool_groups::is_group(tag) {
            std::slice::from_ref(&tag)
        } else {
            continue;
        };
        for &tag in tags {
            if reply && matches!(tag, NOTIFY | SAY) {
                continue;
            }
            if let Some(existing) = rows.iter_mut().find(|row| row.capability == tag) {
                existing.need = existing.need.max(row.need);
            } else {
                rows.push(PersonaCapability {
                    capability: tag.into(),
                    need: row.need,
                    default_delivery: CapabilityDelivery::Direct,
                });
            }
        }
    }
    rows.retain(|row| {
        row.need != PersonaNeed::Mandatory || !head_tool_groups::is_prefrontal_tag(&row.capability)
    });
    Some(rows)
}

impl Inventory {
    pub(in crate::agent_configuration) fn add_native_head_groups(&mut self, lists: &PersonaLists) {
        // The accepted catalog may omit unchecked tools, or still serve an old
        // persona. Show the owned group's full membership from the registry.
        for &(tag, tools) in GROUPS {
            if !native_group(lists, tag) {
                continue;
            }
            self.capability_aliases.remove(tag);
            self.preferred.insert(tag.into(), MODULE_ID.into());
            self.capabilities.insert(
                tag.into(),
                BTreeMap::from([(
                    MODULE_ID.into(),
                    Candidate {
                        tools: tools
                            .iter()
                            .map(|name| Tool {
                                name: (*name).into(),
                                codemode: false,
                                classic: true,
                            })
                            .collect(),
                        state: State::Served,
                        can_defer: false,
                        guide: None,
                    },
                )]),
            );
        }
    }
}

fn is_coarse_row(row: &AgentConfigurationItem) -> bool {
    row.kind == Capability && head_tool_groups::is_coarse_tag(&row.item_id)
}

fn group_choice(coarse: &AgentConfigurationItem, tag: &str) -> AgentConfigurationItem {
    AgentConfigurationItem {
        kind: Capability,
        item_id: tag.into(),
        incarnation: None,
        checked: coarse.checked,
        delivery: Some(Direct),
        served_by: Some(MODULE_ID.into()),
        unticked_tools: coarse.unticked_tools.as_ref().map(|tools| {
            tools
                .iter()
                .filter(|name| head_tool_groups::group_for_tool(name) == Some(tag))
                .cloned()
                .collect()
        }),
        settings: None,
    }
}

fn has_row(rows: &[AgentConfigurationItem], tag: &str) -> bool {
    rows.iter()
        .any(|row| row.kind == Capability && row.item_id == tag)
}

pub(super) fn project_choices(lists: &PersonaLists, stored: &mut Vec<AgentConfigurationItem>) {
    if let Some(coarse) = stored
        .iter()
        .find(|row| !lists.protected_head_tools && is_coarse_row(row))
        .cloned()
    {
        for &tag in COARSE_GROUPS {
            if !has_row(stored, tag) {
                stored.push(group_choice(&coarse, tag));
            }
        }
    }
    for row in stored
        .iter_mut()
        .filter(|row| row.kind == Capability && native_group(lists, &row.item_id))
    {
        row.served_by = Some(MODULE_ID.into());
        row.delivery = Some(Direct);
    }
}

pub(super) fn expand_coarse(
    lists: &PersonaLists,
    saved: &[AgentConfigurationItem],
    changed: &mut Vec<ConfigurationItemChange>,
) {
    if lists.protected_head_tools || !changed.iter().any(|change| matches!(change,
        ConfigurationItemChange::Set(row) if row.kind == Capability && COARSE_GROUPS.contains(&row.item_id.as_str())
    )) {
        return;
    }
    let Some(coarse) = saved.iter().find(|row| is_coarse_row(row)) else {
        return;
    };
    for &tag in COARSE_GROUPS {
        if !has_row(saved, tag) && !changed.iter().any(|change| {
            matches!(change,
                ConfigurationItemChange::Set(row) if row.kind == Capability && row.item_id == tag
            )
        }) {
            changed.push(ConfigurationItemChange::Set(group_choice(coarse, tag)));
        }
    }
    changed.extend(saved.iter().filter(|row| is_coarse_row(row)).map(|row| {
        ConfigurationItemChange::Remove {
            kind: Capability,
            item_id: row.item_id.clone(),
        }
    }));
}
