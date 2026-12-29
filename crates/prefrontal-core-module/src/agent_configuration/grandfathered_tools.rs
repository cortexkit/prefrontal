use prefrontal_base::runner_head_tools::{CEREBELLUM_HEAD_PROVIDER, PLEXUS_HEAD_PROVIDER};
use prefrontal_core_store::agent_configuration::{
    AgentConfiguration, AgentConfigurationItem, ConfigurationDelivery, ConfigurationItemChange,
    ConfigurationItemKind,
};
use subc_protocol::ErrorBody;

use super::{
    model::{Inventory, State},
    plan::runner_capability_group,
    PersonaLists, RequestedChange,
};

// 2026-12-30T00:00:00Z. Every computer uses the same hire boundary so moving a
// head agent cannot give it default tools that it did not have before the move.
pub(super) const TOOL_CHOICE_CUTOFF_MS: i64 = 1_798_588_800_000;

pub(super) fn inherits_defaults(created_at_ms: i64, stored: Option<&AgentConfiguration>) -> bool {
    created_at_ms < TOOL_CHOICE_CUTOFF_MS
        && !stored.is_some_and(|row| {
            row.items
                .iter()
                .any(|item| item.kind == ConfigurationItemKind::Capability)
        })
}

pub(super) fn inherited_choices(
    inventory: &Inventory,
    lists: &PersonaLists,
) -> Vec<AgentConfigurationItem> {
    let declared = |tag: &str| {
        lists.capabilities.iter().any(|entry| {
            entry.capability == tag
                || inventory.alias_target(&entry.capability) == Some(tag)
                || runner_capability_group(&entry.capability) == Some(tag)
        })
    };
    inventory
        .grandfathered_capabilities
        .iter()
        .filter_map(|(tag, providers)| {
            if declared(tag) || inventory.alias_target(tag).is_some() {
                return None;
            }
            let offered = inventory.capabilities.get(tag)?;
            let (module, names, candidate) = providers.iter().find_map(|(module, names)| {
                if prefrontal_core::is_self(module)
                    || module == "magic-context"
                    || matches!(
                        module.as_str(),
                        CEREBELLUM_HEAD_PROVIDER | PLEXUS_HEAD_PROVIDER
                    ) && runner_capability_group(tag).is_none()
                    || inventory.all_or_nothing.contains(module)
                {
                    return None;
                }
                let candidate = offered
                    .get(module)
                    .filter(|candidate| candidate.state != State::ProviderMissing)?;
                candidate
                    .tools
                    .iter()
                    .any(|tool| names.contains(&tool.name))
                    .then_some((module, names, candidate))
            })?;
            let unticked_tools: Vec<_> = candidate
                .tools
                .iter()
                .filter(|tool| !names.contains(&tool.name))
                .map(|tool| tool.name.clone())
                .collect();
            Some(AgentConfigurationItem {
                kind: ConfigurationItemKind::Capability,
                item_id: tag.clone(),
                checked: true,
                delivery: Some(ConfigurationDelivery::Direct),
                served_by: Some(module.clone()),
                unticked_tools: (!unticked_tools.is_empty()).then_some(unticked_tools),
                incarnation: None,
                settings: None,
            })
        })
        .collect()
}

pub(super) fn validate_first_edit(
    inventory: &Inventory,
    lists: &PersonaLists,
    stored: &[AgentConfigurationItem],
    edits: &[RequestedChange],
) -> Result<Vec<ConfigurationItemChange>, ErrorBody> {
    let inherited = inherited_choices(inventory, lists);
    let mut before = stored.to_vec();
    before.extend(inherited.iter().cloned());
    let mut changes = inventory.validate(lists, &before, edits)?;
    // The first tool edit ends inheritance for the agent. Save the other
    // defaults in the same write so the agent keeps those tools.
    let untouched = inherited
        .into_iter()
        .filter(|row| {
            !changes.iter().any(|change| match change {
                ConfigurationItemChange::Set(item) => {
                    item.kind == row.kind && item.item_id == row.item_id
                }
                ConfigurationItemChange::Remove { kind, item_id } => {
                    *kind == row.kind && *item_id == row.item_id
                }
            })
        })
        .map(ConfigurationItemChange::Set)
        .collect::<Vec<_>>();
    changes.extend(untouched);
    Ok(changes)
}
