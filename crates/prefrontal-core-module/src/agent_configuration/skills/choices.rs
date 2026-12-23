use prefrontal_base::skill_inventory::{Delivery, LegacyKey, SkillRow, StoredChoices};
use prefrontal_core_store::agent_configuration::{
    AgentConfigurationItem, ConfigurationDelivery, ConfigurationItemChange, ConfigurationItemKind,
};

pub(in crate::agent_configuration) fn stored(items: &[AgentConfigurationItem]) -> StoredChoices {
    let mut choices = StoredChoices::default();
    for item in items {
        let choices = match item.kind {
            ConfigurationItemKind::Skill => &mut choices.skills,
            ConfigurationItemKind::Plugin => &mut choices.plugin_guides,
            _ => continue,
        };
        let delivery = match (item.checked, item.delivery) {
            (false, _) if item.kind == ConfigurationItemKind::Skill => Delivery::Off,
            (true, Some(ConfigurationDelivery::Pinned)) => Delivery::Pinned,
            (true, Some(ConfigurationDelivery::Search)) => Delivery::Search,
            _ => continue,
        };
        choices.insert(item.item_id.clone(), delivery);
    }
    choices
}

pub(in crate::agent_configuration) fn item(
    kind: ConfigurationItemKind,
    item_id: String,
    delivery: Delivery,
) -> AgentConfigurationItem {
    AgentConfigurationItem {
        kind,
        item_id,
        incarnation: None,
        checked: delivery != Delivery::Off,
        delivery: match delivery {
            Delivery::Off => None,
            Delivery::Search => Some(ConfigurationDelivery::Search),
            Delivery::Pinned => Some(ConfigurationDelivery::Pinned),
        },
        served_by: None,
        unticked_tools: None,
        settings: None,
    }
}

/// Plan one validated canonical save. The edit handler supplies token, policy,
/// and replay checks before applying the entire result in one transaction.
pub(in crate::agent_configuration) fn canonical_change(
    row: &SkillRow,
    requested: Option<Delivery>,
) -> Vec<ConfigurationItemChange> {
    if row.bound_legacy_choices.is_empty() && requested == row.canonical_override {
        return Vec::new();
    }
    let item_id = row.view.id.as_str().to_owned();
    let mut changes = Vec::new();
    if let Some(delivery) = requested {
        changes.push(ConfigurationItemChange::Set(item(
            ConfigurationItemKind::Skill,
            item_id,
            delivery,
        )));
    } else if row.canonical_override.is_some() {
        changes.push(ConfigurationItemChange::Remove {
            kind: ConfigurationItemKind::Skill,
            item_id,
        });
    }
    changes.extend(row.bound_legacy_choices.iter().map(|key| {
        let (kind, item_id) = match key {
            LegacyKey::Skill(key) => (ConfigurationItemKind::Skill, key),
            LegacyKey::PluginGuide(key) => (ConfigurationItemKind::Plugin, key),
        };
        ConfigurationItemChange::Remove {
            kind,
            item_id: item_id.clone(),
        }
    }));
    changes
}
