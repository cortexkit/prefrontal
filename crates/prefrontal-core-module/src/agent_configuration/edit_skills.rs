use std::collections::BTreeSet;

use prefrontal_base::persona::manifest::SkillDelivery;
use prefrontal_base::skill_inventory::{
    is_row_id_key, Delivery, Inventory, LegacyKey, Location, SkillRow, SourceKind,
};
use prefrontal_core_store::agent_configuration::{
    ConfigurationFingerprint, ConfigurationItemChange, ConfigurationItemKind,
    ConfigurationSkillReplay,
};
use subc_protocol::ErrorBody;

use super::{
    plugin_delivery::PluginPins, refusal, skills::choices, Change, ChangeRequest, RequestedChange,
    RequestedDelivery,
};

#[cfg(all(test, feature = "test-support"))]
mod tests;

pub(super) fn is_skill(change: &RequestedChange) -> bool {
    matches!(
        change.kind,
        ConfigurationItemKind::Skill | ConfigurationItemKind::Plugin
    )
}

enum Address<'a> {
    Row(&'a str),
    BareTick(&'a str, bool),
    Legacy(LegacyKey),
}

impl<'a> Address<'a> {
    fn of(change: &'a RequestedChange) -> Self {
        use ConfigurationItemKind::{Plugin, Skill};
        match change.kind {
            Skill if is_row_id_key(&change.id) => Self::Row(&change.id),
            Skill if change.delivery.is_none() && !change.id.contains(['/', '\\', ':']) => {
                if let Some(checked) = change.checked {
                    Self::BareTick(&change.id, checked)
                } else {
                    Self::Legacy(LegacyKey::Skill(change.id.clone()))
                }
            }
            Skill => Self::Legacy(LegacyKey::Skill(change.id.clone())),
            Plugin => Self::Legacy(LegacyKey::PluginGuide(change.id.clone())),
            _ => unreachable!("only skill and guide changes have a skill address"),
        }
    }
}

pub(super) struct Batch<'a> {
    request: &'a ChangeRequest,
    canonical: bool,
    legacy: bool,
}

fn edits(request: &ChangeRequest) -> impl Iterator<Item = &RequestedChange> {
    request.changes.iter().filter_map(|change| match change {
        Change::Local(change) if is_skill(change) => Some(change),
        _ => None,
    })
}

impl<'a> Batch<'a> {
    pub(super) fn new(request: &'a ChangeRequest) -> Self {
        let mut batch = Self {
            request,
            canonical: false,
            legacy: false,
        };
        for edit in edits(request) {
            match Address::of(edit) {
                Address::Row(_) => batch.canonical = true,
                Address::Legacy(_) | Address::BareTick(..) => batch.legacy = true,
            }
        }
        batch
    }

    pub(super) fn fingerprint(
        &self,
        target: &str,
    ) -> Result<Option<ConfigurationFingerprint>, ErrorBody> {
        if !self.canonical && !self.legacy {
            return Ok(None);
        }
        ConfigurationFingerprint::new(
            target,
            self.request.expected_revision,
            self.request.skill_inventory_revision.as_deref(),
            &self.request.change_payload,
        )
        .map(Some)
        .map_err(super::store_refusal)
    }

    pub(super) fn replay<'b>(
        &self,
        fingerprint: &'b ConfigurationFingerprint,
    ) -> ConfigurationSkillReplay<'b> {
        if self.canonical {
            ConfigurationSkillReplay::Canonical(fingerprint)
        } else {
            ConfigurationSkillReplay::Legacy(fingerprint)
        }
    }

    pub(super) fn check_format(&self) -> Result<(), ErrorBody> {
        if self.canonical && (self.legacy || self.request.skill_inventory_revision.is_none()) {
            return Err(refusal("skill_inventory_stale"));
        }
        for edit in edits(self.request).filter(|edit| edit.kind == ConfigurationItemKind::Plugin) {
            plugin_delivery(edit)?;
        }
        Ok(())
    }

    pub(super) fn validate(&self, inventory: &Inventory) -> Result<ValidatedEdits, ErrorBody> {
        let mut rows = Vec::new();
        let mut absent_id = false;
        for edit in edits(self.request) {
            let address = Address::of(edit);
            let row = match &address {
                Address::Row(id) => match inventory.row(id) {
                    Some(row) if row.location.is_some() => row,
                    Some(_) => return Err(refusal("skill_source_unavailable")),
                    None => {
                        absent_id = true;
                        continue;
                    }
                },
                Address::BareTick(name, _) => {
                    bare_file(inventory, name).ok_or_else(|| refusal("skill_legacy_file_id"))?
                }
                Address::Legacy(key) => inventory
                    .verified_legacy_row(key)
                    .ok_or_else(|| refusal("skill_source_unavailable"))?,
            };
            rows.push((row, address, edit));
        }

        // A missing opaque ID cannot be attributed to an unread source. If
        // discovery was incomplete, refuse without claiming that the ID changed.
        if absent_id
            && !inventory.unavailable_sources.is_empty()
            && self.request.skill_inventory_revision.as_deref() != Some(&inventory.revision)
        {
            return Err(refusal("skill_source_unavailable"));
        }
        if absent_id
            || (self.canonical
                && self.request.skill_inventory_revision.as_deref() != Some(&inventory.revision))
        {
            return Err(refusal("skill_inventory_stale"));
        }

        let mut seen = BTreeSet::new();
        if !rows.iter().all(|(row, _, _)| seen.insert(&row.view.id)) {
            return Err(refusal("invalid_params"));
        }

        let mut validated = ValidatedEdits::default();
        for (row, address, edit) in rows {
            match address {
                Address::Row(_) => {
                    let wanted = canonical_delivery(edit)?;
                    if let Some(delivery) = wanted {
                        check_allowed(row, delivery)?;
                    }
                    validated
                        .writes
                        .extend(choices::canonical_change(row, wanted));
                    let effective = wanted.unwrap_or(match row.view.default {
                        SkillDelivery::Pinned => Delivery::Pinned,
                        SkillDelivery::Search => Delivery::Search,
                    });
                    validated.plugin(row, effective);
                }
                Address::Legacy(LegacyKey::PluginGuide(package)) => {
                    let delivery = plugin_delivery(edit)?;
                    check_allowed(row, delivery)?;
                    if row.canonical_override.is_some() {
                        validated
                            .writes
                            .extend(choices::canonical_change(row, Some(delivery)));
                    } else {
                        validated
                            .writes
                            .push(ConfigurationItemChange::Set(choices::item(
                                ConfigurationItemKind::Plugin,
                                package,
                                delivery,
                            )));
                    }
                    validated.plugin(row, delivery);
                }
                Address::Legacy(LegacyKey::Skill(key)) => {
                    if row.canonical_override.is_some() {
                        return Err(refusal("skill_inventory_stale"));
                    }
                    if let Some(delivery) = legacy_delivery(edit, row)? {
                        validated
                            .writes
                            .push(ConfigurationItemChange::Set(choices::item(
                                ConfigurationItemKind::Skill,
                                key,
                                delivery,
                            )));
                    }
                }
                Address::BareTick(_, checked) => {
                    check_fields(edit)?;
                    if row.mandatory() {
                        if !checked {
                            return Err(refusal("item_locked"));
                        }
                        continue;
                    }
                    let delivery = if checked { ticked(row) } else { Delivery::Off };
                    validated
                        .writes
                        .extend(choices::canonical_change(row, Some(delivery)));
                }
            }
        }
        Ok(validated)
    }
}

#[derive(Default)]
pub(super) struct ValidatedEdits {
    pub(super) writes: Vec<ConfigurationItemChange>,
    plugin_pins: Vec<(SkillRow, bool)>,
}

impl ValidatedEdits {
    pub(super) fn keep_package_incarnations(
        &mut self,
        installed: &prefrontal_base::catalog_install::InstalledPackages,
    ) {
        for write in &mut self.writes {
            if let ConfigurationItemChange::Set(item) = write {
                if item.kind == ConfigurationItemKind::Skill
                    && super::model::is_catalog(&item.item_id)
                {
                    item.incarnation = installed
                        .pins()
                        .find(|pin| pin.name == item.item_id)
                        .and_then(|pin| pin.incarnation.clone());
                }
            }
        }
    }

    pub(super) fn changes_plugins(&self) -> bool {
        !self.plugin_pins.is_empty()
    }

    fn plugin(&mut self, row: &SkillRow, delivery: Delivery) {
        if matches!(row.location, Some(Location::Plugin { .. })) {
            let pinned =
                delivery == Delivery::Pinned && (!row.mandatory() || row.explicit_in_persona);
            self.plugin_pins.push((row.clone(), pinned));
        }
    }

    pub(super) fn apply_plugin_pins(&self, existing: &mut PluginPins) {
        for (row, pinned) in &self.plugin_pins {
            existing.set(row, *pinned);
        }
    }
}

fn bare_file<'a>(inventory: &'a Inventory, name: &str) -> Option<&'a SkillRow> {
    if inventory.unavailable_sources.iter().any(|source| {
        matches!(
            source.kind,
            SourceKind::Project | SourceKind::Shared | SourceKind::Package
        )
    }) {
        return None;
    }
    let mut files = inventory
        .rows()
        .filter(|row| row.file_alias.as_deref() == Some(name));
    let file = files.next()?;
    if files.next().is_some() {
        return None;
    }
    // Bare reads apply precedence, but a checkbox selection in the older app
    // must not choose between sources. Check for packages even if a file shadows them.
    let package_collision = inventory.rows().any(|row| {
        row.view.id != file.view.id
            && row.location.is_some()
            && row.catalog_package.as_deref().is_some_and(|package| {
                package
                    .split_once('/')
                    .is_some_and(|(_, tail)| tail == name)
                    || prefrontal_base::catalog_skill::mapped_id(package).is_ok_and(|id| id == name)
            })
    });
    (!package_collision).then_some(file)
}

fn check_fields(edit: &RequestedChange) -> Result<(), ErrorBody> {
    if edit.served_by.is_some() || edit.unticked_tools.is_some() || edit.settings.is_some() {
        return Err(refusal("invalid_params"));
    }
    Ok(())
}

fn canonical_delivery(edit: &RequestedChange) -> Result<Option<Delivery>, ErrorBody> {
    check_fields(edit)?;
    if edit.checked.is_some() {
        return Err(refusal("invalid_params"));
    }
    match edit.delivery {
        Some(RequestedDelivery::Default) => Ok(None),
        Some(RequestedDelivery::Off) => Ok(Some(Delivery::Off)),
        Some(RequestedDelivery::Search) => Ok(Some(Delivery::Search)),
        Some(RequestedDelivery::Pinned) => Ok(Some(Delivery::Pinned)),
        Some(RequestedDelivery::Direct) => Err(refusal("delivery_not_allowed")),
        None => Err(refusal("invalid_params")),
    }
}

fn plugin_delivery(edit: &RequestedChange) -> Result<Delivery, ErrorBody> {
    check_fields(edit)?;
    if edit.checked.is_some() {
        return Err(refusal("invalid_params"));
    }
    match edit.delivery {
        Some(RequestedDelivery::Search) => Ok(Delivery::Search),
        Some(RequestedDelivery::Pinned) => Ok(Delivery::Pinned),
        _ => Err(refusal("delivery_not_allowed")),
    }
}

/// An older app only sends a tick. It turns the skill on without losing a pin.
fn ticked(row: &SkillRow) -> Delivery {
    if [row.view.effective, row.view.saved_override].contains(&Some(Delivery::Pinned)) {
        Delivery::Pinned
    } else {
        Delivery::Search
    }
}

fn legacy_delivery(edit: &RequestedChange, row: &SkillRow) -> Result<Option<Delivery>, ErrorBody> {
    use RequestedDelivery as Wire;
    if edit.served_by.is_some() {
        return Err(refusal("served_by_unknown"));
    }
    check_fields(edit)?;
    let delivery = match (edit.checked, edit.delivery) {
        (_, Some(Wire::Direct | Wire::Default)) => return Err(refusal("delivery_not_allowed")),
        (Some(false), None | Some(Wire::Off)) | (None, Some(Wire::Off)) => Delivery::Off,
        (None | Some(true), Some(Wire::Search)) => Delivery::Search,
        (None | Some(true), Some(Wire::Pinned)) => Delivery::Pinned,
        (Some(true), None) => ticked(row),
        (None, None) => return Ok(None),
        _ => return Err(refusal("invalid_params")),
    };
    if row.mandatory() {
        return if delivery == Delivery::Pinned {
            Ok(None)
        } else {
            Err(refusal("item_locked"))
        };
    }
    check_allowed(row, delivery)?;
    Ok(Some(delivery))
}

fn check_allowed(row: &SkillRow, delivery: Delivery) -> Result<(), ErrorBody> {
    // Keeping a previously saved pin that exceeds the limit needs no additional slot.
    if row.view.allowed.contains(&delivery)
        || (!row.mandatory() && Some(delivery) == row.view.saved_override)
    {
        Ok(())
    } else {
        Err(refusal("delivery_not_allowed"))
    }
}
