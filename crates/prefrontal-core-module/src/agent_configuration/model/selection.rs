use prefrontal_base::fetch_plan::head_selection::{
    skill_pin_text, HeadSelection, SelectedCapability,
};

use super::*;

impl Inventory {
    pub(in crate::agent_configuration) fn head_selection(
        &self,
        lists: &PersonaLists,
        stored: &[AgentConfigurationItem],
    ) -> Result<HeadSelection, ErrorBody> {
        self.head_selection_using_skills(lists, stored, None)
    }

    pub(in crate::agent_configuration) fn head_selection_using_skills(
        &self,
        lists: &PersonaLists,
        stored: &[AgentConfigurationItem],
        resolved: Option<&prefrontal_base::skill_inventory::Inventory>,
    ) -> Result<HeadSelection, ErrorBody> {
        let mut selection = HeadSelection::default();
        let mut owners = BTreeMap::new();
        let catalog_pins = resolved
            .is_none()
            .then(|| self.catalog.effective(lists, stored));
        for item in items(lists, self, stored) {
            if item.kind == Skill && resolved.is_some() {
                continue;
            }
            if item.kind == Skill && is_catalog(item.id) {
                // Only the ranked pins within the limit reach the prompt; the
                // rest of the reachable catalog skills stay in search.
                if catalog_pins
                    .as_ref()
                    .is_some_and(|pins| pins.pinned(item.id))
                    && (lists.explicit_skills.contains(item.id) || !item.locked())
                {
                    let title = self
                        .catalog
                        .served
                        .get(item.id)
                        .and_then(|skill| skill.title.as_deref())
                        .unwrap_or(item.id);
                    selection
                        .pinned_skills
                        .insert(item.id.to_owned(), title.to_owned());
                }
                continue;
            }
            let choice = item.choice(stored);
            let projected = self.project(&item, &choice);
            if !choice.checked && !projected.magic_context_locked {
                continue;
            }
            match item.kind {
                Capability => {
                    let delivery = projected
                        .delivery
                        .filter(|delivery| projected.deliveries.contains(delivery))
                        .or_else(|| projected.deliveries.first().copied())
                        .unwrap_or(Direct);
                    let mut tools = BTreeSet::new();
                    for (module, name) in enabled_tools(&choice, &projected) {
                        if owners
                            .insert(name.to_owned(), module.to_owned())
                            .is_some_and(|old| old != module)
                        {
                            return Err(refusal("tool_name_clash"));
                        }
                        tools.insert(name.to_owned());
                    }
                    if tools.is_empty() && item.locked() {
                        // Hooks aren't tools, so the selection has no entry for them.
                        self.met_by_hooks(item.id)?;
                        continue;
                    }
                    let guide = projected
                        .candidate
                        .and_then(|candidate| candidate.guide.as_ref());
                    let state = projected
                        .candidate
                        .map_or(State::ProviderMissing, |candidate| candidate.state);
                    selection.capabilities.insert(
                        item.id.to_owned(),
                        SelectedCapability {
                            delivery,
                            state,
                            provider: projected.module.map(str::to_owned),
                            tools,
                            title: (delivery == Pinned)
                                .then(|| capability_text(item.id, guide).0.to_owned()),
                        },
                    );
                }
                Skill
                    if projected.delivery == Some(Pinned)
                        && (lists.explicit_skills.contains(item.id) || !item.locked()) =>
                {
                    let title = self
                        .skills
                        .get(item.id)
                        .and_then(Option::as_deref)
                        .unwrap_or(item.id);
                    selection
                        .pinned_skills
                        .insert(item.id.to_owned(), title.to_owned());
                }
                _ => {}
            }
        }
        if let Some(resolved) = resolved {
            for row in resolved.rows().filter(|row| row.pin_in_prompt()) {
                let key = row
                    .catalog_package
                    .as_deref()
                    .filter(|key| {
                        resolved
                            .alias_owner(key)
                            .is_some_and(|owner| owner.view.id == row.view.id)
                    })
                    .unwrap_or_else(|| resolved.reference_for(row));
                selection.pinned_skills.insert(
                    key.to_owned(),
                    skill_pin_text(&row.view.title, &row.view.description),
                );
            }
        }
        Ok(selection)
    }

    /// Whether a module's hooks meet a mandatory capability that no selected
    /// tool meets.
    fn met_by_hooks(&self, tag: &str) -> Result<(), ErrorBody> {
        let has_tools = self
            .capabilities
            .get(tag)
            .is_some_and(|modules| modules.values().any(|module| !module.tools.is_empty()));
        match self.without_tools.get(tag) {
            Some(Ok(())) => Ok(()),
            Some(Err(unserved)) if !has_tools => Err(unserved.refusal()),
            // A module has such tools, but none that this configuration selects.
            _ => Err(Unserved::new(tag).refusal()),
        }
    }
}
