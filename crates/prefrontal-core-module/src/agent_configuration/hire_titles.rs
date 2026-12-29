//! Display names for the changes on a hire proposal card. Names come from the
//! same configuration rows `agent.configuration` serves, so the card and the
//! configuration page never show different names for one item.

use prefrontal_base::agent_hire::persona::Resolved;
use prefrontal_base::catalog_blob::BlobCache;
use prefrontal_base::skill_inventory::{Inventory as SkillInventory, Location};
use prefrontal_core_store::agent_configuration::{ConfigurationChange, ConfigurationItemKind};
use serde_json::Value;

use super::{persona, skills};
use crate::manager_runtime::ManagerRuntime;

impl ManagerRuntime {
    /// Resolves one display title per proposed change, by change index. Items
    /// that `agent.configuration` does not list as a row return `None`, and an
    /// unavailable inventory leaves titles absent rather than refusing a proposal.
    pub async fn hire_configuration_titles(
        &self,
        selected: &Resolved,
        root: Option<&str>,
        changes: &[ConfigurationChange],
    ) -> Vec<Option<String>> {
        if changes.is_empty() {
            return Vec::new();
        }
        let installed = self.installed_packages();
        let catalog_persona = matches!(selected, Resolved::Catalog(_));
        let lists = match selected {
            Resolved::Catalog(package) => persona::catalog(&package.package, &installed)
                .ok()
                .flatten()
                .map(|configured| configured.lists),
            Resolved::Local { version, .. } => match selected.local_payload() {
                Ok(Some(source)) => self
                    .initial_local_persona_lists(&version.digest, &source.payload)
                    .ok(),
                Ok(None) => None,
                Err(error) => {
                    tracing::debug!(code = %error.code, "could not read persona lists for hire titles");
                    None
                }
            },
        }
        .unwrap_or_default();

        let Ok(mut inventory) = self
            .configuration_inventory(
                None,
                None,
                root,
                &lists,
                &installed,
                super::inventory::ToolInventory::Standard,
            )
            .await
        else {
            return vec![None; changes.len()];
        };
        if let Err(error) =
            inventory.read_persona_flow_inventory(&self.store, None, &lists, !catalog_persona)
        {
            tracing::debug!(code = %error.code, "could not read persona flow rows for hire titles");
        }
        if let Some(catalog) = self.persona.catalog_consumer() {
            let installed_flows = catalog.installed_flows();
            if let Err(error) = inventory.hide_catalog_editions_of_persona_flows(
                &self.store,
                &lists,
                &installed_flows,
            ) {
                tracing::debug!(code = %error.code, "could not hide catalog flow copies for hire titles");
            }
            inventory.add_installed_catalog_flows(&lists, &installed_flows);
        }

        // Assemble the capability, flow and skill rows the way `agent.configuration`
        // does, then read each row's `title` rather than repeating its rules.
        let mut reply = inventory.read_without_skills(&lists, &[]);
        let scan_root = root.map(std::path::PathBuf::from);
        let cache = BlobCache::for_database(&self.core_ctx.sqlite_path);
        let local = tokio::task::spawn_blocking(move || {
            skills::local_sources(scan_root.as_deref(), Some(&cache))
        })
        .await
        .unwrap_or_default();
        let packages = skills::packages(&installed, &lists);
        let resolved = skills::resolve_local(None, local, packages, &lists, &[]);
        skills::view::legacy(&mut reply, &resolved, None);

        changes
            .iter()
            .map(|change| {
                let title = match change.kind {
                    ConfigurationItemKind::Capability => {
                        section_title(&reply, "capabilities", "tag", &change.id)
                    }
                    ConfigurationItemKind::Flow => {
                        section_title(&reply, "flows", "package", &change.id)
                    }
                    ConfigurationItemKind::Skill => skill_title(&reply, &resolved, &change.id),
                    ConfigurationItemKind::Plugin => None,
                };
                title.filter(|title| !title.is_empty())
            })
            .collect()
    }
}

pub(super) fn section_title(reply: &Value, field: &str, key: &str, id: &str) -> Option<String> {
    [&reply[field], &reply["other"][field]]
        .into_iter()
        .filter_map(Value::as_array)
        .flatten()
        .find(|row| row[key].as_str() == Some(id))
        .and_then(|row| row["title"].as_str())
        .map(str::to_owned)
}

fn skill_title(reply: &Value, resolved: &SkillInventory, id: &str) -> Option<String> {
    for section in [reply, &reply["other"]] {
        if let Some(title) = section["skills"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|row| row["id"].as_str() == Some(id))
            .and_then(|row| row["title"].as_str())
        {
            return Some(title.to_owned());
        }
    }
    // `skillInventory` rows carry the inventory row id while legacy skill rows
    // carry `reference_for`; both name the same `agent.configuration` skill.
    resolved
        .row(id)
        .filter(|row| !matches!(row.location, Some(Location::Plugin { .. })))
        .map(|row| row.view.title.clone())
}
