use prefrontal_base::agent_hire::catalog::Review;
use prefrontal_base::persona::revision::SourceRevisionPayload;
use prefrontal_base::skill_inventory::PackageRevision;
use prefrontal_core_store::agent_configuration::{
    ConfigurationChange, ConfigurationItemKind, InitialAgentConfiguration,
};

use super::{hire_titles, model, persona, ManagerRuntime, PersonaId, PersonaLists};

pub struct ReviewedHireConfiguration {
    pub initial: InitialAgentConfiguration,
    pub titles: Vec<Option<String>>,
}

impl ManagerRuntime {
    pub async fn reviewed_catalog_hire_configuration(
        &self,
        review: &Review,
        root: Option<&str>,
        changes: &[ConfigurationChange],
    ) -> Result<Option<ReviewedHireConfiguration>, &'static str> {
        let Some(source) = self
            .persona
            .catalog_consumer()
            .and_then(|consumer| consumer.checked_persona(review.package(), review.version()))
        else {
            return Ok(None);
        };
        let lists = persona::from_revision(&source).map_err(|_| "store_error")?;
        validate_declared(&lists, changes)?;
        let (initial, inventory) = self
            .initial_configuration_for_lists(
                PersonaId {
                    id: review.package().into(),
                    version: Some(review.version().into()),
                },
                &lists,
                root,
                changes,
                Some((review, &source)),
            )
            .await?;
        let rows = inventory.read_without_skills(&lists, &[]);
        let titles = changes
            .iter()
            .map(|change| match change.kind {
                ConfigurationItemKind::Capability => {
                    hire_titles::section_title(&rows, "capabilities", "tag", &change.id)
                }
                ConfigurationItemKind::Skill => package_title(review, "skill", &change.id),
                ConfigurationItemKind::Flow => package_title(review, "flow", &change.id),
                ConfigurationItemKind::Plugin => None,
            })
            .map(|title| title.filter(|title| !title.is_empty()))
            .collect();
        Ok(Some(ReviewedHireConfiguration { initial, titles }))
    }
}

fn package_title(review: &Review, kind: &str, name: &str) -> Option<String> {
    review
        .packages()
        .find(|package| package["kind"] == kind && package["name"] == name)
        .and_then(|package| package["title"].as_str())
        .map(str::to_owned)
}

pub(super) fn validate_declared(
    lists: &PersonaLists,
    changes: &[ConfigurationChange],
) -> Result<(), &'static str> {
    if changes.iter().any(|change| !match change.kind {
        ConfigurationItemKind::Capability => {
            lists
                .capabilities
                .iter()
                .any(|item| item.capability == change.id)
                || model::declares_head_tool_row(lists, &change.id)
        }
        ConfigurationItemKind::Skill => lists.skills.iter().any(|item| item.skill == change.id),
        ConfigurationItemKind::Plugin => false,
        ConfigurationItemKind::Flow => {
            lists
                .catalog_flows
                .iter()
                .any(|item| item.package == change.id)
                || lists.flows.iter().any(|item| item.package == change.id)
        }
    }) {
        return Err("hire_catalog_configuration_not_supported");
    }
    Ok(())
}

pub(super) fn add_review_packages(
    inventory: &mut model::Inventory,
    lists: &PersonaLists,
    review: &Review,
    source: &SourceRevisionPayload,
) {
    // This inventory only validates choices. Nothing in it serves package
    // content or leaves this hire check before the install is published.
    for package in review
        .packages()
        .filter(|package| matches!(package["status"].as_str(), Some("added" | "updated")))
    {
        let Some(name) = package["name"].as_str() else {
            continue;
        };
        match package["kind"].as_str() {
            Some("skill") if lists.skills.iter().any(|skill| skill.skill == name) => {
                let pin = source
                    .catalog_pin
                    .as_ref()
                    .and_then(|pin| pin.skills.iter().find(|skill| skill.name == name));
                inventory.catalog.add_reviewed(
                    name,
                    PackageRevision {
                        version: package["version"].as_str().unwrap_or_default().into(),
                        manifest_sha256: pin
                            .map(|pin| pin.manifest_sha256.clone())
                            .unwrap_or_default(),
                        archive_sha256: pin
                            .map(|pin| pin.archive_sha256.clone())
                            .unwrap_or_default(),
                    },
                );
            }
            Some("flow") => {
                inventory.installed_catalog_flows.insert(
                    name.into(),
                    model::CatalogFlowText {
                        title: package["title"].as_str().map(str::to_owned),
                        summary: package["summary"].as_str().map(str::to_owned),
                    },
                );
            }
            _ => {}
        }
    }
}
