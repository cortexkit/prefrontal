//! `persona.flows.list` and `persona.flows.override` for the flows a persona
//! lists by their Catalog name. Both use what the configuration page uses: the
//! list takes its rows, and the override makes its change. A second reader or
//! writer of that state would sooner or later disagree with the page.

use prefrontal_base::catalog_consumer::InstalledFlows;
use prefrontal_base::persona_flows_ops::{
    flow_mandatory, CatalogFlow, CatalogFlowOverride, ConfiguredFlows, Served,
};
use prefrontal_core_store::agent_registry::AgentRow;
use prefrontal_core_store::flow_instance::InstanceOverride;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::model::{self, Inventory};
use super::{
    check_persona_ready, choices, persona, refusal, store_refusal, ChangeRequest, ManagerRuntime,
};

#[cfg(test)]
mod tests;

/// Another edit can commit between reading the revision and taking the head
/// lock. The person didn't name a revision here, so the change is tried again.
const STALE_ATTEMPTS: usize = 3;

impl ManagerRuntime {
    /// `may_configure` says whether the route may call `agent.configure`, which
    /// is what an override of a Catalog flow does.
    pub async fn dispatch_persona_flows(
        &self,
        method: &str,
        params: Value,
        route_session: Option<&str>,
        attested_operator: bool,
        may_configure: bool,
    ) -> Result<Value, ErrorBody> {
        let served = self.flows.dispatch_persona_flows(
            method,
            params,
            route_session,
            attested_operator,
            |agent| self.configured_flows(agent),
        )?;
        match served {
            Served::Reply(reply) => Ok(reply),
            Served::CatalogOverride(_) if !may_configure => {
                Err(refusal("operator_carrier_required"))
            }
            Served::CatalogOverride(change) => self.override_catalog_flow(change).await,
        }
    }

    fn configured_flows(&self, agent: &AgentRow) -> Result<ConfiguredFlows, ErrorBody> {
        let stored = self
            .store
            .agent_configuration(&agent.agent_id)
            .map_err(store_refusal)?;
        let installed = self.installed_packages();
        let configured = persona::configured(&self.store, agent, &installed, stored.as_ref())?;
        if configured.source == persona::Source::Unready {
            return Err(refusal("persona_unavailable"));
        }
        let lists = &configured.lists;
        let catalog = if lists.catalog_flows.is_empty() {
            Vec::new()
        } else {
            let mut inventory = Inventory::default();
            self.read_catalog_flow_inventory(&mut inventory, Some(agent))?;
            let packages = self.read_flow_switches(&mut inventory, agent, &configured)?;
            inventory.persona_catalog_flows(
                lists,
                choices(&configured.persona, &stored),
                packages.as_deref(),
            )
        };
        Ok(ConfiguredFlows {
            mandatory: model::mandatory_flows(lists),
            catalog,
        })
    }

    /// Everything that decides an automation's switch on the configuration
    /// page. Returns the flow packages installed on this computer, when a
    /// Catalog consumer is attached.
    pub(super) fn read_flow_switches(
        &self,
        inventory: &mut Inventory,
        agent: &AgentRow,
        configured: &persona::Configured,
    ) -> Result<Option<std::sync::Arc<InstalledFlows>>, ErrorBody> {
        let lists = &configured.lists;
        inventory.read_persona_flow_inventory(
            &self.store,
            Some(agent),
            lists,
            !matches!(configured.source, persona::Source::Catalog { .. }),
        )?;
        let installed = self
            .persona
            .catalog_consumer()
            .map(|catalog| catalog.installed_flows());
        if let Some(installed) = &installed {
            inventory.hide_catalog_editions_of_persona_flows(&self.store, lists, installed)?;
            inventory.add_installed_catalog_flows(lists, installed);
        }
        inventory.flow_edits_blocked = check_persona_ready(&configured.source).is_err()
            || self.check_configuration_hire(&agent.agent_id).is_err()
            || self
                .store
                .check_agent_configuration_movable(&agent.agent_id)
                .is_err();
        for package in inventory.catalog_flow_status.desired.keys() {
            if self
                .check_flow_change_pending(&agent.agent_id, package)
                .is_err()
            {
                inventory.pending_flow_edits.insert(package.clone());
            }
        }
        Ok(installed)
    }

    async fn override_catalog_flow(&self, change: CatalogFlowOverride) -> Result<Value, ErrorBody> {
        let checked = match change.value {
            InstanceOverride::Disabled if change.mandatory => return Err(flow_mandatory()),
            InstanceOverride::Disabled => false,
            InstanceOverride::Clear => true,
        };
        let request_key = format!(
            "persona-flows-override:{}",
            prefrontal_base::llm_runner_consumer::service_items::mint_uuid_like()
        );
        for attempt in 1.. {
            let revision = self
                .store
                .agent_configuration(&change.agent_id)
                .map_err(store_refusal)?
                .map_or(0, |row| row.revision);
            let request: ChangeRequest = serde_json::from_value(json!({
                "agentId": change.agent_id,
                "expectedRevision": revision,
                "requestKey": request_key,
                "changes": [{"kind": "flow", "id": change.package, "checked": checked}],
            }))
            .map_err(|_| refusal("invalid_params"))?;
            match self.configure_agent(request).await {
                Ok(_) => break,
                Err(error) if error.code == "configuration_changed" && attempt < STALE_ATTEMPTS => {
                }
                Err(mut error) => {
                    // This tools path returns the existing refusal, not the
                    // app's passed-on causes.
                    if error.code == "flow_change_refused" {
                        if let Some(detail) = error.detail.as_mut().and_then(Value::as_object_mut) {
                            detail.remove("causes");
                        }
                    }
                    return Err(error);
                }
            }
        }
        Ok(change.reply())
    }
}

impl Inventory {
    /// The configuration page's rows for the flows the persona lists by their
    /// Catalog name, with Automations' last answer about each copy.
    fn persona_catalog_flows(
        &self,
        lists: &super::PersonaLists,
        stored: &[prefrontal_core_store::agent_configuration::AgentConfigurationItem],
        packages: Option<&InstalledFlows>,
    ) -> Vec<CatalogFlow> {
        let page = self.read_without_skills(lists, stored);
        let rows = page["flows"].as_array().map_or(&[][..], Vec::as_slice);
        lists
            .catalog_flows
            .iter()
            .filter_map(|flow| {
                let row = rows.iter().find(|row| row["package"] == flow.package)?;
                let status = self.catalog_flow_status.get(&flow.package);
                Some(CatalogFlow {
                    package: flow.package.clone(),
                    package_version: packages
                        .and_then(|packages| packages.get(&flow.package))
                        .map(|package| package.version.clone()),
                    wanted: self.wants_flow(lists, stored, &flow.package),
                    can_turn_on: row["can_turn_on"] == true,
                    can_turn_off: row["can_turn_off"] == true,
                    flow_ids: self
                        .persona_flow_ids
                        .get(&flow.package)
                        .cloned()
                        .unwrap_or_default(),
                    answer: status.and_then(|status| status.state.clone()),
                    error: status.and_then(|status| status.error.clone()),
                    template: status.is_some_and(|status| status.template),
                })
            })
            .collect()
    }
}
