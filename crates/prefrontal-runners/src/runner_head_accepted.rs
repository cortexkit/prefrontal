use super::{error, providers, Pass};
use crate::fetch_plan::{
    capability::{ProviderCatalog, REPOSITORY_READ},
    head_selection::{CatalogPreset, HeadSelection, SelectedCapability},
    plan::{composed_tool_names, composed_tools, PlanItem, AFT_PROVIDER},
    preflight::{manifest_from_answer, Manifest, TOOLS_MISSING_PARAM},
    provider::ProviderObservations,
};
use cortexkit_role_tool_provider::catalog::CapabilityGuide;
use prefrontal_core_store::{
    agent_configuration::ConfigurationDelivery,
    runner_head::RunnerHeadBinding,
    runner_head_typed::{ProviderAbsence, ToolDefinitions},
    AlfonsoCoreStore,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use subc_protocol::ErrorBody;

/// The plan a head's runner last accepted, read before a refresh is composed.
///
/// A provider that restarts can't say which tools it serves. Leaving it out of
/// the new plan would send the runner a change that nobody made, so a refresh
/// composes such a provider from what this plan records about it.
#[derive(Clone)]
pub struct AcceptedHead {
    applied: Value,
    accepted: Value,
    selection: Option<HeadSelection>,
    applied_unknown: bool,
    absences: BTreeMap<String, ProviderAbsence>,
    definitions: ToolDefinitions,
    now_ms: i64,
}

/// One provider as an accepted plan records it.
pub struct AcceptedProvider {
    /// The tool item. For a provider whose tools all run in programs, the item
    /// its recorded program request describes.
    pub item: PlanItem,
    /// The item's place among the plan's tool items.
    pub position: Option<usize>,
    pub upfront: Vec<String>,
    /// The tools the runner offers directly.
    pub direct: BTreeSet<String>,
    /// Every tool the plan offers from this provider, direct or in programs.
    pub manifest: Manifest,
    /// Whether the recorded request filters the provider's tools.
    pub filters_tools: bool,
    /// Whether the recorded request keeps some tools out of the direct catalog.
    pub filters_direct: bool,
    /// Whether the recorded request lets the provider leave out tools it no longer serves.
    pub omits_unserved: bool,
}

impl AcceptedHead {
    pub fn load(
        store: &AlfonsoCoreStore,
        binding: &RunnerHeadBinding,
        now_ms: i64,
    ) -> Result<Self, ErrorBody> {
        let pass = Pass::load(store, binding)?;
        let agent = &binding.agent_id;
        let generation = store
            .typed_runner_head_latest_accepted(agent)
            .map_err(error)?
            .unwrap_or(0);
        Ok(Self {
            applied: pass.applied_body()?,
            accepted: binding.plan.clone(),
            selection: HeadSelection::from_plan(&binding.plan).ok().flatten(),
            applied_unknown: pass.head.details.applied_plan_unknown,
            absences: store
                .typed_runner_head_provider_absence(agent)
                .map_err(error)?,
            definitions: store
                .runner_head_tool_snapshot(agent, generation)
                .map_err(error)?
                .unwrap_or_default(),
            now_ms,
        })
    }

    pub fn selection(&self) -> Option<&HeadSelection> {
        self.selection.as_ref()
    }

    pub fn step_transform_items(&self) -> Vec<Value> {
        self.accepted["step_transform_items"]
            .as_array()
            .cloned()
            .unwrap_or_default()
    }

    /// The providers that `observations` found unavailable, but not for long
    /// enough, or not surely enough, to remove their tools.
    pub fn retained(&self, observations: &ProviderObservations) -> BTreeSet<String> {
        providers::decide(
            &mut self.absences.clone(),
            providers::PriorPlans {
                applied: &self.applied,
                accepted: &self.accepted,
                applied_unknown: self.applied_unknown,
            },
            observations,
            &BTreeSet::new(),
            self.now_ms,
            false,
        )
    }

    pub fn provider(&self, module: &str) -> Option<AcceptedProvider> {
        let item = providers::head_tool_item(&self.accepted, module);
        let program = self
            .selection
            .as_ref()
            .and_then(|selection| selection.runner_provider_request(module));
        let request = item
            .map(CatalogPreset::from_wire_item)
            .or_else(|| program.cloned())?;
        let requests = [Some(&request), program];
        let requested = |param: &str| {
            requests
                .iter()
                .flatten()
                .any(|request| request.params.contains_key(param))
        };
        let (filters_tools, filters_direct, omits_unserved) = (
            requested("tools"),
            requested("direct"),
            requested(TOOLS_MISSING_PARAM),
        );
        Some(AcceptedProvider {
            manifest: self.manifest(module, item)?,
            filters_tools,
            filters_direct,
            omits_unserved,
            position: self.accepted["tool_items"]
                .as_array()
                .and_then(|items| items.iter().position(|item| item["provider"] == module)),
            direct: composed_tool_names(&self.accepted, module)
                .map(str::to_owned)
                .collect(),
            upfront: item
                .and_then(|item| item["upfront"].as_array())
                .into_iter()
                .flatten()
                .filter_map(|name| name.as_str().map(str::to_owned))
                .collect(),
            item: PlanItem {
                provider: module.to_owned(),
                preset: request.preset,
                params: request.params,
                optional: item.is_some_and(|item| item["optional"] == true),
            },
        })
    }

    /// The repository provider the head can't work without, while it is retained.
    pub(crate) fn repository(
        &self,
        observations: &ProviderObservations,
    ) -> Option<ProviderCatalog> {
        let reads = |tool: &Value| {
            tool["capabilities"]
                .as_array()
                .is_some_and(|tags| tags.iter().any(|tag| tag == REPOSITORY_READ))
        };
        let direct = self.accepted["composition"]["providers"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|provider| provider["provider"].as_str())
            .find(|module| composed_tools(&self.accepted, module).any(reads));
        let module = direct
            .or_else(|| {
                self.selection
                    .as_ref()?
                    .capabilities
                    .get(REPOSITORY_READ)?
                    .provider
                    .as_deref()
            })
            .unwrap_or(AFT_PROVIDER);
        if !self.retained(observations).contains(module) {
            return None;
        }
        let provider = self.provider(module)?;
        Some(ProviderCatalog {
            module: module.to_owned(),
            preset: provider.item.preset,
            manifest: provider.manifest,
        })
    }

    fn capabilities<'a>(
        &'a self,
        module: &'a str,
    ) -> impl Iterator<Item = (&'a String, &'a SelectedCapability)> {
        self.selection
            .iter()
            .flat_map(|selection| &selection.capabilities)
            .filter(move |(_, capability)| capability.provider.as_deref() == Some(module))
    }

    /// The catalog the provider would have to answer for the accepted plan to
    /// come out again.
    fn manifest(&self, module: &str, item: Option<&Value>) -> Option<Manifest> {
        let mut tools: BTreeMap<&str, Value> = composed_tools(&self.accepted, module)
            .filter_map(|tool| {
                let name = tool["name"].as_str()?;
                // Without a stored definition, allow only the delivery the tool
                // had: whether it supports another one isn't known.
                let entry = json!({"name": name, "capabilities": tool["capabilities"], "modes": ["classic"]});
                Some((name, entry))
            })
            .collect();
        for (tag, capability) in self.capabilities(module) {
            let mode = if capability.delivery == ConfigurationDelivery::Direct {
                "classic"
            } else {
                "codemode"
            };
            for name in &capability.tools {
                let entry = tools
                    .entry(name)
                    .or_insert_with(|| json!({"name": name, "capabilities": [], "modes": [mode]}));
                if let Some(tags) = entry["capabilities"].as_array_mut() {
                    if !tags.iter().any(|known| known == tag) {
                        tags.push(json!(tag));
                    }
                }
            }
        }
        for (name, entry) in &mut tools {
            if let Some(definition) = self
                .definitions
                .get(*name)
                .filter(|definition| definition["module"] == module)
            {
                *entry = definition.clone();
            }
        }
        let tools: Vec<_> = tools.into_values().collect();
        let mut manifest = manifest_from_answer(module, &json!({"tools": tools})).ok()?;
        // A provider can leave out a requested tool that it no longer serves.
        let composed: BTreeSet<_> = composed_tool_names(&self.accepted, module).collect();
        manifest.omitted = item
            .and_then(|item| item["params"]["direct"].as_array())
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .filter(|name| !composed.contains(name))
            .map(str::to_owned)
            .collect();
        manifest.capability_guides = self
            .capabilities(module)
            .filter_map(|(tag, capability)| {
                let guide: CapabilityGuide =
                    serde_json::from_value(json!({"title": capability.title.as_ref()?})).ok()?;
                Some((tag.clone(), guide))
            })
            .collect();
        Some(manifest)
    }
}
