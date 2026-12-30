use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use cortexkit_role_tool_provider::{capability, CATALOG_DIRECT, CATALOG_TOOLS};
use prefrontal_base::basal_core_client::TemplateChoices;
use prefrontal_base::catalog_consumer::InstalledFlows;
use prefrontal_base::catalog_install::InstalledPackages;
use prefrontal_base::fetch_plan::capability::{REPOSITORY_READ, WEB_SEARCH};
use prefrontal_base::fetch_plan::context_provider;
use prefrontal_base::fetch_plan::head_selection::{CatalogPreset, HeadSelection};
use prefrontal_base::fetch_plan::plan::{
    context_provider_params, ComposedTool, SessionKind, AFT_PROVIDER,
};
use prefrontal_base::fetch_plan::preflight::{
    catalog_claims_tool_provider, manifest_from_answer, missing_tool_provider_claim, Discovery,
    Manifest, MissingToolProviderClaim, PreflightPort, Preflighter,
};
use prefrontal_base::fetch_plan::production::{
    head_preflighter, planned_core_manifest, shared_preflighter,
};
use prefrontal_base::flow_package_resolve::embedded;
use prefrontal_base::flow_relay::FlowScopeDirectory;
use prefrontal_base::persona::manifest::CatalogTier;
use prefrontal_base::persona_flows_ops::{confirmed_binding, is_bare_template, PersonaFlowCopy};
use prefrontal_base::runner_head_tools::{
    is_cerebellum_head_tool, is_plexus_head_search, ABILITY_USE, CEREBELLUM_HEAD_PROVIDER,
    CEREBELLUM_HEAD_TOOLS, PLEXUS_HEAD_PROVIDER, PLEXUS_HEAD_SEARCH,
};
use prefrontal_core_store::agent_configuration::{AgentConfigurationItem, ConfigurationItemKind};
use prefrontal_core_store::agent_registry::{AgentRole, AgentRow};
use prefrontal_core_store::catalog_flow::mapped_id;
use prefrontal_core_store::flow_instance::instance_flow_id;
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Map, Value};
use subc_protocol::ErrorBody;

use super::model::{
    AppliedCapabilities, Candidate, CatalogFlowText, CatalogSkills, FlowInfo, FlowRuns, Inventory,
    State, Tool,
};
use super::{store_refusal, ManagerRuntime, PersonaLists};

#[cfg(test)]
mod tests;

struct InventoryProviders<'a, P, Q> {
    modules: Option<&'a [Value]>,
    shared: &'a Preflighter<P>,
    scoped_head: Option<&'a Preflighter<Q>>,
}

const LEGACY_WEB_SEARCH: &str = "plexus:web.search/v1";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ToolInventory {
    Standard,
    AppliedDefaults,
    Configured,
    Grandfathered { applied_defaults: bool },
}

impl ToolInventory {
    fn offers_runner_tools(self) -> bool {
        matches!(self, Self::Configured | Self::Grandfathered { .. })
    }
}

impl Inventory {
    pub(super) fn add_installed_catalog_flows(
        &mut self,
        lists: &PersonaLists,
        installed: &InstalledFlows,
    ) {
        for (package, flow) in installed {
            let listed = lists
                .catalog_flows
                .iter()
                .any(|flow| &flow.package == package);
            if !listed
                && !self.ability_flows.contains_key(package)
                && (self.flows.contains_key(package)
                    || mapped_id(package).is_some_and(|id| self.flows.contains_key(&id)))
            {
                continue;
            }
            self.installed_catalog_flows.insert(
                package.clone(),
                CatalogFlowText {
                    title: flow.title.clone(),
                    summary: flow.summary.clone(),
                },
            );
        }
    }

    /// Keeps what a persona file can name: tools, and installed catalog flows
    /// and skills, also those another package brought. Flow templates without a
    /// package and skills from a folder have no name a persona could give.
    pub(super) fn only_nameable_by_a_persona(
        &mut self,
        lists: &PersonaLists,
        installed: &InstalledPackages,
    ) {
        self.flows.clear();
        self.skills.clear();
        self.catalog.offer_all(installed, lists);
        self.installed_catalog_flows = installed
            .flows()
            .unwrap_or_default()
            .iter()
            .map(|(name, flow)| {
                let text = CatalogFlowText {
                    title: flow.title.clone(),
                    summary: flow.summary.clone(),
                };
                (name.clone(), text)
            })
            .collect();
    }

    pub(super) fn hide_catalog_editions_of_persona_flows(
        &mut self,
        store: &AlfonsoCoreStore,
        lists: &PersonaLists,
        installed: &InstalledFlows,
    ) -> Result<(), ErrorBody> {
        if installed.is_empty() {
            return Ok(());
        }
        let declared: BTreeSet<_> = lists
            .flows
            .iter()
            .map(|flow| flow.package.as_str())
            .chain(lists.catalog_flows.iter().map(|flow| flow.package.as_str()))
            .collect();
        let mut replacements = BTreeSet::new();
        for flow in &lists.flows {
            let replacement = store
                .builtin_flow_replacement(&flow.package)
                .map_err(store_refusal)?
                .or_else(|| {
                    if flow.winning_tier == CatalogTier::Registry
                        && embedded::read(&flow.package, flow.version, "manifest.json").is_ok()
                    {
                        mapped_id(&format!("@cortexkit/flow-{}", flow.package))
                    } else {
                        None
                    }
                });
            replacements.extend(replacement);
        }
        for package in installed.keys() {
            let Some(template) = mapped_id(package) else {
                continue;
            };
            if replacements.contains(&template) {
                // The installed package and the Basal template are two ways the same extra can appear.
                self.hidden_catalog_flow_editions.extend(
                    [package.as_str(), template.as_str()]
                        .into_iter()
                        .filter(|id| !declared.contains(id))
                        .map(str::to_owned),
                );
            }
        }
        Ok(())
    }

    pub(super) fn read_persona_flow_inventory(
        &mut self,
        store: &AlfonsoCoreStore,
        agent: Option<&AgentRow>,
        lists: &PersonaLists,
        use_embedded: bool,
    ) -> Result<(), ErrorBody> {
        let bindings = match agent {
            Some(agent) if lists.flows.iter().any(|flow| flow.instance.is_some()) => store
                .persona_flow_bindings(&agent.agent_id)
                .map_err(store_refusal)?,
            _ => Vec::new(),
        };
        let now = crate::clock::now_ms();
        for flow in &lists.flows {
            if use_embedded && flow.winning_tier == CatalogTier::Registry {
                let manifest = embedded::read(&flow.package, flow.version, "manifest.json")
                    .ok()
                    .and_then(|text| serde_json::from_str::<Value>(text).ok());
                if let Some((info, manifest)) = self.flows.get_mut(&flow.package).zip(manifest) {
                    if let Some(title) = manifest["title"].as_str() {
                        info.title = Some(title.to_owned());
                    }
                    if let Some(summary) = manifest["purpose"].as_str() {
                        info.summary = Some(summary.to_owned());
                    }
                }
            }
            let version = i64::try_from(flow.version).map_err(store_refusal)?;
            let ids = if let Some(instance) = &flow.instance {
                let binding = confirmed_binding(
                    &bindings,
                    &flow.package,
                    version,
                    agent.and_then(|agent| agent.project_id.as_deref()),
                    instance,
                    now,
                );
                PersonaFlowCopy::Bound(binding).flow_ids()
            } else {
                let registration = store
                    .flow_package(&flow.package, version)
                    .map_err(store_refusal)?;
                if is_bare_template(flow, registration.as_ref(), use_embedded)
                    || self
                        .flows
                        .get(&flow.package)
                        .is_some_and(|info| info.template)
                {
                    continue;
                }
                let row = agent
                    .map(|agent| {
                        store.flow_instance(&instance_flow_id(&flow.package, &agent.agent_id))
                    })
                    .transpose()
                    .map_err(store_refusal)?
                    .flatten();
                if row.as_ref().is_some_and(|row| row.disabled) {
                    self.disabled_persona_flows.insert(flow.package.clone());
                }
                PersonaFlowCopy::Plain(row.as_ref()).flow_ids()
            };
            self.persona_flow_ids.insert(flow.package.clone(), ids);
        }
        for flow in &lists.catalog_flows {
            let ids =
                agent
                    .zip(mapped_id(&flow.package))
                    .map_or_else(Vec::new, |(agent, mapped)| {
                        PersonaFlowCopy::Catalog {
                            mapped_package: &mapped,
                            agent_id: &agent.agent_id,
                            ensured: self
                                .catalog_flow_status
                                .copy_is_ensured(&flow.package, &mapped),
                        }
                        .flow_ids()
                    });
            self.persona_flow_ids.insert(flow.package.clone(), ids);
        }
        Ok(())
    }
}

impl ManagerRuntime {
    pub(super) async fn configuration_inventory(
        &self,
        agent: Option<&AgentRow>,
        binding: Option<&RunnerHeadBinding>,
        initial_root: Option<&str>,
        lists: &PersonaLists,
        installed: &InstalledPackages,
        tool_inventory: ToolInventory,
    ) -> Result<Inventory, ErrorBody> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(mut inventory) = super::test_support::inventory(lists) {
            inventory.catalog = CatalogSkills::from_installed(installed, lists);
            inventory.catalog_flow_provider = Some(State::NeedsSetup);
            self.read_catalog_flow_inventory(&mut inventory, agent)?;
            inventory.add_native_head_groups(lists);
            return Ok(inventory);
        }
        let catalog = self.daemon_catalog_modules().await;
        let machine = self
            .store
            .get_local_machine_binding()
            .map_err(store_refusal)?;
        let machine = machine.as_ref().map_or("", |machine| &machine.machine_id);
        let preflighter = shared_preflighter(self.connection_file(), machine);
        let scoped_head = binding
            .and_then(|binding| self.store.resolve_head_scope(&binding.native_session).ok())
            .filter(|scope| agent.is_some_and(|agent| agent.agent_id == scope.agent_id))
            .map(|scope| head_preflighter(self.connection_file(), machine, scope));
        let mut inventory = self
            .configuration_inventory_from_catalog(
                agent,
                binding,
                initial_root,
                lists,
                installed,
                tool_inventory,
                InventoryProviders {
                    modules: catalog.as_deref().ok(),
                    shared: &preflighter,
                    scoped_head: scoped_head.as_ref(),
                },
            )
            .await?;
        inventory.add_native_head_groups(lists);
        Ok(inventory)
    }

    async fn configuration_inventory_from_catalog<P: PreflightPort, Q: PreflightPort>(
        &self,
        agent: Option<&AgentRow>,
        binding: Option<&RunnerHeadBinding>,
        initial_root: Option<&str>,
        lists: &PersonaLists,
        installed: &InstalledPackages,
        tool_inventory: ToolInventory,
        providers: InventoryProviders<'_, P, Q>,
    ) -> Result<Inventory, ErrorBody> {
        let modules = providers.modules.unwrap_or_default();
        let preflighter = providers.shared;
        let address: Option<Value> = agent
            .and_then(|agent| agent.residence.as_ref())
            .and_then(|residence| serde_json::from_str(&residence.address_json).ok());
        let usable = |path: &&Path| path.is_absolute() && *path != Path::new("/");
        let root = [
            binding.map(|b| b.project_root.as_str()),
            initial_root,
            address
                .as_ref()
                .and_then(|address| address["project_root"].as_str()),
        ]
        .into_iter()
        .flatten()
        .map(Path::new)
        .find(usable);
        let resolved = match (root, agent) {
            (None, Some(agent)) => self.inventory_head_folder(agent).await,
            (None, None) => self.inventory_preview_folder(),
            _ => None,
        };
        let root = root.or_else(|| resolved.as_deref().map(Path::new).filter(usable));
        let plan = binding
            .map(|binding| {
                prefrontal_base::fetch_plan::head_selection::applied_head_plan(&self.store, binding)
                    .map_err(store_refusal)
            })
            .transpose()?;
        let legacy_without_plan =
            matches!(tool_inventory, ToolInventory::Grandfathered { .. }) && plan.is_none();
        let plan_items: Vec<_> = plan
            .iter()
            .flat_map(|plan| plan["tool_items"].as_array().into_iter().flatten())
            .filter_map(|item| {
                let provider =
                    prefrontal_core::identity::canonical_module(item["provider"].as_str()?);
                Some((provider, item))
            })
            .collect();
        let selection = plan
            .as_deref()
            .and_then(|plan| HeadSelection::from_plan(plan).ok().flatten());
        let absence = match agent {
            Some(agent) => self
                .store
                .typed_runner_head_provider_absence(&agent.agent_id)
                .map_err(store_refusal)?,
            None => Default::default(),
        };
        let retained: BTreeSet<_> = absence
            .iter()
            .filter(|(provider, _)| provider.as_str() != prefrontal_core::LEGACY_MODULE_ID)
            .filter(|(_, row)| {
                row.diagnostics
                    .as_ref()
                    .is_some_and(|diagnostic| diagnostic.action == "retain_previous")
            })
            .map(|(provider, _)| provider.clone())
            .chain(
                modules
                    .iter()
                    .filter(|module| module["ready"] == false)
                    .filter_map(|module| module["module_id"].as_str().map(str::to_owned)),
            )
            .collect();
        let mut inventory = Inventory {
            skills: prefrontal_base::knowhow::installed_titles(root)
                .map(|(id, title)| (id, Some(title)))
                .collect(),
            catalog: CatalogSkills::from_installed(installed, lists),
            ..Inventory::default()
        };
        // The retiring core relay and older Plexus plans recorded only the
        // provider tag for web search. The page uses the common tag for both.
        inventory.capability_aliases.insert(
            LEGACY_WEB_SEARCH.into(),
            BTreeSet::from([WEB_SEARCH.into()]),
        );
        let mut names: BTreeSet<_> = modules
            .iter()
            .filter_map(|module| module["module_id"].as_str())
            .filter(|module| catalog_claims_tool_provider(modules, module))
            .collect();
        names.extend(plan_items.iter().map(|(provider, _)| *provider));
        names.extend(retained.iter().map(String::as_str));
        let empty = Map::new();
        let head = SessionKind::Head;
        let aft_head_params = head.aft_params();
        let aft_head_params = aft_head_params.as_object().expect("head preset params");
        // Every head's context is compacted. Without the flag the provider answers for
        // a session it doesn't compact, and leaves out the tools that free and expand
        // context together with their titles.
        let context_head_params = context_provider_params(true);
        let context_head_params = context_head_params
            .as_object()
            .expect("context provider params");
        let mut catalogues = futures_util::stream::FuturesUnordered::new();
        for module in names {
            let scoped_head = providers.scoped_head;
            let runner_provider = matches!(module, CEREBELLUM_HEAD_PROVIDER | PLEXUS_HEAD_PROVIDER);
            let program_catalog = selection
                .as_ref()
                .and_then(|selection| selection.runner_provider_request(module));
            let planned = plan_items
                .iter()
                .find(|(provider, _)| *provider == module)
                .map(|(_, item)| *item);
            let empty = &empty;
            let retained = &retained;
            let removal_confirmed = absence
                .get(module)
                .is_some_and(|row| row.removal().is_some());
            catalogues.push(async move {
                // Use the applied repository preset under the same head scope as
                // composition. An unscoped preflight has no project authority.
                if let (AFT_PROVIDER, Some(scoped), Some(planned)) = (module, scoped_head, planned)
                {
                    let (manifest, state, can_defer) =
                        scoped_aft_catalogue(scoped, modules, root, planned, !removal_confirmed)
                            .await;
                    return (module, manifest, state, can_defer);
                }
                let configured_runner = runner_provider && tool_inventory.offers_runner_tools();
                let daemon_unready = modules.iter().any(|entry| {
                    entry["module_id"] == module && entry["ready"] == Value::Bool(false)
                });
                // A cached catalog describes the tools, not whether the provider is running.
                let can_fetch_runner = !configured_runner
                    || !daemon_unready && missing_tool_provider_claim(modules, module).is_none();
                let mut offer = None;
                if runner_provider {
                    let request = program_catalog.cloned().or_else(|| {
                        planned.map(if configured_runner {
                            CatalogPreset::from_wire_item
                        } else {
                            CatalogPreset::from_plan_item
                        })
                    });
                    let request = if configured_runner {
                        offer = Some(runner_inventory_request(module, request));
                        offer.as_ref()
                    } else {
                        request.as_ref()
                    };
                    if let (Some(scoped), Some(root)) = (scoped_head, root) {
                        if let Some(request) = request.filter(|_| can_fetch_runner) {
                            if let Some(manifest) = inventory_preset(
                                scoped,
                                module,
                                root,
                                request.preset.as_deref().unwrap_or_default(),
                                &request.params,
                            )
                            .await
                            .filter(|manifest| !manifest.tools.is_empty())
                            {
                                return (module, Some(manifest), State::Served, false);
                            }
                        }
                    }
                }
                let discovered = inventory_discovery(preflighter, modules, module, root).await;
                // Only the repository provider receives the head's repository preset parameters.
                // Read the description after discovery has populated the cache.
                let head_params = if module == AFT_PROVIDER
                    || preflighter
                        .cache
                        .role_description(module)
                        .is_some_and(|role| {
                            role.tool_capabilities
                                .iter()
                                .any(|tag| tag == REPOSITORY_READ)
                        }) {
                    aft_head_params
                } else if modules
                    .iter()
                    .any(|entry| entry["module_id"] == module && context_provider::claims(entry))
                {
                    context_head_params
                } else {
                    empty
                };
                let selection_params =
                    inventory_selection_params(preflighter, modules, module, head_params);
                let params = planned.and_then(|item| item["params"].as_object());
                let fetched = if let (Some(root), Some(Discovery::Confirmed), true) =
                    (root, discovered, can_fetch_runner)
                {
                    if legacy_without_plan && module == AFT_PROVIDER {
                        inventory_preset(
                            preflighter,
                            module,
                            root,
                            head.aft_preset(),
                            aft_head_params,
                        )
                        .await
                    } else if let Some(offer) = offer.as_ref().filter(|_| scoped_head.is_none()) {
                        inventory_preset(
                            preflighter,
                            module,
                            root,
                            offer.preset.as_deref().unwrap_or_default(),
                            &offer.params,
                        )
                        .await
                    } else if let Some(planned) = planned.filter(|_| params.is_some()) {
                        planned_manifest(preflighter, modules, module, root, planned).await
                    } else {
                        match preflighter.manifest(module, root, "", empty, false).await {
                            Ok(default) => match preflighter.listed_preset(
                                module,
                                &default,
                                head.role_preset(),
                            ) {
                                Some(preset) => {
                                    let manifest = inventory_preset(
                                        preflighter,
                                        module,
                                        root,
                                        preset,
                                        head_params,
                                    )
                                    .await;
                                    if manifest
                                        .as_ref()
                                        .is_some_and(|manifest| manifest.tools.is_empty())
                                        && selection_params != *head_params
                                    {
                                        inventory_preset(
                                            preflighter,
                                            module,
                                            root,
                                            preset,
                                            &selection_params,
                                        )
                                        .await
                                        .or(manifest)
                                    } else {
                                        manifest
                                    }
                                }
                                None if default.tools.is_empty()
                                    && selection_params.contains_key("tools") =>
                                {
                                    inventory_preset(
                                        preflighter,
                                        module,
                                        root,
                                        "",
                                        &selection_params,
                                    )
                                    .await
                                }
                                None => {
                                    let mut default = default;
                                    preflighter
                                        .attach_inventory_guides(
                                            module,
                                            root,
                                            "",
                                            empty,
                                            &mut default,
                                        )
                                        .await;
                                    Some(default)
                                }
                            },
                            Err(_) => None,
                        }
                    }
                } else {
                    None
                };
                let fetched = fetched.filter(|manifest| !manifest.tools.is_empty());
                if fetched.is_some() {
                    return (
                        module,
                        fetched,
                        State::Served,
                        can_defer(preflighter, module),
                    );
                }
                let state = unavailable_state(
                    discovered,
                    daemon_unready,
                    retained.contains(module) || planned.is_some() && !removal_confirmed,
                );
                // Look up folderless catalogs under `/` without borrowing another folder's tools.
                let cache_root = root.unwrap_or(Path::new("/"));
                let last = |preset, params| {
                    preflighter.cache.last(&preflighter.key(
                        module,
                        cache_root,
                        preset,
                        &preflighter.catalog_params(module, params),
                    ))
                };
                let planned = planned.map(CatalogPreset::from_plan_item);
                let cached = offer
                    .as_ref()
                    .and_then(|item| last(item.preset.as_deref().unwrap_or_default(), &item.params))
                    .or_else(|| {
                        planned.as_ref().and_then(|item| {
                            last(item.preset.as_deref().unwrap_or_default(), &item.params)
                        })
                    })
                    .or_else(|| last(head.role_preset(), head_params))
                    .or_else(|| last("", empty))
                    .filter(|manifest| !manifest.tools.is_empty());
                (module, cached, state, can_defer(preflighter, module))
            });
        }
        use futures_util::StreamExt;
        while let Some((module, manifest, state, can_defer)) = catalogues.next().await {
            if let Some(manifest) = manifest.as_ref().filter(|_| state == State::Served) {
                preflighter
                    .cache
                    .remember_inventory_guides(module, manifest);
            }
            let manifest =
                manifest.or_else(|| last_applied_catalogue(module, state, plan.as_ref()?));
            if let Some(manifest) = manifest {
                if plan.is_some()
                    && state == State::Served
                    && !can_defer
                    && !prefrontal_core::is_self(module)
                    && !(tool_inventory.offers_runner_tools()
                        && matches!(module, CEREBELLUM_HEAD_PROVIDER | PLEXUS_HEAD_PROVIDER))
                    && !plan_items.iter().any(|(provider, _)| *provider == module)
                {
                    inventory.all_or_nothing.insert(module.to_owned());
                }
                add_catalogue(&mut inventory, module, &manifest, state, can_defer);
                if legacy_without_plan
                    && state == State::Served
                    && matches!(
                        module,
                        AFT_PROVIDER | CEREBELLUM_HEAD_PROVIDER | PLEXUS_HEAD_PROVIDER
                    )
                    && !(module == AFT_PROVIDER
                        && manifest.tools.iter().any(|tool| {
                            lists
                                .capabilities
                                .iter()
                                .any(|entry| tool.capabilities.contains(&entry.capability))
                        }))
                {
                    record_direct_grants(
                        &mut inventory.grandfathered_capabilities,
                        module,
                        &manifest.clone().for_classic(modules, module),
                    );
                }
            } else if let Some(role) = preflighter.cache.role_description(module) {
                for tag in role.tool_capabilities {
                    if lists.capabilities.iter().any(|item| item.capability == tag) {
                        inventory.capabilities.entry(tag).or_default().insert(
                            module.into(),
                            Candidate {
                                tools: vec![],
                                state,
                                can_defer: false,
                                guide: None,
                            },
                        );
                    }
                }
            }
        }
        if let Some(plan) = &plan {
            for provider in applied_providers(plan) {
                if let Some(module) = provider["provider"].as_str() {
                    let module = prefrontal_core::identity::canonical_module(module);
                    if let Some(manifest) = applied_manifest(module, provider) {
                        for tool in &manifest.tools {
                            let tags = page_tags(tool);
                            let groups = capability::groups(&tags);
                            remember_aliases(&mut inventory, &tags, &groups);
                        }
                    }
                }
            }
        }
        inventory.capability_guides = preflighter.cache.inventory_guides();
        for guides in inventory.capability_guides.values_mut() {
            guides.remove(crate::fetch_plan::mail::CAPABILITY);
        }
        if matches!(
            tool_inventory,
            ToolInventory::AppliedDefaults
                | ToolInventory::Grandfathered {
                    applied_defaults: true
                }
        ) && !lists.embedded_capability_defaults.is_empty()
        {
            if let Some(plan) = &plan {
                record_applied_capabilities(&mut inventory, plan, lists);
            }
        }
        for (tag, providers) in &inventory.capabilities {
            if let Some(provider) = inventory
                .applied_capabilities
                .as_ref()
                .and_then(|tags| tags.get(tag))
                .and_then(|owners| owners.keys().find(|module| providers.contains_key(*module)))
                .map(String::as_str)
                .or_else(|| {
                    plan_items
                        .iter()
                        .map(|(module, _)| *module)
                        .find(|module| providers.contains_key(*module))
                })
            {
                inventory.preferred.insert(tag.clone(), provider.into());
            } else if providers.contains_key(AFT_PROVIDER) {
                inventory.preferred.insert(tag.clone(), AFT_PROVIDER.into());
            }
        }
        let codemode = inventory
            .capabilities
            .get(prefrontal_base::persona::tool_gate::CODEMODE_CAPABILITY);
        inventory.codemode = codemode.is_some_and(|providers| {
            providers
                .values()
                .filter(|candidate| candidate.state == State::Served)
                .count()
                == 1
        });

        let present: BTreeSet<_> = modules
            .iter()
            .filter(|module| module["ready"] != false)
            .filter_map(|module| module["module_id"].as_str())
            .collect();
        let templates = if present.contains("basal") {
            self.flows
                .flow_template_tracker()
                .template_choices()
                .await
                .ok()
        } else {
            None
        };
        let basal_state = if templates.is_some() {
            State::Served
        } else if providers.modules.is_none() {
            State::CatalogUnavailable
        } else if retained.contains("basal") {
            State::ProviderDown
        } else if present.contains("basal") {
            State::CatalogUnavailable
        } else {
            State::ProviderMissing
        };
        add_flows(
            &mut inventory,
            templates,
            lists,
            &present,
            &retained,
            basal_state,
        );
        inventory.catalog_flow_provider = Some(if basal_state == State::Served {
            State::NeedsSetup
        } else {
            basal_state
        });
        self.read_catalog_flow_inventory(&mut inventory, agent)?;
        Ok(inventory)
    }

    pub(super) async fn inventory_head_folder(&self, agent: &AgentRow) -> Option<String> {
        match agent.role {
            AgentRole::Head | AgentRole::Hiree => {
                prefrontal_base::head_workspace::for_rootless_fonso(&self.store, agent)
                    .ok()
                    .flatten()
                    .map(|workspace| workspace.path)
            }
            AgentRole::WorkspaceHead if agent.terminal.is_none() => self
                .approved_workspace_start_root(agent.workspace_id.as_deref()?, None)
                .await
                .ok(),
            _ => None,
        }
    }

    fn inventory_preview_folder(&self) -> Option<String> {
        // A preview has no head scope or project folder. Use module-owned state,
        // as a rootless head does, rather than opening a real project or `/`.
        let mut path = self.store.module_data_dir().ok().flatten()?;
        for component in ["persona-preview", "workspace"] {
            path.push(component);
            prefrontal_base::private_state::create_private_dir(&path).ok()?;
        }
        path.into_os_string().into_string().ok()
    }

    pub(super) fn read_catalog_flow_inventory(
        &self,
        inventory: &mut Inventory,
        agent: Option<&AgentRow>,
    ) -> Result<(), ErrorBody> {
        if let Some(agent) = agent {
            inventory.catalog_flow_status = self
                .store
                .catalog_flow_status(&agent.agent_id)
                .map_err(store_refusal)?;
            inventory.hidden_legacy_flows = self
                .store
                .hidden_legacy_flow_choices(&agent.agent_id)
                .map_err(store_refusal)?;
            inventory.ability_flows = self
                .store
                .agent_ability_flows(&agent.agent_id)
                .map_err(store_refusal)?;
            // Automations also lists the package under its own id. Showing that
            // row too would offer a switch for what the ability decides.
            inventory.hidden_catalog_flow_editions.extend(
                inventory
                    .ability_flows
                    .keys()
                    .filter_map(|id| mapped_id(id)),
            );
        }
        Ok(())
    }
}

/// Gives every flow and skill row the pin that a persona needs to name it: an
/// exact version for `requires.packages`, or the commit and checksum that a
/// GitHub skill carries in its own entry.
pub(super) fn add_pins(lists: &mut Value, installed: &InstalledPackages) {
    let pins: BTreeMap<_, _> = installed
        .pins()
        .map(|pin| (pin.name.as_str(), pin))
        .collect();
    let flows = installed.flows().unwrap_or_default();
    for row in lists["flows"].as_array_mut().into_iter().flatten() {
        if let Some(flow) = row["package"].as_str().and_then(|name| flows.get(name)) {
            row["pin"] = json!({"version": flow.version});
        }
    }
    for row in lists["skills"].as_array_mut().into_iter().flatten() {
        let Some(pin) = row["id"].as_str().and_then(|name| pins.get(name)) else {
            continue;
        };
        row["pin"] = match &pin.github {
            Some(skill) => {
                json!({"commit": skill.commit(), "content_sha256": skill.content_sha256()})
            }
            None => json!({"version": pin.version}),
        };
    }
}

async fn planned_manifest<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    module: &str,
    root: &Path,
    planned: &Value,
) -> Option<Manifest> {
    let catalog = CatalogPreset::from_plan_item(planned);
    let preset = catalog.preset.as_deref().unwrap_or_default();
    if prefrontal_core::is_self(module) {
        return planned_core_manifest(modules, preset, &catalog.params).ok();
    }
    inventory_preset(preflighter, module, root, preset, &catalog.params).await
}

async fn inventory_preset<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    module: &str,
    root: &Path,
    preset: &str,
    params: &Map<String, Value>,
) -> Option<Manifest> {
    let mut manifest = preflighter
        .manifest(module, root, preset, params, false)
        .await
        .ok()?;
    preflighter
        .attach_inventory_guides(module, root, preset, params, &mut manifest)
        .await;
    Some(manifest)
}

fn runner_inventory_request(module: &str, applied: Option<CatalogPreset>) -> CatalogPreset {
    let mut request = applied.unwrap_or_else(|| CatalogPreset {
        preset: (module == PLEXUS_HEAD_PROVIDER).then(|| SessionKind::Head.role_preset().into()),
        params: Map::new(),
    });
    // Reuse a complete applied request. Otherwise widen only the inventory fetch,
    // so an unchecked tool can appear beside a checked tool from the same provider.
    let covers = |key: &str, names: &[&str]| {
        request
            .params
            .get(key)
            .and_then(Value::as_array)
            .is_some_and(|values| names.iter().all(|name| values.iter().any(|v| v == *name)))
    };
    if module == CEREBELLUM_HEAD_PROVIDER {
        if !covers("direct", CEREBELLUM_HEAD_TOOLS) {
            let mut direct: BTreeSet<_> = request
                .params
                .get("direct")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            direct.extend(CEREBELLUM_HEAD_TOOLS.iter().copied());
            request.params.insert("direct".into(), json!(direct));
            request.params.entry("tools").or_insert_with(|| {
                json!(CEREBELLUM_HEAD_TOOLS
                    .iter()
                    .copied()
                    .chain([ABILITY_USE])
                    .collect::<Vec<_>>())
            });
        }
    } else {
        let tags = PLEXUS_HEAD_SEARCH.map(|(_, tag)| tag);
        if !covers("capabilities", &tags) {
            request.params.insert("capabilities".into(), json!(tags));
            prefrontal_base::fetch_plan::preflight::remove_tools_param(&mut request.params);
        }
    }
    request
}

fn inventory_selection_params<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    module: &str,
    head_params: &Map<String, Value>,
) -> Map<String, Value> {
    let mut params = head_params.clone();
    if !preflighter.cache.role_supports(module, CATALOG_TOOLS) {
        return params;
    }
    let tools: BTreeSet<String> = modules
        .iter()
        .filter(|entry| entry["module_id"] == module)
        .flat_map(|entry| entry["roles"].as_array().into_iter().flatten())
        .filter(|role| role["role"] == "tool_provider")
        .flat_map(|role| role["tools"].as_array().into_iter().flatten())
        .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
        .collect();
    if tools.is_empty() {
        return params;
    }
    // A provider that publishes catalog selection can keep its default reply
    // empty. Name every tool from its daemon role, as head composition does
    // when it narrows a configured provider's catalog.
    params.insert("tools".into(), json!(tools));
    preflighter.cache.omit_unserved_tools(module, &mut params);
    if preflighter.cache.role_supports(module, CATALOG_DIRECT) {
        params.insert("direct".into(), json!(tools));
    }
    params
}

async fn scoped_aft_catalogue<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    root: Option<&Path>,
    planned: &Value,
    retain_absent: bool,
) -> (Option<Manifest>, State, bool) {
    let discovered = inventory_discovery(preflighter, modules, AFT_PROVIDER, root).await;
    if let (Some(root), Some(Discovery::Confirmed)) = (root, discovered) {
        if let Some(manifest) = planned_manifest(preflighter, modules, AFT_PROVIDER, root, planned)
            .await
            .filter(|manifest| !manifest.tools.is_empty())
        {
            return (
                Some(manifest),
                State::Served,
                can_defer(preflighter, AFT_PROVIDER),
            );
        }
    }
    let daemon_unready = modules
        .iter()
        .any(|entry| entry["module_id"] == AFT_PROVIDER && entry["ready"] == Value::Bool(false));
    (
        None,
        unavailable_state(discovered, daemon_unready, retain_absent),
        false,
    )
}

async fn inventory_discovery<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    module: &str,
    root: Option<&Path>,
) -> Option<Discovery> {
    match root {
        Some(root) => preflighter.discovery(modules, module, root).await.ok(),
        None => missing_tool_provider_claim(modules, module).map(Discovery::MissingClaim),
    }
}

fn unavailable_state(
    discovery: Option<Discovery>,
    daemon_unready: bool,
    retain_absent: bool,
) -> State {
    if daemon_unready
        || matches!(
            discovery,
            Some(Discovery::MissingClaim(MissingToolProviderClaim::Unready))
        )
        || retain_absent
            && matches!(
                discovery,
                Some(Discovery::MissingClaim(MissingToolProviderClaim::Absent))
            )
    {
        return State::ProviderDown;
    }
    match discovery {
        Some(
            Discovery::Unconfirmed
            | Discovery::MissingClaim(
                MissingToolProviderClaim::Absent | MissingToolProviderClaim::Withdrawn,
            ),
        ) => State::ProviderMissing,
        Some(Discovery::Confirmed) | None => State::CatalogUnavailable,
        Some(Discovery::MissingClaim(MissingToolProviderClaim::Unready)) => {
            unreachable!("unready providers returned above")
        }
    }
}

fn can_defer<P: PreflightPort>(preflighter: &Preflighter<P>, module: &str) -> bool {
    preflighter.cache.role_supports(module, CATALOG_TOOLS)
        && preflighter.cache.role_supports(module, CATALOG_DIRECT)
}

fn last_applied_catalogue(module: &str, state: State, plan: &Value) -> Option<Manifest> {
    if module != AFT_PROVIDER || !matches!(state, State::ProviderDown | State::CatalogUnavailable) {
        return None;
    }
    let aft = applied_providers(plan).find(|provider| provider["provider"] == AFT_PROVIDER)?;
    applied_manifest(AFT_PROVIDER, aft)
}

fn applied_providers(plan: &Value) -> impl Iterator<Item = &Value> {
    plan["composition"]["providers"]
        .as_array()
        .into_iter()
        .flatten()
}

fn applied_manifest(module: &str, provider: &Value) -> Option<Manifest> {
    // The applied plan records names and tags, not schemas or calling modes.
    manifest_from_answer(module, &json!({"tools": provider["tools"]})).ok()
}

fn applied_page_manifest(
    inventory: &Inventory,
    module: &str,
    provider: &Value,
) -> Option<Manifest> {
    let mut manifest = applied_manifest(module, provider)?;
    for tool in &mut manifest.tools {
        // Older plans can carry only the provider tag even when discovery
        // shows a common tag. Use the same group for applied and live tools.
        let common: Vec<_> = tool
            .capabilities
            .iter()
            .filter_map(|tag| inventory.alias_target(tag))
            .filter(|tag| {
                !tool
                    .capabilities
                    .iter()
                    .any(|existing| existing.as_str() == *tag)
            })
            .map(str::to_owned)
            .collect();
        tool.capabilities.extend(common);
    }
    Some(manifest)
}

pub(super) fn project_applied_head_tools(
    inventory: &mut Inventory,
    plan: &Value,
    choices: &mut [AgentConfigurationItem],
    tool_inventory: ToolInventory,
) {
    if !plan["composition"]["providers"].is_array() {
        return;
    }
    let cutover_tool = |module: &str, tag: &str, name: &str| {
        is_cerebellum_head_tool(name)
            || is_plexus_head_search(name)
            || runner_served_tool(module, tag, name)
    };

    let modes: BTreeMap<_, _> = inventory
        .capabilities
        .iter()
        .flat_map(|(tag, providers)| {
            providers.iter().flat_map(move |(module, candidate)| {
                candidate
                    .tools
                    .iter()
                    .filter(move |tool| cutover_tool(module, tag, &tool.name))
                    .map(|tool| ((module.clone(), tool.name.clone()), tool.codemode))
            })
        })
        .collect();
    // Keep the applied owner and the modes seen in discovery. For configurable
    // runner tools, keep the Cerebellum and Plexus offers so the person can select them.
    for (tag, providers) in &mut inventory.capabilities {
        providers.retain(|module, candidate| {
            let count = candidate.tools.len();
            candidate.tools.retain(|tool| {
                !cutover_tool(module, tag, &tool.name)
                    || tool_inventory.offers_runner_tools()
                        && super::plan::runner_capability_group(tag).is_some()
                        && runner_served_tool(module, tag, &tool.name)
            });
            if count > 0 && candidate.tools.is_empty() {
                if inventory.preferred.get(tag) == Some(module) {
                    inventory.preferred.remove(tag);
                }
                return false;
            }
            true
        });
    }
    let mut admitted = Inventory::default();
    for provider in applied_providers(plan) {
        let Some(module) = provider["provider"].as_str() else {
            continue;
        };
        let module = prefrontal_core::identity::canonical_module(module);
        let Some(mut manifest) = applied_page_manifest(inventory, module, provider) else {
            continue;
        };
        if matches!(tool_inventory, ToolInventory::Grandfathered { .. }) {
            record_direct_grants(&mut inventory.grandfathered_capabilities, module, &manifest);
        }
        manifest.tools.retain(|tool| {
            cutover_tool(module, "", &tool.name)
                || tool
                    .capabilities
                    .iter()
                    .any(|tag| cutover_tool(module, tag, &tool.name))
        });
        add_catalogue(&mut admitted, module, &manifest, State::Served, false);
    }
    for (tag, module, name) in applied_runner_selections(plan) {
        let candidate = admitted
            .capabilities
            .entry(tag)
            .or_default()
            .entry(module)
            .or_insert_with(|| Candidate {
                tools: Vec::new(),
                state: State::Served,
                can_defer: true,
                guide: None,
            });
        if !candidate.tools.iter().any(|tool| tool.name == name) {
            candidate.tools.push(Tool {
                name,
                codemode: false,
                classic: true,
            });
        }
    }
    for (alias, groups) in admitted.capability_aliases {
        inventory
            .capability_aliases
            .entry(alias)
            .or_default()
            .extend(groups);
    }
    for (tag, owners) in admitted.capabilities {
        for (module, mut candidate) in owners {
            for tool in &mut candidate.tools {
                tool.codemode = modes
                    .get(&(module.clone(), tool.name.clone()))
                    .copied()
                    .unwrap_or(false);
            }
            let providers = inventory.capabilities.entry(tag.clone()).or_default();
            if let Some(previous) = providers.remove(&module) {
                for tool in previous.tools {
                    if !candidate
                        .tools
                        .iter()
                        .any(|admitted| admitted.name == tool.name)
                    {
                        candidate.tools.push(tool);
                    }
                }
                candidate.guide = previous.guide;
            }
            providers.insert(module.clone(), candidate);
            // A saved provider choice may not yet be applied. Leave the saved row
            // intact; show the current owner for this read only.
            for choice in choices.iter_mut().filter(|choice| {
                choice.kind == ConfigurationItemKind::Capability
                    && (choice.item_id == tag
                        || inventory.alias_target(&choice.item_id) == Some(&tag))
            }) {
                choice.served_by = Some(module.clone());
            }
            inventory.preferred.insert(tag.clone(), module);
        }
    }
}

fn record_direct_grants(applied: &mut AppliedCapabilities, module: &str, manifest: &Manifest) {
    for tool in &manifest.tools {
        for tag in capability::groups(&page_tags(tool)) {
            applied
                .entry(tag.to_owned())
                .or_default()
                .entry(module.to_owned())
                .or_default()
                .insert(tool.name.clone());
        }
    }
}

pub(super) fn record_applied_capabilities(
    inventory: &mut Inventory,
    plan: &Value,
    lists: &PersonaLists,
) {
    if !plan["composition"]["providers"].is_array() {
        return;
    }
    let mut applied = super::model::AppliedCapabilities::new();
    for provider in applied_providers(plan) {
        let Some(module) = provider["provider"].as_str() else {
            continue;
        };
        let module = prefrontal_core::identity::canonical_module(module);
        let Some(manifest) = applied_page_manifest(inventory, module, provider) else {
            continue;
        };
        record_direct_grants(&mut applied, module, &manifest);
        if prefrontal_core::is_self(module) {
            // External capabilities can be served through core's runner-only
            // catalog. Include those rows without exposing core's own helpers.
            let mut relays = Inventory::default();
            add_catalogue(&mut relays, module, &manifest, State::Served, false);
            for (tag, providers) in relays.capabilities {
                if lists.embedded_capability_defaults.contains(&tag) {
                    let candidates = inventory.capabilities.entry(tag).or_default();
                    for (module, relay) in providers {
                        if candidates
                            .get(&module)
                            .is_none_or(|old| old.tools.is_empty())
                        {
                            candidates.insert(module, relay);
                        }
                    }
                }
            }
        }
    }
    for (tag, module, name) in applied_runner_selections(plan) {
        let tag = inventory
            .alias_target(&tag)
            .map(str::to_owned)
            .unwrap_or(tag);
        applied
            .entry(tag)
            .or_default()
            .entry(module)
            .or_default()
            .insert(name);
    }
    inventory.applied_capabilities = Some(applied);
}

fn applied_runner_selections(plan: &Value) -> Vec<(String, String, String)> {
    let Some(selection) = crate::fetch_plan::head_selection::HeadSelection::from_plan(plan)
        .ok()
        .flatten()
    else {
        return Vec::new();
    };
    let mut tools = Vec::new();
    for (tag, selected) in selection.capabilities {
        if let Some(module) = selected.provider {
            tools.extend(
                selected
                    .tools
                    .into_iter()
                    .filter(|name| runner_served_tool(&module, &tag, name))
                    .map(|name| (tag.clone(), module.clone(), name)),
            );
        }
    }
    tools
}

fn runner_served_tool(module: &str, tag: &str, name: &str) -> bool {
    (module == CEREBELLUM_HEAD_PROVIDER && is_cerebellum_head_tool(name))
        || (module == PLEXUS_HEAD_PROVIDER
            && super::plan::runner_capability_group(tag)
                .is_some_and(prefrontal_base::runner_head_tools::is_plexus_head_search_capability))
}

pub(super) fn add_catalogue(
    inventory: &mut Inventory,
    module: &str,
    manifest: &Manifest,
    state: State,
    can_defer: bool,
) {
    add_catalogue_rows(inventory, module, manifest, state, can_defer, None);
}

pub(super) fn add_catalogue_with_legacy_rows(
    inventory: &mut Inventory,
    module: &str,
    manifest: &Manifest,
    state: State,
    can_defer: bool,
    legacy_rows: &BTreeSet<&str>,
) {
    add_catalogue_rows(
        inventory,
        module,
        manifest,
        state,
        can_defer,
        Some(legacy_rows),
    );
}

fn configurable_tags(tool: &ComposedTool) -> impl Iterator<Item = &str> {
    tool.capabilities
        .iter()
        .map(String::as_str)
        .filter(|tag| *tag != crate::fetch_plan::mail::CAPABILITY)
}

fn page_tags(tool: &ComposedTool) -> Vec<&str> {
    let mut tags: Vec<_> = configurable_tags(tool).collect();
    if tool.name == "web_search" && tags.contains(&LEGACY_WEB_SEARCH) && !tags.contains(&WEB_SEARCH)
    {
        tags.push(WEB_SEARCH);
    }
    tags
}

fn remember_aliases(inventory: &mut Inventory, tags: &[&str], groups: &[&str]) {
    if groups.iter().any(|tag| capability::info(tag).is_some()) {
        for alias in tags.iter().filter(|tag| tag.contains(':')) {
            inventory
                .capability_aliases
                .entry((*alias).into())
                .or_default()
                .extend(groups.iter().map(|tag| (*tag).into()));
        }
    }
}

fn add_catalogue_rows(
    inventory: &mut Inventory,
    module: &str,
    manifest: &Manifest,
    state: State,
    can_defer: bool,
    legacy_rows: Option<&BTreeSet<&str>>,
) {
    for tool in &manifest.tools {
        let modes = manifest
            .catalog_tools
            .iter()
            .find(|entry| entry["name"] == tool.name)
            .and_then(|entry| entry["modes"].as_array());
        let codemode = modes.is_some_and(|modes| modes.iter().any(|mode| mode == "codemode"));
        let classic = modes.is_none_or(|modes| modes.iter().any(|mode| mode == "classic"));
        let tags: Vec<_> = if legacy_rows.is_some() {
            configurable_tags(tool).collect()
        } else {
            page_tags(tool)
        };
        let groups = capability::groups(&tags);
        if legacy_rows.is_none() {
            remember_aliases(inventory, &tags, &groups);
        }
        for tag in tags.into_iter().filter(|tag| {
            groups.contains(tag) || legacy_rows.is_some_and(|rows| rows.contains(tag))
        }) {
            inventory
                .capabilities
                .entry(tag.to_owned())
                .or_default()
                .entry(module.to_owned())
                .or_insert_with(|| Candidate {
                    tools: vec![],
                    state,
                    can_defer: can_defer || runner_served_tool(module, tag, &tool.name),
                    guide: manifest.capability_guides.get(tag).cloned(),
                })
                .tools
                .push(Tool {
                    name: tool.name.clone(),
                    codemode,
                    classic,
                });
        }
    }
}

pub(super) fn add_flows(
    inventory: &mut Inventory,
    templates: Option<TemplateChoices>,
    lists: &PersonaLists,
    present: &BTreeSet<&str>,
    retained: &BTreeSet<String>,
    basal_state: State,
) {
    let mut flows = BTreeMap::new();
    for template in templates
        .into_iter()
        .flat_map(|templates| templates.templates)
    {
        let state = if template
            .requires
            .modules
            .iter()
            .any(|module| !present.contains(module.as_str()) && !retained.contains(module))
        {
            State::ProviderMissing
        } else if template
            .requires
            .modules
            .iter()
            .any(|module| !present.contains(module.as_str()))
        {
            State::ProviderDown
        } else {
            State::Served
        };
        // Basal's `flow.templates` includes plain packages. Its `made_by.agents`
        // flag says whether an Alfonso can instantiate the package. If a row
        // declares parameters but lacks the flag, it isn't a plain flow.
        let runs = match template.agent_instantiable() {
            Some(true) => Some(FlowRuns::OnDemand),
            Some(false) if template.params.is_empty() => Some(FlowRuns::Automatic),
            _ => None,
        };
        let is_template = !template.params.is_empty() || matches!(runs, Some(FlowRuns::OnDemand));
        flows
            .entry(template.name)
            .or_insert_with(BTreeMap::new)
            .insert(
                template.version,
                FlowInfo {
                    title: template.title,
                    summary: template.purpose,
                    modules: template.requires.modules,
                    runs,
                    template: is_template,
                    state,
                },
            );
    }
    for item in &lists.flows {
        let row = flows
            .remove(&item.package)
            .and_then(|mut versions| versions.remove(&item.version))
            .unwrap_or(FlowInfo {
                title: None,
                summary: None,
                modules: vec![],
                runs: None,
                template: false,
                state: if basal_state == State::Served {
                    State::NeedsSetup
                } else {
                    basal_state
                },
            });
        inventory.flows.insert(item.package.clone(), row);
    }
    for (name, mut versions) in flows {
        if let Some((_, info)) = versions.pop_last() {
            inventory.flows.insert(name, info);
        }
    }
}
