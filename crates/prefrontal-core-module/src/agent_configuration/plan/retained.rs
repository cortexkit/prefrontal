//! Compose a provider that can't answer now from the head's last accepted plan.
//!
//! The head's current choices are applied to it as to any other provider, so an
//! unchanged configuration gives the accepted plan again, and a choice that
//! changed in the meantime still takes effect.

use super::*;
use prefrontal_base::{
    fetch_plan::{
        capability::{CHAT_GATEWAY_CAPABILITY, REPOSITORY_READ},
        plan::ComposedTool,
    },
    persona::tool_gate::CODEMODE_CAPABILITY,
    runner_head_refresh::AcceptedProvider,
    runner_head_tools::{
        cerebellum_head_observation, plexus_head_search_observation, ABILITY_USE,
        CEREBELLUM_HEAD_PROVIDER, PLEXUS_HEAD_SEARCH,
    },
};

impl Provider {
    /// The answer the provider would give to a request for `direct`, from the
    /// tools the accepted plan records.
    pub(super) fn recorded_answer(&self, direct: &BTreeSet<String>) -> Manifest {
        let mut answer = self.manifest.clone();
        let served = |name: &str| {
            direct.contains(name) && !answer.omitted.iter().any(|omitted| omitted == name)
        };
        let tools = answer
            .tools
            .iter()
            .filter(|tool| served(&tool.name))
            .cloned()
            .collect();
        let catalog_tools = answer
            .catalog_tools
            .iter()
            .filter(|tool| tool["name"].as_str().is_some_and(&served))
            .cloned()
            .collect();
        answer.tools = tools;
        answer.catalog_tools = catalog_tools;
        answer
    }
}

fn retained_providers<P: PreflightPort>(
    spec: &PlanSpec,
    preflighter: &Preflighter<P>,
) -> Vec<(String, AcceptedProvider)> {
    let Some(head) = &preflighter.accepted_head else {
        return Vec::new();
    };
    let mut providers: Vec<_> = head
        .retained(&spec.provider_observations)
        .into_iter()
        .filter(|module| !prefrontal_core::is_self(module))
        .filter_map(|module| {
            let mut provider = head.provider(&module)?;
            provider.item.optional &= spec.runner_capabilities.declares_optional_tools;
            Some((module, provider))
        })
        .collect();
    providers.sort_by_key(|(_, provider)| provider.position.unwrap_or(usize::MAX));
    providers
}

/// Whether head composition adds this provider before it reads the head's
/// configuration, so its tools don't depend on a choice for one of their tags.
fn composed_by_default(module: &str, tools: &[ComposedTool]) -> bool {
    tools.iter().any(|tool| {
        magic_context_required(module, &tool.name)
            || tool.capabilities.iter().any(|tag| {
                matches!(
                    tag.as_str(),
                    REPOSITORY_READ | CODEMODE_CAPABILITY | CHAT_GATEWAY_CAPABILITY
                )
            })
    })
}

fn admitted(spec: &PlanSpec, module: &str, tool: &ComposedTool) -> bool {
    let available = |observation: String| {
        spec.provider_observations.get(&observation) == Some(&ProviderObservation::Available)
    };
    if module == CEREBELLUM_HEAD_PROVIDER {
        // The ability tool has its own choice and is added after the others.
        return tool.name != ABILITY_USE && available(cerebellum_head_observation(&tool.name));
    }
    PLEXUS_HEAD_SEARCH.iter().any(|(name, tag)| {
        tool.capabilities.iter().any(|capability| capability == tag)
            && available(plexus_head_search_observation(name))
    })
}

/// Put back the items that composition couldn't build, in the form they have
/// before the head's configuration is applied.
pub(super) fn restore_items<P: PreflightPort>(spec: &mut PlanSpec, preflighter: &Preflighter<P>) {
    let runner_head = runner_head(spec);
    for (module, accepted) in retained_providers(spec, preflighter) {
        let index = spec
            .tool_items
            .iter()
            .position(|tool| tool.item.provider == module);
        let AcceptedProvider {
            item,
            position,
            upfront,
            direct,
            mut manifest,
            omits_unserved,
            ..
        } = accepted;
        let restored = if runner_head && runner_served_provider(&module) {
            manifest.tools.retain(|tool| admitted(spec, &module, tool));
            if manifest.tools.is_empty() {
                // Nothing is admitted any more, so the accepted item goes too.
                spec.retained_providers.insert(module);
                continue;
            }
            let names: BTreeSet<_> = manifest
                .tools
                .iter()
                .map(|tool| tool.name.clone())
                .collect();
            let provider = Provider {
                item,
                manifest,
                tools_param: false,
                direct_param: true,
                omit_param: omits_unserved,
                retained: true,
            };
            tool_definitions::add(
                &mut spec.tool_definitions,
                &module,
                &provider.recorded_answer(&names).catalog_tools,
            );
            // Before the configuration is applied, every admitted tool is direct.
            let item = if names == direct {
                provider.item.clone()
            } else {
                provider.runner_request(&names)
            };
            ToolItem {
                item,
                tools: provider.manifest.tools,
            }
        } else {
            if index.is_none() && !composed_by_default(&module, &manifest.tools) {
                continue;
            }
            manifest.tools.retain(|tool| direct.contains(&tool.name));
            tool_definitions::add(&mut spec.tool_definitions, &module, &manifest.catalog_tools);
            ToolItem {
                item,
                tools: manifest.tools,
            }
        };
        if let Some(index) = index {
            spec.tool_items[index] = restored;
        } else {
            let end = spec.tool_items.len();
            spec.tool_items
                .insert(position.unwrap_or(end).min(end), restored);
        }
        spec.provider_fingerprints.remove(&module);
        spec.tool_upfront.remove(&module);
        if spec.runner_capabilities.declares_tool_upfront && !upfront.is_empty() {
            spec.tool_upfront.insert(module.clone(), upfront);
        }
        spec.retained_providers.insert(module);
    }
}

/// Give the configuration the recorded catalogs of the providers that can't
/// answer. `inconclusive` names those whose catalog read just failed.
pub(super) fn restore_catalogs<P: PreflightPort>(
    spec: &mut PlanSpec,
    preflighter: &Preflighter<P>,
    inconclusive: ProviderObservations,
    defaults: Option<&BTreeSet<&str>>,
    providers: &mut BTreeMap<String, Provider>,
) {
    if preflighter.accepted_head.is_none() {
        return;
    }
    if !inconclusive.is_empty() {
        spec.provider_observations.extend(inconclusive);
        restore_items(spec, preflighter);
    }
    let runner_head = runner_head(spec);
    for (module, accepted) in retained_providers(spec, preflighter) {
        if runner_head && runner_served_provider(&module) {
            if let Some(provider) = providers.get_mut(&module) {
                provider.omit_param = accepted.omits_unserved;
                provider.retained = true;
            }
            continue;
        }
        let in_spec = spec
            .tool_items
            .iter()
            .any(|tool| tool.item.provider == module);
        let serves = |tags: &BTreeSet<&str>| {
            let mut served = accepted.manifest.tools.iter().flat_map(|t| &t.capabilities);
            served.any(|tag| tags.contains(tag.as_str()))
        };
        // The same providers as `observed_provider_catalogs` leaves out.
        if defaults.is_some_and(|tags| in_spec || !serves(tags)) {
            providers.remove(&module);
            continue;
        }
        let tools_param =
            accepted.filters_tools || preflighter.cache.role_supports(&module, CATALOG_TOOLS);
        spec.retained_providers.insert(module.clone());
        providers.insert(
            module.clone(),
            Provider {
                item: accepted.item,
                manifest: accepted.manifest,
                tools_param,
                direct_param: tools_param
                    && (accepted.filters_direct
                        || preflighter.cache.role_supports(&module, CATALOG_DIRECT)),
                omit_param: accepted.omits_unserved,
                retained: true,
            },
        );
    }
}

/// A capability with every tool switched off records only its provider, which
/// the recorded catalog can't show, since it lists no such tool.
pub(super) fn restore_empty_capabilities<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    providers: &BTreeMap<String, Provider>,
    selection: &mut HeadSelection,
) {
    let accepted = preflighter
        .accepted_head
        .as_ref()
        .and_then(AcceptedHead::selection);
    for (tag, recorded) in accepted.iter().flat_map(|accepted| &accepted.capabilities) {
        let Some(module) = recorded.provider.as_ref().filter(|module| {
            recorded.tools.is_empty()
                && providers
                    .get(*module)
                    .is_some_and(|provider| provider.retained)
        }) else {
            continue;
        };
        if let Some(current) = selection.capabilities.get_mut(tag).filter(|current| {
            current.tools.is_empty() && current.provider.as_ref().is_none_or(|id| id == module)
        }) {
            *current = recorded.clone();
        }
    }
}

/// Leave out a provider that has to lose a tool but whose request can't name
/// tools. It can't run any tool now, and its next answer brings the others back.
pub(super) fn withhold_unfiltered<P: PreflightPort>(
    spec: &mut PlanSpec,
    preflighter: &Preflighter<P>,
    configured: &BTreeSet<&str>,
    providers: &mut BTreeMap<String, Provider>,
    selection: &mut HeadSelection,
) {
    let accepted = preflighter
        .accepted_head
        .as_ref()
        .and_then(AcceptedHead::selection)
        .filter(|accepted| !accepted.runner_providers_only);
    let runner_head = runner_head(spec);
    providers.retain(|module, provider| {
        if !provider.retained
            || provider.tools_param
            || runner_head && runner_served_provider(module)
        {
            return true;
        }
        let switched_off = provider.manifest.tools.iter().any(|tool| {
            tool.capabilities
                .iter()
                .any(|tag| configured.contains(tag.as_str()))
                && !selection.contains_tool(module, &tool.name)
                && !magic_context_required(module, &tool.name)
                && accepted.is_none_or(|accepted| accepted.contains_tool(module, &tool.name))
        });
        if switched_off {
            spec.tool_items.retain(|tool| tool.item.provider != *module);
            spec.system_text_items
                .retain(|item| item.provider != *module);
            spec.tool_upfront.remove(module);
            selection
                .capabilities
                .retain(|_, capability| capability.provider.as_ref() != Some(module));
        }
        !switched_off
    });
}
