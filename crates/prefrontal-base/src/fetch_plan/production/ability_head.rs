use std::collections::BTreeSet;

use prefrontal_core_store::agent_configuration::ConfigurationDelivery;
use subc_protocol::ErrorBody;

use super::{
    cerebellum_head_item, json, valid_cerebellum_head_descriptor, Path, PlanSpec, PreflightPort,
    Preflighter, Value,
};
use crate::{
    fetch_plan::{
        head_selection::{CatalogPreset, HeadSelection, SelectedCapability, PARAM},
        plan::ToolItem,
        preflight::catalog_tool_serves_classic,
        provider::ProviderObservation,
        tool_definitions,
    },
    runner_head_tools::{
        cerebellum_head_observation, ABILITY_CAPABILITY, ABILITY_USE,
        CEREBELLUM_HEAD_PROVIDER as PROVIDER,
    },
};

pub async fn add_ability_head_tool<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    spec: &mut PlanSpec,
    modules: &[Value],
    root: &Path,
    delivery: ConfigurationDelivery,
) -> Result<(), ErrorBody> {
    if super::super::preflight::missing_tool_provider_claim(modules, PROVIDER).is_some()
        || spec.tool_items.iter().any(|item| {
            item.item.provider != PROVIDER && item.tools.iter().any(|tool| tool.name == ABILITY_USE)
        })
    {
        return Ok(());
    }
    let Some(provider) = modules.iter().find(|module| {
        module["module_id"] == PROVIDER
            && module["ready"] != false
            && module["capabilities"]["provides"]
                .as_array()
                .is_some_and(|caps| caps.iter().any(|cap| cap == "call-modes/v1"))
            && module["roles"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|role| {
                    role["role"] == "tool_provider"
                        && role["tools"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .any(|tool| tool["name"] == ABILITY_USE)
                })
    }) else {
        return Ok(());
    };
    let Some(system) = spec
        .system_text_items
        .iter_mut()
        .find(|item| prefrontal_core::is_self(&item.provider))
    else {
        return Ok(());
    };
    let mut selection = HeadSelection::parse(system.params.get(PARAM))?.unwrap_or_else(|| {
        let mut selection = HeadSelection::default();
        selection.runner_providers_only = true;
        selection
    });
    let index = spec
        .tool_items
        .iter()
        .position(|tool| tool.item.provider == PROVIDER);
    let original = index.map(|i| &spec.tool_items[i]);
    let original_direct: BTreeSet<_> = original
        .into_iter()
        .flat_map(|item| &item.tools)
        .map(|tool| tool.name.as_str())
        .collect();
    let mut program: BTreeSet<_> = original_direct
        .iter()
        .copied()
        .chain(
            selection
                .runner_provider_request(PROVIDER)
                .into_iter()
                .flat_map(|preset| preset.params["direct"].as_array().into_iter().flatten())
                .filter_map(Value::as_str),
        )
        .collect();
    program.insert(ABILITY_USE);

    let direct = delivery == ConfigurationDelivery::Direct;
    let names = if direct {
        original_direct
            .iter()
            .copied()
            .chain([ABILITY_USE])
            .collect()
    } else {
        program.clone()
    };
    let mut item = original.map(|tool| tool.item.clone()).unwrap_or_else(|| {
        cerebellum_head_item(
            spec.runner_capabilities.declares_optional_tools,
            json!([]),
            preflighter.cache.omits_unserved_tools(PROVIDER),
        )
    });
    item.params.insert("direct".into(), json!(names));
    let manifest = match preflighter
        .persona_tool_manifest(PROVIDER, root, "", &item.params, false)
        .await
    {
        Ok(manifest) => manifest,
        Err(error) => {
            tracing::debug!(%error, "could not read Cerebellum's ability tool catalog");
            return Ok(());
        }
    };
    let actual: BTreeSet<_> = manifest
        .tools
        .iter()
        .map(|tool| tool.name.as_str())
        .collect();
    let ability = manifest
        .catalog_tools
        .iter()
        .find(|tool| tool["name"] == ABILITY_USE)
        .filter(|tool| {
            valid_cerebellum_head_descriptor(tool)
                && tool["modes"]
                    .as_array()
                    .is_some_and(|modes| modes.iter().any(|mode| mode == "codemode"))
                && (!direct || catalog_tool_serves_classic(provider, tool))
        });
    let Some(ability) = ability else {
        return Ok(());
    };
    if actual != names || actual.len() != manifest.tools.len() {
        return Ok(());
    }
    // The program fetch asks Cerebellum for all selected tools, but the runner
    // keeps its original direct fetch unless the saved choice requests Direct.
    if !direct || program != names {
        let mut request = CatalogPreset::from_item(&item);
        request.params.insert("direct".into(), json!(program));
        selection.providers.insert(PROVIDER.into(), request);
    }
    selection.capabilities.insert(
        ABILITY_CAPABILITY.into(),
        SelectedCapability {
            provider: Some(PROVIDER.into()),
            delivery,
            state: Default::default(),
            tools: [ABILITY_USE.to_owned()].into(),
            title: (delivery == ConfigurationDelivery::Pinned).then(|| "Abilities".into()),
        },
    );
    system.params.insert(PARAM.into(), json!(selection));

    if direct {
        if let Some(fingerprint) = manifest.fingerprint() {
            spec.provider_fingerprints
                .insert(PROVIDER.into(), fingerprint);
        }
        spec.provider_observations
            .insert(PROVIDER.into(), ProviderObservation::Available);
        spec.provider_observations.insert(
            cerebellum_head_observation(ABILITY_USE),
            ProviderObservation::Available,
        );
        let tool = ToolItem {
            item,
            tools: manifest.tools,
        };
        if let Some(index) = index {
            spec.tool_items[index] = tool;
        } else {
            spec.tool_items.push(tool);
        }
    }
    tool_definitions::add(
        &mut spec.tool_definitions,
        PROVIDER,
        std::slice::from_ref(ability),
    );
    Ok(())
}
