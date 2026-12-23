//! Compose the catalog Mason's grants without inheriting the built-in preset's tool set.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde_json::{json, Map, Value};

use super::capability::{discover_for_tags, ProviderCatalog};
use super::plan::{self, PlanItem, PlanSpec, RunnerCapabilities, SessionKind, ToolItem};
use super::preflight::{PreflightPort, Preflighter};
use crate::persona::role::launch::CatalogRoleLaunch;
use crate::task_lifecycle::worker_plan_admission::MasonPlanUnavailable;

pub(crate) async fn compose<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    root: &Path,
    params: &Map<String, Value>,
    capabilities: RunnerCapabilities,
    role: &CatalogRoleLaunch,
    refresh: bool,
) -> Result<PlanSpec, MasonPlanUnavailable> {
    let tags: Vec<&str> = role.capabilities().iter().map(String::as_str).collect();
    let mut observations = Default::default();
    let providers: Vec<ProviderCatalog> = discover_for_tags(
        preflighter,
        modules,
        root,
        SessionKind::Worker.aft_preset(),
        params,
        refresh,
        &mut observations,
        capabilities.declares_delivery_order,
        &tags,
    )
    .await
    .into_iter()
    .filter_map(Result::ok)
    .collect();

    let contract =
        crate::persona::role::contract::workers::worker_contract("prefrontal/worker.swe@1")
            .expect("Mason is a registered worker contract");
    let mut names: BTreeSet<&str> = contract
        .tools
        .iter()
        .copied()
        .chain(["submit", "submit_result"])
        .collect();
    let core = super::production::core_manifest(modules, SessionKind::Worker).map_err(|error| {
        MasonPlanUnavailable::from(super::production::ComposeError::Preflight(error))
    })?;
    let mut grants: BTreeMap<usize, BTreeSet<String>> = BTreeMap::new();
    for tag in tags {
        let mut served = core
            .iter()
            .any(|tool| tool.capabilities.iter().any(|cap| cap == tag));
        for (index, provider) in providers.iter().enumerate() {
            for tool in &provider.manifest.tools {
                if tool.capabilities.iter().any(|cap| cap == tag) {
                    served = true;
                    if names.insert(&tool.name) {
                        grants.entry(index).or_default().insert(tool.name.clone());
                    }
                }
            }
        }
        if !served {
            return Err(MasonPlanUnavailable::CatalogRole(
                role.capability_unavailable(tag),
            ));
        }
    }

    let mut tool_items = Vec::new();
    let mut remote_runs = false;
    for (index, wanted) in grants {
        let provider = &providers[index];
        let mut item_params = if provider.preset.is_some() {
            preflighter.catalog_params(&provider.module, params)
        } else {
            preflighter.catalog_params(&provider.module, &Map::new())
        };
        let excluded: BTreeSet<_> = provider
            .manifest
            .tools
            .iter()
            .filter(|tool| !wanted.contains(&tool.name))
            .map(|tool| tool.name.as_str())
            .chain(
                item_params
                    .get("exclude")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str),
            )
            .collect();
        let exclude = (!excluded.is_empty()).then(|| json!(excluded));
        let manifest = if let Some(exclude) = exclude {
            item_params.insert("exclude".into(), exclude);
            preflighter
                .persona_tool_manifest(
                    &provider.module,
                    root,
                    provider.preset.as_deref().unwrap_or_default(),
                    &item_params,
                    refresh,
                )
                .await
                .map_err(|error| {
                    MasonPlanUnavailable::from(super::production::ComposeError::Preflight(error))
                })?
                .for_classic(modules, &provider.module)
        } else {
            provider.manifest.clone()
        };
        // The runner fetches the provider's actual catalog, not the local list of
        // selected names. Refuse if the provider did not honor the exclusion.
        let expected = provider
            .manifest
            .tools
            .iter()
            .filter(|tool| wanted.contains(&tool.name));
        if manifest.tools.len() != wanted.len()
            || !expected
                .into_iter()
                .all(|tool| manifest.tools.contains(tool))
        {
            let tag =
                role.capabilities()
                    .iter()
                    .find(|tag| {
                        provider.manifest.tools.iter().any(|tool| {
                            wanted.contains(&tool.name) && tool.capabilities.contains(tag)
                        })
                    })
                    .expect("a grant comes from one of the role's tags");
            return Err(MasonPlanUnavailable::CatalogRole(
                role.capability_unavailable(tag),
            ));
        }
        remote_runs |= manifest.shell_takes_runon();
        tool_items.push(ToolItem {
            item: PlanItem {
                provider: provider.module.clone(),
                preset: provider.preset.clone(),
                params: item_params,
                optional: false,
            },
            tools: manifest.tools,
        });
    }
    tool_items.push(ToolItem {
        item: SessionKind::Worker.core_tool_item(),
        tools: core,
    });
    let mut spec = PlanSpec {
        non_person: true,
        runner_capabilities: capabilities,
        shell_takes_runon: remote_runs,
        system_text_items: vec![plan::worker_role_item("mason")],
        tool_items,
        ..PlanSpec::default()
    };
    spec.system_text_facts = super::system_text_facts::Context::from_modules(modules);
    spec.provider_fingerprints = preflighter.catalog_fingerprints(
        &spec,
        root,
        capabilities.declares_delivery_order
            && super::capability::aft_notice_templates_verified(modules),
    );
    name_app_reader(preflighter, modules, &mut spec);
    Ok(spec)
}

/// A runner that declares `app_readers` lets only the session's owner, its
/// senders and the modules the plan names read the session, so without this the
/// apps can't open the worker's chat. Name the capability-selected app server
/// as a reader, as built-in worker plans do. It gets no sender grant here, so
/// what the apps may send to this worker is unchanged. The selection is kept in
/// the plan's app-server state, so a later refresh keeps the reader through a
/// brief daemon absence, the same way built-in worker plans do.
fn name_app_reader<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    spec: &mut PlanSpec,
) {
    if !spec.runner_capabilities.declares_app_readers {
        return;
    }
    let mut state = preflighter.app_server_state.clone();
    let selection = state.resolve(
        modules,
        &preflighter.app_server_session,
        SessionKind::Worker,
        crate::clock::now_ms(),
    );
    if let Some(app_server) = selection.module.as_deref() {
        if !spec.readers.iter().any(|reader| reader == app_server) {
            spec.readers.push(app_server.to_owned());
        }
    }
    state.finish(spec, &selection);
    spec.app_server_state = state;
}
