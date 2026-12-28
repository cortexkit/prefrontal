//! The runner fetches tool catalogs under the reader's session scope. Only the
//! installed role's tags and the reader contract decide which tools it gets.

use std::collections::{BTreeMap, BTreeSet};

use super::*;
use crate::fetch_plan::capability::{discover_for_tags, ProviderCatalog};
use crate::persona::role::contract::workers::ResultChannel;
use crate::persona::role::launch::CatalogRoleLaunch;
use crate::persona::role::RoleMaterial;
use crate::persona::wire::WireError;

enum Grant {
    Core(CatalogTool),
    Provider(usize),
    Runner,
}

pub async fn compose<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    root: &Path,
    lane: Lane,
    runner: RunnerCapabilities,
    role: &CatalogRoleLaunch,
    channel: ResultChannel,
    facts: &Value,
) -> Result<(LaneDraft, RoleMaterial), WireError> {
    let tags: Vec<&str> = role.capabilities().iter().map(String::as_str).collect();
    let providers: Vec<_> = discover_for_tags(
        preflighter,
        modules,
        root,
        SessionKind::Reader.role_preset(),
        &Map::new(),
        true,
        &mut Default::default(),
        runner.declares_delivery_order,
        &tags,
    )
    .await
    .into_iter()
    .filter_map(Result::ok)
    .collect();
    let served = crate::forwarding_provider::ServedTools::from_catalog_modules(modules);
    let core: Vec<_> = served
        .tools()
        .iter()
        .map(|tool| tool.catalog_tool())
        .collect();
    let rendered = role.render(
        lane.role(),
        channel,
        facts,
        None,
        |tag| {
            let mut grants: Vec<_> = core
                .iter()
                .filter(|tool| tool.capabilities.iter().any(|cap| cap == tag))
                .map(|tool| (tool.name.clone(), Grant::Core(tool.clone())))
                .collect();
            for (index, provider) in providers.iter().enumerate() {
                grants.extend(
                    provider
                        .manifest
                        .tools
                        .iter()
                        .filter(|tool| tool.capabilities.iter().any(|cap| cap == tag))
                        .map(|tool| (tool.name.clone(), Grant::Provider(index))),
                );
            }
            grants
        },
        |name| match name {
            "submit_result" => Grant::Runner,
            "submit" => {
                Grant::Core(submit_catalog_tool(lane).expect("only map and explore have submit"))
            }
            name => Grant::Core(
                crate::forwarding_provider::worker_catalog_tool(name)
                    .expect("registered reader contract tool"),
            ),
        },
    )?;

    let mut by_provider: BTreeMap<usize, BTreeSet<String>> = BTreeMap::new();
    let mut catalog_tools = Vec::new();
    let mut core_tools = Vec::new();
    for (name, grant) in rendered.tools {
        match grant {
            Grant::Runner => (),
            Grant::Core(tool) => {
                core_tools.push(ComposedTool {
                    name,
                    capabilities: tool.capabilities.clone(),
                });
                catalog_tools.push(serde_json::to_value(tool).expect("catalog tool serializes"));
            }
            Grant::Provider(index) => {
                by_provider.entry(index).or_default().insert(name);
            }
        }
    }
    let core_item = SessionKind::Reader.core_tool_item();
    let mut text_item = worker_role_item(lane.role());
    text_item.preset = core_item.preset.clone();
    let mut spec = PlanSpec {
        non_person: true,
        runner_capabilities: runner,
        system_text_items: vec![text_item],
        tool_items: vec![ToolItem {
            item: core_item.clone(),
            tools: core_tools,
        }],
        ..PlanSpec::default()
    };
    for (index, wanted) in by_provider {
        let provider = &providers[index];
        let Some((item, _)) =
            granted_provider_item(preflighter, modules, root, provider, &wanted).await
        else {
            let tag = tags
                .iter()
                .find(|tag| {
                    provider.manifest.tools.iter().any(|tool| {
                        wanted.contains(&tool.name)
                            && tool.capabilities.iter().any(|cap| cap == **tag)
                    })
                })
                .expect("provider grants come from the role's tags");
            return Err(role.capability_unavailable(tag));
        };
        spec.tool_items.push(item);
    }
    spec.apply_session_notice_declarations(
        modules,
        crate::clock::now_ms(),
        SessionKind::Reader,
        AFT_PROVIDER,
    );
    spec.apply_notice_templates(providers.iter().map(|provider| {
        (
            provider.module.as_str(),
            provider.manifest.notice_templates.as_slice(),
        )
    }));
    name_app_reader(&mut spec, modules);
    check_lane_forwarding(&spec).map_err(|_| role.invalid_template("reader_tool_forwarding"))?;
    let material = rendered.material;
    let fetch = LanePlanFetch {
        role: lane.role().into(),
        core_params: core_item.params,
        catalog_tools,
        role_text: material.fixed_prefix().to_string(),
        role_source: json!({
            "source_revision_hash": material.source_revision_hash(),
            "context_hash": material.context_hash(),
        }),
        program_tools: None,
    };
    let draft = LaneDraft { spec, fetch };
    // Hooks of modules can be added later, and they never make a plan invalid
    // that is valid without them.
    build_plan(&draft.spec).map_err(|_| role.invalid_template("reader_plan_invalid"))?;
    Ok((draft, material))
}

/// A runner fetches the provider's whole reply to the plan item. Refuse a
/// provider that won't narrow its own catalog to the granted tools.
pub async fn granted_provider_item<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    root: &Path,
    provider: &ProviderCatalog,
    wanted: &BTreeSet<String>,
) -> Option<(ToolItem, ProviderCatalog)> {
    let mut params = preflighter.catalog_params(&provider.module, &Map::new());
    let (tools, excluded): (Vec<_>, Vec<_>) = provider
        .manifest
        .tools
        .iter()
        .partition(|tool| wanted.contains(&tool.name));
    if tools.len() != wanted.len() {
        return None;
    }
    let mut catalog = provider.clone();
    if !excluded.is_empty() {
        params.insert(
            "exclude".into(),
            json!(excluded.iter().map(|tool| &tool.name).collect::<Vec<_>>()),
        );
        catalog.manifest = preflighter
            .persona_tool_manifest(
                &provider.module,
                root,
                provider.preset.as_deref().unwrap_or_default(),
                &params,
                true,
            )
            .await
            .ok()?
            .for_classic(modules, &provider.module);
        if catalog.manifest.tools.len() != tools.len()
            || !tools
                .into_iter()
                .all(|tool| catalog.manifest.tools.contains(tool))
        {
            return None;
        }
    }
    let item = ToolItem {
        item: PlanItem {
            provider: provider.module.clone(),
            preset: provider.preset.clone(),
            params,
            optional: false,
        },
        tools: catalog.manifest.tools.clone(),
    };
    Some((item, catalog))
}
