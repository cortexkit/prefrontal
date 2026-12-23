use super::*;
use prefrontal_base::persona::manifest::PersonaCapability;

/// Compose only the persona's direct tools, without a saved agent configuration
/// or the additional capabilities that a registered head agent receives.
pub async fn compose_persona_direct_tools<P: PreflightPort>(
    capabilities: Vec<PersonaCapability>,
    preflighter: &Preflighter<P>,
    modules: &[Value],
    root: &Path,
) -> Result<Vec<ToolItem>, ErrorBody> {
    if capabilities.is_empty() {
        return Ok(Vec::new());
    }
    let lists = PersonaLists {
        capabilities,
        ..Default::default()
    };
    let providers = provider_catalogs(&PlanSpec::default(), preflighter, modules, root, None).await;
    let mut inventory = Inventory::default();
    for (module, provider) in &providers {
        super::super::inventory::add_catalogue(
            &mut inventory,
            module,
            &provider.manifest,
            State::Served,
            provider.direct_param,
        );
    }
    let selection = inventory.head_selection(&lists, &[])?;
    let mut items = Vec::new();
    for (module, provider) in providers {
        let (_, names) = provider.select_capabilities(&selection);
        if names.is_empty() {
            continue;
        }
        let item = provider.request(&names, &names)?;
        match provider
            .fetch_selected(preflighter, root, &item, &names)
            .await
        {
            Ok(manifest) => items.push(ToolItem {
                item,
                tools: manifest.tools,
            }),
            Err(error) => preflighter.log_provider_skip(
                &module,
                "persona_tools",
                SessionKind::Head.role_preset(),
                &error.code,
            ),
        }
    }
    Ok(items)
}
