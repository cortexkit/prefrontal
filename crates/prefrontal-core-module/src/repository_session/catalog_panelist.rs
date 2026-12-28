use std::collections::{BTreeMap, BTreeSet};

use prefrontal_campaign::campaign::CatalogPanelistGrant;
use prefrontal_campaign::consult::repository_session::CATALOG_PANELIST_GRANTS;
use serde_json::Map;

use super::*;
use crate::fetch_plan::{capability::ProviderCatalog, preflight::Preflighter};

impl ManagerRuntime {
    pub(super) async fn catalog_panelist_items(
        &self,
        root: &Path,
        attempt: &LlmAttemptRecord,
        payload: &Value,
        context: &Value,
    ) -> Result<Vec<ToolItem>, String> {
        let mut grants: BTreeMap<String, CatalogPanelistGrant> =
            match context.get(CATALOG_PANELIST_GRANTS) {
                Some(grants) => {
                    serde_json::from_value(grants.clone()).map_err(|error| error.to_string())?
                }
                None => BTreeMap::new(),
            };
        let mut providers = BTreeMap::<_, Vec<_>>::new();
        for declaration in payload["tools"].as_array().into_iter().flatten() {
            let module = declaration["module"]
                .as_str()
                .ok_or("tool provider is missing")?;
            if prefrontal_core::is_self(module) {
                continue;
            }
            let name = declaration["name"].as_str().ok_or("tool name is missing")?;
            let grant = grants
                .remove(name)
                .ok_or("this seat must have only Core-owned tool declarations")?;
            providers
                .entry(module)
                .or_default()
                .push((name, declaration, grant));
        }
        if !grants.is_empty() {
            return Err("catalog panelist grant has no frozen declaration".into());
        }
        if providers.is_empty() {
            return Ok(Vec::new());
        }

        let preflighter = Preflighter::new(
            Arc::new(crate::fetch_plan::preflight::ManifestCache::new()),
            self.seat_port(attempt)?,
            self.store
                .get_local_machine_binding()
                .map_err(|error| error.to_string())?
                .map(|machine| machine.machine_id)
                .unwrap_or_default(),
        );
        let mut items = Vec::new();
        for (module, tools) in providers {
            let preset = tools[0].2.preset.clone();
            if tools.iter().any(|(_, _, grant)| grant.preset != preset) {
                return Err("catalog panelist provider has conflicting presets".into());
            }
            let manifest = preflighter
                .manifest(
                    module,
                    root,
                    preset.as_deref().unwrap_or_default(),
                    &Map::new(),
                    true,
                )
                .await
                .map_err(|error| error.to_string())?;
            let provider = ProviderCatalog {
                module: module.into(),
                preset,
                manifest,
            };
            let wanted: BTreeSet<_> = tools
                .iter()
                .map(|(name, _, _)| (*name).to_owned())
                .collect();
            let (item, catalog) = lane_plan::catalog::granted_provider_item(
                &preflighter,
                &[],
                root,
                &provider,
                &wanted,
            )
            .await
            .ok_or("catalog panelist provider could not fetch the granted tools")?;
            for (name, declaration, grant) in tools {
                if !catalog
                    .declarations(&grant.capability, None)
                    .contains(declaration)
                {
                    return Err(format!(
                        "catalog panelist tool {name} changed after preparation"
                    ));
                }
            }
            items.push(item);
        }
        Ok(items)
    }
}
