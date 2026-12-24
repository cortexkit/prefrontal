use std::{collections::BTreeSet, path::Path};

use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Map, Value};
use subc_protocol::ErrorBody;

use super::{
    capability::ProviderCatalog,
    plan::{ComposedTool, PlanItem, PlanSpec, ToolItem},
    preflight::{PreflightPort, Preflighter},
    production::ComposeError,
    required::UNSERVED_CODE,
};
use crate::{
    catalog_package_persona::{activation::revision_pin, CAPABILITY_UNSERVED},
    persona::revision::{CatalogRevisionCapabilities, CatalogRevisionPin},
};

impl<P: PreflightPort> Preflighter<P> {
    pub fn with_catalog_persona(
        mut self,
        store: &AlfonsoCoreStore,
        agent: &str,
    ) -> Result<Self, ErrorBody> {
        if let Some(pin) = active_catalog_pin(store, agent)?.filter(|pin| pin.builtin.is_some()) {
            // Catalog v2 tags, needs, and deliveries are handled by agent configuration.
            self.persona_capabilities = Some(pin.capabilities);
        }
        Ok(self)
    }

    pub fn finish_head_plan(
        &self,
        composed: Result<PlanSpec, ComposeError>,
    ) -> Result<PlanSpec, ErrorBody> {
        if let Err(ComposeError::RequiredCapabilityUnserved(unserved)) = &composed {
            return Err(unserved.refusal());
        }
        if let Some((provider, stage)) = self.unavailable_provider() {
            return Err(crate::runner_head::provider_late(&provider, stage));
        }
        composed.map_err(|error| match error {
            ComposeError::PersonaCapabilityUnserved { capability } => {
                let mut error = ErrorBody::new(UNSERVED_CODE, CAPABILITY_UNSERVED);
                error.detail = Some(json!({"capability": capability}));
                error
            }
            other => ErrorBody::new("runner_head_plan_unavailable", other.to_string()),
        })
    }
}

fn active_catalog_pin(
    store: &AlfonsoCoreStore,
    agent: &str,
) -> Result<Option<CatalogRevisionPin>, ErrorBody> {
    let active = store
        .active_persona_revision(&format!("agent:{agent}"))
        .map_err(|error| ErrorBody::new("runner_head_store", error.to_string()))?;
    let Some(hash) = active else { return Ok(None) };
    revision_pin(store, &hash)
        .map_err(|refusal| ErrorBody::new("runner_head_store", refusal.message))
}

/// Tool tags the active catalog persona lists as required or optional for a head's plan.
pub fn active_persona_tool_tags(
    store: &AlfonsoCoreStore,
    agent: &str,
) -> Result<BTreeSet<String>, ErrorBody> {
    let Some(pin) = active_catalog_pin(store, agent)? else {
        return Ok(BTreeSet::new());
    };
    let tags = pin
        .capabilities
        .required
        .into_iter()
        .chain(pin.capabilities.optional);
    Ok(if pin.builtin.is_some() {
        tags.filter_map(|token| capability_name(&token)).collect()
    } else {
        tags.collect()
    })
}

pub(super) fn display_unserved(
    capability: &str,
    f: &mut std::fmt::Formatter<'_>,
) -> std::fmt::Result {
    write!(f, "{UNSERVED_CODE}: {capability}: {CAPABILITY_UNSERVED}")
}

fn capability_name(token: &str) -> Option<String> {
    let (body, version) = token.strip_prefix("cap/")?.split_once('@')?;
    let segment = |part: &str| {
        part.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
            && part
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
    };
    let valid_body = body.split_once('.').map_or_else(
        || segment(body),
        |(area, verb)| segment(area) && segment(verb),
    );
    (valid_body
        && body.len() + "cap-".len() <= 64
        && version
            .as_bytes()
            .first()
            .is_some_and(|c| matches!(c, b'1'..=b'9'))
        && version.bytes().all(|c| c.is_ascii_digit()))
    .then(|| format!("cap-{}/v{version}", body.replace('.', "-")))
}

fn serves(tool: &ComposedTool, capability: &str) -> bool {
    tool.capabilities.iter().any(|tag| tag == capability)
}

fn tool_set(tools: &[ComposedTool]) -> BTreeSet<(&str, BTreeSet<&str>)> {
    tools
        .iter()
        .map(|tool| {
            (
                tool.name.as_str(),
                tool.capabilities.iter().map(String::as_str).collect(),
            )
        })
        .collect()
}

pub(super) async fn add_to_plan<P: PreflightPort>(
    spec: &mut PlanSpec,
    capabilities: &CatalogRevisionCapabilities,
    providers: &[ProviderCatalog],
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    preset_params: &Map<String, Value>,
    refresh: bool,
) -> Result<(), ComposeError> {
    use super::head_tool_groups::{is_coarse_tag, is_group, is_prefrontal_tag};
    if let Some(capability) = capabilities
        .required
        .iter()
        .find(|tag| is_prefrontal_tag(tag) && !is_group(tag) && !is_coarse_tag(tag))
    {
        return Err(ComposeError::PersonaCapabilityUnserved {
            capability: capability.clone(),
        });
    }
    let required: Vec<_> = capabilities
        .required
        .iter()
        .filter(|token| !is_prefrontal_tag(token))
        .map(|token| (token, capability_name(token)))
        .collect();
    let optional: Vec<_> = capabilities
        .optional
        .iter()
        .filter(|token| !is_prefrontal_tag(token))
        .filter_map(|token| capability_name(token))
        .collect();
    let wanted: Vec<&str> = required
        .iter()
        .filter_map(|(_, name)| name.as_deref())
        .chain(optional.iter().map(String::as_str))
        .collect();

    for provider in providers {
        let selected = provider.selected(&wanted);
        if selected.is_empty() {
            continue;
        }
        let existing = spec
            .tool_items
            .iter()
            .position(|tool| tool.item.provider == provider.module);
        let (mut item, mut tools) = match existing {
            Some(index) => (
                spec.tool_items[index].item.clone(),
                spec.tool_items[index].tools.clone(),
            ),
            None => {
                let params = if provider.preset.is_some() {
                    preflighter.catalog_params(&provider.module, preset_params)
                } else {
                    preflighter.catalog_params(&provider.module, &Map::new())
                };
                (
                    PlanItem {
                        provider: provider.module.clone(),
                        preset: provider.preset.clone(),
                        params,
                        optional: spec.runner_capabilities.declares_optional_tools,
                    },
                    Vec::new(),
                )
            }
        };
        let count = tools.len();
        for tool in selected {
            if !tools.iter().any(|base| base.name == tool.name) {
                tools.push(tool);
            }
        }
        if count == tools.len() {
            continue;
        }

        // The runner admits the provider's fetched catalog, not a filtered
        // copy of the composition. Ask the provider to serve the exact union.
        let excluded: BTreeSet<_> = provider
            .manifest
            .tools
            .iter()
            .filter(|tool| !tools.iter().any(|wanted| wanted.name == tool.name))
            .map(|tool| tool.name.as_str())
            .collect();
        if !excluded.is_empty() {
            let excluded: BTreeSet<_> = excluded
                .into_iter()
                .chain(
                    item.params
                        .get("exclude")
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str),
                )
                .collect();
            item.params.insert("exclude".into(), json!(excluded));
        }
        let Ok(manifest) = preflighter
            .persona_tool_manifest(
                &item.provider,
                cwd,
                item.preset.as_deref().unwrap_or_default(),
                &item.params,
                refresh,
            )
            .await
        else {
            continue;
        };
        let actual = manifest.for_classic(modules, &item.provider).tools;
        if actual.len() != tools.len() || tool_set(&actual) != tool_set(&tools) {
            continue;
        }
        let grant = ToolItem {
            item,
            tools: actual,
        };
        if let Some(index) = existing {
            spec.tool_items[index] = grant;
        } else {
            spec.tool_items.push(grant);
        }
    }

    let mut unserved = Vec::new();
    for (token, name) in required {
        let mut served = false;
        if let Some(name) = name {
            for item in &mut spec.tool_items {
                if item.tools.iter().any(|tool| serves(tool, &name)) {
                    // A runner must not silently drop a provider that supplies
                    // a required capability after the plan has composed.
                    item.item.optional = false;
                    served = true;
                }
            }
        }
        if !served {
            unserved.push(token);
        }
    }
    match unserved.into_iter().min() {
        Some(token) => Err(ComposeError::PersonaCapabilityUnserved {
            capability: token.clone(),
        }),
        None => Ok(()),
    }
}
