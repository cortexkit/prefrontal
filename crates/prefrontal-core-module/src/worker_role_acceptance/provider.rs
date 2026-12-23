use std::{future::Future, path::Path, pin::Pin, sync::Arc};

use serde_json::{json, Value};

use crate::fetch_plan::preflight::{ManifestCache, PreflightError, PreflightPort, Preflighter};

use super::catalog::{EDIT, EXTRA, READ};

pub(crate) const MODULE: &str = "fixture-worker-tools";

const TOOLS: &[(&str, &[&str])] = &[
    ("acceptance_read", &[READ]),
    ("acceptance_edit", &[EDIT]),
    ("acceptance_extra", &[READ, EXTRA]),
    ("status", &[EXTRA]),
    ("submit", &[EXTRA]),
    ("submit_result", &[EXTRA]),
    ("unlisted_preset_tool", &["web.search/v1"]),
];

pub(crate) fn catalog(request: &Value) -> Value {
    let excluded = request["params"]["exclude"].as_array();
    let tools = TOOLS
        .iter()
        .filter(|(name, _)| {
            excluded.is_none_or(|excluded| !excluded.iter().any(|entry| entry == *name))
        })
        .map(|(name, capabilities)| {
            json!({
                "name": name,
                "description":"Worker-role acceptance fixture",
                "input_schema":{"type":"object"},
                "capabilities": capabilities,
                "result_format":"tool-result/v1", "semantics":1,
            })
        })
        .collect::<Vec<_>>();
    json!({"tools": tools})
}

pub(crate) fn module() -> Value {
    crate::fetch_plan::capability::module_fixture(MODULE, &catalog(&json!({})))
}

pub(crate) fn description() -> Value {
    use cortexkit_role_tool_provider::describe::{Major, RoleDescribe};
    serde_json::to_value(
        RoleDescribe::new(
            vec![Major {
                version: "tool-provider/v1".into(),
                ops: vec!["tool.catalog".into(), "role.describe".into()],
                stability: "alpha".into(),
            }],
            "fixture",
        )
        .with_tool_capabilities(vec![READ, EDIT, EXTRA]),
    )
    .unwrap()
}

pub(crate) struct Port;
type Reply<'a> = Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>>;

impl PreflightPort for Port {
    fn catalog<'a>(&'a self, module: &'a str, _: &'a Path, request: Value) -> Reply<'a> {
        assert_eq!(module, MODULE);
        Box::pin(async move { Ok(catalog(&request)) })
    }

    fn describe<'a>(&'a self, module: &'a str, _: &'a Path) -> Reply<'a> {
        assert_eq!(module, MODULE);
        Box::pin(async { Ok(description()) })
    }
}

pub(crate) fn preflighter() -> Preflighter<Port> {
    Preflighter::new(Arc::new(ManifestCache::new()), Port, "acceptance-machine")
}

pub(crate) fn panelist() -> crate::fetch_plan::capability::ProviderCatalog {
    use crate::fetch_plan::{capability::ProviderCatalog, plan::ComposedTool, preflight::Manifest};
    ProviderCatalog {
        module: MODULE.into(),
        preset: None,
        manifest: Manifest {
            tools: TOOLS
                .iter()
                .map(|(name, caps)| ComposedTool {
                    name: (*name).into(),
                    capabilities: caps.iter().map(|cap| (*cap).into()).collect(),
                })
                .collect(),
            catalog_tools: catalog(&json!({}))["tools"].as_array().unwrap().clone(),
            catalog_digest: None,
            generation: None,
            presets: Vec::new(),
            system_text: None,
            notice_templates: Vec::new(),
            capability_guides: Default::default(),
            omitted: Vec::new(),
        },
    }
}
