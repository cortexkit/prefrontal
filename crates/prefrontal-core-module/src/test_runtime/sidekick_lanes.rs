//! The tool catalog that sidekick lanes see in tests.

use std::path::Path;
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};

/// The capability providers declared for the catalog filter the tool-provider
/// contract retired; some providers still declare it, and plans must ignore it.
pub const RETIRED_CATALOG_CAPABILITY_FILTER: &str = "tool-catalog-capability-filter/v1";

#[derive(Default)]
pub struct LaneCatalogPort {
    pub requests: Mutex<Vec<(String, Value)>>,
    pub describes: Mutex<Vec<String>>,
    pub malformed_describe: Vec<String>,
}

pub fn lane_fixture_catalog(
    module: &str,
    request: &Value,
) -> Result<Value, crate::fetch_plan::preflight::PreflightError> {
    use crate::worker_role_acceptance::provider;
    if module == provider::MODULE {
        return Ok(provider::catalog(request));
    }
    use crate::fetch_plan::preflight::PreflightError;
    let refused = |message: &str| PreflightError::Refused {
        module: module.into(),
        code: "invalid_request".into(),
        message: message.into(),
        temporary: None,
    };
    let preset = request["preset"].as_str().unwrap_or_default();
    if request["params"] != json!({})
        || !matches!(module, "basal" | "plexus")
        || !matches!(preset, "" | "reader")
    {
        return Err(refused("unexpected fixture catalog request"));
    }
    Ok(crate::fetch_plan::capability_preset_catalog_fixture(
        module, preset,
    ))
}

impl crate::fetch_plan::preflight::PreflightPort for LaneCatalogPort {
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<Value, crate::fetch_plan::preflight::PreflightError>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            self.requests
                .lock()
                .unwrap()
                .push((module.into(), request.clone()));
            lane_fixture_catalog(module, &request)
        })
    }

    fn step_declaration<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        _: &'a str,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        crate::fetch_plan::preflight::StepDeclaration,
                        crate::fetch_plan::preflight::PreflightError,
                    >,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move { crate::module_hook_fixture::declare(module) })
    }

    fn describe<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<Value, crate::fetch_plan::preflight::PreflightError>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            use crate::worker_role_acceptance::provider;
            use cortexkit_role_tool_provider::describe::{Major, RoleDescribe};
            self.describes.lock().unwrap().push(module.into());
            if self.malformed_describe.iter().any(|id| id == module) {
                return Ok(json!({"tools": []}));
            }
            if module == provider::MODULE {
                return Ok(provider::description());
            }
            let tags = match module {
                "plexus" => vec![
                    "code.search.public/v1",
                    "plexus:code.search/v1",
                    "web.search/v1",
                    "plexus:web.search/v1",
                ],
                "basal" => vec!["basal:codemode/v1", "basal:flow.manage/v1"],
                _ => vec!["code.read/v1"],
            };
            Ok(serde_json::to_value(
                RoleDescribe::new(
                    vec![Major {
                        version: "tool-provider/v1".into(),
                        ops: vec!["tool.catalog".into(), "role.describe".into()],
                        stability: "alpha".into(),
                    }],
                    "fixture",
                )
                .with_tool_capabilities(tags)
                .with_capabilities(vec![RETIRED_CATALOG_CAPABILITY_FILTER.into()]),
            )
            .unwrap())
        })
    }
}

pub fn lane_catalog_preflighter() -> crate::fetch_plan::preflight::Preflighter<Arc<LaneCatalogPort>>
{
    crate::fetch_plan::preflight::Preflighter::new(
        Arc::new(crate::fetch_plan::preflight::ManifestCache::new()),
        Arc::new(LaneCatalogPort::default()),
        "fixture-machine",
    )
}
