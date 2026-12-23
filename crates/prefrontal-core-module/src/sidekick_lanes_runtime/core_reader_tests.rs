use super::*;
/// The capability providers declared for the catalog filter the tool-provider
/// contract retired; some providers still declare it, and plans must ignore it.
const RETIRED_CATALOG_CAPABILITY_FILTER: &str = "tool-catalog-capability-filter/v1";

fn provider(id: &str) -> Value {
    json!({"module_id":id,"roles":[{"role":"tool_provider","tools":READ_TOOLS.map(|name| json!({"name":name,"schema":{"type":"object"}}))}]})
}
#[test]
fn reader_selection_accepts_aft_and_replacement_providers_by_tool_name() {
    for id in ["aft", "replacement-reader"] {
        let tools = select_reader_tools(&[provider(id)]).unwrap();
        assert_eq!(
            tools.len(),
            READ_TOOLS.len() + crate::forwarding_provider::reader_tools::NAMES.len()
        );
        for name in READ_TOOLS {
            let matching: Vec<_> = tools.iter().filter(|tool| tool["name"] == name).collect();
            assert_eq!(matching.len(), 1);
            assert_eq!(matching[0]["module"], id);
        }
        let history = tools
            .iter()
            .find(|tool| tool["name"] == "git_history")
            .unwrap();
        assert_eq!(history["module"], prefrontal_core::MODULE_ID);
    }
}
#[test]
fn reader_web_search_keeps_legacy_catalog_only_without_tagged_definitions() {
    use crate::fetch_plan::capability::{search_fixture, WEB_SEARCH};
    let modules = [
        provider("repository-reader"),
        json!({"module_id":"plexus","roles":[{"role":"tool_provider","tools":[{"name":"web_search","schema":{"type":"object"}}]}]}),
    ];
    let base = select_reader_tools(&modules).unwrap();
    let fallback = base
        .iter()
        .find(|tool| tool["name"] == "web_search")
        .unwrap();
    assert_eq!(fallback["input_schema"], json!({"type":"object"}));
    assert_eq!(fallback["module"], prefrontal_core::MODULE_ID);
    {
        let without_tags = tools_with_search(base.clone(), &[]);
        assert_eq!(
            without_tags
                .iter()
                .filter(|tool| tool["name"] == "web_search")
                .collect::<Vec<_>>(),
            [fallback]
        );
        let tagged = search_fixture();
        let expected = tagged
            .declarations(WEB_SEARCH, Some(prefrontal_core::MODULE_ID))
            .pop()
            .unwrap();
        assert_ne!(
            &expected, fallback,
            "the legacy registration differs from the tagged provider's definition"
        );
        let with_tags = tools_with_search(base.clone(), &[tagged]);
        assert_eq!(
            with_tags
                .iter()
                .filter(|tool| tool["name"] == "web_search")
                .collect::<Vec<_>>(),
            [&expected]
        );
        assert!(with_tags.iter().any(|tool| tool["name"] == "code_search"));
    }
}

#[test]
fn reader_selection_refuses_missing_file_reading_capability() {
    let error = select_reader_tools(&[]).unwrap_err();
    assert_eq!(error.code, "reader_tools_unavailable");
    assert_eq!(error.message, "no tool provider serves file reading");
    let mut wrong_role = provider("replacement-reader");
    wrong_role["roles"][0]["role"] = json!("management");
    assert!(select_reader_tools(&[wrong_role]).is_err());
    let search_only = json!({"module_id":"search-only","roles":[{"role":"tool_provider","tools":[{"name":"search","schema":{"type":"object"}}]}]});
    assert!(select_reader_tools(&[search_only]).is_err());
}

#[tokio::test]
async fn reader_tagged_search_requires_preflight_and_keeps_vendored_definitions() {
    use crate::fetch_plan::{
        capability,
        preflight::{ManifestCache, PreflightError, PreflightPort, Preflighter},
    };
    struct SearchPort {
        catalog: Value,
        supported: bool,
        requests: Arc<std::sync::Mutex<Vec<Value>>>,
    }
    impl PreflightPort for SearchPort {
        fn catalog<'a>(
            &'a self,
            module: &'a str,
            _: &'a Path,
            request: Value,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
        > {
            Box::pin(async move {
                assert_eq!(module, "plexus");
                let mut requests = self.requests.lock().unwrap();
                let mut answer = self.catalog.clone();
                match requests.len() {
                    0 => {
                        assert_eq!(request, json!({"params":{}}));
                        answer = crate::fetch_plan::capability_preset_catalog_fixture("plexus", "");
                    }
                    1 => assert_eq!(request, json!({"preset":"worker","params":{}})),
                    _ => panic!("search discovery must fetch only default and worker catalogs"),
                }
                requests.push(request);
                Ok(answer)
            })
        }
        fn describe<'a>(
            &'a self,
            module: &'a str,
            _: &'a Path,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
        > {
            Box::pin(async move {
                assert!(matches!(
                    module,
                    "repository" | "plexus" | "basal" | "cerebellum"
                ));
                let filter_supported = module == "plexus" && self.supported;
                let mut description = cortexkit_role_tool_provider::describe::RoleDescribe::new(
                    vec![cortexkit_role_tool_provider::describe::Major {
                        version: cortexkit_role_tool_provider::PROVIDES.into(),
                        ops: vec![
                            cortexkit_role_tool_provider::ops::ROLE_DESCRIBE.into(),
                            cortexkit_role_tool_provider::ops::TOOL_CATALOG.into(),
                        ],
                        stability: "alpha".into(),
                    }],
                    "test",
                );
                description = description.with_tool_capabilities(match module {
                    "plexus" => vec![capability::PUBLIC_CODE_SEARCH, capability::WEB_SEARCH],
                    "repository" => vec![capability::REPOSITORY_READ],
                    "basal" => vec!["basal:flow.manage/v1"],
                    _ => vec!["browser.use/v1"],
                });
                if filter_supported {
                    description = description
                        .with_capabilities(vec![RETIRED_CATALOG_CAPABILITY_FILTER.into()]);
                }
                Ok(serde_json::to_value(description).unwrap())
            })
        }
    }
    let catalog = crate::fetch_plan::capability_preset_catalog_fixture("plexus", "worker");
    let modules = vec![
        provider("repository"),
        capability::module_fixture("plexus", &catalog),
        capability::module_fixture(
            "basal",
            &json!({"tools":[{"name":"delegate","capabilities":[]}]}),
        ),
        capability::module_fixture(
            "cerebellum",
            &json!({"tools":[{"name":"browser_use","capabilities":["browser.use/v1"]}]}),
        ),
    ];
    let base = select_reader_tools(&modules).unwrap();
    assert!(base
        .iter()
        .all(|tool| tool["name"] != "web_search" && tool["name"] != "code_search"));
    for supported in [false, true] {
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let preflighter = Preflighter::new(
            Arc::new(ManifestCache::new()),
            SearchPort {
                catalog: catalog.clone(),
                supported,
                requests: requests.clone(),
            },
            "machine",
        );
        let searches = capability::discover_relayed_search(
            &preflighter,
            &modules,
            Path::new("/repo"),
            "worker",
            &capability::SEARCH_GRANT_CAPABILITIES,
            false,
        )
        .await;
        assert_eq!(
            *requests.lock().unwrap(),
            [json!({"params":{}}), json!({"preset":"worker","params":{}})]
        );
        let tools = tools_with_search(base.clone(), &searches);
        for definition in catalog["tools"].as_array().unwrap() {
            let tool = tools
                .iter()
                .find(|tool| tool["name"] == definition["name"])
                .unwrap();
            assert_eq!(tool["description"], definition["description"]);
            assert_eq!(tool["input_schema"], definition["input_schema"]);
            assert_eq!(
                tool["module"],
                if definition["name"] == "web_search" {
                    prefrontal_core::MODULE_ID
                } else {
                    "plexus"
                }
            );
        }
    }
}
