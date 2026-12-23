use super::*;
use crate::fetch_plan::{capability, plan, preflight, production};
use cortexkit_role_tool_provider::call::{ToolMajorPin, VersionedSchemaPin};
use sha2::{Digest, Sha256};

const HEAD: &[u8] =
    include_bytes!("../../../../test-vectors/aft-catalog-tp2-batch24/head.catalog.json");
const HEAD_GPT: &[u8] =
    include_bytes!("../../../../test-vectors/aft-catalog-tp2-batch24/head-gpt.catalog.json");
const READER: &[u8] =
    include_bytes!("../../../../test-vectors/aft-catalog-tp2-batch24/reader.catalog.json");
const SAMPLES: [(&str, &[u8], usize); 3] = [
    ("head.catalog.json", HEAD, 22),
    ("head-gpt.catalog.json", HEAD_GPT, 21),
    ("reader.catalog.json", READER, 8),
];

fn names(tools: &[Value]) -> Vec<&str> {
    tools
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect()
}

fn sample(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

#[test]
fn catalog_samples_are_checksum_pinned_and_versioned() {
    let sums = include_str!("../../../../test-vectors/aft-catalog-tp2-batch24/SHA256SUMS");
    let actual: String = SAMPLES
        .into_iter()
        .map(|(file, bytes, count)| {
            let reply = sample(bytes);
            let tools = reply["tools"].as_array().unwrap();
            assert_eq!(tools.len(), count, "{file}");
            assert!(
                tools.iter().all(|tool| tool["version"] == "1.0.0"),
                "{file}"
            );
            format!("{:x}  {file}\n", Sha256::digest(bytes))
        })
        .collect();
    assert_eq!(actual, sums);
    assert!(names(sample(HEAD)["tools"].as_array().unwrap()).contains(&"write"));
    let gpt = sample(HEAD_GPT);
    let gpt_names = names(gpt["tools"].as_array().unwrap());
    assert!(gpt_names.contains(&"apply_patch"));
    assert!(!gpt_names.contains(&"write") && !gpt_names.contains(&"edit"));
}

fn module() -> Value {
    json!({"module_id":"aft", "capabilities":{"provides":["tool-provider/v1", "call-modes/v1"]}})
}

fn description() -> Value {
    json!({"majors":[{"version":"tool-provider/v1","ops":["role.describe","tool.catalog"],"stability":"alpha"}],"implementation_version":"fixture","capabilities":[]})
}

struct Aft {
    reply: Value,
    preset: &'static str,
}

impl preflight::PreflightPort for Aft {
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
    ) -> BoxFuture<'a, Result<Value, preflight::PreflightError>> {
        Box::pin(async move {
            assert_eq!(module, "aft");
            if request.get("preset").is_none() {
                return Ok(json!({"tools": [], "presets": ["head", "worker", "reader"]}));
            }
            assert_eq!(request["preset"], self.preset);
            Ok(self.reply.clone())
        })
    }

    fn describe<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
    ) -> BoxFuture<'a, Result<Value, preflight::PreflightError>> {
        assert_eq!(module, "aft");
        Box::pin(async { Ok(description()) })
    }
}

#[tokio::test]
async fn direct_provider_preflight_keeps_versioned_tools_in_runner_plans() {
    use plan::SessionKind::{Head, ReadOnlyWorker, Worker};

    for (kind, bytes) in [
        (Head, HEAD),
        (Head, HEAD_GPT),
        // No worker reply was captured. Exercise its separate preset request
        // and shared reply decoder with the versioned Claude head body.
        (Worker, HEAD),
        (ReadOnlyWorker, READER),
    ] {
        let preset = kind.aft_preset();
        let reply = sample(bytes);
        let tools = reply["tools"].as_array().unwrap();
        let aft = Aft {
            reply: reply.clone(),
            preset,
        };
        let preflighter = preflight::Preflighter::new(Arc::default(), aft, "machine");
        let modules = [module()];
        let root = Path::new("/repo");
        let params = kind.aft_params();
        let mut providers = capability::discover(
            &preflighter,
            &modules,
            root,
            preset,
            params.as_object().unwrap(),
            false,
        )
        .await;
        assert_eq!(providers.len(), 1);
        let provider = providers.pop().unwrap().unwrap();
        assert_eq!(provider.manifest.catalog_tools, *tools);
        assert!(provider.has(capability::REPOSITORY_READ));

        let spec = production::compose_session(
            "broca",
            &preflighter,
            &modules,
            root,
            kind,
            plan::worker_role_item("mason"),
            plan::RunnerCapabilities::default(),
            false,
        )
        .await
        .unwrap();
        let item = spec
            .tool_items
            .iter()
            .find(|item| item.item.provider == "aft")
            .unwrap();
        assert_eq!(item.item.preset.as_deref(), Some(preset));
        assert_eq!(
            item.tools
                .iter()
                .map(|tool| tool.name.as_str())
                .collect::<Vec<_>>(),
            names(tools)
        );
        let built = plan::build_plan(&spec).unwrap();
        assert!(names(tools)
            .iter()
            .all(|name| built.tool_names.iter().any(|tool| tool == name)));
    }
}

impl Port for Aft {
    fn modules(&self) -> BoxFuture<'_, Result<Vec<Value>, String>> {
        Box::pin(async { Ok(vec![module()]) })
    }

    fn describe<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
    ) -> BoxFuture<'a, Result<Value, String>> {
        assert_eq!(module, "aft");
        Box::pin(async { Ok(description()) })
    }

    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
    ) -> BoxFuture<'a, Result<Value, String>> {
        assert_eq!(module, "aft");
        assert_eq!(request, json!({"params":{}}));
        Box::pin(async { Ok(self.reply.clone()) })
    }

    fn scoped_catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
        _: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        assert_eq!(module, "aft");
        if self.preset == "head" {
            assert_eq!(
                request,
                json!({"preset":"head","params":{"behavior":"interactive"}})
            );
        } else {
            assert_eq!(request, json!({}));
        }
        Box::pin(async { Ok(self.reply.clone()) })
    }

    fn ensure_head_route<'a>(
        &'a self,
        _: &'a str,
        _: &'a RelayContext,
    ) -> BoxFuture<'a, Result<RouteLease, ErrorBody>> {
        unreachable!("catalog reads do not open a relay call route")
    }

    fn call<'a>(
        &'a self,
        _: &'a str,
        _: &'a RelayContext,
        _: Vec<u8>,
        _: &'a AtomicBool,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        unreachable!("catalog reads do not dispatch tools")
    }
}

#[tokio::test]
async fn head_discovery_drops_aft_tools_without_head_tags() {
    let store = crate::relay_custody::test_store();
    let root = Path::new(prefrontal_test_support::test_absolute_path!("/project"));
    for (_, bytes, _) in SAMPLES {
        let reply = sample(bytes);
        let relay = Arc::new(HeadTools::with_port(
            store.clone(),
            Arc::new(Aft {
                reply: reply.clone(),
                preset: "",
            }),
        ));
        let listing = relay.tools(root, &Value::Null).await.unwrap();
        let state = relay.catalogs.lock().unwrap();
        let stored = &state.providers[&discovery_key(root, None)]["aft"];
        let mut projected = reply;
        projected["tools"] = json!([]);
        assert_eq!(**stored, projected);
        let snapshot = listing["snapshot"].as_str().unwrap();
        assert!(state.snapshots[snapshot].tools.is_empty());
        assert_eq!(listing["tools"], json!([]));
    }
}

#[tokio::test]
async fn codemode_run_catalog_keeps_raw_versions_and_filters_only_by_mode() {
    let store = crate::relay_custody::test_store();
    let scope = crate::flow_relay::HeadScope {
        agent_id: "head-agent".into(),
        session_id: "head-session".into(),
        harness: "broca".into(),
        scope_ref: "head-scope".into(),
        scope_epoch: 1,
        attributes: Default::default(),
    };
    for (_, bytes, _) in SAMPLES {
        let reply = sample(bytes);
        let relay = Arc::new(HeadTools::with_port(
            store.clone(),
            Arc::new(Aft {
                reply: reply.clone(),
                preset: "",
            }),
        ));
        let modules = relay
            .run_catalog(
                Path::new(prefrontal_test_support::test_absolute_path!("/project")),
                &scope,
            )
            .await
            .unwrap();
        assert_eq!(modules[0]["roles"][0]["tools"], reply["tools"]);

        let catalog = crate::codemode_scope::catalog(&modules).unwrap();
        let mut expected = names(reply["tools"].as_array().unwrap());
        // AFT omits modes on bash_watch, so it is callable directly but not from a program.
        expected.retain(|name| *name != "bash_watch");
        expected.sort_unstable();
        assert_eq!(
            catalog
                .iter()
                .map(|tool| tool.tool.as_str())
                .collect::<Vec<_>>(),
            expected
        );
        assert!(catalog
            .iter()
            .all(|tool| tool.module == "aft" && tool.op == tool.tool));
    }
}

#[tokio::test]
async fn configured_runner_head_program_reads_the_applied_provider_preset() {
    use crate::fetch_plan::head_selection::HeadSelection;

    let store = crate::relay_custody::test_store();
    let scope = crate::flow_relay::HeadScope {
        agent_id: "head-agent".into(),
        session_id: "head-session".into(),
        harness: "broca".into(),
        scope_ref: "head-scope".into(),
        scope_epoch: 1,
        attributes: Default::default(),
    };
    let reply = sample(SAMPLES[0].1);
    let relay = Arc::new(HeadTools::with_port(
        store,
        Arc::new(Aft {
            reply: reply.clone(),
            preset: "head",
        }),
    ));
    let selection = HeadSelection::parse(Some(&json!({"version":1,"capabilities":{},"providers":{
        "aft":{"preset":"head","params":{"behavior":"interactive"}}
    }})))
    .unwrap()
    .unwrap();
    let modules = relay
        .configured_run_catalog(
            Path::new(prefrontal_test_support::test_absolute_path!("/project")),
            &scope,
            &selection,
        )
        .await
        .unwrap();
    assert_eq!(modules[0]["roles"][0]["tools"], reply["tools"]);
}

#[test]
fn fixture_tp2_pin_is_admitted_by_major_and_forwarded_unchanged() {
    let reply = sample(READER);
    let tool: cortexkit_role_tool_provider::catalog::CatalogTool =
        serde_json::from_value(reply["tools"][0].clone()).unwrap();
    assert_eq!(tool.name, "read");
    let major = tool.version.unwrap().major;
    assert_eq!(major, 1);
    let pin = |schema_digest, major| {
        VersionedSchemaPin::Tp2(ToolMajorPin::new(&tool.name, schema_digest, major))
            .encode()
            .unwrap()
    };
    let wire = pin(tool.schema_digest.clone(), major);
    assert_eq!(wire, format!("tp2:read:{}:1", tool.schema_digest));
    let key = "reader-call:1";
    let arguments = json!({"path":"README.md"});
    let request = serde_json::from_value(json!({
        "name": tool.name, "schema_pin": wire, "arguments": arguments, "call_key": key,
    }))
    .unwrap();
    let parsed = cortexkit_role_tool_provider::call::check_versioned_call(&request)
        .unwrap()
        .unwrap();
    crate::forwarding_provider::check_catalog_pin(&parsed, &tool).unwrap();
    let old_digest = "0".repeat(64);
    assert_ne!(tool.schema_digest, old_digest);
    crate::forwarding_provider::check_owned_call_pin(&json!(pin(old_digest.clone(), major)), &tool)
        .unwrap();
    let error =
        crate::forwarding_provider::check_owned_call_pin(&json!(pin(old_digest, major + 1)), &tool)
            .unwrap_err();
    assert_eq!(
        error.code,
        cortexkit_role_tool_provider::errors::TOOL_MAJOR_CHANGED
    );

    let root = Path::new(prefrontal_test_support::test_absolute_path!("/project"));
    let mut params =
        crate::forwarding_provider::relay_params("reader", root, None, &arguments, None);
    crate::relay_custody::stamp_forwarding_origin(
        &mut params,
        Some(&subc_protocol::Principal::Reserved {
            module_id: "broca".into(),
        }),
        Some(key),
        Some(&wire),
    );
    let context = crate::relay_custody::context(
        &crate::relay_custody::test_store(),
        &params,
        "reader",
        "broca",
        root,
        Value::Null,
    )
    .unwrap();
    let mut frame = json!({"name":"read", "arguments":arguments});
    crate::relay_custody::stamp_provider_origin(&mut frame, &context);
    assert_eq!(frame["origin"]["schema_pin"], wire);
    assert_eq!(frame["origin"]["call_key"], key);
    assert_eq!(frame["arguments"], arguments);
}
