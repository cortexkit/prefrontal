//! Schema-only conformance coverage of core's served catalogs. Execution and
//! lifecycle conformance belong to the real-daemon tests, not this subject.

use std::collections::BTreeSet;
use std::path::Path;

use async_trait::async_trait;
use cortexkit_role_harness::{
    Harness, HarnessError, KillPoint, KillReport, PointDeclaration, RouteStamp, Trigger,
};
use cortexkit_role_tool_provider_conformance::{
    run_suite, CallSpec, Capability, CaseOutcome, Exchange, ObservedFrame, RouteFailure,
    ScopedPrincipals, ToolProviderSubject, ToolRoute,
};
use serde_json::{json, Value};

use super::{answer_catalog, role_describe, ServedTools};

struct CatalogSubject {
    catalog: Value,
    arguments: Value,
}

struct CatalogRoute(Value);

#[async_trait]
impl ToolRoute for CatalogRoute {
    async fn request(&self, body: Value) -> Result<Exchange, RouteFailure> {
        let answer = match body["name"].as_str() {
            Some("role.describe") => role_describe(),
            Some("tool.catalog") => self.0.clone(),
            _ => {
                return Err(RouteFailure::new(
                    "schema-only subject has no execution route",
                ))
            }
        };
        Ok(Exchange {
            frames: vec![ObservedFrame::Response(answer)],
        })
    }

    async fn request_then_cancel(&self, _body: Value) -> Result<Exchange, RouteFailure> {
        Err(RouteFailure::new(
            "schema-only subject has no execution route",
        ))
    }
}

#[async_trait]
impl Harness for CatalogSubject {
    type Handle = ();
    type Route = CatalogRoute;

    fn declared_points(&self) -> Vec<PointDeclaration> {
        Vec::new()
    }

    async fn spawn(&self, _state_root: &Path) -> Result<(), HarnessError> {
        Ok(())
    }

    async fn route(&self, _handle: &(), _stamp: &RouteStamp) -> Result<CatalogRoute, HarnessError> {
        Ok(CatalogRoute(self.catalog.clone()))
    }

    async fn kill_at(
        &self,
        _handle: (),
        _point: &KillPoint,
        _trigger: Trigger<'_>,
    ) -> Result<KillReport, HarnessError> {
        Err(HarnessError::new("schema-only subject has no lifecycle"))
    }

    async fn restart(&self, _state_root: &Path) -> Result<(), HarnessError> {
        Err(HarnessError::new("schema-only subject has no lifecycle"))
    }
}

#[async_trait]
impl ToolProviderSubject for CatalogSubject {
    fn capabilities(&self) -> BTreeSet<Capability> {
        BTreeSet::new()
    }

    fn plain_stamp(&self) -> RouteStamp {
        RouteStamp {
            principal: "catalog-schema-test".into(),
            scope: None,
        }
    }

    fn scoped_principals(&self) -> Option<ScopedPrincipals> {
        None
    }

    fn catalog_arguments(&self) -> Value {
        self.arguments.clone()
    }

    fn quick_call(&self) -> CallSpec {
        ("unsupported".into(), json!({}))
    }

    fn slow_call(&self) -> Option<CallSpec> {
        None
    }

    fn disabled_tool(&self) -> Option<String> {
        None
    }

    fn held_call(&self, _marker: &Path) -> Option<CallSpec> {
        None
    }

    async fn await_held(&self, _call_key: &str) -> Result<(), HarnessError> {
        Err(HarnessError::new("schema-only subject has no held calls"))
    }

    async fn approve(&self, _call_key: &str) -> Result<(), HarnessError> {
        Err(HarnessError::new("schema-only subject has no approvals"))
    }

    async fn settle(&self) {}
}

async fn portability_outcome(subject: &CatalogSubject) -> CaseOutcome {
    let scratch = prefrontal_test_support::ScratchDir::new("catalog-schema-kit");
    // The kit exposes a suite runner, not a single-case runner. Only the schema
    // inspection case is asserted; this subject deliberately cannot execute tools.
    let report = run_suite(subject, scratch.path()).await.unwrap();
    report
        .cases
        .into_iter()
        .find(|case| case.case == "catalog_schemas_portable")
        .expect("the pinned kit must include schema portability")
        .outcome
}

fn owned_served() -> ServedTools {
    ServedTools::from_catalog_modules(&[]).with_runner_head_config(json!({
        "initiation":{"enabled":true},
        "board":{"enabled":true}, "tools":{"meetings":true}
    }))
}

#[tokio::test]
async fn catalog_schemas_portable_covers_every_owned_tool_in_every_preset() {
    let served = owned_served();
    let mut expected: BTreeSet<String> = crate::codemode_head::TOOLS
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    expected.extend(
        crate::runner_head_tools::TOOLS
            .iter()
            .map(|name| (*name).to_owned()),
    );
    expected.extend(
        crate::worker_tools::declarations()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap().to_owned()),
    );
    expected.extend(
        super::reader_tools::NAMES
            .iter()
            .map(|name| (*name).to_owned()),
    );
    expected.insert("changed_text".into());

    let default = answer_catalog(&json!({}), &served).unwrap();
    let presets: BTreeSet<String> = default["presets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|preset| preset.as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        presets,
        ["head", "reader", "worker", "runner_head", "sidekick"]
            .map(str::to_owned)
            .into()
    );

    let mut checked = BTreeSet::new();
    // No preset is the codemode catalog. It must be checked independently of
    // runner_head because some names have different schemas in those catalogs.
    for arguments in
        std::iter::once(json!({})).chain(presets.into_iter().map(|preset| json!({"preset":preset})))
    {
        let catalog = answer_catalog(&arguments, &served).unwrap();
        let tools = catalog["tools"].as_array().unwrap();
        assert!(!tools.is_empty(), "{arguments}");
        checked.extend(
            tools
                .iter()
                .map(|tool| tool["name"].as_str().unwrap().to_owned()),
        );
        let subject = CatalogSubject { catalog, arguments };
        assert_eq!(
            portability_outcome(&subject).await,
            CaseOutcome::Passed,
            "{}",
            subject.arguments
        );
    }
    assert_eq!(
        checked, expected,
        "every owned name must reach the strict kit case"
    );
}

#[tokio::test]
async fn catalog_schemas_portable_names_untyped_owned_properties() {
    let mut served = owned_served();
    let tool = served
        .tools
        .iter_mut()
        .find(|tool| tool.tool == super::ForwardingTool::ChangedText)
        .unwrap();
    tool.input_schema["properties"]["probe"] = json!({});
    tool.schema_digest = super::schema_digest(&tool.input_schema).unwrap();
    let subject = CatalogSubject {
        catalog: answer_catalog(&json!({"preset":"reader"}), &served).unwrap(),
        arguments: json!({"preset":"reader"}),
    };
    let CaseOutcome::Failed { reason } = portability_outcome(&subject).await else {
        panic!("the kit must detect an untyped property in the production catalog");
    };
    assert!(reason.contains("changed_text input_schema"), "{reason}");
    assert!(reason.contains("/properties/probe"), "{reason}");
}

#[test]
fn ask_form_recommendations_declare_every_accepted_value_shape() {
    let schema = crate::runner_head_tools::input_schema("ask").unwrap();
    assert_eq!(
        schema["properties"]["questions"]["items"]["properties"]["recommended"],
        json!({"anyOf":[
            {"type":"string"},
            {"type":"number"},
            {"type":"array", "items":{"type":"string"}}
        ]})
    );
}

fn vector(name: &str) -> Value {
    crate::test_support::forwarding_provider::vector(name)
}

#[test]
fn live_capture_bytes_match_the_providers_checksums() {
    use sha2::{Digest, Sha256};

    let root =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/core-forwarding-catalog-v1");
    for (folder, expected_count) in [
        ("cerebellum-catalog-831049a6", 2),
        ("basal-catalog-39b71498", 3),
        ("basal-catalog-e7dcbc24", 3),
        ("basal-catalog-3a7a7b0b", 3),
    ] {
        let root = root.join(folder);
        let sums = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
        let mut count = 0;
        for line in sums.lines() {
            let (expected, file) = line.split_once("  ").unwrap();
            let bytes = std::fs::read(root.join(file)).unwrap();
            assert_eq!(
                format!("{:x}", Sha256::digest(&bytes)),
                expected,
                "{folder}/{file}"
            );
            count += 1;
        }
        assert_eq!(count, expected_count, "{folder}");
    }
}

fn assert_only_known_flow_finding(catalog: &Value) {
    let findings: Vec<_> = catalog["tools"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|tool| {
            cortexkit_role_tool_provider::lint_input_schema(&tool["input_schema"])
                .into_iter()
                .map(|finding| {
                    (
                        tool["name"].as_str().unwrap().to_owned(),
                        finding.to_string(),
                    )
                })
        })
        .collect();
    // The historical capture is a negative control: it must keep exactly this
    // finding while the newer live capture passes without exceptions.
    assert_eq!(findings.len(), 1, "{findings:?}");
    assert_eq!(findings[0].0, "flow", "{findings:?}");
    let expected = cortexkit_role_tool_provider::lint_input_schema(&json!({
        "type":"object", "properties":{"trigger":{}}
    }));
    assert_eq!(expected.len(), 1);
    assert_eq!(findings[0].1, expected[0].to_string(), "{findings:?}");
}

async fn assert_known_flow_kit_failure(subject: &CatalogSubject) {
    assert_only_known_flow_finding(&subject.catalog);
    let CaseOutcome::Failed { reason } = portability_outcome(subject).await else {
        panic!("the historical Basal capture has an untyped flow trigger");
    };
    assert!(reason.contains("flow input_schema"), "{reason}");
    assert!(reason.contains("/properties/trigger"), "{reason}");
}

#[tokio::test]
async fn historical_basal_catalog_has_only_the_known_untyped_flow_trigger() {
    let catalog = vector("basal-catalog-39b71498/tool-catalog-answer.json");
    for name in ["codemode", "flow"] {
        let capture = vector(&format!("basal-catalog-39b71498/{name}.json"));
        assert_eq!(
            catalog["tools"]
                .as_array()
                .unwrap()
                .iter()
                .find(|tool| tool["name"] == name)
                .unwrap(),
            &capture
        );
    }
    assert_known_flow_kit_failure(&CatalogSubject {
        catalog,
        arguments: json!({}),
    })
    .await;
}

#[tokio::test]
async fn live_basal_catalog_schemas_portable() {
    let catalog = vector("basal-catalog-3a7a7b0b/tool-catalog-answer.json");
    for name in ["codemode", "flow"] {
        let capture = vector(&format!("basal-catalog-3a7a7b0b/{name}.json"));
        assert_eq!(
            catalog["tools"]
                .as_array()
                .unwrap()
                .iter()
                .find(|tool| tool["name"] == name)
                .unwrap(),
            &capture
        );
    }
    for tool in catalog["tools"].as_array().unwrap() {
        let findings = cortexkit_role_tool_provider::lint_input_schema(&tool["input_schema"]);
        assert!(findings.is_empty(), "{}: {findings:?}", tool["name"]);
    }
    assert_eq!(
        portability_outcome(&CatalogSubject {
            catalog,
            arguments: json!({}),
        })
        .await,
        CaseOutcome::Passed
    );
}

#[tokio::test]
async fn catalog_schemas_stay_portable_without_browser_relays_in_any_preset() {
    let served = ServedTools::from_catalog_modules(&[vector("cerebellum-catalog-entry.json")])
        .with_runner_head_config(json!({
            "initiation":{"enabled":true},
            "board":{"enabled":true}, "tools":{"meetings":true}
        }));
    for preset in ["head", "worker", "runner_head"] {
        let arguments = json!({"preset":preset});
        let catalog = answer_catalog(&arguments, &served).unwrap();
        let tools = catalog["tools"].as_array().unwrap();
        for name in ["browser_use", "computer_use", "web_search", "code_search"] {
            assert!(
                tools.iter().all(|tool| tool["name"] != name),
                "{preset} unexpectedly serves {name}"
            );
        }
        assert_eq!(
            portability_outcome(&CatalogSubject { catalog, arguments }).await,
            CaseOutcome::Passed,
            "{preset}"
        );
    }
}
