use crate::llm_runner_consumer::{
    contract_read_page, contract_read_reply, parse_envelope, read_page_from_wire_value,
    read_snapshot_from_wire_value, session_read_refusal, BrocaReadFailure, LlmRunnerConsumer,
    LlmRunnerConsumerError, LlmRunnerReadEnvelope, LlmRunnerReadPagePart, RawCallTransport,
    OP_SESSION_READ,
};
use prefrontal_core::manager::canonical::CanonicalPart;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

const CAPTURES: &[(&str, &[u8])] = &[
    (
        "README.md",
        include_bytes!("../../../../../test-vectors/broca-app-readers-v1/README.md"),
    ),
    (
        "role-describe-before.json",
        include_bytes!(
            "../../../../../test-vectors/broca-app-readers-v1/role-describe-before.json"
        ),
    ),
    (
        "role-describe-after.json",
        include_bytes!("../../../../../test-vectors/broca-app-readers-v1/role-describe-after.json"),
    ),
    (
        "session-read-owner.json",
        include_bytes!("../../../../../test-vectors/broca-app-readers-v1/session-read-owner.json"),
    ),
    (
        "session-read-listed.json",
        include_bytes!("../../../../../test-vectors/broca-app-readers-v1/session-read-listed.json"),
    ),
    (
        "session-read-unlisted-refusal.json",
        include_bytes!(
            "../../../../../test-vectors/broca-app-readers-v1/session-read-unlisted-refusal.json"
        ),
    ),
    (
        "plan-readers-invalid-refusal.json",
        include_bytes!(
            "../../../../../test-vectors/broca-app-readers-v1/plan-readers-invalid-refusal.json"
        ),
    ),
];

fn capture(name: &str) -> &'static [u8] {
    CAPTURES.iter().find(|(path, _)| *path == name).unwrap().1
}

fn body(name: &str) -> Value {
    serde_json::from_slice(capture(name)).unwrap()
}

struct Captured {
    bytes: Vec<u8>,
    method: &'static str,
    calls: std::sync::atomic::AtomicUsize,
}

impl RawCallTransport for Captured {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        request: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&request).unwrap();
            if request["method"] == "role.describe" && self.method != "role.describe" {
                return Ok(serde_json::to_vec(&json!({
                    "result": body("role-describe-after.json")
                }))
                .unwrap());
            }
            if self.method == "session.send" && request["method"] == "session.baseline" {
                return Ok(crate::broca_session_change_fixtures::envelope(
                    crate::broca_session_change_fixtures::BASELINES[0].1,
                ));
            }
            assert_eq!(request["method"], self.method);
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let body: Value = serde_json::from_slice(&self.bytes).unwrap();
            if body["code"].is_string() {
                Err(CallError::Module(serde_json::from_value(body).unwrap()))
            } else {
                Ok(self.bytes.clone())
            }
        })
    }
}

fn consumer(bytes: Vec<u8>, method: &'static str) -> (LlmRunnerConsumer, Arc<Captured>) {
    let transport = Arc::new(Captured {
        bytes,
        method,
        calls: std::sync::atomic::AtomicUsize::new(0),
    });
    (
        crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(
            transport.clone(),
        ),
        transport,
    )
}

#[test]
fn broca_app_readers_sample_integrity() {
    use sha2::{Digest, Sha256};
    let sums = include_bytes!("../../../../../test-vectors/broca-app-readers-v1/SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(sums)),
        "4cdcebdcd832782a93be768c5746d03a688b77a0174a07441a17eeccfdd78d43"
    );
    let sums = std::str::from_utf8(sums).unwrap();
    assert_eq!(sums.lines().count(), CAPTURES.len());
    for (path, bytes) in CAPTURES {
        let expected = format!("{:x}  {path}", Sha256::digest(bytes));
        assert_eq!(sums.lines().filter(|line| *line == expected).count(), 1);
    }
    assert_eq!(
        capture("session-read-owner.json"),
        capture("session-read-listed.json")
    );
    let before = body("role-describe-before.json");
    let mut after = body("role-describe-after.json");
    let capabilities = after["capabilities"].as_array_mut().unwrap();
    assert_eq!(
        capabilities
            .iter()
            .filter(|cap| *cap == "app_readers")
            .count(),
        1
    );
    capabilities.retain(|cap| cap != "app_readers");
    assert_eq!(before, after);
}

#[tokio::test]
async fn broca_app_readers_consumer_describe_and_capability_projections() {
    let before = body("role-describe-before.json");
    let after = body("role-describe-after.json");
    let mut differences = Vec::new();
    crate::llm_runner_consumer::broca_role_describe_0_3_261::compare_pair(
        &mut differences,
        "app_readers",
        &before,
        &after,
        &["app_readers"],
    );
    assert!(differences.is_empty(), "{differences:#?}");
    for description in [&before, &after] {
        let (core, _) = consumer(
            serde_json::to_vec(&json!({"result": description})).unwrap(),
            "role.describe",
        );
        assert_eq!(core.read_role_description().await.unwrap(), *description);
        core.prepare_inbox_capabilities().await.unwrap();
        assert_eq!(core.cached_role_description().as_deref(), Some(description));
        assert_eq!(
            core.mode3_feature_advertised("app_readers").await,
            description == &after,
        );
        let _: cortexkit_role_llm_runner::describe::RoleDescribe =
            serde_json::from_value(description.clone()).unwrap();
        cortexkit_role_llm_runner::describe::check_describe(description).unwrap();
        core.require_plans_admission().await.unwrap();
    }
}

#[test]
fn broca_app_readers_status_describe_delivery_decision_is_unchanged() {
    use cortexkit_role_llm_runner::{delivery_order::Mode, describe::check_describe};
    for name in ["role-describe-before.json", "role-describe-after.json"] {
        let description = check_describe(&body(name)).unwrap();
        assert!(Mode::ToolResult.is_declared_by(&description));
    }
}

#[test]
fn broca_app_readers_inbox_describe_delivery_projection_is_unchanged() {
    let before = body("role-describe-before.json");
    let after = body("role-describe-after.json");
    for group in ["h", "r"] {
        let request = json!({"prompt":"synthetic notice", "_core_inbox_delivery":group});
        let mut old = request.clone();
        let mut new = request;
        assert!(crate::inbox::runner_head::project_delivery(
            &mut old, &before
        ));
        assert!(crate::inbox::runner_head::project_delivery(
            &mut new, &after
        ));
        assert_eq!(old, new);
        assert!(new.get("_core_inbox_delivery").is_none());
        assert_eq!(
            new["delivery"],
            if group == "h" {
                json!(["steer", "idle_start"])
            } else {
                json!(["tool_result", "idle_start"])
            }
        );
    }
}

#[test]
fn broca_app_readers_runner_head_describe_decoders() {
    let before = body("role-describe-before.json");
    let after = body("role-describe-after.json");
    for description in [&before, &after] {
        let envelope = serde_json::to_vec(&json!({"result": description})).unwrap();
        assert_eq!(
            cortexkit_role_llm_runner::wire::read_reply::<Value>(&envelope).unwrap(),
            *description,
        );
        crate::runner_head_runtime::check_runner_head_describe("broca", Ok(description.clone()))
            .unwrap();
    }
    let before_caps = crate::runner_head_runtime::runner_capabilities(&before);
    let mut after_caps = crate::runner_head_runtime::runner_capabilities(&after);
    assert!(!before_caps.declares_app_readers);
    assert!(after_caps.declares_app_readers);
    after_caps.declares_app_readers = false;
    assert_eq!(before_caps, after_caps);
    assert!(!crate::runner_head::declares_group(&before, "app_readers"));
    assert!(crate::runner_head::declares_group(&after, "app_readers"));
}

#[test]
fn broca_app_readers_fetch_plan_admission_requires_plans_and_capability() {
    use crate::fetch_plan::admission::describe_advertises_app_readers;
    assert!(!describe_advertises_app_readers(&body(
        "role-describe-before.json"
    )));
    let mut after = body("role-describe-after.json");
    assert!(describe_advertises_app_readers(&after));
    after["majors"] = json!([]);
    assert!(!describe_advertises_app_readers(&after));
}

#[tokio::test]
async fn broca_app_readers_owner_and_listed_session_read_decoders() {
    for name in ["session-read-owner.json", "session-read-listed.json"] {
        let bytes = capture(name);
        let wire: Value = parse_envelope(OP_SESSION_READ, bytes).unwrap();
        let _: LlmRunnerReadEnvelope = serde_json::from_value(wire.clone()).unwrap();
        let contract: cortexkit_role_llm_runner::read::ReadPage =
            serde_json::from_value(wire.clone()).unwrap();
        let (core, _) = consumer(bytes.to_vec(), OP_SESSION_READ);
        let root = Path::new("/work/repo");
        for page in [
            contract_read_page(contract),
            contract_read_reply(wire.clone()).unwrap(),
            read_page_from_wire_value(wire.clone()).unwrap(),
            core.read_page(root, "synthetic", None, 100).await.unwrap(),
        ] {
            assert_eq!(page.messages.len(), 2, "{name}");
            assert_eq!(page.messages[0].ordinal, 1);
            assert_eq!(page.messages[1].ordinal, 2);
            assert_eq!(
                page.messages[0].parts,
                vec![LlmRunnerReadPagePart::Canonical(CanonicalPart::Text {
                    text: "synthetic prompt".into()
                })]
            );
            assert_eq!(
                page.messages[1].parts,
                vec![LlmRunnerReadPagePart::Canonical(CanonicalPart::Text {
                    text: "synthetic answer".into()
                })]
            );
        }
        let snapshot = read_snapshot_from_wire_value(wire).unwrap();
        assert_eq!(snapshot.messages.len(), 2);
        assert_eq!(
            snapshot.messages,
            core.read_snapshot(root, "synthetic")
                .await
                .unwrap()
                .messages
        );
        assert_eq!(
            snapshot.messages,
            core.read(root, "synthetic").await.unwrap()
        );
    }
}

#[tokio::test]
async fn broca_app_readers_scope_owner_mismatch_is_a_module_error_without_retry() {
    let (core, transport) = consumer(
        capture("session-read-unlisted-refusal.json").to_vec(),
        OP_SESSION_READ,
    );
    let error = core
        .read_page(Path::new("/work/repo"), "synthetic", None, 100)
        .await
        .unwrap_err();
    assert!(session_read_refusal(&error).is_none());
    assert!(BrocaReadFailure::from_error(&error, 1)
        .describe()
        .ends_with("verdict=transient"));
    assert!(
        matches!(error, LlmRunnerConsumerError::Module { method, code, message, detail }
        if method == OP_SESSION_READ && code == "scope_owner_mismatch"
            && message == "the session's read policy does not admit this caller" && detail.is_none())
    );
    assert_eq!(transport.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn broca_app_readers_invalid_params_keeps_plan_readers_detail_without_retry() {
    let request =
        crate::runner_head_refresh::refresh_request(serde_json::Map::new(), "immediately", 1);
    let refusal = serde_json::from_slice(capture("plan-readers-invalid-refusal.json")).unwrap();
    let error =
        crate::runner_head_refresh::validate_refresh_reply(&request, Err(refusal)).unwrap_err();
    assert_eq!(error.code, "invalid_params");
    assert_eq!(error.detail.unwrap()["field"], "plan.readers");
    for method in ["session.refresh", "session.send"] {
        let (core, transport) = consumer(
            capture("plan-readers-invalid-refusal.json").to_vec(),
            method,
        );
        let error = core
            .call_typed::<Value>(Path::new("/work/repo"), "synthetic", method, json!({}))
            .await
            .unwrap_err();
        assert!(
            matches!(error, LlmRunnerConsumerError::Module { method: actual, code, detail: Some(detail), .. }
            if actual == method && code == "invalid_params" && detail["field"] == "plan.readers")
        );
        assert_eq!(transport.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
}
