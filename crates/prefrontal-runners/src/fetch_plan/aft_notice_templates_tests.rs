use super::{capability, plan::*, preflight::*, production};
use cortexkit_role_llm_runner::delivery_order::{template_digest, Template, TemplateUse};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    path::Path,
    sync::{Arc, Mutex},
};

const SAMPLES: &[(&str, &[u8])] = &[
    (
        "README.md",
        include_bytes!("../../../../test-vectors/aft-notice-templates-v1/README.md"),
    ),
    (
        "head.catalog.json",
        include_bytes!("../../../../test-vectors/aft-notice-templates-v1/head.catalog.json"),
    ),
    (
        "head.sends.json",
        include_bytes!("../../../../test-vectors/aft-notice-templates-v1/head.sends.json"),
    ),
    (
        "reader.catalog.json",
        include_bytes!("../../../../test-vectors/aft-notice-templates-v1/reader.catalog.json"),
    ),
    (
        "reader.sends.json",
        include_bytes!("../../../../test-vectors/aft-notice-templates-v1/reader.sends.json"),
    ),
    (
        "worker.catalog.json",
        include_bytes!("../../../../test-vectors/aft-notice-templates-v1/worker.catalog.json"),
    ),
    (
        "worker.sends.json",
        include_bytes!("../../../../test-vectors/aft-notice-templates-v1/worker.sends.json"),
    ),
];

fn sample(name: &str) -> Value {
    serde_json::from_slice(SAMPLES.iter().find(|(file, _)| *file == name).unwrap().1).unwrap()
}

#[test]
fn aft_notice_template_samples_are_checksum_pinned() {
    let sums = include_bytes!("../../../../test-vectors/aft-notice-templates-v1/SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(sums)),
        "50e4ff64247b3356d27ae847c155a5276280d75ddd76b4fb75b48c6dfd6d1899"
    );
    let actual: String = SAMPLES
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
        .collect();
    assert_eq!(actual.as_bytes(), sums);
}

struct Aft {
    requests: Mutex<Vec<Value>>,
    catalogs: Mutex<Vec<Value>>,
    unsolicited_templates: bool,
}

impl Aft {
    fn new(unsolicited_templates: bool) -> Arc<Self> {
        Arc::new(Self {
            requests: Default::default(),
            catalogs: Mutex::new(
                ["head", "worker", "reader"]
                    .map(|preset| sample(&format!("{preset}.catalog.json")))
                    .into(),
            ),
            unsolicited_templates,
        })
    }
}

impl PreflightPort for Arc<Aft> {
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            assert_eq!(module, "aft");
            self.requests.lock().unwrap().push(request.clone());
            let index = match request["preset"].as_str() {
                Some("head") | None => 0,
                Some("worker") => 1,
                Some("reader") => 2,
                preset => panic!("unexpected preset: {preset:?}"),
            };
            let mut answer = self.catalogs.lock().unwrap()[index].clone();
            if request["notice_templates"] != true && !self.unsolicited_templates {
                answer.as_object_mut().unwrap().remove("notice_templates");
            }
            Ok(super::synthetic_role_catalog(answer, &request))
        })
    }

    fn describe<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async {
            Ok(
                json!({"majors":[{"version":"tool-provider/v1","ops":["role.describe","tool.catalog"],"stability":"alpha"}],"implementation_version":"fixture","capabilities":[]}),
            )
        })
    }
}

async fn compose(
    preflighter: &Preflighter<Arc<Aft>>,
    kind: SessionKind,
    delivery_order: bool,
    nonce_verified: Option<Value>,
    refresh: bool,
) -> FetchPlan {
    let mut module = capability::module_fixture("aft", &json!({"tools":[]}));
    module["capabilities"]["provides"] = json!(["tool-provider/v1", "session-notices/v1"]);
    if let Some(verified) = nonce_verified {
        module["nonce_verified"] = verified;
    }
    let spec = production::compose_session(
        "broca",
        preflighter,
        &[module],
        Path::new("/repo"),
        kind,
        worker_role_item("mason"),
        RunnerCapabilities {
            declares_delivery_order: delivery_order,
            ..Default::default()
        },
        refresh,
    )
    .await
    .unwrap();
    build_plan(&spec).unwrap()
}

#[tokio::test]
async fn aft_notice_templates_preserve_each_preset_and_match_send_digests() {
    let aft = Aft::new(false);
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), aft.clone(), "machine");
    for kind in [SessionKind::Head, SessionKind::Worker, SessionKind::Reader] {
        let plan = compose(&preflighter, kind, true, Some(json!(true)), false).await;
        let catalog = sample(&format!("{}.catalog.json", kind.aft_preset()));
        let senders = plan.value["senders"].as_array().unwrap();
        assert_eq!(senders.len(), 1);
        assert_eq!(senders[0]["module"], "aft");
        let admitted = &senders[0]["templates"];
        assert_eq!(admitted, &catalog["notice_templates"]);
        assert_eq!(
            serde_json::to_vec(admitted).unwrap(),
            serde_json::to_vec(&catalog["notice_templates"]).unwrap()
        );
        assert_eq!(
            plan.provider_fingerprints["aft"].catalog_digest,
            catalog["catalog_digest"].as_str().unwrap()
        );
        let templates: Vec<Template> = serde_json::from_value(admitted.clone()).unwrap();
        let sends = sample(&format!("{}.sends.json", kind.aft_preset()));
        assert!(!sends.as_array().unwrap().is_empty());
        for send in sends.as_array().unwrap() {
            let used: TemplateUse =
                serde_json::from_value(send["params"]["template"].clone()).unwrap();
            let template = templates
                .iter()
                .find(|template| template.id == used.id)
                .unwrap();
            assert_eq!(
                used.digest,
                template_digest(template),
                "{}: {}",
                kind.aft_preset(),
                used.id
            );
        }
    }
    let requests = aft.requests.lock().unwrap();
    assert_eq!(requests.len(), 4);
    assert!(requests
        .iter()
        .all(|request| request["notice_templates"] == true));
    assert!(requests
        .iter()
        .all(|request| request["params"].get("notice_templates").is_none()));
}

#[tokio::test]
async fn catalog_sidekick_plan_admits_afts_repeat_call_template() {
    use crate::catalog_generation::{CatalogPin, PackageKind};
    use crate::persona::role::contract::workers::{worker_contract, ResultChannel};
    use crate::persona::role::launch::{select, CatalogRoleLaunch};
    use crate::sidekick::lanes::Lane;
    use crate::sidekick_lane_plan::catalog;

    let aft = Aft::new(false);
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), aft.clone(), "machine");
    let reader = sample("reader.catalog.json");
    let mut module = capability::module_fixture("aft", &reader);
    module["capabilities"]["provides"] = json!(["tool-provider/v1", "session-notices/v1"]);
    module["nonce_verified"] = json!(true);
    let tags = reader["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["capabilities"][0].as_str().unwrap().to_owned())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let pin = CatalogPin {
        name: "@example/role-reader".into(),
        incarnation: None,
        version: "1.0.0".into(),
        kind: PackageKind::Role,
        manifest_sha256: "1".repeat(64),
        archive_sha256: "2".repeat(64),
        github: None,
        publisher_fingerprint: "3".repeat(64),
        publisher: None,
        root: false,
    };
    let selection = select(
        worker_contract("prefrontal/reader@1").unwrap(),
        None,
        Some(&pin),
        None,
        None,
    );
    let role = CatalogRoleLaunch::new(&selection, pin, tags, "Reader role".into());
    let (composed, _) = catalog::compose(
        &preflighter,
        &[module],
        Path::new("/repo"),
        Lane::Review,
        RunnerCapabilities {
            declares_delivery_order: true,
            ..Default::default()
        },
        &role,
        ResultChannel::Text,
        &json!({}),
    )
    .await
    .unwrap();
    let composed = composed.build().unwrap();
    assert_eq!(composed.plan.value["senders"][0]["module"], "aft");
    assert_eq!(
        composed.plan.value["senders"][0]["templates"],
        reader["notice_templates"]
    );
    assert!(aft
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|request| { request["preset"] == "reader" && request["notice_templates"] == true }));
}

#[tokio::test]
async fn aft_notice_templates_without_delivery_order_keep_legacy_plan_and_requests() {
    let aft = Aft::new(true);
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), aft.clone(), "machine");
    for kind in [SessionKind::Head, SessionKind::Worker, SessionKind::Reader] {
        let plan = compose(&preflighter, kind, false, Some(json!(true)), false).await;
        let catalog = sample(&format!("{}.catalog.json", kind.aft_preset()));
        // Compose the pre-template plan directly from the original catalog tools.
        // Unsolicited templates must not alter even one serialized plan member.
        let legacy = session_spec(
            kind,
            worker_role_item("mason"),
            &Manifests {
                core: production::core_manifest(&[], kind).unwrap(),
                aft: Some(manifest_from_answer("aft", &catalog).unwrap().tools),
                context_provider: None,
                context_provider_compacting: false,
            },
            RunnerCapabilities::default(),
        );
        let legacy = build_plan(&legacy).unwrap();
        assert_eq!(
            serde_json::to_vec(&plan.value).unwrap(),
            serde_json::to_vec(&legacy.value).unwrap()
        );
        assert_eq!(plan.identity, legacy.identity);
        assert!(plan.value.get("senders").is_none());
    }
    let requests: Vec<String> = aft
        .requests
        .lock()
        .unwrap()
        .iter()
        .map(|request| serde_json::to_string(request).unwrap())
        .collect();
    assert_eq!(
        requests,
        [
            r#"{"params":{}}"#,
            r#"{"params":{"behavior":"interactive","scope":"all","tool_descs":"full"},"preset":"head"}"#,
            r#"{"params":{"behavior":"autonomous","scope":"all","tool_descs":"full"},"preset":"worker"}"#,
            r#"{"params":{"behavior":"autonomous","scope":"read","tool_descs":"concise"},"preset":"reader"}"#,
        ]
    );
}

#[tokio::test]
async fn aft_notice_templates_require_daemon_proof_even_after_a_verified_fetch() {
    let aft = Aft::new(true);
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), aft.clone(), "machine");
    let verified = compose(
        &preflighter,
        SessionKind::Worker,
        true,
        Some(json!(true)),
        false,
    )
    .await;
    assert!(!verified.value["senders"][0]["templates"]
        .as_array()
        .unwrap()
        .is_empty());
    aft.requests.lock().unwrap().clear();
    for verification in [None, Some(json!(false)), Some(json!("true"))] {
        let unverified =
            compose(&preflighter, SessionKind::Worker, true, verification, false).await;
        assert_eq!(unverified.value["senders"], json!([{"module":"aft"}]));
    }
    let requests = aft.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert!(requests
        .iter()
        .all(|request| request.get("notice_templates").is_none()));
}

#[tokio::test]
async fn aft_notice_template_catalog_cache_is_separate_from_legacy_requests() {
    let aft = Aft::new(false);
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), aft.clone(), "machine");
    let legacy = compose(
        &preflighter,
        SessionKind::Worker,
        false,
        Some(json!(true)),
        false,
    )
    .await;
    let enabled = compose(
        &preflighter,
        SessionKind::Worker,
        true,
        Some(json!(true)),
        false,
    )
    .await;
    assert!(!enabled.value["senders"][0]["templates"]
        .as_array()
        .unwrap()
        .is_empty());
    let legacy_again = compose(
        &preflighter,
        SessionKind::Worker,
        false,
        Some(json!(true)),
        false,
    )
    .await;
    assert_eq!(legacy_again.value, legacy.value);
    let requests = aft.requests.lock().unwrap();
    assert_eq!(requests.len(), 4);
    assert!(requests[..2]
        .iter()
        .all(|request| request.get("notice_templates").is_none()));
    assert!(requests[2..]
        .iter()
        .all(|request| request["notice_templates"] == true));
}
