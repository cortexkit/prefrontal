use super::*;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::VecDeque;

macro_rules! vector {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../../test-vectors/basal-catalog-templates-v1/",
            $name
        ))
    };
}

#[test]
fn catalog_template_vectors_match_producer_sha256sums() {
    let sums = vector!("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(sums)),
        "92339f6e57c6ef266d3b1d3b5ac9e73e3d46c0a5e1e53e4c71d6410b62c5aeb7"
    );
    let expected = [
        ("README.md", vector!("README.md").as_slice()),
        (
            "supersede-not-installed.json",
            vector!("supersede-not-installed.json").as_slice(),
        ),
        (
            "supersede-unregistered.json",
            vector!("supersede-unregistered.json").as_slice(),
        ),
        ("supersede.json", vector!("supersede.json").as_slice()),
        (
            "template-moved.json",
            vector!("template-moved.json").as_slice(),
        ),
    ]
    .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
    .concat();
    assert_eq!(expected.as_bytes(), sums);
}

struct Script(Mutex<VecDeque<Value>>);

impl BasalCoreDialer for Arc<Script> {
    fn open_core(&self) -> BoxFuture<'_, Result<Arc<dyn FlowRoute>, RouteOpenFailure>> {
        Box::pin(async { Ok(self.clone() as Arc<dyn FlowRoute>) })
    }
}

impl FlowRoute for Script {
    fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, FlowCallFailure>> {
        Box::pin(async move {
            let exchange = self.0.lock().await.pop_front().expect("unexpected retry");
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap(),
                exchange["request"]
            );
            if let Some(error) = exchange["response"].get("error") {
                return Err(FlowCallFailure::Refused(
                    serde_json::from_value(error.clone()).unwrap(),
                ));
            }
            Ok(serde_json::to_vec(&exchange["response"]).unwrap())
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

fn client(exchanges: impl IntoIterator<Item = Value>) -> (BasalCoreClient, Arc<Script>) {
    let script = Arc::new(Script(Mutex::new(exchanges.into_iter().collect())));
    (BasalCoreClient::new(Arc::new(script.clone())), script)
}

#[tokio::test]
async fn catalog_template_supersede_matches_the_basal_exchange() {
    let sample: Value = serde_json::from_slice(vector!("supersede.json")).unwrap();
    let (client, script) = client([sample]);
    let reply = client
        .package_supersede("remind-at", "cortexkit--flow-remind-at")
        .await
        .unwrap();
    assert_eq!(reply.package, "remind-at");
    assert_eq!(reply.by, "cortexkit--flow-remind-at");
    assert!(script.0.lock().await.is_empty());
}

#[tokio::test]
async fn catalog_template_supersede_keeps_the_two_absence_refusals_distinct() {
    let cases = [
        (
            vector!("supersede-not-installed.json").as_slice(),
            "supersede_target_not_installed",
        ),
        (
            vector!("supersede-unregistered.json").as_slice(),
            "package_unregistered",
        ),
    ];
    assert_ne!(cases[0].1, cases[1].1);
    for (bytes, code) in cases {
        let sample: Value = serde_json::from_slice(bytes).unwrap();
        assert_eq!(sample["response"]["error"]["code"], code);
        let (client, script) = client([sample]);
        let error = client
            .package_supersede("remind-at", "cortexkit--flow-remind-at")
            .await
            .unwrap_err();
        assert!(
            matches!(error, BasalCoreError::Refused(body) if body.code == code && body.detail.is_none())
        );
        assert!(script.0.lock().await.is_empty());
    }
}

#[tokio::test]
async fn catalog_template_moved_decodes_the_basal_refusal() {
    let sample: Value = serde_json::from_slice(vector!("template-moved.json")).unwrap();
    let params = sample["request"]["params"].clone();
    let (client, _) = client([sample]);
    let refusal = client
        .call::<_, InstantiateReply>("flow.instantiate", &params)
        .await
        .unwrap_err();
    assert_eq!(refusal.moved_template(), Some("cortexkit--flow-remind-at"));
}

#[tokio::test]
async fn catalog_template_moved_retries_instantiate_once_without_the_legacy_version() {
    let mut first: Value = serde_json::from_slice(vector!("template-moved.json")).unwrap();
    first["request"]["params"]["params"] = json!({"project_id":"project_1", "repo":"owner/repo"});
    let mut second = first.clone();
    second["request"]["params"]["template"] = json!("cortexkit--flow-remind-at");
    second["response"]["error"]["detail"]["use"] = json!("another-template");
    first["request"]["params"]["version"] = json!(7);
    let request = serde_json::from_value(first["request"]["params"].clone()).unwrap();
    let (client, script) = client([first, second]);
    let refusal = client.instantiate(&request).await.unwrap_err();
    assert_eq!(refusal.moved_template(), Some("another-template"));
    assert!(script.0.lock().await.is_empty());
}
