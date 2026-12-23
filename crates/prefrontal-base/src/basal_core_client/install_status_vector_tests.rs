//! Basal's `flow.install_status` replies, copied byte for byte into
//! `test-vectors/basal-flow-install-status-v1`. Each reply file is the operation
//! result without the transport's `result` envelope, produced by Basal's real
//! handler. These tests send every reply through this client's real
//! install-status reader and check that prefrontal shapes the request the same
//! way and classifies each state the way the persona flow reconciler does:
//! `pending` keeps waiting, `active` and `held` instantiate, and `declined`,
//! `expired`, `revoked` and `unknown` are final for that version.

use super::persona_approval::PackageStatusCheck;
use super::*;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

/// SHA-256 of the producer's `SHA256SUMS`, recorded when the samples were copied.
const SUMS_DIGEST: &str = "0848b1cede2697b4a16a60398a1facafdda9dfd0b066cd35e0df829760da0cf6";

/// Basal's management request envelope for the pin read, without a `version`.
const REQUEST_SAMPLE: &[u8] =
    include_bytes!("../../../../test-vectors/basal-flow-install-status-v1/request.json");

macro_rules! sample {
    ($name:literal, $version:expr, $expect:expr) => {
        (
            $name,
            $version,
            $expect,
            include_bytes!(concat!(
                "../../../../test-vectors/basal-flow-install-status-v1/",
                $name,
                ".json"
            )) as &[u8],
        )
    };
}

/// Reply file, flow version prefrontal reads it with, and how the persona flow
/// reconciler must treat the decoded state.
const SAMPLES: [(&str, u64, Expect, &[u8]); 7] = [
    sample!("bound", 3, Expect::Instantiate),
    sample!("held", 3, Expect::Instantiate),
    sample!("pending", 4, Expect::Wait),
    sample!("declined", 5, Expect::Final("declined")),
    sample!("expired", 6, Expect::Final("expired")),
    sample!("revoked", 3, Expect::Final("revoked")),
    // No pinned version: any versioned read answers `unknown`.
    sample!("unknown", 7, Expect::Final("unknown")),
];

/// How `FlowReconciler::check_template_approvals` settles a status read. Kept
/// next to the samples so a new Basal state fails here instead of silently
/// joining the reconciler's log-and-wait arm.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Expect {
    /// The card is still unanswered; keep waiting for the next hourly read.
    Wait,
    /// The pin is usable; instantiate the template version.
    Instantiate,
    /// The version is refused; the state string is the refusal reason.
    Final(&'static str),
}

#[test]
fn install_status_samples_match_their_sha256sums() {
    let sums = include_bytes!("../../../../test-vectors/basal-flow-install-status-v1/SHA256SUMS");
    assert_eq!(format!("{:x}", Sha256::digest(sums)), SUMS_DIGEST);
    let sums = std::str::from_utf8(sums).unwrap();
    let mut listed: Vec<&str> = sums
        .lines()
        .map(|line| line.split_once("  ").unwrap().1)
        .collect();
    listed.sort();
    let mut names: Vec<String> = SAMPLES
        .iter()
        .map(|(name, _, _, _)| format!("{name}.json"))
        .collect();
    names.push("request.json".into());
    names.sort();
    assert_eq!(
        listed, names,
        "SHA256SUMS must cover exactly the request and the seven replies"
    );
    for (name, _, _, bytes) in SAMPLES {
        let line = format!("{:x}  {name}.json", Sha256::digest(bytes));
        assert!(
            sums.lines().any(|listed| listed == line),
            "{name}.json does not match SHA256SUMS"
        );
    }
}

/// Answers the one install-status read with a sample reply and records the request.
struct SampleRoute {
    answer: Value,
    requests: std::sync::Mutex<Vec<Value>>,
}

struct SampleDialer(Arc<SampleRoute>);

impl BasalCoreDialer for SampleDialer {
    fn open_core(&self) -> BoxFuture<'_, Result<Arc<dyn FlowRoute>, RouteOpenFailure>> {
        let route = Arc::clone(&self.0);
        Box::pin(async move { Ok(route as Arc<dyn FlowRoute>) })
    }
}

impl FlowRoute for SampleRoute {
    fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, FlowCallFailure>> {
        Box::pin(async move {
            self.requests
                .lock()
                .unwrap()
                .push(serde_json::from_slice(&body).unwrap());
            Ok(serde_json::to_vec(&json!({ "result": self.answer })).unwrap())
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

#[tokio::test]
async fn catalog_install_status_decodes_without_pack_members() {
    let hash = "a".repeat(64);
    let route = Arc::new(SampleRoute {
        answer: json!({"state":"active", "code_hash":hash}),
        requests: Default::default(),
    });
    let client = BasalCoreClient::new(Arc::new(SampleDialer(route)));
    let status = client
        .flow_install_status("example--hello-flow", 3)
        .await
        .unwrap();
    assert_eq!(status.state, "active");
    assert_eq!(status.code_hash.as_deref(), Some(hash.as_str()));
}

#[tokio::test]
async fn install_status_samples_read_through_the_real_client() {
    let request_sample: Value = serde_json::from_slice(REQUEST_SAMPLE).unwrap();
    assert_eq!(request_sample["method"], json!("flow.install_status"));
    let pin_flow = request_sample["params"]["flow_id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        request_sample["params"].get("version").is_none(),
        "request.json is the pin read with no version: {request_sample}"
    );
    for (name, version, expect, bytes) in SAMPLES {
        let reply: Value = serde_json::from_slice(bytes).unwrap();
        let route = Arc::new(SampleRoute {
            answer: reply.clone(),
            requests: Default::default(),
        });
        let client = BasalCoreClient::new(Arc::new(SampleDialer(Arc::clone(&route))));
        let package = "example--hello-flow";
        let entry = client.persona_approvals.entry(package, version);
        let check = PackageStatusCheck::for_test(entry, package, version);
        // The sample reply decodes through the real reader, extra members and all.
        let status = client
            .persona_template_install_status(&check)
            .await
            .unwrap();
        assert_eq!(
            status.state,
            reply["state"].as_str().unwrap(),
            "{name}.json"
        );
        assert_eq!(
            status.code_hash.as_deref(),
            reply["code_hash"].as_str(),
            "{name}.json"
        );
        // Prefrontal reads the pinned version explicitly: the same method and
        // flow id as the sample envelope, plus the version Basal keeps today's
        // reply for.
        assert_eq!(
            *route.requests.lock().unwrap(),
            vec![
                json!({"method": request_sample["method"], "params": {"flow_id": pin_flow, "version": version}})
            ],
            "{name}.json"
        );
        // The decoded state classifies the way `check_template_approvals`
        // settles it: pending waits, active and held instantiate, and the
        // rest are final with the state string as the refusal reason.
        match (status.state.as_str(), expect) {
            ("pending", Expect::Wait) => {}
            ("active" | "held", Expect::Instantiate) => {}
            (state @ ("declined" | "expired" | "revoked" | "unknown"), Expect::Final(reason)) => {
                assert_eq!(state, reason, "{name}.json");
            }
            (state, expect) => panic!("{name}.json: state {state:?} does not settle as {expect:?}"),
        }
    }
}
