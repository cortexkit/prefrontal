use super::*;

macro_rules! gateway_sample {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../../test-vectors/broca-gateway-run-1121/",
            $name
        ))
    };
}

#[test]
fn gateway_run_bundle_matches_broca_checksums() {
    use sha2::{Digest, Sha256};

    // These are Broca's internal run, export, and HTTP artifacts, not llm-runner replies.
    let manifest = gateway_sample!("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(manifest)),
        "831c2505dec9fcdeb8346ce980c02bd9a0ed4896ca674cb5873a09bc6c6eb296"
    );
    let manifest = std::str::from_utf8(manifest).unwrap();
    let samples: &[(&str, &[u8])] = &[
        ("README.md", gateway_sample!("README.md")),
        (
            "gateway-run-export-fact-segment.json",
            gateway_sample!("gateway-run-export-fact-segment.json"),
        ),
        (
            "gateway-run-frozen-run-config.json",
            gateway_sample!("gateway-run-frozen-run-config.json"),
        ),
        (
            "gateway-run-request-body.json",
            gateway_sample!("gateway-run-request-body.json"),
        ),
        (
            "gateway-run-request-headers.txt",
            gateway_sample!("gateway-run-request-headers.txt"),
        ),
    ];
    assert_eq!(manifest.lines().count(), samples.len());
    for (name, bytes) in samples {
        let line = format!("{:x}  {name}", Sha256::digest(bytes));
        assert_eq!(
            manifest.lines().filter(|entry| *entry == line).count(),
            1,
            "{name}"
        );
    }
}

struct DescribeReply(Vec<u8>);

impl RawCallTransport for DescribeReply {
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
            assert_eq!(request, json!({"method": "role.describe", "params": {}}));
            Ok(self.0.clone())
        })
    }
}

#[tokio::test]
async fn gateway_derived_describe_delegates_gateway_accounts_without_a_pool() {
    // Broca's gateway bundle has no describe reply. Derive this probe from an earlier
    // Broca capture and the `gateway` account method documented in the bundle README.
    let captured =
        include_bytes!("../../../../test-vectors/broca-head-selection-v2/after/role.describe.json");
    for advertised in [false, true] {
        let mut envelope: Value = serde_json::from_slice(captured).unwrap();
        if advertised {
            envelope["result"]["routed_accounts"]
                .as_array_mut()
                .unwrap()
                .push(json!("gateway"));
        }
        let consumer = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
            DescribeReply(serde_json::to_vec(&envelope).unwrap()),
        ));
        let description = consumer
            .role_description_fresh(consumer.connection_epoch())
            .await
            .unwrap();
        assert_eq!(*description, envelope["result"]);
        cortexkit_role_llm_runner::describe::check_describe(&description).unwrap();

        let mut send = json!({"auth": {"method": "gateway", "account": "named"}});
        let (runner_routes_method, ownership) = consumer
            .project_session_send_description(
                Path::new("/work/repo"),
                "gateway-sample",
                &mut send,
                &description,
                true,
                None,
            )
            .await
            .unwrap();
        assert_eq!(runner_routes_method, advertised);
        assert_eq!(ownership.routes_method("gateway"), advertised);
        assert!(!ownership.runner_owned());
        assert_eq!(
            send["auth"],
            if advertised {
                json!({"method": "gateway"})
            } else {
                json!({"method": "gateway", "account": "named"})
            }
        );
    }
}
