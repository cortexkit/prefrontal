use super::*;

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
