//! `runner_head.locate` registration and admission by route kind.

use super::*;

#[test]
fn runner_head_locate_is_a_query_in_manifest_and_manager_dispatch() {
    let name = prefrontal_core_module::runner_head::OP_LOCATE;
    assert!(ManagerRuntime::handles(name));
    let operations = manager_manifest_operations();
    let entries: Vec<_> = operations
        .iter()
        .filter(|operation| operation.name == name)
        .collect();
    assert_eq!(entries.len(), 1);
    assert_eq!(
        entries[0].kind,
        subc_protocol::manifest::ManagementOperationKind::Query
    );
}

#[tokio::test]
async fn runner_head_locate_admits_unscoped_reserved_modules_and_operator_only() {
    let (handler, _) = initialized_handler_at();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    for (channel, principal, expected) in [
        (
            221,
            subc_protocol::Principal::Reserved {
                module_id: "replaceable-chat-gateway".into(),
            },
            "no_head",
        ),
        (
            222,
            subc_protocol::Principal::Reserved {
                module_id: "another-module".into(),
            },
            "no_head",
        ),
        (223, subc_protocol::Principal::Direct, "no_head"),
        (
            224,
            subc_protocol::Principal::Unverified,
            "operator_carrier_required",
        ),
        // A plain local caller is not the trusted desktop app.
        (
            225,
            subc_protocol::Principal::Direct,
            "operator_carrier_required",
        ),
    ] {
        let mut bind =
            full_request_route_bind(channel, "external-reader", "location-reader", principal);
        if channel == 223 {
            bind = bind.with_peer(operator_app_authority::desktop_operator_peer());
        }
        let route = module.bind_route(bind).await;
        let corr = module
            .send_request(
                route,
                serde_json::to_vec(&json!({"method":"runner_head.locate",
                "params":{"agent_id":"agent_missing"}}))
                .unwrap(),
            )
            .await;
        let reply = module.read_reply(route, corr).await;
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(reply.header.ty, FrameType::Error, "{body}");
        assert_eq!(body["code"], expected, "{body}");
    }
    module.shutdown().await;
}
