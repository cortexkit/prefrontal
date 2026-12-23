use super::*;

#[test]
fn heap_profile_manifest_matches_build_feature() {
    let operations = served_operations()
        .into_iter()
        .filter(|operation| operation.name == "debug.heap_profile")
        .collect::<Vec<_>>();
    assert_eq!(
        operations.len(),
        usize::from(cfg!(feature = "heap-profile"))
    );
    #[cfg(feature = "heap-profile")]
    assert!(matches!(
        operations[0].kind,
        ManagementOperationKind::Mutate
    ));
}

#[cfg(feature = "heap-profile")]
#[tokio::test]
async fn heap_profile_wire_admits_only_operator_and_writes_beside_store() {
    use subc_client_rs::test_support::{FrameType, ModuleHarness};
    use subc_protocol::Principal;

    let (handler, root) = bind_identity_tests::initialized_handler_at();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    for (channel, principal, harness, session) in [
        (241, Principal::Unverified, "opencode", "spoofed-operator"),
        (
            242,
            Principal::Reserved {
                module_id: "another-module".into(),
            },
            "opencode",
            "module",
        ),
        (
            243,
            Principal::Direct,
            "alfonso",
            prefrontal_core::MODULE_ID,
        ),
        (244, Principal::Direct, "fed-phone:forged", "phone"),
        (245, Principal::Direct, "opencode", "operator"),
    ] {
        let route = module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(channel, 1),
                    RouteTarget::ManagementSurface {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new(harness, session),
                )
                .with_principal(principal),
            )
            .await;
        let correlation = module
            .send_request(
                route,
                serde_json::to_vec(&json!({
                    "method": "debug.heap_profile",
                    "params": {"operator": true, "callerOperatorAuthenticated": true,
                               "path": root.join("untrusted.pb.gz")}
                }))
                .unwrap(),
            )
            .await;
        let reply = module.read_reply(route, correlation).await;
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        if channel != 245 {
            assert_eq!(reply.header.ty, FrameType::Error, "{body}");
            assert_eq!(body["code"], "operator_required", "{body}");
            assert!(!root.join("heap-profiles").exists());
        } else {
            assert_ne!(reply.header.ty, FrameType::Error, "{body}");
            let result = &body["result"];
            let path = Path::new(result["path"].as_str().expect("profile path"));
            assert_eq!(path.parent().unwrap(), root.join("heap-profiles"));
            assert!(result["allocated_bytes"].as_u64().unwrap() > 0);
            assert_eq!(&std::fs::read(path).unwrap()[..2], &[0x1f, 0x8b]);
        }
        assert!(!root.join("untrusted.pb.gz").exists());
    }
    module.shutdown().await;
}

#[cfg(feature = "heap-profile")]
#[tokio::test]
async fn heap_profile_wire_refuses_scoped_operator() {
    use subc_client_rs::test_support::{FrameType, ModuleHarness};
    let (handler, context) = bind_identity_tests::session_state_fixture("opencode", true).await;
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let mut bind = RouteBindRequest::new(
        RouteHandle::detached(246, 1),
        RouteTarget::ManagementSurface {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        subc_protocol::BindIdentity::new(&context.harness, &context.session),
    )
    .with_principal(subc_protocol::Principal::Direct);
    bind.scope = context.scope;
    let route = module.bind_route(bind).await;
    let correlation = module
        .send_request(
            route,
            serde_json::to_vec(&json!({
                "method": "debug.heap_profile", "params": {}
            }))
            .unwrap(),
        )
        .await;
    let reply = module.read_reply(route, correlation).await;
    assert_eq!(reply.header.ty, FrameType::Error);
    let body: Value = serde_json::from_slice(&reply.body).unwrap();
    // The shared authorization check rejects this scoped request before it
    // reaches the operator-only handler.
    assert_eq!(body["code"], "carrier_op_not_permitted", "{body}");
    module.shutdown().await;
}
