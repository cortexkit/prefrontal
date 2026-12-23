use prefrontal_core_module::confirmation_push::{ENDED, WAITING};
use serde_json::{json, Value};
use subc_client_rs::test_support::{FrameType, ModuleHarness};
use subc_client_rs::{RouteBindRequest, RouteHandle};
use subc_protocol::manifest::ManagementOperationKind;
use subc_protocol::{BindIdentity, Principal, RouteTarget};

#[tokio::test]
async fn confirmation_push_route_requires_the_callosum_module_stamp() {
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    for (channel, (harness, principal, permitted)) in [
        (
            "callosum",
            Principal::Reserved {
                module_id: "callosum".into(),
            },
            true,
        ),
        ("callosum", Principal::Direct, false),
        (
            "callosum",
            Principal::Reserved {
                module_id: "basal".into(),
            },
            false,
        ),
        (
            "fed-phone:sample",
            Principal::Reserved {
                module_id: "callosum".into(),
            },
            false,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let route = module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(channel as u16 + 1, 1),
                    RouteTarget::ManagementSurface {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    BindIdentity::new(harness, "confirmation-wire-test"),
                )
                .with_principal(principal),
            )
            .await;
        for method in [WAITING, ENDED] {
            let body = serde_json::to_vec(&json!({"method": method, "params": {}})).unwrap();
            let corr = module.send_request(route, body).await;
            let reply = module.read_reply(route, corr).await;
            assert_eq!(reply.header.ty, FrameType::Error);
            let body: Value = serde_json::from_slice(&reply.body).unwrap();
            assert_eq!(
                body["code"],
                if permitted {
                    "invalid_params"
                } else {
                    "caller_not_permitted"
                },
                "{harness}: {method}"
            );
        }
    }
}

#[test]
fn confirmation_push_operations_are_declared_changes() {
    let ops = crate::served_operations();
    for method in [WAITING, ENDED] {
        let declared: Vec<_> = ops.iter().filter(|op| op.name == method).collect();
        assert_eq!(declared.len(), 1, "{method}");
        assert!(matches!(declared[0].kind, ManagementOperationKind::Mutate));
    }
}
