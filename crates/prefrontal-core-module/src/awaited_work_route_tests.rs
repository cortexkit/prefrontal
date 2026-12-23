use serde_json::{json, Value};
use subc_client_rs::test_support::{FrameType, ModuleHarness};
use subc_client_rs::{RouteBindRequest, RouteHandle};
use subc_protocol::scope::{ScopeKind, ScopeStamp};
use subc_protocol::{BindIdentity, Principal, RouteTarget};

use super::{bind_identity_tests::initialized_handler_at, served_operations};

#[tokio::test]
async fn discovery_and_awaited_work_ops_are_served_on_module_routes() {
    const SCOPE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let (handler, _root) = initialized_handler_at();
    handler
        .state()
        .unwrap()
        .store
        .work_status_test_insert_head_scope(SCOPE, 1, "head-a", "head-session")
        .unwrap();
    let core = prefrontal_core::MODULE_ID;
    let mut harness = ModuleHarness::start(|_| handler, std::iter::empty()).await;
    let route = harness
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(1, 1),
                RouteTarget::ManagementSurface {
                    module_id: core.into(),
                },
                BindIdentity::new("module", "awaited-work-provider"),
            )
            .with_principal(Principal::Reserved {
                module_id: "aft".into(),
            })
            .with_scope(ScopeStamp::new(
                Principal::Reserved {
                    module_id: core.into(),
                },
                SCOPE.to_owned(),
                1,
                ScopeKind::Head,
            )),
        )
        .await;

    let description = call(
        &mut harness,
        route,
        json!({"method":"role.describe", "params":{}}),
    )
    .await;
    let (frame, description) = description;
    assert_eq!(frame, FrameType::Response, "{description}");
    let role = &description["majors"][0];
    assert_eq!(role["version"], "agent-orchestrator/v1");
    assert_eq!(
        description["capabilities"],
        json!(["awaited-work/v1", "awaited-work-card/v1"])
    );

    let operations = served_operations();
    for (method, params, expected) in [
        (
            "awaited_work.sync",
            json!({"instance":"one", "open":[]}),
            "sync",
        ),
        (
            "awaited_work.open",
            json!({"instance":"one", "key":"first", "label":"work"}),
            "open",
        ),
        ("awaited_work.list", json!({}), "list"),
        (
            "awaited_work.progress",
            json!({"instance":"one", "key":"first", "text":"update"}),
            "open",
        ),
        (
            "awaited_work.finish",
            json!({"instance":"one", "key":"first", "outcome":"done", "summary":"ready"}),
            "done",
        ),
        (
            "awaited_work.cancel",
            json!({"instance":"one", "key":"first"}),
            "done",
        ),
    ] {
        assert!(role["ops"]
            .as_array()
            .unwrap()
            .iter()
            .any(|op| op == method));
        assert!(operations.iter().any(|op| op.name == method));
        let (frame, reply) = call(
            &mut harness,
            route,
            json!({"method":method, "params":params}),
        )
        .await;
        assert_eq!(frame, FrameType::Response, "{method}: {reply}");
        match expected {
            "sync" => assert_eq!(reply, json!({"lost":[], "unknown":[]})),
            "list" => assert_eq!(reply["items"][0]["key"], "first"),
            state => assert_eq!(reply["item"]["state"], state),
        }
    }

    for malformed in [
        json!(["awaited_work.list", {}]),
        json!({"method":"awaited_work.list"}),
        json!({"method":"awaited_work.list", "params":{}, "caller":"aft"}),
    ] {
        let (frame, error) = call(&mut harness, route, malformed).await;
        assert_eq!(frame, FrameType::Error, "{error}");
        assert_eq!(error["code"], "invalid_params");
        assert!(error["message"].as_str().unwrap().starts_with("request: "));
    }
}

async fn call(harness: &mut ModuleHarness, route: RouteHandle, body: Value) -> (FrameType, Value) {
    let corr = harness
        .send_request(route, serde_json::to_vec(&body).unwrap())
        .await;
    let reply = harness.read_reply(route, corr).await;
    (
        reply.header.ty,
        serde_json::from_slice(&reply.body).unwrap(),
    )
}
