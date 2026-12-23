//! Fleet status request vectors: the served `fleet.status` replies pinned
//! against the real route handler.

use super::*;

#[tokio::test]
async fn fleet_status_request_vectors_reach_the_route_handler() {
    let (handler, root) = initialized_handler_at();
    activate_empty_identity_registry(&handler, &root);
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = module
        .bind_route(full_request_route_bind(
            206,
            "opencode",
            "fleet-vector",
            subc_protocol::Principal::Direct,
        ))
        .await;

    for (name, request) in core_request_vectors("fleet-status-v1") {
        let corr = module.send_request(route, request).await;
        let reply = module.read_reply(route, corr).await;
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        if name == "request.fleet-status-invalid.json" {
            let expected: Value = serde_json::from_slice(
                &std::fs::read(
                    core_request_vector_dir("fleet-status-v1")
                        .join("expect.fleet-status-invalid.json"),
                )
                .unwrap(),
            )
            .unwrap();
            assert_eq!(reply.header.ty, FrameType::Error, "{name}: {body}");
            assert_eq!(body["code"], expected["code"], "{name}: {body}");
        } else {
            assert_eq!(reply.header.ty, FrameType::Response, "{name}: {body}");
            assert!(body["result"]["token"].as_str().is_some(), "{name}: {body}");
            assert_eq!(body["result"]["agents"], json!([]), "{name}: {body}");
        }
    }
    module.shutdown().await;
}
