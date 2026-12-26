use super::*;
use prefrontal_core_module::workspace_document::OP;
use subc_client_rs::test_support::ModuleHarness;

#[path = "../tests/support/workspace_document_fixture.rs"]
mod fixture;

async fn request(module: &mut ModuleHarness, route: RouteHandle, params: Value) -> Value {
    let corr = module
        .send_request(
            route,
            serde_json::to_vec(&json!({"method": OP, "params": params})).unwrap(),
        )
        .await;
    let reply = module.read_reply(route, corr).await;
    serde_json::from_slice(&reply.body).unwrap()
}

async fn bind(
    module: &mut ModuleHarness,
    serial: u16,
    harness: &str,
    session: &str,
    principal: Option<subc_protocol::Principal>,
    management: bool,
) -> RouteHandle {
    let target = if management {
        RouteTarget::ManagementSurface {
            module_id: prefrontal_core::MODULE_ID.into(),
        }
    } else {
        RouteTarget::ToolProvider {
            module_id: prefrontal_core::MODULE_ID.into(),
        }
    };
    let mut bind = RouteBindRequest::new(
        RouteHandle::detached(serial, 1),
        target,
        subc_protocol::BindIdentity::new(harness, session),
    );
    bind.principal = principal;
    module.bind_route(bind).await
}

fn reserved(module_id: &str) -> Option<subc_protocol::Principal> {
    Some(subc_protocol::Principal::Reserved {
        module_id: module_id.into(),
    })
}

#[tokio::test]
async fn workspace_document_wire_admission_and_retryable_errors() {
    let (handler, _) = super::bind_identity_tests::initialized_handler_at();
    let advertised: Vec<_> = manager_manifest_operations()
        .into_iter()
        .filter(|op| op.name == OP)
        .collect();
    assert_eq!(advertised.len(), 1);
    assert_eq!(
        advertised[0].kind,
        subc_protocol::manifest::ManagementOperationKind::Query
    );
    let manager = &handler.state().unwrap().manager;
    assert_eq!(
        manager
            .dispatch(OP, json!({"workspace_id":"missing"}))
            .await
            .unwrap_err()
            .code,
        "unauthorized_caller"
    );
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    for (i, harness, session, principal, management) in [
        (
            960,
            "magic-context",
            "dreamer",
            reserved("magic-context"),
            true,
        ),
        (
            961,
            "ck-desktop",
            "operator",
            Some(subc_protocol::Principal::Direct),
            true,
        ),
    ] {
        let route = if principal == Some(subc_protocol::Principal::Direct) {
            module
                .bind_route(operator_app_authority::desktop_bind_request(
                    i, harness, session,
                ))
                .await
        } else {
            bind(&mut module, i, harness, session, principal, management).await
        };
        let reply = request(&mut module, route, json!({"workspace_id":"missing"})).await;
        assert_eq!(reply["code"], "workspace_index_unavailable", "{reply}");
        assert_eq!(reply["detail"]["retryable"], true, "{reply}");
        assert_eq!(reply["detail"]["retry_after_ms"], 60_000, "{reply}");
    }
    for (i, harness, session, principal, expected_code) in [
        (
            962,
            "magic-context",
            "dreamer",
            None,
            "operator_carrier_required",
        ),
        (
            963,
            "magic-context",
            "dreamer",
            Some(subc_protocol::Principal::Unverified),
            "operator_carrier_required",
        ),
        (
            964,
            "other",
            "module",
            reserved("other"),
            "unauthorized_caller",
        ),
        (
            965,
            "core",
            "module",
            reserved(prefrontal_core::MODULE_ID),
            "unauthorized_caller",
        ),
        (
            966,
            "fed-phone:fp",
            "ckios",
            reserved("callosum"),
            "unauthorized_caller",
        ),
        (
            967,
            "fed-phone:spoof",
            "operator",
            Some(subc_protocol::Principal::Direct),
            "operator_carrier_required",
        ),
        (
            968,
            "alfonso",
            prefrontal_core::MODULE_ID,
            Some(subc_protocol::Principal::Direct),
            "operator_carrier_required",
        ),
    ] {
        let route = bind(&mut module, i, harness, session, principal, true).await;
        let reply = request(
            &mut module,
            route,
            json!({"workspace_id":"missing", "principal":"reserved:magic-context"}),
        )
        .await;
        assert_eq!(reply["code"], expected_code, "{harness}: {reply}");
    }
    module.shutdown().await;
}

#[tokio::test]
async fn workspace_document_vectors_match_real_serving_handler() {
    use sha2::{Digest, Sha256};
    use std::collections::BTreeMap;

    let fixture = fixture::Fixture::new();
    let (handler, _) = super::bind_identity_tests::initialized_handler_at();
    handler
        .state()
        .unwrap()
        .manager
        .shared_projects_consumer()
        .store(Arc::new(fixture::Authority(fixture.enumeration.clone())));
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = bind(
        &mut module,
        970,
        "magic-context",
        "dreamer",
        reserved("magic-context"),
        true,
    )
    .await;
    let mut vectors = BTreeMap::new();
    for state in ["served", "no_root", "no_file", "refused"] {
        let params = json!({"workspace_id":format!("ws_{state}")});
        let mut reply = request(&mut module, route, params.clone()).await;
        assert_eq!(reply["result"]["state"], state, "{reply}");
        if state != "no_root" {
            assert_eq!(reply["result"]["root"], json!(fixture.root(state)));
            // Scratch paths vary by machine; only the root field is normalized.
            reply["result"]["root"] = json!(format!("/workspace/{state}"));
        }
        vectors.insert(
            format!("{state}.json"),
            json!({
                "request":{"method":OP,"params":params},
                "route":{"principal":"reserved:magic-context","surface":"management"},
                "reply":reply,
            }),
        );
    }
    module.shutdown().await;
    let root =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/workspace-document-v1");
    let update = std::env::var_os("UPDATE_WORKSPACE_DOCUMENT_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&root).unwrap();
    }
    let mut sums = String::new();
    for (name, value) in vectors {
        let bytes = format!("{}\n", serde_json::to_string_pretty(&value).unwrap()).into_bytes();
        if update {
            std::fs::write(root.join(&name), &bytes).unwrap();
        }
        assert_eq!(std::fs::read(root.join(&name)).unwrap(), bytes, "{name}");
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
    }
    if update {
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
        sums
    );
}
