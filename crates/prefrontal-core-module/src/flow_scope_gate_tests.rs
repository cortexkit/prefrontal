use super::*;
use prefrontal_core_module::flow_scope_gate;
use subc_client_rs::test_support::{FrameType, ModuleHarness};
use subc_protocol::frame::Frame;
use subc_protocol::scope::{ScopeAttributes, ScopeStamp};

/// A stamp the daemon issues for a running flow: `flow_id` is what marks it.
fn flow_stamp() -> ScopeStamp {
    ScopeStamp::new(
        subc_protocol::Principal::Reserved {
            module_id: "basal".into(),
        },
        "0123456789abcdef0123456789abcdef",
        1,
        subc_protocol::scope::ScopeKind::Head,
    )
    .with_attributes(
        ScopeAttributes::new()
            .with_flow_id(Some("board-hygiene".into()))
            .with_flow_version(Some(1)),
    )
    .with_owner_authorized(true)
}

/// Bind a route to `target` under a flow stamp, as Basal's flow connection does.
async fn bind_flow_route(
    module: &mut ModuleHarness,
    serial: u16,
    target: RouteTarget,
) -> RouteHandle {
    module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(serial, 1),
                target,
                subc_protocol::BindIdentity::new("basal", "ses_flow"),
            )
            .with_principal(subc_protocol::Principal::Reserved {
                module_id: "basal".into(),
            })
            .with_scope(flow_stamp()),
        )
        .await
}

fn management() -> RouteTarget {
    RouteTarget::ManagementSurface {
        module_id: prefrontal_core::MODULE_ID.into(),
    }
}

fn tool_provider() -> RouteTarget {
    RouteTarget::ToolProvider {
        module_id: prefrontal_core::MODULE_ID.into(),
    }
}

#[tokio::test]
async fn board_reports_check_in_refuses_app_tool_and_global_flow_routes() {
    use prefrontal_core_module::flow_sinks::BOARD_REPORTS_CHECK_IN_OP as OP;

    let (handler, _) = bind_identity_tests::initialized_handler_at();
    let mut module = ModuleHarness::start(|_| handler.clone(), []).await;
    let desktop = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(411, 1),
                management(),
                subc_protocol::BindIdentity::new("ck-desktop", "ckdesk-install"),
            )
            .with_principal(subc_protocol::Principal::Direct)
            .with_peer(operator_app_authority::desktop_operator_peer()),
        )
        .await;
    let bind = |serial, target, agent: Option<&str>| {
        let stamp = flow_stamp().with_attributes(
            ScopeAttributes::new()
                .with_flow_id(Some("daily-check-in".into()))
                .with_flow_version(Some(1))
                .with_flow_install_id(Some("daily-check-in-install".into()))
                .with_flow_code_hash(Some("0".repeat(64)))
                .with_agent_id(agent.map(str::to_owned)),
        );
        RouteBindRequest::new(
            RouteHandle::detached(serial, 1),
            target,
            subc_protocol::BindIdentity::new("basal", "ses_flow"),
        )
        .with_principal(subc_protocol::Principal::Reserved {
            module_id: "basal".into(),
        })
        .with_scope(stamp)
    };
    let global_flow = module.bind_route(bind(412, management(), None)).await;
    let tool = module
        .bind_route(bind(413, tool_provider(), Some("agent_supervisor")))
        .await;
    for route in [desktop, global_flow] {
        let corr = module
            .send_request(
                route,
                json!({"method":OP,"params":{}}).to_string().into_bytes(),
            )
            .await;
        let reply = module.read_reply(route, corr).await;
        assert_eq!(reply.header.ty, FrameType::Error);
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["code"], "not_permitted", "{body}");
    }
    let corr = module
        .send_request(
            tool,
            json!({"name":OP,"arguments":{}}).to_string().into_bytes(),
        )
        .await;
    let reply = module.read_reply(tool, corr).await;
    let body: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(body["isError"], true, "{body}");
    assert_eq!(body["structuredContent"]["code"], "not_permitted", "{body}");
}

/// The refusal, whichever envelope carried it. A tool error nests its payload
/// under `structuredContent`; a management error nests it under `detail`.
fn refusal_of(reply: &Frame) -> Value {
    let body: Value = serde_json::from_slice(&reply.body).expect("a JSON reply body");
    let nested = body
        .get("structuredContent")
        .or_else(|| body.get("detail"))
        .cloned()
        .expect("the refusal carries its detail");
    assert_eq!(
        nested["code"].as_str().or_else(|| body["code"].as_str()),
        Some(flow_scope_gate::REFUSED),
        "the refusal names its own code: {body}"
    );
    nested
}

/// A flow scope reaches a tool only through an admitted op: the tool-provider
/// surface returns before management admission, so this proves the gate sits
/// above that branch.
#[tokio::test]
async fn a_flow_scope_is_refused_a_tool_call() {
    let (handler, _) = bind_identity_tests::initialized_handler_at();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = bind_flow_route(&mut module, 401, tool_provider()).await;
    for tool in ["git_history", "edit", "bash", "sidekick", "read_json"] {
        let corr = module
            .send_request(
                route,
                serde_json::to_vec(&json!({"name": tool, "arguments": {}})).unwrap(),
            )
            .await;
        let reply = module.read_reply(route, corr).await;
        let refusal = refusal_of(&reply);
        assert_eq!(refusal["op"], tool, "the refusal names {tool}");
        assert_eq!(
            refusal["allowed_ops"],
            json!(["diagnostics.findings", "work.status", "agent.facts"])
        );
        // The tool surface answers in its own shape, so a host that sent a tool
        // call gets a tool error rather than a management frame.
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["isError"], true, "{tool}: {body}");
    }
}

/// The methods the early-return branches serve run before management admission
/// too, so a flow scope must be refused those as well.
#[tokio::test]
async fn a_flow_scope_is_refused_every_early_return_surface() {
    let (handler, _) = bind_identity_tests::initialized_handler_with_manager(|manager| {
        manager.flows.set_approval_owner_for_tests(false);
    });
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = bind_flow_route(&mut module, 402, management()).await;
    for method in [
        // phone_watch::serve
        "ask.watch_pending_for_user",
        // harness_delivery_ops
        "delivery.still_current",
        // catalog_consumer routing
        "catalog_consumer.check",
        // ordinary management
        "sink.digest",
        "manager.status",
    ] {
        let corr = module
            .send_request(
                route,
                serde_json::to_vec(&json!({"method": method, "params": {}})).unwrap(),
            )
            .await;
        let reply = module.read_reply(route, corr).await;
        if method == "sink.digest" {
            assert_eq!(reply.header.ty, FrameType::Error);
            let error: subc_protocol::ErrorBody = serde_json::from_slice(&reply.body).unwrap();
            assert_eq!(
                error.code,
                prefrontal_base::flow_approvals::CAPABILITY_REQUIRED
            );
            assert!(error
                .message
                .contains(prefrontal_base::flow_approvals::CAPABILITY));
            continue;
        }
        let refusal = refusal_of(&reply);
        assert_eq!(refusal["op"], method, "the refusal names {method}");
    }
}

/// The one admitted op reads; a flow scope is let through to it.
#[tokio::test]
async fn a_flow_scope_reaches_the_read_op() {
    let (handler, _) = bind_identity_tests::initialized_handler_at();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = bind_flow_route(&mut module, 403, management()).await;
    let method = prefrontal_core_module::diagnostics_findings::OP;
    let corr = module
        .send_request(
            route,
            serde_json::to_vec(&json!({"method": method, "params": {}})).unwrap(),
        )
        .await;
    let reply = module.read_reply(route, corr).await;
    assert_eq!(reply.header.ty, FrameType::Response, "{reply:?}");
    let body: Value = serde_json::from_slice(&reply.body).unwrap();
    assert!(body["result"].get("findings").is_some(), "{body}");
}

#[tokio::test]
async fn slow_store_access_follows_dispatched_op_with_disabled_control() {
    const EXECUTION_MS: u64 = 1_050;
    let method = prefrontal_core_module::diagnostics_findings::OP;
    for enabled in [true, false] {
        let (handler, _) = bind_identity_tests::initialized_handler_at();
        let store = &handler.state().unwrap().store;
        store.set_store_timing_enabled_for_test(enabled);
        store.set_controlled_store_read_timing_for_test(
            method,
            std::time::Duration::from_millis(EXECUTION_MS),
        );
        let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
        let route = bind_flow_route(&mut module, 404, management()).await;
        let corr = module
            .send_request(
                route,
                serde_json::to_vec(&json!({"method": method, "params": {}})).unwrap(),
            )
            .await;
        let response = module.read_reply(route, corr).await;
        assert_eq!(response.header.ty, FrameType::Response, "{response:?}");
        let body: Value = serde_json::from_slice(&response.body).unwrap();
        let findings = body["result"]["findings"].as_array().unwrap();
        let finding = findings.iter().find(|f| f["check"] == "slow_store_access");
        if enabled {
            let finding = finding.expect("a slow dispatched read must be diagnosed");
            assert_eq!(finding["severity"], "warn");
            let key = finding["key"].as_str().unwrap();
            assert!(key.starts_with(&format!("slow_store_access/{method}:")));
            let summary = finding["summary"].as_str().unwrap();
            assert!(summary.contains(method));
            assert!(summary.contains("max execution"));
            assert_eq!(finding["count"], 1);
            let sample = &finding["samples"][0];
            assert_eq!(sample["label"], method);
            assert_eq!(sample["kind"], "read");
            assert_eq!(sample["phase"], "execution");
            assert_eq!(sample["duration_ms"], EXECUTION_MS);
            assert!(serde_json::to_vec(&body["result"]).unwrap().len() <= 65_536);
        } else {
            assert!(
                finding.is_none(),
                "disabled timing must not create a finding: {body}"
            );
        }
    }
}
