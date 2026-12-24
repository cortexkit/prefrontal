use crate::scope_owner::tests::daemon_registration::workdir::LocationFixture;
use crate::scope_owner::tests::daemon_registration::{context, frame};
use crate::scope_owner::tests::*;
use crate::scope_record::{bare, reserved};
use serde_json::{json, Value};
use std::time::Duration;
use subc_protocol::manifest::{Concurrency, IdentityScope, ModuleManifest, ProviderRole};
use subc_protocol::scope::ScopeKind;
use subc_protocol::{Flags, Frame, FrameType, ModuleHelloBody, Priority, PROTOCOL_VERSION};

#[tokio::test]
async fn a_runner_bound_head_can_open_its_teaching_provider_route() {
    let f = LocationFixture::new("runner-teaching-route", "opencode", "registered").await;
    let provider_id = "replaceable-ui";
    f.fixture
        .store()
        .record_runner_head_plan(
            &prefrontal_core_store::runner_head::RunnerHeadBinding {
                agent_id: "agent_head".into(),
                runner_module: "broca".into(),
                harness: "opencode".into(),
                native_session: "ses_head".into(),
                project_root: f.root.clone(),
                model: json!({}),
                plan: json!({"system_text_items": [
                    {"provider": provider_id, "preset": "head", "params": {}}
                ]}),
                plan_identity: "teaching-plan".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            10,
        )
        .unwrap();
    f.sync(&f.owner(true)).await;
    assert!(f
        .port
        .syncs
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .0
        .iter()
        .find(|record| record.scope_ref == f.head.scope_ref)
        .unwrap()
        .carriers
        .contains(&bare(reserved("broca"))));

    let (provider, mut incoming) = context(90);
    let manifest = ModuleManifest::builder(provider_id, "0.0.0")
        .protocol_ver(PROTOCOL_VERSION)
        .provides(vec![ProviderRole::ToolProvider {
            tools: vec![],
            identity_scope: vec![IdentityScope::Project, IdentityScope::Session],
            concurrency: Concurrency::ModuleManaged,
            emits_push: false,
            sub_supervises: false,
        }])
        .build();
    f.port
        .handler
        .handle_control_frame(
            &provider,
            frame(
                FrameType::Hello,
                ModuleHelloBody {
                    module_capabilities: None,
                    resume_token: None,
                    manifest,
                    protocol_ver: PROTOCOL_VERSION,
                    control_ops: None,
                    launch_nonce: None,
                },
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        incoming.recv().await.unwrap().frame.header.ty,
        FrameType::HelloAck
    );

    let (runner, mut replies) = context(91);
    let request = json!({
        "op": "route.open", "target": {"kind": "tool_provider", "module_id": provider_id},
        "identity": {"project_root": f.root, "harness": "runner", "session": "ses_head"},
        "consumer_identity": {"module_id": "broca", "launch_nonce": "broca-nonce"},
        "scope": subc_protocol::scope::ScopeSelector::new(
            reserved(CORE), f.head.scope_ref.clone(), Some(f.head.scope_epoch)),
    });
    let handler = f.port.handler.clone();
    let task = tokio::spawn(async move {
        handler
            .handle_control_frame(&runner, frame(FrameType::Request, request))
            .await
            .unwrap()
    });
    let bind = tokio::time::timeout(Duration::from_secs(2), incoming.recv())
        .await
        .unwrap()
        .unwrap()
        .frame;
    let body: Value = serde_json::from_slice(&bind.body).unwrap();
    assert_eq!(body["op"], "route.bind");
    assert_eq!(
        body["principal"],
        serde_json::to_value(reserved("broca")).unwrap()
    );
    let stamp: subc_protocol::scope::ScopeStamp =
        serde_json::from_value(body["scope"].clone()).unwrap();
    assert_eq!(stamp.scope_ref, f.head.scope_ref);
    assert_eq!(stamp.kind, ScopeKind::Head);
    let ack = Frame::build(
        FrameType::Response,
        Flags::new(false, Priority::Passive, false),
        0,
        0,
        bind.header.corr,
        serde_json::to_vec(&subc_protocol::session::ModuleControlResponse::RouteBindAck {})
            .unwrap(),
    )
    .unwrap();
    f.port
        .handler
        .handle_control_frame(&provider, ack)
        .await
        .unwrap();
    assert!(task.await.unwrap().is_empty());
    let opened = tokio::time::timeout(Duration::from_secs(2), replies.recv())
        .await
        .unwrap()
        .unwrap()
        .frame;
    assert_eq!(opened.header.ty, FrameType::Response);
    crate::carrier_ops::check_runner_head_plan(
        Some(&reserved("broca")),
        "broca",
        &json!({}),
        "tool.catalog",
    )
    .unwrap();
}
