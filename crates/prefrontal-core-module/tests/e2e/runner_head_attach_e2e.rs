use super::common;
use common::host_rig::{
    spawn_named_llm_runner_provider_with_nonce, spawn_tool_role_provider, HostState,
    LlmRunnerState, Rig, E2E_SINGLE_ROOT_PROJECT_ID,
};
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, PiRunnerAddress, ResidenceHarness, ResidenceState,
    PI_RUNNER_ROUTE,
};
use prefrontal_core_store::inbox::{InboxContext, InboxTarget};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore};
use serde_json::{json, Value};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use subc_protocol::{BindIdentity, FrameType, RouteTarget};

const RUNNER: &str = "thalamus-harness";
const SESSION: &str = "ses_thalamus_attached";

fn seed_pi_head_and_notice(path: &Path, root: &Path) -> (String, String) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let store = open_migrated_for_tests(&dev_descriptor(common::MODULE_ID, path.to_string_lossy()))
        .unwrap();
    let machine = store.ensure_local_machine_binding().unwrap();
    let address = PiRunnerAddress {
        v: 1,
        route: PI_RUNNER_ROUTE.into(),
        session: SESSION.into(),
        registration_id: format!("runner:{RUNNER}:{SESSION}"),
        project_root: root.to_string_lossy().into_owned(),
        project_id: Some(E2E_SINGLE_ROOT_PROJECT_ID.into()),
        connection_epoch: 1,
        generation: 1,
    };
    let head = store
        .create_agent_row(&CreateAgentRow {
            name: "Pi attach head".into(),
            tag: "pi-attach".into(),
            role: AgentRole::Head,
            project_id: Some(E2E_SINGLE_ROOT_PROJECT_ID.into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::Pi,
                address_json: prefrontal_core::rfc8785::canonical_json(&json!(address)).unwrap(),
                epoch: 1,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();
    // Let the waiting notice clear the idle coalescing window during setup.
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
        - 61_000;
    let item = store
        .inbox_insert(
            &InboxContext::core("test", Attention::Wake),
            &InboxTarget::Head(head.agent_id.clone()),
            &Notice::new(
                "pi-attach-notice",
                Content::text("Pi attach delivery sentinel"),
                Attention::Wake,
            ),
            &[],
            now,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    (head.agent_id, item)
}

#[tokio::test]
#[ignore = "starts a real daemon and a supervised Thalamus stand-in"]
async fn thalamus_pi_attach_over_the_wire_receives_an_inbox_delivery() {
    let mut seeded = None;
    let mut rig = Rig::start_with_projects_registry_and_runner_identity(
        "pi-runner-attach",
        "unused-host",
        HostState::default(),
        |root| {
            let output = std::process::Command::new("git")
                .args(["init", "-q"])
                .current_dir(root)
                .output()
                .unwrap();
            assert!(output.status.success());
        },
        RUNNER,
        |path, root| {
            seeded = Some(seed_pi_head_and_notice(path, root));
            let pin = prefrontal_core_module::persona_selection_test_support::default_persona_pin(
                path.parent().unwrap(),
            );
            json!({"result": {
                "generation": 1,
                "locked": [{"name": pin["name"], "incarnation": pin["incarnation"]}],
                "ready": [],
                "active": {
                    "generation_id": "gen:pi-head:1", "target": "install", "state": "active",
                    "closure": [pin], "pin_digest": "0".repeat(64),
                    "created_at_ms": 1, "activated_at_ms": 2,
                },
            }})
        },
    )
    .await;
    let mut runner_state = LlmRunnerState::default();
    runner_state.attached_harness = Some("pi".into());
    let llm = Arc::new(Mutex::new(runner_state));
    let _runner = spawn_named_llm_runner_provider_with_nonce(
        &rig.daemon.connection_file,
        Arc::clone(&llm),
        RUNNER,
        rig.broca_nonce.clone(),
    )
    .await;
    let _aft = spawn_tool_role_provider(
        &rig.daemon.connection_file,
        "aft",
        &[
            ("bash", &["shell.exec/v1"]),
            ("edit", &["code.edit/v1"]),
            ("read", &["code.read/v1"]),
        ],
    )
    .await;
    common::wait_for_catalog(&mut rig.consumer, RUNNER, Duration::from_secs(5)).await;
    common::wait_for_catalog(&mut rig.consumer, "aft", Duration::from_secs(5)).await;
    let (agent, item) = seeded.expect("head and notice seeded before core took the writer lease");
    let store = AlfonsoCoreStore::open_read_only(&dev_descriptor(
        common::MODULE_ID,
        rig.core_store_path().to_string_lossy(),
    ))
    .unwrap();
    let mut runner = common::connect_consumer(&rig.daemon.connection_file).await;
    let opened = common::control_rpc(&mut runner, 40_000, json!({
        "op":"route.open", "target":RouteTarget::ManagementSurface { module_id: common::MODULE_ID.into() },
        "identity": BindIdentity::new("pi", SESSION),
        "consumer_identity":{"module_id":RUNNER,"launch_nonce":rig.broca_nonce},
    })).await;
    assert_eq!(
        opened.header.ty,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&opened.body)
    );
    let opened: Value = serde_json::from_slice(&opened.body).unwrap();
    let route = common::TestRoute {
        channel: opened["route_channel"].as_u64().unwrap() as u16,
        epoch: opened["route_epoch"].as_u64().unwrap() as u32,
    };
    let request = json!({"method":"runner_head.attach","params":{
        "harness":"pi","session":SESSION,"project_root":rig.project_root,
        "model":{"provider":"mock","model":"m-test"},
    }});
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut corr = 40_001;
    let attached = loop {
        match common::try_raw_route_request(&mut runner, route, corr, request.clone()).await {
            // A successful route reply carries the op's answer under `result`.
            Ok(reply) => break reply["result"].clone(),
            Err(error) => {
                // The head is already in the store, but core reads its catalog
                // persona asynchronously before it can compose the attach plan.
                assert_eq!(error["code"], "persona_not_ready", "{error}");
                assert!(tokio::time::Instant::now() < deadline, "{error}");
                tokio::time::sleep(Duration::from_millis(50)).await;
                corr += 1;
            }
        }
    };
    assert_eq!(attached["agent_id"], agent);
    assert!(attached["plan_identity"]
        .as_str()
        .is_some_and(|id| !id.is_empty()));
    loop {
        if store
            .runner_head_binding(&agent)
            .unwrap()
            .is_some_and(|binding| binding.adopted_at_ms.is_some())
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "attached Pi session was not adopted"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    loop {
        rig.op("manager.run_inbox_pass", json!({})).await;
        if store.inbox_get(&item).unwrap().unwrap().state
            == cortexkit_role_agent_inbox::read::ItemState::Landed
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "Pi inbox notice did not land"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let state = llm.lock().unwrap();
    let deliveries = state
        .sends
        .iter()
        .filter(|send| {
            send["prompt"]
                .as_str()
                .is_some_and(|text| text.contains("Pi attach delivery sentinel"))
        })
        .collect::<Vec<_>>();
    assert_eq!(
        deliveries.len(),
        1,
        "one inbox delivery reaches the attached runner"
    );
    assert!(
        deliveries[0].get("model").is_none(),
        "Pi keeps the person's current model"
    );
    assert!(
        state
            .send_routes
            .iter()
            .any(|(_, session)| session == SESSION),
        "the send reaches the attached Pi session, not a plugin mailbox"
    );
    assert_eq!(
        state.admissions[SESSION]["plan_identity"],
        attached["plan_identity"]
    );
}
