#![forbid(unsafe_code)]

//! Real core and daemon, stand-in Callosum: the principal comes from route.bind,
//! not an identity asserted in the request JSON.

use crate::common::{self, host_rig, SETUP_TIMEOUT};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use subc_protocol::manifest::{
    Concurrency, ManagementOperation, ManagementOperationKind, ModuleManifest, ProviderRole,
    TrustTier,
};
use subc_protocol::session::{ModuleControlRequest, ModuleControlResponse};
use subc_protocol::{Flags, Frame, FrameType, Principal, Priority, PROTOCOL_VERSION};
use subc_transport::{read_frame, write_frame};
use tokio::sync::oneshot;

type Received = Arc<Mutex<Vec<(Value, Option<Principal>)>>>;

/// The push-ready phone of the push-targets-v1 roster (`fixture-ready-phone`).
const READY_PHONE_FINGERPRINT: &str = "8a83665f3798727f14f92ad0e6c99fda";

fn callosum_manifest() -> ModuleManifest {
    ModuleManifest::builder("callosum", "0.0.0")
        .trust_tier(Some(TrustTier::FirstParty))
        .protocol_ver(PROTOCOL_VERSION)
        .provides(vec![ProviderRole::ManagementSurface {
            operations: vec![
                ManagementOperation {
                    name: "callosum.push_targets_read".into(),
                    kind: ManagementOperationKind::Query,
                    description: None,
                },
                ManagementOperation {
                    name: "callosum.push_submit".into(),
                    kind: ManagementOperationKind::Mutate,
                    description: None,
                },
            ],
            config_schema: json!({"type":"object"}),
            observability: vec![],
            identity_scope: vec![],
            concurrency: Concurrency::ModuleManaged,
        }])
        .build()
}

/// Serve Callosum's push ops as the supervised `callosum` module, so the phone
/// route this test opens with the same nonce is attested as Callosum's.
async fn callosum_provider(
    connection_file: &std::path::Path,
    nonce: &str,
    received: Received,
) -> oneshot::Sender<()> {
    let mut stream =
        host_rig::hello_supervised_stand_in(connection_file, callosum_manifest(), nonce).await;
    let (stop, mut stopped) = oneshot::channel();
    tokio::spawn(async move {
        let mut principals = HashMap::new();
        loop {
            let frame = tokio::select! {
                _ = &mut stopped => return,
                frame = read_frame(&mut stream) => match frame.unwrap() { Some(frame) => frame, None => return },
            };
            let (ty, body) = match frame.header.ty {
                FrameType::Ping => (FrameType::Pong, Vec::new()),
                FrameType::Request if frame.header.channel == 0 => {
                    if let Ok(ModuleControlRequest::RouteBind {
                        route_channel,
                        epoch,
                        principal,
                        ..
                    }) = serde_json::from_slice(&frame.body)
                    {
                        principals.insert((route_channel, epoch), principal);
                    }
                    (
                        FrameType::Response,
                        serde_json::to_vec(&ModuleControlResponse::RouteBindAck {}).unwrap(),
                    )
                }
                FrameType::Request => {
                    let request: Value = serde_json::from_slice(&frame.body).unwrap();
                    let principal = principals
                        .get(&(frame.header.channel, frame.header.epoch))
                        .cloned()
                        .flatten();
                    let authorized = principal
                        == Some(Principal::Reserved {
                            module_id: prefrontal_core::MODULE_ID.into(),
                        });
                    received.lock().unwrap().push((request.clone(), principal));
                    let (ty, reply) = if !authorized {
                        (
                            FrameType::Error,
                            json!({"code":"fed_not_authorized","message":"reserved core required"}),
                        )
                    } else if request["method"] == "callosum.push_targets_read" {
                        let vectors: Value = serde_json::from_slice(include_bytes!(
                            "../../../../test-vectors/push-targets-v1/cases.json"
                        ))
                        .unwrap();
                        assert_eq!(request, vectors["cases"][0]["request"]);
                        (FrameType::Response, vectors["cases"][0]["reply"].clone())
                    } else {
                        assert_eq!(request["method"], "callosum.push_submit");
                        (FrameType::Response, json!({"ok":true}))
                    };
                    (ty, serde_json::to_vec(&reply).unwrap())
                }
                _ => continue,
            };
            let response = Frame::build_with_version(
                frame.header.ver,
                ty,
                Flags::new(false, Priority::Passive, false),
                frame.header.channel,
                frame.header.epoch,
                frame.header.corr,
                body,
            )
            .unwrap();
            write_frame(&mut stream, &response).await.unwrap();
        }
    });
    stop
}

#[tokio::test]
#[ignore = "builds real subc daemon and binds loopback ports"]
async fn pushed_ask_uses_hosted_op_reserved_principal_and_records_acceptance() {
    // Core seals every push in HPKE Auth mode through the vault, so the rig
    // supervises a vault stand-in next to Callosum. Both are supervised: core
    // reaches a module only through the daemon, and only a supervised Callosum
    // attests the phone route below.
    let (daemon, identities) = host_rig::start_reserved_core_daemon_with_stand_ins(
        "hosted-push-ask",
        &[callosum_manifest(), host_rig::vault_stand_in_manifest()],
    )
    .await;
    let (_vault_stop, vault_requests) =
        host_rig::spawn_vault_stand_in(&daemon.connection_file, &identities["claustrum"].nonce)
            .await;
    let received = Received::default();
    let _stop = callosum_provider(
        &daemon.connection_file,
        &identities["callosum"].nonce,
        received.clone(),
    )
    .await;
    let project = common::unique_temp_dir("hosted-push-project");
    std::fs::create_dir_all(&project).unwrap();
    common::head_runner::set_project_root(daemon.rig_dir(), &project);
    let mut consumer = common::connect_consumer(&daemon.connection_file).await;
    common::wait_for_catalog(&mut consumer, prefrontal_core::MODULE_ID, SETUP_TIMEOUT).await;
    common::wait_for_catalog(&mut consumer, "callosum", SETUP_TIMEOUT).await;
    common::wait_for_catalog(&mut consumer, "claustrum", SETUP_TIMEOUT).await;
    common::route_open(&mut consumer, &project, 10).await;
    // Core seals only for a phone that acknowledged a sender key it serves.
    // The phone acknowledges as in production: `push.sender_key_ack` on its
    // Callosum-attested `fed-phone:<fingerprint>` route, which core answers
    // after reading the key from the vault.
    let (_, _, lab_key_id) = host_rig::lab_push_sender_key();
    let mut open = common::json_route_open_with_identity(
        &format!("fed-phone:{READY_PHONE_FINGERPRINT}"),
        "phone-session",
    );
    open["consumer_identity"] =
        json!({"module_id": "callosum", "launch_nonce": identities["callosum"].nonce});
    let opened = common::control_rpc_waiting(&mut consumer, 11, open, SETUP_TIMEOUT).await;
    let opened_body: Value = serde_json::from_slice(&opened.body).unwrap();
    assert_eq!(
        opened.header.ty,
        FrameType::Response,
        "phone route refused: {opened_body}"
    );
    let phone_route = common::TestRoute {
        channel: opened_body["route_channel"].as_u64().unwrap() as u16,
        epoch: opened_body["route_epoch"].as_u64().unwrap() as u32,
    };
    let acknowledged = common::work_op(
        &mut consumer,
        phone_route,
        11,
        "push.sender_key_ack",
        json!({"keyIds": [lab_key_id]}),
    )
    .await;
    assert_eq!(acknowledged["sealWith"], lab_key_id, "{acknowledged}");
    common::ensure_head(&daemon.core_store_path(), "opencode", "session-1");
    let route = common::head_tool_route_open(
        &mut consumer,
        &daemon.core_store_path(),
        12,
        "opencode",
        "session-1",
    )
    .await;
    let recorded = common::tool_call(
        &mut consumer,
        route,
        12,
        "ask",
        "hosted-e2e-ask",
        json!({"action":"create", "question":"Approve?", "urgency":"normal"}),
    )
    .await;
    let ask_id = common::head_runner::filed_ask_id(&recorded);
    let store_path = daemon.core_store_path();
    // Receipts are keyed by the phone's fingerprint (its route key when it has one route);
    // the device's display name is stored separately in device_name.
    let status = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let connection = rusqlite::Connection::open(&store_path).unwrap();
            let row = connection.query_row("SELECT apns_status FROM ask_push_delivery WHERE ask_id=?1 AND device_fingerprint='8a83665f3798727f14f92ad0e6c99fda' AND device_name='fixture-ready-phone' AND kind='delivery'", [&ask_id], |row| row.get::<_, String>(0));
            if let Ok(status) = row { break status; }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }).await.unwrap_or_else(|_| panic!("push was not accounted: {}", daemon.module_stderr_log()));
    assert_eq!(status, "200");
    let received = received.lock().unwrap();
    let reads: Vec<_> = received
        .iter()
        .filter(|(body, _)| body["method"] == "callosum.push_targets_read")
        .collect();
    // Presence checks and sends can each read the roster. Every read must use
    // core's reserved principal, and only one submission may reach Callosum.
    let core_principal = Some(Principal::Reserved {
        module_id: prefrontal_core::MODULE_ID.into(),
    });
    assert!(!reads.is_empty(), "the hosted send did not read the roster");
    for (body, principal) in reads {
        assert_eq!(principal, &core_principal, "{body}");
    }
    let submissions: Vec<_> = received
        .iter()
        .filter(|(body, _)| body["method"] == "callosum.push_submit")
        .collect();
    assert_eq!(submissions.len(), 1);
    let (body, principal) = submissions[0];
    assert_eq!(principal, &core_principal);
    assert_eq!(body["params"]["environment"], "sandbox");
    assert_eq!(body["params"]["target_x25519_pubkey_hex"], "31".repeat(32));
    assert_eq!(body["params"]["kind"], "delivery");
    assert_eq!(body["params"]["interruption_level"], "active");
    assert_eq!(body["params"]["collapse_id"], ask_id);
    assert!(body["params"].get("platform_token").is_none());
    assert!(body["params"].get("caller").is_none());
    // The pushed payload was sealed by the vault, under core's own principal.
    let vault_requests = vault_requests.lock().unwrap();
    assert!(
        vault_requests.iter().any(|(request, principal)| {
            request["method"] == "credential.seal"
                && request["params"]["credential_id"] == host_rig::PUSH_SENDER_RECORD
                && principal
                    == &Some(Principal::Reserved {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    })
        }),
        "{vault_requests:?}"
    );
}
