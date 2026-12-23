use super::*;
use base64::Engine;
use prefrontal_core_store::work_graph_fixtures as fx;
use std::collections::BTreeMap;
use subc_client_rs::test_support::ModuleHarness;

async fn request(module: &mut ModuleHarness, handle: RouteHandle, params: Value) -> Value {
    let corr = module
        .send_request(
            handle,
            serde_json::to_vec(&json!({"method":"work.graph","params":params})).unwrap(),
        )
        .await;
    let reply = module.read_reply(handle, corr).await;
    serde_json::from_slice(&reply.body).unwrap()
}

async fn bind(
    module: &mut ModuleHarness,
    serial: u16,
    harness: &str,
    principal: subc_protocol::Principal,
) -> RouteHandle {
    module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(serial, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new(harness, "ckios-work-graph"),
            )
            .with_principal(principal),
        )
        .await
}

fn callosum() -> subc_protocol::Principal {
    subc_protocol::Principal::Reserved {
        module_id: "callosum".into(),
    }
}

/// `work.graph` shares `agent.details` admission; agent routes and spoofed
/// paired apps are refused.
#[tokio::test]
async fn work_graph_admission_refuses_every_non_operator_route() {
    let (handler, _) = super::bind_identity_tests::session_state_fixture("opencode", true).await;
    fx::seed_live_consult(&handler.state().unwrap().store).unwrap();
    assert!(ManagerRuntime::handles("work.graph"));
    let advertised: Vec<_> = manager_manifest_operations()
        .into_iter()
        .filter(|op| op.name == "work.graph")
        .collect();
    assert_eq!(advertised.len(), 1);
    assert_eq!(
        advertised[0].kind,
        subc_protocol::manifest::ManagementOperationKind::Query
    );
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    for (i, harness) in [(930, "fed-phone:graph"), (936, "fed-app:graph")] {
        let route = bind(&mut module, i, harness, callosum()).await;
        let reply = request(&mut module, route, json!({"id": fx::LIVE_CONSULT})).await;
        assert_eq!(
            reply["result"]["id"],
            fx::LIVE_CONSULT,
            "{harness}: {reply}"
        );
    }
    for (i, harness, principal) in [
        (931, "fed-phone:spoof", subc_protocol::Principal::Direct),
        (932, "fed-sim:sim", callosum()),
        (933, "fed-phone:", callosum()),
        (937, "fed-app:graph", subc_protocol::Principal::Direct),
        (938, "fed-app:", callosum()),
        (934, "opencode", subc_protocol::Principal::Unverified),
        (
            935,
            "fed-phone:other",
            subc_protocol::Principal::Reserved {
                module_id: "plexus".into(),
            },
        ),
    ] {
        let route = bind(&mut module, i, harness, principal).await;
        let reply = request(&mut module, route, json!({"id": fx::LIVE_CONSULT})).await;
        assert_eq!(
            reply["code"], "operator_carrier_required",
            "{harness}: {reply}"
        );
    }
    module.shutdown().await;
}

/// The served samples in `test-vectors/work-graph-v1/` are these replies,
/// captured through route admission, manager dispatch and the store read.
#[tokio::test]
async fn work_graph_vectors_match_real_serving_handler() {
    let (handler, _) = super::bind_identity_tests::session_state_fixture_with_manager(
        "opencode",
        true,
        |manager| {
            manager.set_work_view_clock_for_tests(fx::T + 100_000);
        },
    )
    .await;
    {
        let store = &handler.state().unwrap().store;
        fx::seed_live_consult(store).unwrap();
        fx::seed_split_consult(store).unwrap();
        fx::seed_campaign(store).unwrap();
        fx::seed_revived_delivery(store).unwrap();
        fx::seed_multi_round_consult(store).unwrap();
        fx::seed_multi_round_campaign(store).unwrap();
        fx::seed_retried_gather_consult(store).unwrap();
        fx::seed_capped_campaign(store).unwrap();
        fx::seed_replaced_steps_campaign(store).unwrap();
        fx::seed_grouped_campaign(store).unwrap();
        fx::seed_truncated_group_campaign(store).unwrap();
    }
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let phone = bind(&mut module, 940, "fed-phone:graph", callosum()).await;
    let other = bind(
        &mut module,
        941,
        "fed-phone:spoof",
        subc_protocol::Principal::Direct,
    )
    .await;
    let mut vectors = BTreeMap::new();
    for (name, id, handle, principal, harness) in [
        (
            "grouped-rounds-and-retries",
            fx::GROUPED_CAMPAIGN,
            phone,
            "reserved:callosum",
            "fed-phone:graph",
        ),
        (
            "truncated-round-group",
            fx::TRUNCATED_GROUP_CAMPAIGN,
            phone,
            "reserved:callosum",
            "fed-phone:graph",
        ),
        (
            "live-consult",
            fx::LIVE_CONSULT,
            phone,
            "reserved:callosum",
            "fed-phone:graph",
        ),
        (
            "partitioned-consult",
            fx::SPLIT_CONSULT,
            phone,
            "reserved:callosum",
            "fed-phone:graph",
        ),
        (
            "campaign-slices-masons",
            fx::CAMPAIGN,
            phone,
            "reserved:callosum",
            "fed-phone:graph",
        ),
        (
            "delivered-revived-slice",
            fx::REVIVED_CAMPAIGN,
            phone,
            "reserved:callosum",
            "fed-phone:graph",
        ),
        (
            "multi-round-consult",
            fx::MULTI_CONSULT,
            phone,
            "reserved:callosum",
            "fed-phone:graph",
        ),
        (
            "multi-round-campaign",
            fx::MULTI_CAMPAIGN,
            phone,
            "reserved:callosum",
            "fed-phone:graph",
        ),
        (
            "retried-gather-consult",
            fx::RETRIED_GATHER_CONSULT,
            phone,
            "reserved:callosum",
            "fed-phone:graph",
        ),
        (
            "capped-campaign",
            fx::CAPPED_CAMPAIGN,
            phone,
            "reserved:callosum",
            "fed-phone:graph",
        ),
        (
            "replaced-steps-campaign",
            fx::REPLACED_STEPS_CAMPAIGN,
            phone,
            "reserved:callosum",
            "fed-phone:graph",
        ),
        (
            "refused-unknown-id",
            "ct_missing",
            phone,
            "reserved:callosum",
            "fed-phone:graph",
        ),
        (
            "refused-non-operator",
            fx::LIVE_CONSULT,
            other,
            "direct",
            "fed-phone:spoof",
        ),
    ] {
        let params = json!({ "id": id });
        let reply = request(&mut module, handle, params.clone()).await;
        match name {
            "refused-unknown-id" => assert_eq!(reply["code"], "work_not_found"),
            "refused-non-operator" => assert_eq!(reply["code"], "operator_carrier_required"),
            _ => assert_eq!(reply["result"]["id"], id, "{reply}"),
        }
        vectors.insert(
            format!("{name}.json"),
            json!({"request":{"method":"work.graph","params":params},"route":{"principal":principal,"harness":harness},"reply":reply}),
        );
    }
    for (name, state) in [
        ("run-state-running", "running"),
        ("run-state-research", "research"),
        ("run-state-answer", "answer"),
    ] {
        prefrontal_core_store::agent_details_fixtures::seed_run_state(
            &handler.state().unwrap().store,
            "bg_wg_s2b",
            state,
            fx::T + 20_000,
        )
        .unwrap();
        let params = json!({"id":fx::CAMPAIGN});
        let reply = request(&mut module, phone, params.clone()).await;
        let node = reply["result"]["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|node| node["id"] == "execution:x_wg_s2b")
            .unwrap();
        assert_eq!(
            node["runState"]["state"],
            if state == "running" {
                "running"
            } else {
                "waiting"
            }
        );
        assert_eq!(node["runState"]["sinceMs"], fx::T + 20_000);
        #[derive(serde::Deserialize)]
        struct OldNode {
            state: String,
        }
        let old: OldNode = serde_json::from_value(node.clone()).unwrap();
        assert_eq!(old.state, "running");
        if state != "running" {
            assert_eq!(node["runState"]["waitingOn"], state);
        }
        vectors.insert(format!("{name}.json"), json!({"request":{"method":"work.graph","params":params},"route":{"principal":"reserved:callosum","harness":"fed-phone:graph"},"reply":reply}));
    }
    let store = &handler.state().unwrap().store;
    assert!(store
        .record_task_pause("bg_wg_s2b", "head-wg", "Earlier hold", None, fx::T + 22_000)
        .unwrap());
    store
        .complete_task_resume("bg_wg_s2b", fx::T + 23_000)
        .unwrap();
    assert!(handler
        .state()
        .unwrap()
        .store
        .record_task_pause(
            "bg_wg_s2b",
            "head-wg",
            "Review the routing switch before continuing",
            None,
            fx::T + 25_000,
        )
        .unwrap());
    let params = json!({"id":fx::CAMPAIGN});
    let reply = request(&mut module, phone, params.clone()).await;
    let paused = reply["result"]["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|node| node["id"] == "execution:x_wg_s2b")
        .unwrap();
    assert_eq!(paused["state"], "paused");
    assert_eq!(paused["pausedAtMs"], fx::T + 25_000);
    assert_eq!(
        paused["runState"],
        json!({"state":"paused","sinceMs":fx::T + 25_000})
    );
    assert_eq!(paused["pausedTotalMs"], 76_000);
    assert_eq!(paused["session"]["session"], "alfonso:session-bg_wg_s2b");
    vectors.insert(
        "paused-campaign.json".into(),
        json!({
            "request":{"method":"work.graph","params":params},
            "route":{"principal":"reserved:callosum","harness":"fed-phone:graph"},"reply":reply,
        }),
    );
    for (id, name) in [
        (fx::LIVE_CONSULT, "paused-consult-hold.json"),
        (fx::CAMPAIGN, "paused-campaign-hold.json"),
    ] {
        assert!(handler
            .state()
            .unwrap()
            .store
            .record_consult_pause(
                id,
                &format!("pause-{id}"),
                "head-wg",
                "Waiting for the routing fix",
                fx::T + 25_000
            )
            .unwrap());
        let params = json!({"id":id});
        let reply = request(&mut module, phone, params.clone()).await;
        assert_eq!(reply["result"]["state"], "paused");
        assert_eq!(reply["result"]["pausedAtMs"], fx::T + 25_000);
        assert!(reply["result"]["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|node| node["state"] == "paused"));
        vectors.insert(name.into(),json!({"request":{"method":"work.graph","params":params},"route":{"principal":"reserved:callosum","harness":"fed-phone:graph"},"reply":reply}));
    }
    module.shutdown().await;
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/work-graph-v1");
    if std::env::var_os("PRINT_WORK_GRAPH_VECTORS").is_some() {
        println!(
            "WORK_GRAPH_VECTORS={}",
            base64::engine::general_purpose::STANDARD.encode(serde_json::to_vec(&vectors).unwrap())
        );
        return;
    }
    use sha2::{Digest, Sha256};
    let update = std::env::var_os("UPDATE_WORK_GRAPH_VECTORS").is_some();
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
