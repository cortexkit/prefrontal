use super::*;
use std::{collections::BTreeMap, path::Path};
use subc_client_rs::test_support::ModuleHarness;

async fn request(module: &mut ModuleHarness, handle: RouteHandle, params: Value) -> Value {
    let corr = module
        .send_request(
            handle,
            serde_json::to_vec(&json!({"method":"peer.thread","params":params})).unwrap(),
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
                subc_protocol::BindIdentity::new(harness, "ck-thread"),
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

#[tokio::test]
async fn peer_thread_admission_and_query_registration() {
    let (handler, _) = super::bind_identity_tests::session_state_fixture("opencode", true).await;
    prefrontal_core_store::peer_thread::seed_fixture(&handler.state().unwrap().store).unwrap();
    assert!(ManagerRuntime::handles("peer.thread"));
    let advertised: Vec<_> = manager_manifest_operations()
        .into_iter()
        .filter(|op| op.name == "peer.thread")
        .collect();
    assert_eq!(advertised.len(), 1);
    assert_eq!(
        advertised[0].kind,
        subc_protocol::manifest::ManagementOperationKind::Query
    );
    let description = advertised[0].description.as_deref().unwrap();
    assert!(description.contains("never guessed from sessions or names"));
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    for (serial, harness, principal) in [
        (950, "fed-phone:thread", callosum()),
        (951, "ck-desktop", subc_protocol::Principal::Direct),
        (958, "fed-app:thread", callosum()),
    ] {
        let handle = if principal == subc_protocol::Principal::Direct {
            module
                .bind_route(operator_app_authority::desktop_bind_request(
                    serial,
                    harness,
                    "ck-thread",
                ))
                .await
        } else {
            bind(&mut module, serial, harness, principal).await
        };
        let reply = request(
            &mut module,
            handle,
            json!({"agent_a":"agent_a","agent_b":"agent_b"}),
        )
        .await;
        assert_eq!(
            reply["result"]["messages"].as_array().unwrap().len(),
            7,
            "{reply}"
        );
    }
    for (serial, harness, principal) in [
        (952, "fed-phone:spoof", subc_protocol::Principal::Direct),
        (953, "fed-sim:sim", callosum()),
        (954, "fed-phone:", callosum()),
        (955, "opencode", subc_protocol::Principal::Unverified),
        (
            956,
            "fed-phone:other",
            subc_protocol::Principal::Reserved {
                module_id: "plexus".into(),
            },
        ),
        (957, "alfonso", subc_protocol::Principal::Unverified),
        (959, "fed-app:spoof", subc_protocol::Principal::Direct),
        (960, "fed-app:", callosum()),
    ] {
        let expected_message = if principal == subc_protocol::Principal::Direct {
            "peer.thread is admitted only for the desktop app the daemon trusts; trust this build with `ck app trust`"
        } else if harness.starts_with("fed-sim:") {
            "A paired computer can't act as the person's app; only their phone or desktop app may call this operation."
        } else {
            "peer.thread requires an attested operator app route"
        };
        let handle = bind(&mut module, serial, harness, principal).await;
        let reply = request(
            &mut module,
            handle,
            json!({"agent_a":"agent_a","agent_b":"agent_b","operator":true}),
        )
        .await;
        assert_eq!(
            reply["code"], "operator_carrier_required",
            "{harness}: {reply}"
        );
        assert_eq!(reply["message"], expected_message, "{harness}: {reply}");
    }
    module.shutdown().await;
}

#[tokio::test]
async fn peer_thread_validates_limits_and_pair_bound_cursors() {
    let (handler, _) = super::bind_identity_tests::session_state_fixture("opencode", true).await;
    prefrontal_core_store::peer_thread::seed_fixture(&handler.state().unwrap().store).unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let phone = bind(&mut module, 960, "fed-phone:thread", callosum()).await;
    for params in [
        json!({}),
        json!({"agent_a":"", "agent_b":"agent_b"}),
        json!({"agent_a":"agent_a", "agent_b":"  "}),
        json!({"agent_a":"agent_a", "agent_b":"agent_b", "limit":0}),
        json!({"agent_a":"agent_a", "agent_b":"agent_b", "limit":201}),
        json!({"agent_a":"agent_a", "agent_b":"agent_b", "limit":-1}),
        json!({"agent_a":"agent_a", "agent_b":"agent_b", "before":"not-a-cursor"}),
        json!({"agent_a":"agent_a", "agent_b":"agent_b", "before":42}),
        json!({"agent_a":"agent_a", "agent_b":"agent_b", "at":42}),
        json!({"agent_a":"agent_a", "agent_b":"agent_b", "around":42}),
        json!({"agent_a":"agent_a", "agent_b":"agent_b", "after":"not-a-cursor"}),
        json!({"agent_a":"agent_a", "agent_b":"agent_b", "operator":true}),
    ] {
        let reply = request(&mut module, phone, params.clone()).await;
        assert_eq!(reply["code"], "invalid_request", "{params}: {reply}");
    }
    let first = request(
        &mut module,
        phone,
        json!({"agent_a":"agent_a","agent_b":"agent_b","limit":5}),
    )
    .await;
    let cursor = first["result"]["next"].clone();
    let wrong_pair = request(
        &mut module,
        phone,
        json!({"agent_a":"agent_a","agent_b":"agent_c","before":cursor}),
    )
    .await;
    assert_eq!(wrong_pair["code"], "invalid_request", "{wrong_pair}");
    let swapped = request(
        &mut module,
        phone,
        json!({"agent_a":"agent_b","agent_b":"agent_a","before":cursor,"limit":2}),
    )
    .await;
    assert_eq!(swapped["result"]["messages"][0]["id"], "pm_02");
    assert!(swapped["result"].get("next").is_none());
    let v1: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/peer-thread-v1/first-page.json"
    ))
    .unwrap();
    let legacy_cursor = &v1["reply"]["result"]["next"];
    let legacy_before = request(
        &mut module,
        phone,
        json!({"agent_a":"agent_a","agent_b":"agent_b","before":legacy_cursor}),
    )
    .await;
    assert_eq!(legacy_before["result"], swapped["result"]);
    let legacy_after = request(
        &mut module,
        phone,
        json!({"agent_a":"agent_a","agent_b":"agent_b","after":legacy_cursor}),
    )
    .await;
    assert_eq!(legacy_after["code"], "invalid_request", "{legacy_after}");
    for (limit, expected) in [(None, 50), (Some(200), 200)] {
        let mut params = json!({"agent_a":"agent_many_a", "agent_b":"agent_many_b"});
        if let Some(limit) = limit {
            params["limit"] = json!(limit);
        }
        let reply = request(&mut module, phone, params).await;
        assert_eq!(
            reply["result"]["messages"].as_array().unwrap().len(),
            expected,
            "{reply}"
        );
        assert!(reply["result"]["next"].is_string());
    }
    for params in [
        json!({"agent_a":"agent_b","agent_b":"agent_c"}),
        json!({"agent_a":"agent_a","agent_b":"agent_missing"}),
    ] {
        let reply = request(&mut module, phone, params).await;
        assert_eq!(reply["result"], json!({"messages":[]}));
    }
    module.shutdown().await;
}

async fn capture(
    vectors: &mut BTreeMap<String, Value>,
    module: &mut ModuleHarness,
    route: RouteHandle,
    name: &str,
    params: Value,
    harness: &str,
) -> Value {
    let reply = request(module, route, params.clone()).await;
    vectors.insert(
        format!("{name}.json"),
        json!({
            "request":{"method":"peer.thread","params":params},
            "route":{"principal":"direct","harness":harness},
            "reply":reply
        }),
    );
    reply
}

fn message_ids(result: &Value) -> Vec<&str> {
    result["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["id"].as_str().unwrap())
        .collect()
}

#[tokio::test]
async fn peer_thread_v2_vectors_match_real_handler() {
    let (handler, _) = super::bind_identity_tests::session_state_fixture("opencode", true).await;
    prefrontal_core_store::peer_thread::seed_fixture(&handler.state().unwrap().store).unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(operator_app_authority::desktop_bind_request(
            970,
            "ck-desktop",
            "ck-thread",
        ))
        .await;
    let spoof = bind(
        &mut module,
        971,
        "fed-phone:spoof",
        subc_protocol::Principal::Direct,
    )
    .await;
    let mut vectors = BTreeMap::new();
    let all = capture(
        &mut vectors,
        &mut module,
        desktop,
        "two-way",
        json!({"agent_a":"agent_a","agent_b":"agent_b"}),
        "ck-desktop",
    )
    .await;
    assert_eq!(
        message_ids(&all["result"]),
        ["pm_07", "pm_06", "pm_05", "pm_04", "pm_03", "pm_02", "pm_01"]
    );
    assert_eq!(all["result"]["messages"][4]["replyToId"], "pm_02");
    assert_eq!(all["result"]["messages"][4]["urgency"], "high");
    assert_eq!(all["result"]["messages"][5]["urgency"], "low");
    assert_eq!(all["result"]["messages"][6]["urgency"], "medium");
    assert!(all["result"].get("next").is_none());
    assert!(all["result"].get("newer").is_none());
    // A pair that never exchanged a message reads as an empty thread, not a refusal.
    let unknown = capture(
        &mut vectors,
        &mut module,
        desktop,
        "unknown-agent",
        json!({"agent_a":"agent_a","agent_b":"agent_unknown"}),
        "ck-desktop",
    )
    .await;
    assert_eq!(unknown["result"], json!({"messages": []}));
    let first = capture(
        &mut vectors,
        &mut module,
        desktop,
        "first-page",
        json!({"agent_a":"agent_a","agent_b":"agent_b","limit":5}),
        "ck-desktop",
    )
    .await;
    assert_eq!(
        message_ids(&first["result"]),
        ["pm_07", "pm_06", "pm_05", "pm_04", "pm_03"]
    );
    assert!(first["result"]["next"].is_string());
    assert!(first["result"].get("newer").is_none());
    let next = capture(
        &mut vectors,
        &mut module,
        desktop,
        "next-page",
        json!({"agent_a":"agent_a","agent_b":"agent_b","limit":2,"before":first["result"]["next"]}),
        "ck-desktop",
    )
    .await;
    assert_eq!(
        next["result"],
        json!({"messages":&all["result"]["messages"].as_array().unwrap()[5..]})
    );
    let anchored = capture(
        &mut vectors,
        &mut module,
        desktop,
        "around-page",
        json!({"agent_a":"agent_b","agent_b":"agent_a","around":"pm_03","limit":3}),
        "ck-desktop",
    )
    .await;
    assert_eq!(
        message_ids(&anchored["result"]),
        ["pm_04", "pm_03", "pm_02"]
    );
    assert!(anchored["result"]["next"].is_string());
    assert!(anchored["result"]["newer"].is_string());
    let older = capture(
        &mut vectors,
        &mut module,
        desktop,
        "around-next-page",
        json!({"agent_a":"agent_a","agent_b":"agent_b","before":anchored["result"]["next"],"limit":2}),
        "ck-desktop",
    )
    .await;
    assert_eq!(
        older["result"],
        json!({"messages":[&all["result"]["messages"][6]]})
    );
    let newer = capture(
        &mut vectors,
        &mut module,
        desktop,
        "around-newer-page",
        json!({"agent_a":"agent_a","agent_b":"agent_b","after":anchored["result"]["newer"],"limit":2}),
        "ck-desktop",
    )
    .await;
    assert_eq!(message_ids(&newer["result"]), ["pm_06", "pm_05"]);
    assert!(newer["result"]["newer"].is_string());
    assert!(newer["result"].get("next").is_none());
    let newest = capture(
        &mut vectors,
        &mut module,
        desktop,
        "around-newest",
        json!({"agent_a":"agent_a","agent_b":"agent_b","around":"pm_07","limit":3}),
        "ck-desktop",
    )
    .await;
    assert_eq!(message_ids(&newest["result"]), ["pm_07", "pm_06", "pm_05"]);
    assert!(newest["result"]["next"].is_string());
    assert!(newest["result"].get("newer").is_none());

    let end = request(
        &mut module,
        desktop,
        json!({"agent_a":"agent_b","agent_b":"agent_a","after":newer["result"]["newer"],"limit":2}),
    )
    .await;
    assert_eq!(
        end["result"],
        json!({"messages":[&all["result"]["messages"][0]]})
    );
    for (anchor, limit, expected, next, newer) in [
        ("pm_03", 2, &["pm_03", "pm_02"][..], true, true),
        ("pm_03", 1, &["pm_03"][..], true, true),
        ("pm_01", 3, &["pm_03", "pm_02", "pm_01"][..], false, true),
    ] {
        let reply = request(
            &mut module,
            desktop,
            json!({"agent_a":"agent_a","agent_b":"agent_b","around":anchor,"limit":limit}),
        )
        .await;
        assert_eq!(message_ids(&reply["result"]), expected);
        assert_eq!(reply["result"].get("next").is_some(), next);
        assert_eq!(reply["result"].get("newer").is_some(), newer);
    }

    let mut not_found = None;
    for (name, around) in [
        ("refused-unknown-around", "pm_missing"),
        ("refused-discarded-around", "pm_discarded"),
    ] {
        let refused = capture(
            &mut vectors,
            &mut module,
            desktop,
            name,
            json!({"agent_a":"agent_a","agent_b":"agent_b","around":around}),
            "ck-desktop",
        )
        .await;
        assert_eq!(refused["code"], "not_found", "{refused}");
        if let Some(unknown) = &not_found {
            assert_eq!(&refused, unknown);
        } else {
            not_found = Some(refused);
        }
    }
    for (name, params) in [
        (
            "refused-around-outside-pair",
            json!({"agent_a":"agent_a","agent_b":"agent_b","around":"pm_foreign"}),
        ),
        (
            "refused-around-with-before",
            json!({"agent_a":"agent_a","agent_b":"agent_b","around":"pm_03","before":first["result"]["next"]}),
        ),
        (
            "refused-cursor-direction",
            json!({"agent_a":"agent_a","agent_b":"agent_b","after":first["result"]["next"]}),
        ),
    ] {
        let refused = capture(
            &mut vectors,
            &mut module,
            desktop,
            name,
            params,
            "ck-desktop",
        )
        .await;
        assert_eq!(refused["code"], "invalid_request", "{refused}");
        assert!(refused.get("result").is_none());
    }
    for params in [
        json!({"agent_a":"agent_a","agent_b":"agent_b","before":anchored["result"]["newer"]}),
        json!({"agent_a":"agent_a","agent_b":"agent_c","after":anchored["result"]["newer"]}),
        json!({"agent_a":"agent_a","agent_b":"agent_b","around":"pm_03","after":anchored["result"]["newer"]}),
        json!({"agent_a":"agent_a","agent_b":"agent_b","before":anchored["result"]["next"],"after":anchored["result"]["newer"]}),
    ] {
        let reply = request(&mut module, desktop, params.clone()).await;
        assert_eq!(reply["code"], "invalid_request", "{params}: {reply}");
    }
    let refused = capture(
        &mut vectors,
        &mut module,
        spoof,
        "refused-non-operator",
        json!({"agent_a":"agent_a","agent_b":"agent_b","around":"pm_03"}),
        "fed-phone:spoof",
    )
    .await;
    assert_eq!(refused["code"], "operator_carrier_required");
    module.shutdown().await;

    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/peer-thread-v2");
    use sha2::{Digest, Sha256};
    let update = std::env::var_os("UPDATE_PEER_THREAD_V2_VECTORS").is_some();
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
