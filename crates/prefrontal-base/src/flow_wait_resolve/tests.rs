use super::*;
use prefrontal_core::rooms::{BoardUpdateInput, RoomIdentity};
use prefrontal_core_store::agent_registry::AgentRole;
use prefrontal_core_store::flow_templates::{InstanceEvent, InstanceRecord};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};

mod delivered;

fn dispatch(
    store: &AlfonsoCoreStore,
    principal: Option<&str>,
    params: Value,
    now: i64,
) -> Result<Value, SinkError> {
    dispatch_with_authority(
        store,
        principal,
        params,
        now,
        FlowSinkAuthority::Basal {
            agent_id: Some("ag_wait"),
            code_hash: None,
            basal_owned_scope: true,
        },
    )
}

fn fixture() -> (ScratchDir, AlfonsoCoreStore, rusqlite::Connection) {
    let dir = ScratchDir::new("flow-wait-resolve");
    let path = dir.join("store.db");
    let store =
        open_migrated_for_tests(&dev_descriptor("flow-wait", path.to_string_lossy())).unwrap();
    let conn = rusqlite::Connection::open(path).unwrap();
    for (agent, session) in [("ag_wait", "ses_wait"), ("ag_other", "ses_other")] {
        store
            .seed_board_boot_agent_for_tests(agent, session, AgentRole::Head)
            .unwrap();
    }
    let mut record = instance();
    record.flow_id = "wait-flow".into();
    store
        .flow_template_apply_event(InstanceEvent::Created, &record, 1)
        .unwrap();
    (dir, store, conn)
}
fn owner() -> RoomIdentity {
    RoomIdentity::new("opencode", "ses_wait")
}
fn request(key: &str) -> Value {
    serde_json::from_str(include_str!(
        "../../../../test-vectors/flow-wait-resolve-v1/request-met.json"
    ))
    .map(|mut request: Value| {
        request["receipt_key"] = json!(key);
        request
    })
    .unwrap()
}
fn call(store: &AlfonsoCoreStore, request: Value) -> Result<Value, SinkError> {
    dispatch(&store, Some("reserved:basal"), request, 100)
}
fn wait_lane(
    store: &AlfonsoCoreStore,
    owner: &RoomIdentity,
    title: &str,
    reference: &str,
) -> Result<(), String> {
    wait_lane_at(store, owner, title, reference, 10)
}

fn wait_lane_at(
    store: &AlfonsoCoreStore,
    owner: &RoomIdentity,
    title: &str,
    reference: &str,
    now: i64,
) -> Result<(), String> {
    let reply = store.board_owner_update(owner, &BoardUpdateInput { ops: vec![json!({"op":"lane","lane":{"title":title,"status":"Waiting","items":[{"text":"Ship it","state":"blocked","wait":{"ref":reference}}]}})], now: Some(now) }).map_err(|e| e.message)?;
    if reply.refused_count > 0 {
        Err(serde_json::to_string(&reply.results).unwrap())
    } else {
        Ok(())
    }
}
fn state(store: &AlfonsoCoreStore) -> Value {
    let (_, board) = store
        .board_agent_state_with_change_seq("ag_wait", 100)
        .unwrap();
    serde_json::to_value(board).unwrap()
}
fn waits(state: &Value) -> Vec<Value> {
    state["laneBlocks"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|lane| {
            lane["items"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|item| item.get("wait").cloned())
        })
        .collect()
}

fn change_count(conn: &rusqlite::Connection) -> i64 {
    conn.query_row(
        "SELECT count(*) FROM board_change_log WHERE agent='ag_wait'",
        [],
        |r| r.get(0),
    )
    .unwrap()
}

#[test]
fn flow_wait_ref_validates_existence_owner_and_blocked_state() {
    let (_dir, store, _conn) = fixture();
    wait_lane(&store, &owner(), "Valid", "flow:wait-flow").unwrap();
    assert_eq!(waits(&state(&store))[0]["ref_state"], "pending");
    for (who, reference) in [
        (owner(), "flow:missing"),
        (RoomIdentity::new("opencode", "ses_other"), "flow:wait-flow"),
    ] {
        let error = wait_lane(&store, &who, "Invalid", reference).unwrap_err();
        assert!(error.contains("board_wait_flow_not_owned"), "{}", error);
    }
    assert!(store.board_owner_update(&owner(), &BoardUpdateInput { ops:vec![json!({"op":"lane","lane":{"title":"Bad state","status":"","items":[{"text":"x","state":"active","wait":{"ref":"flow:wait-flow"}}]}})], now:Some(20) }).unwrap().refused_count == 1);
}

#[test]
fn flow_wait_resolves_all_open_waits_terminal_with_note_and_replays() {
    let (_dir, store, conn) = fixture();
    for title in ["Release", "Deploy"] {
        wait_lane(&store, &owner(), title, "flow:wait-flow").unwrap();
    }
    let before = state(&store);
    assert_eq!(
        call(&store, request("one")).unwrap(),
        json!({"resolved":2,"replayed":false})
    );
    let after = state(&store);
    assert_ne!(before["version"], after["version"]);
    for wait in waits(&after) {
        assert_eq!(wait["ref_state"], "terminal");
        assert_eq!(wait["ref_terminal_at_ms"], 100);
        assert_eq!(wait["resolution"], "met");
        assert_eq!(wait["resolution_note"], "CI is green");
    }
    let events = change_count(&conn);
    assert_eq!(
        call(&store, request("one")).unwrap(),
        json!({"resolved":2,"replayed":true})
    );
    assert_eq!(
        call(&store, request("two")).unwrap(),
        json!({"resolved":0,"replayed":false})
    );
    assert_eq!(change_count(&conn), events);
    let mut conflict = request("one");
    conflict["outcome"] = json!("failed");
    assert_eq!(
        call(&store, conflict).unwrap_err().code,
        "sink_input_conflict"
    );
    wait_lane(&store, &owner(), "Release", "flow:wait-flow").unwrap();
    assert!(waits(&state(&store))
        .iter()
        .all(|w| w["resolution"] == "met"));
}

#[test]
fn flow_wait_failed_and_zero_matches_are_accepted() {
    let (_dir, store, _conn) = fixture();
    assert_eq!(
        call(&store, request("empty")).unwrap(),
        json!({"resolved":0,"replayed":false})
    );
    wait_lane(&store, &owner(), "Failure", "flow:wait-flow").unwrap();
    let mut req = request("failure");
    req["outcome"] = json!("failed");
    req.as_object_mut().unwrap().remove("note");
    call(&store, req).unwrap();
    assert_eq!(waits(&state(&store))[0]["resolution"], "failed");
    assert!(waits(&state(&store))[0].get("resolution_note").is_none());
}

#[tokio::test]
async fn flow_wait_carrier_and_strict_params_refuse_spoofing() {
    let (_dir, store, _conn) = fixture();
    for principal in [
        None,
        Some("direct"),
        Some("reserved:broca"),
        Some(prefrontal_core::module_name!("reserved:", "")),
    ] {
        assert_eq!(
            dispatch(&store, principal, request("x"), 100)
                .unwrap_err()
                .code,
            "sink_principal_refused"
        );
    }
    for (field, value) in [
        ("flow_id", json!("other")),
        ("agent", json!("ag_other")),
        ("outcome", json!("done")),
        ("note", json!("\n")),
        ("note", json!("é".repeat(251))),
        ("receipt_key", json!("")),
    ] {
        let mut req = request("x");
        req[field] = value;
        assert_eq!(call(&store, req).unwrap_err().code, "sink_item_invalid");
    }
    let mut req = request("boundary");
    req["note"] = json!("é".repeat(250));
    call(&store, req).unwrap();
    let mut req = request("spoofed");
    let stamp = serde_json::from_value(json!({
        "owner": {"kind":"reserved", "module_id":"basal"},
        "ref": "0123456789abcdef0123456789abcdef", "scope_epoch":1, "kind":"head",
        "owner_authorized":true,
        "attributes": {"flow_id":"wait-flow", "flow_version":1,
            "flow_install_id":"wait-test", "flow_code_hash":req["stamp"]["code_hash"]},
    }))
    .unwrap();
    req["stamp"]["flow_id"] = json!("other");
    let (revocations, _delivery) = crate::flow_approvals::fixture::ready_cache().await;
    assert_eq!(
        crate::flow_sinks::dispatch_live_with_revocations(
            &std::sync::Arc::new(store),
            &Default::default(),
            &crate::projects_consumer::DisabledProjectsConsumer,
            Some("reserved:basal"),
            OP,
            req,
            100,
            Some(revocations),
            Some(&stamp)
        )
        .await
        .unwrap_err()
        .code,
        "sink_flow_stamp_mismatch"
    );
}

fn instance() -> InstanceRecord {
    InstanceRecord {
        flow_id: "instance-wait".into(),
        template: "wait-flow".into(),
        version: 1,
        agent_id: "ag_wait".into(),
        expires_at: Some(1000),
        seq: 1,
        params: None,
        next_fire_at_ms: None,
        fire_is_due: false,
    }
}

#[test]
fn flow_wait_lifecycle_end_expiry_and_snapshot_close_unresolved_only() {
    for mode in ["ended", "expired", "clock", "snapshot"] {
        let (_dir, store, _conn) = fixture();
        let mut record = instance();
        store
            .flow_template_apply_event(InstanceEvent::Created, &record, 1)
            .unwrap();
        wait_lane(&store, &owner(), "Instance", "flow:instance-wait").unwrap();
        record.seq += 1;
        match mode {
            "ended" => {
                store
                    .flow_template_apply_event(InstanceEvent::Ended, &record, 100)
                    .unwrap();
            }
            "expired" => {
                store
                    .flow_template_apply_event(InstanceEvent::Expired, &record, 100)
                    .unwrap();
            }
            "clock" => {
                store.flow_template_expire(1000).unwrap();
            }
            _ => {
                store.flow_template_snapshot(&[], 100).unwrap();
            }
        }
        let result = state(&store);
        assert_eq!(waits(&result)[0]["ref_state"], "terminal", "{mode}");
        assert_eq!(
            waits(&result)[0]["resolution"],
            "ended_without_resolving",
            "{mode}"
        );
        wait_lane(&store, &owner(), "Late wait", "flow:instance-wait").unwrap();
        assert!(
            waits(&state(&store))
                .iter()
                .all(|w| w["ref_state"] == "terminal"),
            "{mode}"
        );
    }
}

#[test]
fn flow_wait_manifest_grant_is_targetless_and_closed() {
    let card: prefrontal_core_store::flow_install::FlowInstallCard = serde_json::from_value(json!({
        "flow_id":"p", "version":1, "code_hash":"hash", "script":"", "manifest_json":"{}", "author":{"operator":true}, "placement":null
    })).unwrap();
    assert!(card
        .grants(&json!({"sinks":[{"kind":"wait"}]}))
        .unwrap()
        .is_empty());
    for grant in [
        json!({"kind":"wait","agent":"$self"}),
        json!({"kind":"wait","targets":[]}),
        json!({"kind":"wait","extra":true}),
    ] {
        assert_eq!(
            card.grants(&json!({"sinks":[grant]})).unwrap_err().code,
            "elicitation_invalid_request"
        );
    }
}

#[test]
fn flow_wait_package_instance_uses_instance_id_and_owner() {
    use prefrontal_core_store::flow_instance::InstanceOp;
    use prefrontal_core_store::flow_package::PackageApprovalState;
    let (_dir, store, _conn) = fixture();
    let manifest = json!({"id":"wait-package","version":1,"sinks":[{"kind":"wait"}]}).to_string();
    let hash = prefrontal_core_store::flow_install::code_hash("// script", &manifest);
    store
        .register_flow_package("wait-package", 1, &hash, &manifest, 1)
        .unwrap();
    store
        .set_flow_package_approval("wait-package", 1, PackageApprovalState::Approved, 2)
        .unwrap();
    let id = store
        .upsert_flow_instance("wait-package", "ag_wait", Some(1), None, 3)
        .unwrap()
        .flow_id;
    store
        .commit_flow_instance_marker(&id, InstanceOp::Ensure { version: 1 }, 4)
        .unwrap();
    wait_lane(&store, &owner(), "Package", &format!("flow:{id}")).unwrap();

    let mut req = request("package");
    req["stamp"]["flow_id"] = json!(id);
    req["stamp"]["code_hash"] = json!(hash);
    assert_eq!(
        dispatch(&store, Some("reserved:basal"), req, 100).unwrap()["resolved"],
        1
    );
    assert_eq!(waits(&state(&store))[0]["resolution"], "met");
    wait_lane(
        &store,
        &owner(),
        "Package unresolved",
        &format!("flow:{id}"),
    )
    .unwrap();
    store
        .set_flow_package_approval("wait-package", 1, PackageApprovalState::Revoked, 110)
        .unwrap();
    let results = waits(&state(&store));
    assert!(results.iter().any(|w| w["resolution"] == "met"));
    assert!(results
        .iter()
        .any(|w| w["resolution"] == "ended_without_resolving"));
}

#[test]
fn flow_wait_receipt_failure_rolls_back_all_board_markers() {
    let (_dir, store, conn) = fixture();
    for title in ["Release", "Deploy"] {
        wait_lane(&store, &owner(), title, "flow:wait-flow").unwrap();
    }
    let before = state(&store);
    conn.execute_batch("CREATE TRIGGER reject_wait_receipt BEFORE INSERT ON flow_sink_receipt BEGIN SELECT RAISE(ABORT,'test failure'); END;").unwrap();
    assert_eq!(
        call(&store, request("rollback")).unwrap_err().code,
        "sink_store_failed"
    );
    assert_eq!(state(&store), before);
    conn.execute_batch("DROP TRIGGER reject_wait_receipt")
        .unwrap();
    assert_eq!(call(&store, request("rollback")).unwrap()["resolved"], 2);
}
