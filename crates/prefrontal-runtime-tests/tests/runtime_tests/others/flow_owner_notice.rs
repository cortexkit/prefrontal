use crate::flow_owner_notice::dispatch;
use crate::flow_owner_notice::Request;
use crate::flow_owner_notice::OP;
use crate::flow_sinks::SinkError;
use prefrontal_core_store::AlfonsoCoreStore;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use serde_json::json;
use serde_json::Value;
use sha2::{Digest, Sha256};

fn fixture() -> (ScratchDir, AlfonsoCoreStore, rusqlite::Connection) {
    let dir = ScratchDir::new("flow-owner-notice");
    let path = dir.join("store.db");
    let store =
        open_migrated_for_tests(&dev_descriptor("flow-owner-notice", path.to_string_lossy()))
            .unwrap();
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch("PRAGMA foreign_keys=ON;
        INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('notice_local','local','local');
        INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES('ag_owner','OWNER','owner','assistant',1,1),('ag_other','OTHER','other','assistant',1,1);").unwrap();
    install(&conn, "flow-x", 1, Some("ag_owner"));
    (dir, store, conn)
}

fn install(conn: &rusqlite::Connection, flow: &str, version: i64, owner: Option<&str>) {
    conn.execute("INSERT INTO flow_template_instance(flow_id,template,version,agent_id,expires_at,seq,state) VALUES(?1,'fixture-template',?2,?3,9999999999999,1,'live')", rusqlite::params![flow, version, owner.unwrap()]).unwrap();
}

// Build requests as JSON so tests can also consume Basal's serialized fixtures
// without importing its request types.
fn vector(kind: &str) -> Value {
    json!({"notice_id":format!("flow-x:episode-1:{kind}"), "flow_id":"flow-x", "version":1,
        "kind":kind, "consecutive_failures":321, "error_kind":"runner.timeout",
        "phase":if kind == "failing" { Some("script") } else { None },
        "failing_since_ms":1000, "run_id":"run-321", "at_ms":2000})
}

fn send(store: &AlfonsoCoreStore, request: Value) -> Result<Value, SinkError> {
    dispatch(store, Some("reserved:basal"), request, 3000, "bus")
}

#[test]
fn flow_owner_notice_uses_basal_agent_owner_and_accepts_legacy_owner_shapes() {
    use prefrontal_core_store::inbox::{
        ActivityObservation, ClaimReply, ClaimTrigger, InboxClaim, InboxTarget,
    };

    for (owner, flow, recipient) in [
        (
            Some(json!({"kind":"agent", "agent_id":"ag_other"})),
            "new-flow",
            "ag_other",
        ),
        (None, "flow-x", "ag_owner"),
        (
            Some(json!({"kind":"future", "details":{}})),
            "flow-x",
            "ag_owner",
        ),
    ] {
        let (_dir, store, conn) = fixture();
        conn.execute(
            "UPDATE agent SET residence_harness='opencode',
            residence_address_json='{\"server\":\"fixture\",\"session\":\"head\",\"version\":1}',
            residence_machine_id='notice_local',residence_epoch=1,residence_state='live'
            WHERE agent_id=?1",
            [recipient],
        )
        .unwrap();
        let mut request = vector("failing");
        request["flow_id"] = json!(flow);
        request["notice_id"] = json!(format!("{flow}:episode-1:failing"));
        if let Some(owner) = owner {
            request["owner"] = owner;
        }
        assert_eq!(send(&store, request).unwrap(), json!({"accepted":true}));
        let target = InboxTarget::Head(recipient.into());
        let items = store.inbox_pending_items(&target).unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].target, target);
        assert_eq!(items[0].source["flow_id"], flow);
        let reply = store
            .inbox_claim(&InboxClaim {
                target,
                candidate_ids: vec![items[0].item_id.clone()],
                trigger: ClaimTrigger::Wake,
                expected_residence_epoch: 1,
                observation: ActivityObservation {
                    boot_id: "boot".into(),
                    sequence: 1,
                    idle: true,
                    capabilities: json!({}),
                },
                ride_only_ids: vec![],
                now_ms: 3001,
            })
            .unwrap();
        let ClaimReply::Claimed(claim) = reply else {
            panic!("the health notice for {flow} must be claimable: {reply:?}");
        };
        assert_eq!(claim.items[0].item_id, items[0].item_id);
    }
}

#[test]
fn owner_notice_basal_vectors_are_accepted_and_rendered() {
    const VECTORS: &[u8] =
        include_bytes!("../../../../../test-vectors/owner-notice-v1/vectors.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(VECTORS)),
        "b53b2e08df018cf751dd323a72ce2361e2259b9d1a9fd956ecbffa0942462423"
    );

    let vectors: Value = serde_json::from_slice(VECTORS).unwrap();
    let cases = vectors["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 6);
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let request_bytes = case["request"].as_str().unwrap().as_bytes();
        let request: Value = serde_json::from_slice(request_bytes).unwrap();
        let expected_body = match name {
            "failing-preamble" => "flow-example v2 has failed 3 runs in a row since 1970-01-01T00:00:01.000Z: event_not_visible; its script never started",
            "failing-script" => "flow-example v2 has failed 3 runs in a row since 1970-01-01T00:00:01.000Z: script",
            "auto-disabled" => "flow-example was paused, because it ran far too often. Look for a loop before it's turned on again.",
            "recovered" => "flow-example is running again.",
            // Without an owner in the notice, the flow's own owner hears of it.
            "undecided" | "undecided-without-owner" => "A step of flow-example was cut off, and nobody answered in time whether it took effect. That run has ended, and the automation goes on with its next run. Check whether the step happened.",
            _ => panic!("unexpected Basal vector case: {name}"),
        };

        let (_dir, store, conn) = fixture();
        conn.execute(
            "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms)
             VALUES('agent-example','EXAMPLE','example','assistant',1,1)",
            [],
        )
        .unwrap();
        // The owner that the notice names, else the one of the installed flow.
        let owner = request["owner"]["agent_id"].as_str().unwrap_or("ag_owner");
        let owner = prefrontal_core_store::inbox::InboxTarget::Head(owner.into());
        install(&conn, "flow-example", 2, Some("ag_owner"));
        assert_eq!(
            send(&store, request).unwrap_or_else(|error| panic!("{name}: {error:?}")),
            json!({"accepted":true}),
            "{name}"
        );
        let items = store.inbox_pending_items(&owner).unwrap();
        assert_eq!(items.len(), 1, "{name}");
        assert_eq!(items[0].family, "flow_owner_notice", "{name}");
        assert_eq!(items[0].source["flow_version"], 2, "{name}");
        let rendered = notice_body(&items[0]);
        assert_eq!(rendered, expected_body, "{name}");
    }
}

fn pending(store: &AlfonsoCoreStore) -> Vec<prefrontal_core_store::inbox::InboxItem> {
    use prefrontal_core_store::inbox::InboxTarget;
    store
        .inbox_pending_items(&InboxTarget::Head("ag_owner".into()))
        .unwrap()
        .into_iter()
        .filter(|item| item.family == "flow_owner_notice")
        .collect()
}

/// The rendered notice body, as the head reads it.
fn notice_body(item: &prefrontal_core_store::inbox::InboxItem) -> String {
    let slots = match &item.notice.content {
        cortexkit_role_agent_inbox::post::Content::Template(content) => {
            content.template.slots.clone()
        }
        cortexkit_role_agent_inbox::post::Content::Text(text) => {
            let mut slots = serde_json::Map::new();
            slots.insert("text".into(), serde_json::Value::String(text.text.clone()));
            slots
        }
    };
    crate::inbox::family_e::render(
        "flow_owner_notice.health.v1",
        &slots,
        crate::inbox::render::RenderMode::Idle,
    )
    .unwrap()
}

fn count(conn: &rusqlite::Connection, table: &str) -> i64 {
    conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
        row.get(0)
    })
    .unwrap()
}

#[test]
fn owner_notice_each_kind_uses_the_normal_owner_digest_path() {
    for (kind, body) in [
        (
            "failing",
            "flow-x v1 has failed 321 runs in a row since 1970-01-01T00:00:01.000Z: runner.timeout",
        ),
        (
            "auto_disabled",
            "flow-x was paused, because it ran far too often. Look for a loop before it's turned on again.",
        ),
        ("recovered", "flow-x is running again."),
        (
            "undecided",
            "A step of flow-x was cut off, and nobody answered in time whether it took effect. That run has ended, and the automation goes on with its next run. Check whether the step happened.",
        ),
    ] {
        let (_dir, store, conn) = fixture();
        let mut request = vector(kind);
        if kind != "failing" {
            request["repeats"] = json!(true);
        }
        assert_eq!(send(&store, request).unwrap(), json!({"accepted":true}));
        let items = pending(&store);
        assert_eq!(items.len(), 1);
        assert_eq!(
            items[0].target,
            prefrontal_core_store::inbox::InboxTarget::Head("ag_owner".into())
        );
        assert_eq!(items[0].source["flow_version"], 1);
        assert_eq!(
            items[0].notice.attention,
            cortexkit_role_agent_inbox::post::Attention::Wake
        );
        assert_eq!(notice_body(&items[0]), body);
        assert_eq!(count(&conn, "flow_sink_receipt"), 1);
    }
}

#[test]
fn owner_notice_preamble_says_the_script_never_started() {
    let (_dir, store, _conn) = fixture();
    let mut request = vector("failing");
    request["phase"] = json!("preamble");
    send(&store, request).unwrap();
    assert!(notice_body(&pending(&store)[0]).ends_with("; its script never started"));
}

/// Automations tells of the first failure when nothing repeats the run by itself.
#[test]
fn owner_notice_of_a_first_failure_counts_no_runs() {
    let mut request = vector("failing");
    request["consecutive_failures"] = json!(1);
    assert_eq!(
        serde_json::from_value::<Request>(request).unwrap().render(),
        "flow-x v1 failed at 1970-01-01T00:00:01.000Z: runner.timeout"
    );
}

#[test]
fn owner_notice_duplicate_survives_restart_without_second_delivery() {
    let (dir, store, conn) = fixture();
    let request = vector("failing");
    send(&store, request.clone()).unwrap();
    let original = pending(&store).pop().unwrap();
    conn.execute(
        "UPDATE inbox_item SET state='landed', landing_kind='body', notice_state='named', terminal_at_ms=3001 WHERE item_id=?1",
        [original.item_id.clone()],
    )
    .unwrap();
    drop(store);
    let store = open_migrated_for_tests(&dev_descriptor(
        "flow-owner-notice",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    // Receipt replay must not rederive the fire with a later core timestamp.
    assert_eq!(
        dispatch(&store, Some("reserved:basal"), request, 5000, "bus").unwrap(),
        json!({"accepted":true})
    );
    assert_eq!(count(&conn, "inbox_item"), 1);
    assert_eq!(count(&conn, "flow_sink_receipt"), 1);
    assert!(pending(&store).is_empty());
    assert_eq!(
        store.inbox_get(&original.item_id).unwrap().unwrap().state,
        cortexkit_role_agent_inbox::read::ItemState::Landed
    );
}

#[tokio::test]
async fn owner_notice_direct_and_bus_share_receipt_in_both_orders() {
    use crate::bus::{
        broca_run_events::{consume_routed, BrocaRunEvents},
        event_readers::{EventCursor, Readers},
    };
    use cortexkit_bus_trait::{
        BusResult, ContentDigest, Headers, Message, StreamCursor, StreamDelivery,
    };
    use std::{sync::Arc, time::Duration};

    struct One {
        delivery: Option<StreamDelivery>,
        body: Vec<u8>,
        settled: Vec<&'static str>,
    }
    #[async_trait::async_trait]
    impl StreamCursor for One {
        async fn next(&mut self) -> BusResult<Option<StreamDelivery>> {
            Ok(self.delivery.take())
        }
        async fn ack(&mut self) -> BusResult<()> {
            self.settled.push("ack");
            Ok(())
        }
        async fn nak(&mut self, _: Duration) -> BusResult<()> {
            self.settled.push("nak");
            Ok(())
        }
        async fn term(&mut self, _: Option<&str>) -> BusResult<()> {
            self.settled.push("term");
            Ok(())
        }
        async fn in_progress(&mut self) -> BusResult<()> {
            unreachable!()
        }
    }
    impl EventCursor for One {
        fn payload(&self) -> Option<&[u8]> {
            Some(&self.body)
        }
    }

    for direct_first in [false, true] {
        let (dir, store, conn) = fixture();
        let store = Arc::new(store);
        let request = vector("failing");
        let rt = Arc::new(crate::manager_runtime::ManagerRuntime::new_for_tests(
            store.clone(),
            dir.join("connection.json"),
            dir.join("store.db"),
            dir.to_path_buf(),
        ));
        let readers = Readers {
            handler: rt,
            cadence: Arc::default(),
        };
        let account = cortexkit_bus_naming::AccountNames::derive("owner_test").unwrap();
        let body = prefrontal_core_store::bus_outbox::canonical_body_bytes(&request).unwrap();
        let digest = ContentDigest::of_bytes(&body);
        let message = Message {
            subject: account
                .event_subject("basal", "flow_owner_notice", 1)
                .unwrap(),
            id: "notice".into(),
            digest,
            headers: Headers::from([("Ck-Content-Digest".into(), digest.to_string())]),
        };
        let mut cursor = One {
            delivery: Some(StreamDelivery {
                message,
                stream_seq: 1,
                delivery_count: 1,
            }),
            body,
            settled: Vec::new(),
        };
        if direct_first {
            send(&store, request.clone()).unwrap();
        }
        consume_routed(
            &mut cursor,
            &BrocaRunEvents::default(),
            None,
            Some(&readers),
            &account,
        )
        .await
        .unwrap();
        if !direct_first {
            send(&store, request).unwrap();
        }
        assert_eq!(cursor.settled, ["ack"]);
        assert_eq!(count(&conn, "inbox_item"), 1);
        assert_eq!(count(&conn, "flow_sink_receipt"), 1);
        assert_eq!(pending(&store).len(), 1);

        for params in [json!({}), {
            let mut p = vector("failing");
            p["flow_id"] = json!("absent");
            p["notice_id"] = json!("absent:episode:failing");
            p
        }] {
            assert_eq!(
                readers.handler.flow_owner_notice(params).await,
                Err(crate::bus::event_readers::ReadFailure::Permanent)
            );
        }
        assert_eq!(count(&conn, "flow_sink_receipt"), 1);
    }
}

#[test]
fn owner_notice_transitions_replace_and_recovery_clears_the_failure() {
    let (_dir, store, conn) = fixture();
    send(&store, vector("failing")).unwrap();
    let first = pending(&store).pop().unwrap().item_id;
    send(&store, vector("auto_disabled")).unwrap();
    let disabled = pending(&store);
    assert_eq!(disabled.len(), 1);
    assert_ne!(disabled[0].item_id, first);
    assert_eq!(
        notice_body(&disabled[0]),
        "flow-x was paused, because it ran far too often. Look for a loop before it's turned on again."
    );
    send(&store, vector("recovered")).unwrap();
    let recovered = pending(&store);
    assert_eq!(recovered.len(), 1);
    assert_eq!(notice_body(&recovered[0]), "flow-x is running again.");
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM inbox_item WHERE retired_reason='replaced'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        2
    );
    assert_eq!(count(&conn, "flow_sink_receipt"), 3);
    // A retry of the removed failure notice must leave the recovery notice intact.
    send(&store, vector("failing")).unwrap();
    assert_eq!(pending(&store)[0].item_id, recovered[0].item_id);
}

#[test]
fn owner_notice_replacement_preserves_delivered_items_and_other_flows() {
    let (_dir, store, conn) = fixture();
    send(&store, vector("failing")).unwrap();
    let first = pending(&store).pop().unwrap().item_id;
    conn.execute(
        "UPDATE inbox_item SET state='landed', landing_kind='body', notice_state='named', terminal_at_ms=3001 WHERE item_id=?1",
        [first.clone()],
    )
    .unwrap();
    install(&conn, "other-flow", 1, Some("ag_owner"));
    let mut other = vector("failing");
    other["flow_id"] = json!("other-flow");
    other["notice_id"] = json!("other-flow:episode-1:failing");
    send(&store, other).unwrap();
    send(&store, vector("recovered")).unwrap();
    assert_eq!(pending(&store).len(), 2);
    assert_eq!(count(&conn, "inbox_item"), 3);
}

#[test]
fn owner_notice_requires_the_verified_basal_principal() {
    let (_dir, store, conn) = fixture();
    for principal in [
        None,
        Some("basal"),
        Some("reserved:other"),
        Some("ag_owner"),
    ] {
        assert_eq!(
            dispatch(&store, principal, vector("failing"), 3000, "bus")
                .unwrap_err()
                .code,
            "flow_owner_notice_principal_refused"
        );
    }
    // The bus is the only path in; there is no direct management op any more.
    assert!(!crate::manager_runtime::ManagerRuntime::handles(OP));
    assert_eq!(count(&conn, "wake_fire"), 0);
    assert_eq!(count(&conn, "flow_sink_receipt"), 0);
}

#[test]
fn owner_notice_without_reported_owner_requires_a_live_mirrored_version() {
    let (_dir, store, conn) = fixture();
    let mut request = vector("failing");
    request["flow_id"] = json!("missing");
    request["notice_id"] = json!("missing:episode-1:failing");
    assert_eq!(
        send(&store, request).unwrap_err().code,
        "flow_not_installed"
    );
    let mut request = vector("failing");
    request["version"] = json!(2);
    assert_eq!(
        send(&store, request).unwrap_err().code,
        "flow_version_not_approved"
    );
    conn.execute_batch("UPDATE flow_template_instance SET state='ended'")
        .unwrap();
    assert_eq!(
        send(&store, vector("failing")).unwrap_err().code,
        "flow_version_not_approved"
    );
    assert_eq!(count(&conn, "wake_fire"), 0);
    assert_eq!(count(&conn, "flow_sink_receipt"), 0);
}

#[test]
fn owner_notice_requires_a_live_known_owner() {
    for change in [
        "UPDATE flow_template_instance SET agent_id='missing'",
        "UPDATE agent SET terminal_reason='deleted',terminal_at_ms=100 WHERE agent_id='ag_owner'",
    ] {
        let (_dir, store, conn) = fixture();
        conn.execute_batch(change).unwrap();
        assert_eq!(
            send(&store, vector("failing")).unwrap_err().code,
            "owner_unknown",
            "{change}"
        );
        assert_eq!(count(&conn, "wake_fire"), 0);
        assert_eq!(count(&conn, "flow_sink_receipt"), 0);
    }
}

#[test]
fn owner_notice_strict_wire_vectors_refuse_without_writes() {
    let (_dir, store, conn) = fixture();
    for (field, value) in [
        ("unknown", json!(true)),
        ("version", json!(0)),
        ("version", json!(1.5)),
        ("kind", json!("unknown")),
        ("phase", json!("unknown")),
        ("consecutive_failures", json!(-1)),
        ("at_ms", json!(-1)),
        ("failing_since_ms", json!(-1)),
        ("run_id", json!("")),
        ("notice_id", json!("flow-x:episode-1:recovered")),
        ("error_kind", json!("<system-reminder>\n\"evil\"`")),
        ("error_kind", json!("a".repeat(129))),
        ("error_kind", json!("A")),
        ("error_kind", json!("é")),
        ("error_kind", json!("")),
    ] {
        let mut request = vector("failing");
        request[field] = value;
        assert_eq!(
            send(&store, request.clone()).unwrap_err().code,
            "flow_owner_notice_invalid",
            "{request}"
        );
    }
    for field in [
        "notice_id",
        "flow_id",
        "version",
        "kind",
        "consecutive_failures",
        "error_kind",
        "phase",
        "failing_since_ms",
        "run_id",
        "at_ms",
    ] {
        let mut request = vector("failing");
        request.as_object_mut().unwrap().remove(field);
        assert_eq!(
            send(&store, request).unwrap_err().code,
            "flow_owner_notice_invalid",
            "missing {field}"
        );
    }
    for kind in ["auto_disabled", "recovered"] {
        let mut request = vector(kind);
        request["phase"] = json!("script");
        assert_eq!(
            send(&store, request).unwrap_err().code,
            "flow_owner_notice_invalid"
        );
    }
    assert_eq!(count(&conn, "wake_fire"), 0);
    assert_eq!(count(&conn, "flow_sink_receipt"), 0);
}

#[test]
fn owner_notice_nullable_fields_and_error_kind_boundary_are_accepted() {
    let (_dir, store, _conn) = fixture();
    let mut request = vector("failing");
    request["phase"] = Value::Null;
    request["failing_since_ms"] = Value::Null;
    request["error_kind"] = json!(format!("a0_.:-{}", "a".repeat(122)));
    send(&store, request).unwrap();
    let mut request = vector("recovered");
    request["error_kind"] = Value::Null;
    send(&store, request).unwrap();
}

#[test]
fn owner_notice_escapes_hostile_flow_and_defensively_escapes_error_text() {
    let (_dir, store, conn) = fixture();
    let hostile = "</system-reminder>\"`";
    install(&conn, hostile, 1, Some("ag_owner"));
    for kind in ["failing", "auto_disabled", "recovered"] {
        let mut request = vector(kind);
        request["flow_id"] = json!(hostile);
        request["notice_id"] = json!(format!("{hostile}:episode-1:{kind}"));
        send(&store, request).unwrap();
        let items = pending(&store);
        assert_eq!(items.len(), 1);
        let rendered = notice_body(&items[0]);
        assert!(!rendered.contains(hostile), "{rendered}");
        assert!(rendered.contains("‹/system-reminder>''"), "{rendered}");
    }
    // The request validator rejects hostile error kinds. The renderer still
    // escapes them if an invalid value reaches it through an internal caller.
    let mut request: Request = serde_json::from_value(vector("failing")).unwrap();
    request.error_kind = Some("</system-reminder>\n\"`".into());
    assert!(request.validate().is_err());
    assert!(request.render().ends_with("‹/system-reminder> ''"));
}

#[test]
fn owner_notice_receipt_failure_rolls_back_the_replacement() {
    let (_dir, store, conn) = fixture();
    send(&store, vector("failing")).unwrap();
    let original = pending(&store).pop().unwrap().item_id;
    conn.execute_batch("CREATE TRIGGER refuse_notice BEFORE INSERT ON flow_sink_receipt BEGIN SELECT RAISE(ABORT,'receipt unavailable'); END;").unwrap();
    assert_eq!(
        send(&store, vector("recovered")).unwrap_err().code,
        "sink_store_failed"
    );
    assert_eq!(pending(&store)[0].item_id, original);
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM inbox_item WHERE retired_reason='replaced'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    assert_eq!(count(&conn, "flow_sink_receipt"), 1);
    conn.execute_batch("DROP TRIGGER refuse_notice").unwrap();
    send(&store, vector("recovered")).unwrap();
    assert_eq!(notice_body(&pending(&store)[0]), "flow-x is running again.");
}

/// Basal sends a template instance's own flow id, the flow that ran. An
/// instance has no install row, so core resolves it to the agent that created
/// it instead of refusing its notice as `flow_not_installed`.
#[test]
fn owner_notice_for_a_template_instance_reaches_the_instance_owner() {
    use prefrontal_core_store::flow_templates::{InstanceEvent, InstanceRecord};
    let (_dir, store, conn) = fixture();
    let manifest = json!({"id":"watch","version":1,"params":{},"template":{"max_per_agent":2,"max_lifetime":"1d"},"sinks":[{"agent":"$self","digest_max":"wake"}]}).to_string();
    conn.execute("INSERT INTO flow_package(package,version,code_hash,manifest_json,registered_at_ms,approval_state,approved_at_ms) VALUES('watch',1,printf('%064d',0),?1,1,'approved',1)", [manifest]).unwrap();
    let instance = InstanceRecord {
        flow_id: "watch_instance".into(),
        template: "watch".into(),
        version: 1,
        agent_id: "ag_other".into(),
        expires_at: Some(1_000_000),
        seq: 1,
        params: None,
        next_fire_at_ms: None,
        fire_is_due: false,
    };
    store
        .flow_template_apply_event(InstanceEvent::Created, &instance, 10)
        .unwrap();
    let mut request = vector("failing");
    request["notice_id"] = json!("watch_instance:1:failing");
    request["flow_id"] = json!("watch_instance");
    assert_eq!(send(&store, request).unwrap(), json!({"accepted": true}));
    let delivered_to_creator = store
        .inbox_pending_items(&prefrontal_core_store::inbox::InboxTarget::Head(
            "ag_other".into(),
        ))
        .unwrap()
        .into_iter()
        .filter(|item| item.family == "flow_owner_notice")
        .count();
    assert_eq!(delivered_to_creator, 1);
    assert!(pending(&store).is_empty(), "no other agent gets the notice");
}
