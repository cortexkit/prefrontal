use prefrontal_core::manager::RecordTaskInput;
use rusqlite::Connection;
use serde_json::json;

use super::*;
use crate::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir};

const NOW: i64 = 1_800_000_000_000;

struct Exchange {
    scratch: ScratchDir,
}

impl Exchange {
    fn new() -> Self {
        Self {
            scratch: ScratchDir::new("accepted-before"),
        }
    }

    fn open(&self, name: &str) -> AlfonsoCoreStore {
        open_migrated_for_tests(&dev_descriptor(
            name,
            self.scratch.join(name).to_string_lossy(),
        ))
        .unwrap()
    }

    fn exchange(&self, a: AlfonsoCoreStore) -> AlfonsoCoreStore {
        drop(a);
        let b = self.open("b.db");
        assert!(!b
            .carry_before_place(Some(&self.scratch.join("a.db")), NOW)
            .unwrap());
        b
    }
}

fn seed(store: &AlfonsoCoreStore, sql: &str) {
    store
        .with_board_write_for_test(|conn| conn.execute_batch(sql))
        .unwrap();
}

fn items(store: &AlfonsoCoreStore) {
    seed(store, &format!("
        INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,
            source_json,idempotency_key,notice_json,attention,deliver_after_ms,created_at_ms,state)
        VALUES ('sent','reserved:core','','head','head','handoff','{{}}','seen','{{}}','wake',0,{NOW},'in_flight'),
               ('waiting','reserved:core','','head','head','handoff','{{}}','waiting','{{}}','wake',0,{NOW},'pending');
        INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,
            residence_epoch,delivery_mode,phase,created_at_ms,sending_at_ms)
        VALUES ('inbox-attempt','send','head','head','wake','broca','{{}}',1,'wake','sending',{NOW},{NOW});
        INSERT INTO inbox_attempt_member(attempt_id,item_id,ordinal,kept) VALUES ('inbox-attempt','sent',0,1);"));
}

#[test]
fn accepted_before_peer_blocks_sent_but_not_waiting() {
    use prefrontal_core::peer_messages::{
        store::PeerMessageStoreError, types::EnqueueMessageInput,
    };
    let rig = Exchange::new();
    let a = rig.open("a.db");
    items(&a);
    seed(&a, &format!("
         INSERT INTO peer_messages(id,from_name,from_session_id,from_harness,to_name,body,created_at,send_id,recipient_agent_id)
         VALUES ('pm-sent','a','session','broca','b','words',{NOW},'seen','head'),
                ('pm-pending','a','session','broca','b','words',{NOW},'waiting','head');
         INSERT INTO inbox_peer_message(recipient_agent_id,message_id,insert_seq,item_id)
         VALUES ('head','pm-sent',1,'sent'),('head','pm-pending',2,'waiting');"));
    let b = rig.exchange(a);
    assert_eq!(
        b.get_message_by_send_id("broca", "session", "seen"),
        Err(PeerMessageStoreError::AcceptedBeforeExchange)
    );
    assert!(b
        .get_message_by_send_id("broca", "session", "waiting")
        .unwrap()
        .is_none());
    let mut request: EnqueueMessageInput = serde_json::from_value(json!({
        "sendID":"seen", "fromName":"a", "fromSessionID":"session", "fromHarness":"broca",
        "toName":"b", "toSessionID":"recipient", "toDirectory":"/project/peer", "body":"words",
    }))
    .unwrap();
    let recipient =
        crate::ProjectIdentitySnapshot::new("/project/peer", "peer-project", false, None).unwrap();
    let enqueue = |request: &EnqueueMessageInput| {
        b.enqueue_message_with_attestation(request, Some(recipient.clone()), None, &[])
    };
    assert_eq!(
        enqueue(&request),
        Err(PeerMessageStoreError::AcceptedBeforeExchange)
    );
    assert_eq!(count(&b, "peer_messages"), 0);
    request.send_id = Some("waiting".into());
    assert_eq!(enqueue(&request).unwrap().body, "words");
    assert_eq!(count(&b, "peer_messages"), 1);
}

#[test]
fn accepted_before_peer_carries_remote_handoff_without_a_publish_result() {
    let rig = Exchange::new();
    let a = rig.open("a.db");
    items(&a);
    seed(&a, &format!("
        INSERT INTO peer_messages(id,from_name,from_session_id,from_harness,to_name,body,created_at,send_id,recipient_agent_id)
        VALUES ('pm-remote','a','session','broca','b','words',{NOW},'remote','head');
        INSERT INTO inbox_peer_message(recipient_agent_id,message_id,insert_seq,item_id)
        VALUES ('head','pm-remote',1,'waiting');
        INSERT INTO fed_handoff(delivery_id,item_id,agent_id,gen,family,dest_box,state,sent_at_ms,attempt,frame_json)
        VALUES ('delivery','waiting','head',1,'peer','destination','sent',0,1,'{{}}');
        INSERT INTO bus_outbox(msg_id,family,object_kind,object_key,created_at)
        VALUES ('delivery:destination:1','fed_handoff','frame','delivery',{NOW});"));
    let b = rig.exchange(a);
    assert_eq!(
        b.get_message_by_send_id("broca", "session", "remote")
            .unwrap_err(),
        prefrontal_core::peer_messages::store::PeerMessageStoreError::AcceptedBeforeExchange
    );
}

#[test]
fn accepted_before_room_replays_sending_and_committed() {
    let rig = Exchange::new();
    let a = rig.open("a.db");
    seed(&a, &format!("
         INSERT INTO room_hub_request(room_id,caller_key,send_id,event_id,fingerprint,outcome,finished_at)
         VALUES ('room','caller','sent','event-a','fingerprint','sending',NULL),
                ('room','caller','done','event-b','fingerprint','committed',{NOW});
         INSERT INTO room_hub_pending(local_seq,room_id,event_id,payload_json)
         VALUES ({NOW},'room','event-a',json_object('created_at',{NOW}));"));
    let b = rig.exchange(a);
    b.with_conn(|conn| {
        for (key, state, event) in [
            ("sent", "sending", "event-a"),
            ("done", "committed", "event-b"),
        ] {
            assert!(crate::room_hub::pending::request(conn, "room", "caller", key)?.is_none());
            let reply =
                crate::room_hub::pending::exchanged_request(conn, "room", "caller", key)?.unwrap();
            assert_eq!(
                serde_json::to_value(reply).unwrap(),
                json!({"roomId":"room","eventId":event,"state":state})
            );
        }
        Ok(())
    })
    .unwrap();
}

#[test]
fn accepted_before_hire_returns_exact_reply_without_registering() {
    use crate::hire_request::{HirePlacement, HireReply, RegisterHireRequest};
    let rig = Exchange::new();
    let a = rig.open("a.db");
    seed(&a, &format!("
        INSERT INTO hire_requests(request_key,params_json,placement,workspace_id,state,last_completed_step,
             agent_id,reply_json,created_at_ms,updated_at_ms)
        VALUES ('h','{{}}','workspace_head','workspace','started','f','agent',
             '{{\"state\":\"started\",\"agent_id\":\"agent\"}}',{NOW},{NOW});"));
    let b = rig.exchange(a);
    let reply = b
        .register_hire_with_configuration(
            "h",
            &json!({}),
            &HirePlacement::WorkspaceHead("workspace".into()),
            Err("unexpected"),
            NOW,
            None,
            None,
            None,
            None,
        )
        .unwrap();
    assert!(
        matches!(reply, RegisterHireRequest::AcceptedBefore(HireReply::Started { agent_id }) if agent_id == "agent")
    );
    assert_eq!(count(&b, "hire_requests"), 0);
}

#[test]
fn accepted_before_launch_refuses_a_second_task() {
    let rig = Exchange::new();
    let a = rig.open("a.db");
    seed(
        &a,
        &format!(
            "
        INSERT INTO manager_task(background_task_id,parent_session_id,launch_idempotency_key,
          session_id,task_state,status_snapshot,time_created,time_updated)
        VALUES ('task','parent','launch','session','running','running',{NOW},{NOW});"
        ),
    );
    let b = rig.exchange(a);
    let request = RecordTaskInput {
        parent_session_id: Some("parent".into()),
        ..Default::default()
    };
    assert_eq!(
        b.record_task_with_operator_launch(&request, None, "launch", NOW)
            .err()
            .unwrap()
            .0,
        CODE
    );
    assert_eq!(count(&b, "manager_task"), 0);
}

#[test]
fn accepted_before_sink_replays_sent_but_not_waiting() {
    use crate::wake_delivery::{CreateWakeFireInput, FlowSinkCommitTiming};
    use crate::wake_policy::{UrgencyAction, WakeSourceKind};
    let rig = Exchange::new();
    let a = rig.open("a.db");
    items(&a);
    let digest = "0".repeat(64);
    seed(
        &a,
        &format!(
            "
        INSERT INTO flow_sink_receipt(request_key,payload_digest,reply_json,created_at)
        VALUES ('seen','{digest}',json_object('fire_id','sent'),{NOW}),
               ('waiting','{digest}',json_object('fire_id','waiting'),{NOW});"
        ),
    );
    let b = rig.exchange(a);
    assert_eq!(
        b.flow_sink_receipt("seen", &digest).unwrap(),
        Some(json!({"fire_id":"sent"}))
    );
    assert_eq!(b.flow_sink_receipt("waiting", &digest).unwrap(), None);
    assert_eq!(count(&b, "inbox_item"), 0);
    seed(
        &b,
        "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms)
              VALUES('ag_test','TEST','test','assistant',1,1);",
    );
    let input = CreateWakeFireInput {
        agent_id: "ag_test".into(),
        source_kind: WakeSourceKind::Flow,
        origin_flow_id: Some("flow-x".into()),
        origin_flow_version: Some(1),
        claimed_kind: None,
        requested_action: Some(UrgencyAction::Piggyback),
        action_cap: Some(UrgencyAction::Piggyback),
        source_key: "flow:flow-x".into(),
        input_key: "flow-x:run-x:1".into(),
        episode_key: None,
        user_prose: String::new(),
        machine_value: json!({"title":"Title"}),
        delivery_directory: None,
        delivery_action: UrgencyAction::Piggyback,
        due_at: NOW,
        created_at: NOW,
    };
    let commit = |key, derive: fn() -> Result<_, _>| {
        b.commit_flow_digest_with_authority(
            "flow-x",
            1,
            None,
            key,
            &digest,
            &input,
            None,
            Some("lane/item"),
            NOW,
            derive,
            &mut FlowSinkCommitTiming::default(),
            crate::flow_install::test_basal_authority(
                Some("ag_test"),
                Some("0000000000000000000000000000000000000000000000000000000000000000"),
            ),
        )
        .unwrap()
    };
    assert_eq!(
        commit("seen", || panic!(
            "a carried receipt must not make a new reply"
        )),
        (json!({"fire_id":"sent"}), true)
    );
    let (fresh, replayed) = commit("waiting", || Ok(json!({"disposition":"stored"})));
    assert!(!replayed);
    assert!(fresh["fire_id"].is_string());
    assert_eq!(count(&b, "inbox_item"), 1);
}

#[test]
fn accepted_before_handoff_only_acknowledges_sent_items() {
    use crate::fed_handoff::{Family, Frame, PortableItem, Receive};
    use cortexkit_role_agent_inbox::post::Attention;
    let rig = Exchange::new();
    let a = rig.open("a.db");
    items(&a);
    seed(
        &a,
        "INSERT INTO fed_handoff_received(delivery_id) VALUES ('seen'),('waiting')",
    );
    let b = rig.exchange(a);
    b.with_conn(|conn| {
        assert!(handoff_replay(conn, "seen")?);
        assert!(!handoff_replay(conn, "waiting")?);
        Ok(())
    })
    .unwrap();
    let frame = Frame {
        v: 1,
        delivery_id: "seen".into(),
        agent_id: "head".into(),
        gen: 1,
        family: Family::Wake,
        sender: None,
        peer_messages: None,
        supervisor_ask: None,
        chat_message: None,
        item: PortableItem {
            kind: "worker_completion".into(),
            attention: Attention::Wake,
            title: None,
            text: "Finished".into(),
            created_at_ms: NOW,
        },
    };
    assert!(matches!(
        b.fed_receive(
            "box_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            &frame,
            NOW
        )
        .unwrap(),
        Receive::Ack
    ));
    assert_eq!(count(&b, "fed_handoff_received"), 0);
    assert_eq!(count(&b, "inbox_item"), 0);
}

#[test]
fn accepted_before_exchange_raises_notice_counters_above_both_stores() {
    use crate::user_notice::{UserNoticeContent, UserNoticeSender};
    let rig = Exchange::new();
    let a = rig.open("a.db");
    let b = rig.open("b.db");
    let send = |store: &AlfonsoCoreStore, now| {
        store
            .send_user_notice(
                &UserNoticeSender {
                    kind: "system",
                    id: "system",
                    subject_agent_id: None,
                },
                None,
                || {
                    Ok(UserNoticeContent {
                        words_json: None,
                        title: "notice".into(),
                        body: None,
                        attachments: None,
                        severity: "info".into(),
                        key: None,
                    })
                },
                || now,
            )
            .unwrap()
            .unwrap()
            .id
    };
    let above_clock = NOW / 1000 + 1_000;
    seed(
        &a,
        &format!("UPDATE user_notice_id_floor SET last_id={above_clock}"),
    );
    let a_id = send(&a, NOW - 1);
    let b_id = send(&b, NOW - 1);
    drop(a);
    assert!(!b
        .carry_before_place(Some(&rig.scratch.join("a.db")), NOW)
        .unwrap());
    assert!(send(&b, NOW) > a_id.max(b_id));
}

fn count(store: &AlfonsoCoreStore, table: &str) -> i64 {
    store
        .with_conn(|conn: &Connection| {
            conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                row.get(0)
            })
        })
        .unwrap()
}

#[test]
fn accepted_before_exact_reply_wins_and_expiry_uses_exchange_time() {
    let rig = Exchange::new();
    let a = rig.open("a.db");
    let b = rig.open("b.db");
    let exchange = NOW - RETENTION_MS;
    seed(
        &a,
        &format!("INSERT INTO accepted_before VALUES ('say','reply','true',1,{exchange});"),
    );
    seed(
        &b,
        &format!("INSERT INTO accepted_before VALUES ('say','reply',NULL,1,{exchange});"),
    );
    drop(a);
    assert!(!b
        .carry_before_place(Some(&rig.scratch.join("a.db")), NOW)
        .unwrap());
    assert_eq!(b.say_tool_reply("reply").unwrap().as_deref(), Some("true"));
    assert_eq!(b.prune_reply_receipts(NOW).unwrap(), 0);
    assert_eq!(b.prune_reply_receipts(NOW + 1).unwrap(), 1);
    assert!(b.say_tool_reply("reply").unwrap().is_none());
}
