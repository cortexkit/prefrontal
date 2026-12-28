use std::sync::atomic::{AtomicU64, Ordering};

use prefrontal_core::manager::store::{ManagerTaskStore, PrimarySessionEvidence};
use prefrontal_core::peer_messages::types::ListInboxInput;
use prefrontal_core::rooms::RoomIdentity;
use rusqlite::{params, Connection};

use super::*;
use crate::{dev_descriptor, PeerInboxRecipient};

static NEXT_DATABASE: AtomicU64 = AtomicU64::new(0);

fn migrated_connection() -> Connection {
    let connection = crate::baseline::test_connection();
    crate::test_agent_view::install(&connection).unwrap();
    crate::bus_peer::register_functions(&connection).unwrap();
    connection
        .pragma_update(None, "foreign_keys", "ON")
        .unwrap();
    connection
}

fn fresh_store() -> AlfonsoCoreStore {
    let serial = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let scratch = crate::ScratchDir::new("prefrontal-agent-registry");
    let path = scratch.path().join("store.sqlite");
    crate::open_migrated_for_tests(&dev_descriptor(
        &format!(
            "agent-registry-test-{}-{serial}-{nonce}",
            std::process::id()
        ),
        path.to_string_lossy().to_string(),
    ))
    .unwrap()
    .with_test_scratch(scratch)
}

fn insert_local_binding(store: &AlfonsoCoreStore) {
    store
            .with_conn(|connection| {
                connection.execute(
                    "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('machine-local','local','local')",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
}

fn residence() -> AgentResidence {
    AgentResidence {
        machine_id: "machine-local".to_owned(),
        harness: ResidenceHarness::OpenCode,
        address_json: r#"{"server":"server-1","session":"session-1","version":1}"#.to_owned(),
        epoch: 0,
        state: ResidenceState::Live,
    }
}

fn assistant(name: &str, now: i64) -> CreateAgentRow {
    CreateAgentRow {
        name: name.to_owned(),
        tag: " assistant ".to_owned(),
        role: AgentRole::Assistant,
        project_id: None,
        workspace_id: None,
        persona_ref: Some(" persona/default ".to_owned()),
        residence: residence(),
        created_at_ms: now,
    }
}

fn insert_role_shape(
    connection: &Connection,
    agent_id: &str,
    role: &str,
    project_id: Option<&str>,
    workspace_id: Option<&str>,
) -> rusqlite::Result<usize> {
    connection.execute(
            "INSERT INTO agent(agent_id,name,tag,role,project_id,workspace_id,created_at_ms,updated_at_ms) VALUES (?1,'Name','tag',?2,?3,?4,0,0)",
            params![agent_id, role, project_id, workspace_id],
        )
}

#[test]
fn live_head_partial_index_allows_only_one_live_head_per_project() {
    let connection = migrated_connection();
    assert!(insert_role_shape(&connection, "first", "head", Some("p"), None).is_ok());
    assert!(insert_role_shape(&connection, "second", "head", Some("p"), None).is_err());
    connection
        .execute(
            "UPDATE agent SET terminal_reason='deleted',terminal_at_ms=1 WHERE agent_id='first'",
            [],
        )
        .unwrap();
    assert!(insert_role_shape(&connection, "replacement", "head", Some("p"), None).is_ok());
}

#[test]
fn machine_binding_shape_check_covers_local_and_remote_directions() {
    let connection = migrated_connection();
    assert!(connection
            .execute(
                "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('local','local','local')",
                [],
            )
            .is_ok());
    assert!(connection
            .execute(
                "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('other-local','local','local')",
                [],
            )
            .is_err());

    for pairing_state in ["never_paired", "paired", "revoked", "remote_not_activated"] {
        let connection = migrated_connection();
        assert!(connection
                .execute(
                    "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('bad','local',?1)",
                    params![pairing_state],
                )
                .is_err());
    }

    for statement in [
            "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state,callo_peer_id) VALUES ('bad','local','local','peer')",
            "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state,binding_version) VALUES ('bad','local','local',0)",
            "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state,transport_binding_digest) VALUES ('bad','local','local','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa')",
            "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state,source_locator) VALUES ('bad','local','local','source')",
            "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state,observed_at_ms) VALUES ('bad','local','local',0)",
        ] {
            let connection = migrated_connection();
            assert!(connection.execute(statement, []).is_err(), "accepted {statement}");
        }

    for pairing_state in ["never_paired", "paired", "revoked", "remote_not_activated"] {
        let connection = migrated_connection();
        assert!(connection
                .execute(
                    "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('remote','remote',?1)",
                    params![pairing_state],
                )
                .is_ok());
    }
    let connection = migrated_connection();
    assert!(connection
            .execute(
                "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('bad-remote','remote','local')",
                [],
            )
            .is_err());
    assert!(connection
            .execute(
                "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state,transport_binding_digest) VALUES ('bad-digest','remote','paired',?1)",
                params!["A".repeat(64)],
            )
            .is_err());
}

fn insert_delivery(
    connection: &Connection,
    delivery_id: &str,
    state: &str,
    disposition: Option<&str>,
    order: Option<i64>,
) -> rusqlite::Result<usize> {
    connection.execute(
        "INSERT INTO agent_delivery(
                agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,urgency,
                state,accepted_disposition,committed_order,queued_at_ms,expires_at_ms
             ) VALUES (
                'agent',?1,?2,x'00','normal',?3,?4,?5,
                CASE WHEN ?3='accepted_queued' THEN 1 ELSE NULL END,
                CASE WHEN ?3='accepted_queued' THEN 2 ELSE NULL END
             )",
        params![delivery_id, "a".repeat(64), state, disposition, order],
    )
}

#[test]
fn deliver_to_a_dormant_agent_queues_instead_of_panicking() {
    // An agent can be live before it has a residence. Deliver must queue durably for them: a
    // panic would end the reply task, and callers would see only a timeout.
    let serial = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let scratch = crate::ScratchDir::new("prefrontal-agent-registry-dormant");
    let path = scratch.path().join("store.sqlite");
    let store = crate::open_migrated_for_tests(&dev_descriptor(
        &format!(
            "agent-registry-dormant-{}-{serial}-{nonce}",
            std::process::id()
        ),
        path.to_string_lossy().into_owned(),
    ))
    .unwrap()
    .with_test_scratch(scratch);
    insert_local_binding(&store);
    {
        let connection = Connection::open(&path).unwrap();
        insert_role_shape(&connection, "agent_dormant", "head", Some("pj-x"), None).unwrap();
    }
    let outcome = store
        .queue_agent_delivery(
            "agent_dormant",
            Some("delivery-dormant-1"),
            &"ab".repeat(32),
            b"{}",
            "low",
            None,
            None,
            None,
            false,
        )
        .unwrap();
    assert!(
        matches!(outcome, BeginDelivery::Queued { .. }),
        "dormant agent must queue, got {outcome:?}"
    );
}

fn registry_peer_fixture() -> (AlfonsoCoreStore, AgentRow, AgentRow) {
    let store = fresh_store();
    insert_local_binding(&store);
    let sender = store.create_agent_row(&assistant("MC", 1)).unwrap();
    let mut recipient_input = assistant("WILLOW", 2);
    recipient_input.residence.address_json =
        r#"{"server":"server-1","session":"session-engram","version":1}"#.to_owned();
    let recipient = store.create_agent_row(&recipient_input).unwrap();
    (store, sender, recipient)
}
#[test]
fn attest_registry_peer_snapshot_is_atomic_and_replay_cannot_replace_it() {
    use prefrontal_core::attestation::{AnswerChannel, VerifiedWords};
    let (store, sender, recipient) = registry_peer_fixture();
    let words = vec![
        VerifiedWords::Ask {
            clarification_count: None,
            ask_id: "ask-original".into(),
            question: "Deploy the narrow change?".into(),
            options: vec![],
            form_answers: None,
            answer: "Only the narrow change.".into(),
            answered_at: 123,
            channel: Some(AnswerChannel::Phone),
        },
        VerifiedWords::UserMessage {
            message_id: "app-original".into(),
            part_index: 1,
            text: "Do not broaden it.".into(),
        },
    ];
    let accept = |words: &[VerifiedWords]| {
        store.accept_peer_delivery_with_attestation(
            &recipient.agent_id,
            Some("pm_attested"),
            &"ab".repeat(32),
            &peer_delivery_body(),
            "normal",
            None,
            Some(&sender.agent_id),
            Some("attest-stable"),
            false,
            Some("session-engram"),
            words,
        )
    };
    assert!(matches!(
        accept(&words).unwrap(),
        BeginDelivery::Queued { .. }
    ));
    assert_eq!(store.peer_verified_words("pm_attested").unwrap(), words);
    accept(&words).unwrap();
    let mut changed = words.clone();
    changed[0] = VerifiedWords::UserMessage {
        message_id: "forged".into(),
        part_index: 0,
        text: "Broaden it.".into(),
    };
    assert!(accept(&changed).is_err());
    assert_eq!(store.peer_verified_words("pm_attested").unwrap(), words);
    let inbox = store
        .list_inbox_for_recipient(
            &ListInboxInput {
                to_session_id: "session-engram".into(),
                to_directory: String::new(),
                limit: None,
                offset: None,
            },
            "recipient-project",
            &PeerInboxRecipient {
                agent_id: recipient.agent_id,
                name: recipient.name,
            },
        )
        .unwrap();
    assert_eq!(inbox.messages.len(), 1);
    assert_eq!(inbox.messages[0].body, "durable registry message");
}

/// A freshly adopted runner head has left no session evidence, yet a peer
/// message to it is filed under its own project and folder (from its
/// registration and runner binding), so its inbox never shows the message as
/// "under another scope".
#[test]
fn peer_message_to_an_adopted_runner_head_without_evidence_is_filed_in_its_project() {
    let root = if cfg!(windows) {
        r"C:\tmp\adopted-head"
    } else {
        "/tmp/adopted-head"
    };
    let store = fresh_store();
    insert_local_binding(&store);
    let sender = store.create_agent_row(&assistant("MC", 1)).unwrap();
    let mut head = assistant("Adopted", 2);
    head.role = AgentRole::Head;
    head.project_id = Some("pj-adopted".to_owned());
    head.residence.address_json =
        r#"{"server":"server-1","session":"session-adopted","version":1}"#.to_owned();
    let recipient = store.create_agent_row(&head).unwrap();
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,host_started_at_ms,adopted_at_ms,created_at_ms,updated_at_ms)
                 VALUES (?1,'runner','opencode','session-adopted',?2,'{}','{}','plan',1,1,1,1)",
                params![recipient.agent_id, root],
            )
        })
        .unwrap();
    store
        .queue_agent_delivery(
            &recipient.agent_id,
            Some("pm_adopted"),
            &"ab".repeat(32),
            &peer_delivery_body(),
            "normal",
            None,
            Some(&sender.agent_id),
            None,
            false,
        )
        .unwrap();
    let (project, origin): (Option<String>, Option<String>) = store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT recipient_project_id, recipient_origin_dir FROM peer_messages WHERE id='pm_adopted'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
        })
        .unwrap();
    assert_eq!(project.as_deref(), Some("pj-adopted"));
    assert_eq!(origin.as_deref(), Some(root));
    let inbox = store
        .list_inbox_for_recipient(
            &ListInboxInput {
                to_session_id: "session-adopted".into(),
                to_directory: String::new(),
                limit: None,
                offset: None,
            },
            "pj-adopted",
            &PeerInboxRecipient {
                agent_id: recipient.agent_id,
                name: recipient.name,
            },
        )
        .unwrap();
    assert_eq!(inbox.messages.len(), 1);
    assert_eq!(inbox.other_scope_count, 0, "{:?}", inbox.other_scopes);
}

fn peer_delivery_body() -> Vec<u8> {
    br#"{"content":"durable registry message","from_agent":"MC","kind":"peer_message"}"#.to_vec()
}

fn bounce_probe_queued_peer() -> (AlfonsoCoreStore, AgentRow, String) {
    let (store, sender, recipient) = registry_peer_fixture();
    let identity = crate::ProjectIdentitySnapshot::new(
        "/tmp/r105-peer".to_owned(),
        "pj-r105-peer".to_owned(),
        false,
        None,
    )
    .unwrap();
    store
        .upsert_primary_session_evidence_with_project_identity(
            "session-engram",
            "/tmp/r105-peer",
            &identity,
            crate::now_ms(),
        )
        .unwrap();
    let id = "pm_r105_terminal_peer".to_owned();
    store
        .queue_agent_delivery(
            &recipient.agent_id,
            Some(&id),
            &"ab".repeat(32),
            &peer_delivery_body(),
            "normal",
            None,
            Some(&sender.agent_id),
            None,
            false,
        )
        .unwrap();
    (store, recipient, id)
}

fn bounce_probe_project_claim(store: &AlfonsoCoreStore, _now: i64) -> Vec<String> {
    store.with_conn(|c| {
            let mut q=c.prepare("SELECT id FROM peer_messages WHERE recipient_project_id='pj-r105-peer' AND delivered_at IS NULL AND read_at IS NULL AND discarded_at IS NULL")?;
            let rows=q.query_map([],|r|r.get(0))?.collect();
            rows
        }).unwrap()
}

#[test]
fn accepted_delivery_closes_the_mirrored_peer_inbox_row() {
    let (store, recipient, id) = bounce_probe_queued_peer();
    store
        .accept_agent_delivery(&recipient.agent_id, &id)
        .unwrap();
    assert!(bounce_probe_project_claim(&store, crate::now_ms()).is_empty());
}

#[test]
fn expired_delivery_bounce_closes_the_mirrored_peer_inbox_row() {
    let (store, recipient, id) = bounce_probe_queued_peer();
    let expiry = store
        .get_agent_delivery(&recipient.agent_id, &id)
        .unwrap()
        .unwrap()
        .expires_at_ms
        .unwrap();
    let bounces = store.expire_agent_deliveries(expiry).unwrap();
    assert_eq!(
        bounces.len(),
        1,
        "expiry must execute and notify the sender"
    );
    let presented: (i64, String) = store
        .with_conn(|c| {
            c.query_row(
                "SELECT count(*), COALESCE(max(i.state),'')
                 FROM inbox_peer_message m JOIN inbox_item i USING(item_id)
                 JOIN agent_delivery d ON d.sender_agent_id=m.recipient_agent_id
                 WHERE d.agent_id=?1 AND d.delivery_id=?2 AND m.message_id=?3",
                params![recipient.agent_id, id, bounces[0]],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
        })
        .unwrap();
    assert_eq!(presented, (1, "pending".to_owned()));
    let delivery = store
        .get_agent_delivery(&recipient.agent_id, &id)
        .unwrap()
        .unwrap();
    assert_eq!(
        delivery.failure_reason.as_deref(),
        Some("delivery_ttl_expired")
    );
    assert!(delivery.bounced_at_ms.is_some());
    assert!(!store
        .list_recoverable_agent_deliveries()
        .unwrap()
        .iter()
        .any(|row| row.delivery_id == id));
    let claimed = bounce_probe_project_claim(&store, expiry + 1);
    eprintln!("R105: registry bounced; peer delivery consumer claimed {claimed:?}");
    assert!(
        claimed.is_empty(),
        "expired envelope is still admitted to peer dispatch: {claimed:?}"
    );
}

#[test]
fn peer_repair_admits_a_bounce_that_could_not_fit_without_resurrecting_an_expired_one() {
    use crate::inbox::{PeerRepair, INBOX_PENDING_LIMIT};

    let (store, recipient, first) = bounce_probe_queued_peer();
    let first = store
        .get_agent_delivery(&recipient.agent_id, &first)
        .unwrap()
        .unwrap();
    let sender = first.sender_agent_id.as_deref().unwrap();
    let expiry = first.expires_at_ms.unwrap();
    store.with_conn(|c| c.execute(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<?2)
         INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,
             family,source_json,idempotency_key,notice_json,attention,deliver_after_ms,state,created_at_ms)
         SELECT 'preexisting-'||i,'external-peer','peer','head',?1,
             'peer_message','{}','preexisting-'||i,'{}','wake',0,'pending',0 FROM n",
        params![sender, INBOX_PENDING_LIMIT],
    ).map(|_| ())).unwrap();
    let second = "pm_also_expired";
    store
        .queue_agent_delivery(
            &recipient.agent_id,
            Some(second),
            &"cd".repeat(32),
            &peer_delivery_body(),
            "normal",
            None,
            Some(sender),
            None,
            false,
        )
        .unwrap();
    let expiry = store
        .get_agent_delivery(&recipient.agent_id, second)
        .unwrap()
        .unwrap()
        .expires_at_ms
        .unwrap()
        .max(expiry);
    let bounces = store.expire_agent_deliveries(expiry).unwrap();
    assert_eq!(bounces.len(), 2);
    for delivery in [first.delivery_id.as_str(), second] {
        assert!(store
            .get_agent_delivery(&recipient.agent_id, delivery)
            .unwrap()
            .unwrap()
            .bounced_at_ms
            .is_some());
    }
    assert_eq!(store.unfiled_peer_deliveries(expiry).unwrap().len(), 2);
    assert_eq!(
        store
            .repair_peer_delivery(sender, &bounces[0], expiry)
            .unwrap(),
        PeerRepair::Refused
    );
    store
        .with_conn(|c| {
            c.execute("DELETE FROM inbox_item WHERE item_id='preexisting-1'", [])
                .map(|_| ())
        })
        .unwrap();
    assert_eq!(
        store
            .repair_peer_delivery(sender, &bounces[0], expiry + 1)
            .unwrap(),
        PeerRepair::Admitted
    );
    assert_eq!(
        store
            .repair_peer_delivery(sender, &bounces[0], expiry + 1)
            .unwrap(),
        PeerRepair::Skipped
    );

    let due = store
        .get_agent_delivery(sender, &bounces[1])
        .unwrap()
        .unwrap()
        .expires_at_ms
        .unwrap();
    assert!(store.unfiled_peer_deliveries(due).unwrap().is_empty());
    assert_eq!(
        store
            .repair_peer_delivery(sender, &bounces[1], due)
            .unwrap(),
        PeerRepair::Skipped
    );
    store.expire_agent_deliveries(due).unwrap();
    assert!(store
        .get_agent_delivery(sender, &bounces[1])
        .unwrap()
        .unwrap()
        .bounced_at_ms
        .is_some());
}

#[test]
fn peer_repair_only_selects_a_missing_eligible_item_including_under_sleep() {
    use crate::inbox::{DndLayerKey, PeerRepair};

    let (store, awake, pending) = bounce_probe_queued_peer();
    let sleeper = store
        .get_agent_delivery(&awake.agent_id, &pending)
        .unwrap()
        .unwrap()
        .sender_agent_id
        .unwrap();
    let now = crate::now_ms();
    let queue = |agent: &str, id: &str| {
        store
            .queue_agent_delivery(
                agent,
                Some(id),
                &"cd".repeat(32),
                &peer_delivery_body(),
                "normal",
                None,
                Some(&sleeper),
                None,
                false,
            )
            .unwrap();
    };
    for id in ["pm_landed", "pm_quarantined", "pm_restored", "pm_overdue"] {
        queue(&awake.agent_id, id);
    }
    queue(&sleeper, "pm_sleeping");
    store
        .with_conn(|c| {
            c.execute_batch(
                "UPDATE inbox_item SET state='landed',terminal_at_ms=1 WHERE item_id IN
             (SELECT item_id FROM inbox_peer_message WHERE message_id='pm_landed');
         UPDATE peer_messages SET last_error='computer_replaced' WHERE id='pm_restored';
         DELETE FROM inbox_receipt WHERE item_id IN (SELECT item_id FROM inbox_peer_message
             WHERE message_id IN ('pm_quarantined','pm_restored','pm_overdue','pm_sleeping'));
         DELETE FROM inbox_item WHERE item_id IN (SELECT item_id FROM inbox_peer_message
             WHERE message_id IN ('pm_quarantined','pm_restored','pm_overdue','pm_sleeping'));",
            )
        })
        .unwrap();
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE agent_delivery SET queued_at_ms=?1, expires_at_ms=?2
           WHERE delivery_id IN ('pm_overdue','pm_sleeping')",
                params![now - 3_000, now - 1_000],
            )
            .map(|_| ())
        })
        .unwrap();
    store
        .bus_quarantine_peer(
            &crate::bus_peer::message_id(&awake.agent_id, "pm_quarantined"),
            &awake.agent_id,
            None,
            "digest_mismatch",
            "",
            "",
            now,
        )
        .unwrap();
    store
        .inbox_dnd_set(
            &DndLayerKey::MoveHold(sleeper.clone()),
            now + 60_000,
            now - 2_000,
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        store.unfiled_peer_deliveries(now).unwrap(),
        [(sleeper.clone(), "pm_sleeping".to_owned(), now - 3_000)]
    );
    assert_eq!(
        store
            .repair_peer_delivery(&sleeper, "pm_sleeping", now)
            .unwrap(),
        PeerRepair::Admitted
    );
    assert!(store.unfiled_peer_deliveries(now).unwrap().is_empty());
}

fn expiry_receipt(store: &AlfonsoCoreStore, recipient: &str, message_id: &str, state: &str) {
    store.with_conn(|c| c.execute(
            "INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,
                family,source_json,idempotency_key,notice_json,attention,deliver_after_ms,state,created_at_ms)
             VALUES(?1,'core','peer_message','head',?2,'peer_message',
                json_object('recipient_agent_id',?2,'message_ids',json_array(?3)),?1,'{}','wake',0,?4,0)",
            params![format!("receipt-{message_id}"),recipient,message_id,state],
        ).map(|_| ())).unwrap();
}

#[test]
fn expiry_receipt_recheck_is_bounded_by_message_membership_not_inbox_history() {
    let (store, recipient, id) = bounce_probe_queued_peer();
    let expiry = store
        .get_agent_delivery(&recipient.agent_id, &id)
        .unwrap()
        .unwrap()
        .expires_at_ms
        .unwrap();
    store.with_conn(|c| c.execute(
            "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<4096)
             INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,
                family,source_json,idempotency_key,notice_json,attention,deliver_after_ms,state,created_at_ms)
             SELECT 'old-peer-'||x,'core','peer_message','head',?1,'peer_message',
                json_object('recipient_agent_id',?1,'message_ids',json_array('old-message-'||x)),
                'old-peer-'||x,'{}','wake',0,'landed',0 FROM n",
            params![recipient.agent_id],
        ).map(|_| ())).unwrap();
    let prepared = store.prepare_delivery_expiries(expiry).unwrap();
    assert_eq!(prepared.len(), 1);
    store
        .with_conn(|c| {
            let mut statement = c.prepare(&format!(
                "{EXPIRED_DELIVERIES_SQL} AND delivery.agent_id=?2 AND delivery.delivery_id=?3"
            ))?;
            let rows = statement
                .query_map(params![expiry, recipient.agent_id, id], |_| Ok(()))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(rows.len(), 1);
            let steps = statement.get_status(rusqlite::StatementStatus::VmStep);
            assert!(
                steps < 500,
                "expiry recheck scanned receipt history: {steps} VM steps"
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store
            .commit_delivery_expiries(&prepared, expiry)
            .unwrap()
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn expiry_preparation_does_not_wait_for_the_writer() {
    let (store, recipient, id) = bounce_probe_queued_peer();
    let store = std::sync::Arc::new(store);
    let expiry = store
        .get_agent_delivery(&recipient.agent_id, &id)
        .unwrap()
        .unwrap()
        .expires_at_ms
        .unwrap();
    let held = store.hold_writer_for_test("expiry-preparation-reader-contract");
    std::thread::scope(|scope| {
        let (sent, received) = std::sync::mpsc::channel();
        let store = &store;
        scope.spawn(move || {
            let _ = sent.send(store.prepare_delivery_expiries(expiry));
        });
        let prepared = received.recv_timeout(std::time::Duration::from_secs(2));
        drop(held);
        let prepared = prepared
            .expect("expiry preparation waited for the held writer")
            .unwrap();
        assert_eq!(prepared.len(), 1);
        assert!(prepared[0].bounce.is_some());
    });
}

#[test]
fn expiry_rechecks_inbox_landings_and_delivery_acceptance_after_preparation() {
    for state in ["in_flight", "unconfirmed", "landed", "pending", "retired"] {
        let (store, recipient, id) = bounce_probe_queued_peer();
        let expiry = store
            .get_agent_delivery(&recipient.agent_id, &id)
            .unwrap()
            .unwrap()
            .expires_at_ms
            .unwrap();
        let prepared = store.prepare_delivery_expiries(expiry).unwrap();
        assert_eq!(prepared.len(), 1);
        expiry_receipt(&store, &recipient.agent_id, &id, state);
        let bounces = store
            .commit_delivery_expiries(&prepared, expiry)
            .unwrap()
            .unwrap();
        assert_eq!(
            bounces.len(),
            usize::from(matches!(state, "pending" | "retired")),
            "state={state}"
        );
        assert_eq!(
            store
                .get_agent_delivery(&recipient.agent_id, &id)
                .unwrap()
                .unwrap()
                .bounced_at_ms
                .is_some(),
            matches!(state, "pending" | "retired"),
            "state={state}"
        );
    }
    let (store, recipient, id) = bounce_probe_queued_peer();
    let expiry = store
        .get_agent_delivery(&recipient.agent_id, &id)
        .unwrap()
        .unwrap()
        .expires_at_ms
        .unwrap();
    let prepared = store.prepare_delivery_expiries(expiry).unwrap();
    store
        .accept_agent_delivery(&recipient.agent_id, &id)
        .unwrap();
    assert!(store
        .commit_delivery_expiries(&prepared, expiry)
        .unwrap()
        .unwrap()
        .is_empty());
    assert!(store
        .get_agent_delivery(&recipient.agent_id, &id)
        .unwrap()
        .unwrap()
        .bounced_at_ms
        .is_none());
}

#[test]
fn expiry_reprepares_changed_bounces_and_rolls_back_the_entire_batch() {
    let (store, recipient, id) = bounce_probe_queued_peer();
    let expiry = store
        .get_agent_delivery(&recipient.agent_id, &id)
        .unwrap()
        .unwrap()
        .expires_at_ms
        .unwrap();
    let second = format!("{id}-second");
    store.with_conn(|c| c.execute(
            "INSERT INTO agent_delivery(agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,
                urgency,state,accepted_disposition,committed_order,sender_agent_id,queued_at_ms,expires_at_ms,attempts)
             SELECT agent_id,?3,canonical_request_hash,canonical_body_bytes,urgency,state,accepted_disposition,
                committed_order+1,sender_agent_id,queued_at_ms,expires_at_ms,attempts
             FROM agent_delivery WHERE agent_id=?1 AND delivery_id=?2",
            params![recipient.agent_id,id,second],
        ).map(|_| ())).unwrap();
    let prepared = store.prepare_delivery_expiries(expiry).unwrap();
    assert_eq!(prepared.len(), 2);
    store
        .with_conn(|c| {
            c.execute(
            "UPDATE agent_delivery SET attempts=attempts+1 WHERE agent_id=?1 AND delivery_id=?2",
            params![recipient.agent_id,second],
        ).map(|_| ())
        })
        .unwrap();
    assert!(store
        .commit_delivery_expiries(&prepared, expiry)
        .unwrap()
        .is_none());
    assert!(store
        .get_agent_delivery(&recipient.agent_id, &id)
        .unwrap()
        .unwrap()
        .bounced_at_ms
        .is_none());
    let prepared = store.prepare_delivery_expiries(expiry).unwrap();
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE agent SET name='Renamed recipient' WHERE agent_id=?1",
                params![recipient.agent_id],
            )
            .map(|_| ())
        })
        .unwrap();
    assert!(store
        .commit_delivery_expiries(&prepared, expiry)
        .unwrap()
        .is_none());
    let bounces = store.expire_agent_deliveries(expiry).unwrap();
    assert_eq!(bounces.len(), 2);
    let sender = prepared[0].bounce.as_ref().unwrap().sender_agent_id.clone();
    for id in bounces {
        let bounce = store.get_agent_delivery(&sender, &id).unwrap().unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bounce.canonical_body_bytes).unwrap();
        assert!(body["content"]
            .as_str()
            .unwrap()
            .contains("Renamed recipient"));
    }
    assert!(store.expire_agent_deliveries(expiry).unwrap().is_empty());
}

/// The recovery pass lists candidates without their bodies and reads a body
/// only for the delivery it is about to inject; a row that settled since it
/// was listed has no body to give.
#[test]
fn recovery_candidates_carry_no_body_and_the_body_loads_only_while_queued() {
    let (store, sender, recipient) = registry_peer_fixture();
    let id = "pm_r182_candidate";
    store
        .queue_agent_delivery(
            &recipient.agent_id,
            Some(id),
            &"cd".repeat(32),
            &peer_delivery_body(),
            "normal",
            None,
            Some(&sender.agent_id),
            None,
            false,
        )
        .unwrap();
    let candidates = store.list_recoverable_agent_deliveries().unwrap();
    assert_eq!(
        candidates,
        vec![AgentDeliveryCandidate {
            agent_id: recipient.agent_id.clone(),
            delivery_id: id.to_owned(),
            urgency: "normal".to_owned(),
        }]
    );
    assert_eq!(
        store
            .load_queued_agent_delivery_body(&recipient.agent_id, id)
            .unwrap()
            .as_deref(),
        Some(peer_delivery_body().as_slice())
    );
    store
        .accept_agent_delivery(&recipient.agent_id, id)
        .unwrap();
    assert_eq!(
        store
            .load_queued_agent_delivery_body(&recipient.agent_id, id)
            .unwrap(),
        None,
        "a settled delivery has no body to inject"
    );
}

#[test]
fn registry_path_peer_send_creates_inbox_row_in_acceptance_transaction() {
    let (store, sender, recipient) = registry_peer_fixture();
    let delivery_id = "pm_registry_inbox_acceptance";
    let outcome = store
        .queue_agent_delivery(
            &recipient.agent_id,
            Some(delivery_id),
            &"ab".repeat(32),
            &peer_delivery_body(),
            "normal",
            None,
            Some(&sender.agent_id),
            None,
            false,
        )
        .unwrap();
    assert!(matches!(outcome, BeginDelivery::Queued { .. }));

    let inbox = store
        .list_inbox_for_recipient(
            &ListInboxInput {
                to_session_id: "session-engram".to_owned(),
                to_directory: String::new(),
                limit: None,
                offset: None,
            },
            "recipient-project",
            &PeerInboxRecipient {
                agent_id: recipient.agent_id.clone(),
                name: recipient.name.clone(),
            },
        )
        .unwrap();
    assert_eq!(inbox.messages.len(), 1);
    let message = &inbox.messages[0];
    assert_eq!(message.id, delivery_id);
    assert_eq!(message.from_name, "MC");
    assert_eq!(message.from_session_id, "session-1");
    assert_eq!(message.to_name, "WILLOW");
    assert_eq!(message.to_session_id, "session-engram");
    assert_eq!(message.body, "durable registry message");
    assert_eq!(message.delivered_at, None);
    store
            .with_conn(|connection| {
                let stamps = connection.query_row(
                    "SELECT sender_agent_id,recipient_agent_id,to_directory FROM peer_messages WHERE id=?1",
                    params![delivery_id],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, Option<String>>(2)?,
                        ))
                    },
                )?;
                assert_eq!(stamps.0, sender.agent_id);
                assert_eq!(stamps.1, recipient.agent_id);
                assert_eq!(stamps.2, None, "an absent project residence stays NULL");
                Ok(())
            })
            .unwrap();

    store
        .accept_agent_delivery(&recipient.agent_id, delivery_id)
        .unwrap();
    let delivered = store
        .list_inbox_for_recipient(
            &ListInboxInput {
                to_session_id: "session-engram".to_owned(),
                to_directory: String::new(),
                limit: None,
                offset: None,
            },
            "recipient-project",
            &PeerInboxRecipient {
                agent_id: recipient.agent_id,
                name: recipient.name,
            },
        )
        .unwrap();
    assert!(delivered.messages[0].delivered_at.is_some());
}

/// A peer send to an agent that is mid-move (residence Migrating) is
/// accepted, not refused: the inbox row addresses the agent and delivery
/// resolves the residence at claim time, so the message waits and is
/// delivered once the residence is Live again.
#[test]
fn peer_send_to_a_migrating_agent_queues_and_delivers_once_live_again() {
    let (store, sender, recipient) = registry_peer_fixture();
    store
        .with_board_write_for_test(|connection| {
            connection.execute(
                "UPDATE agent SET residence_state='migrating' WHERE agent_id=?1",
                params![recipient.agent_id],
            )
        })
        .unwrap();
    let delivery_id = "pm_migrating_recipient";
    let outcome = store
        .queue_agent_delivery(
            &recipient.agent_id,
            Some(delivery_id),
            &"ab".repeat(32),
            &peer_delivery_body(),
            "normal",
            None,
            Some(&sender.agent_id),
            None,
            false,
        )
        .unwrap();
    assert!(
        matches!(outcome, BeginDelivery::Queued { .. }),
        "a peer send to a moving agent is accepted, not refused: {outcome:?}"
    );
    // The move completes: the message that waited delivers now.
    store
        .with_board_write_for_test(|connection| {
            connection.execute(
                "UPDATE agent SET residence_state='live' WHERE agent_id=?1",
                params![recipient.agent_id],
            )
        })
        .unwrap();
    store
        .accept_agent_delivery(&recipient.agent_id, delivery_id)
        .unwrap();
    let delivered: Option<i64> = store
        .with_conn(|connection| {
            connection.query_row(
                "SELECT delivered_at FROM peer_messages WHERE id=?1",
                params![delivery_id],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert!(
        delivered.is_some(),
        "the queued message delivers once the residence is Live again"
    );
    // The sender side accepts a mid-move sender too: the stamp names its
    // session through the shared display extractor instead of refusing it
    // as unstamped, and delivery still resolves at claim time.
    store
        .with_board_write_for_test(|connection| {
            connection.execute(
                "UPDATE agent SET residence_state='migrating' WHERE agent_id=?1",
                params![sender.agent_id],
            )
        })
        .unwrap();
    let sender_outcome = store
        .queue_agent_delivery(
            &recipient.agent_id,
            Some("pm_migrating_sender"),
            &"cd".repeat(32),
            &peer_delivery_body(),
            "normal",
            None,
            Some(&sender.agent_id),
            None,
            false,
        )
        .unwrap();
    assert!(
        matches!(sender_outcome, BeginDelivery::Queued { .. }),
        "a send from a moving agent is accepted, not refused: {sender_outcome:?}"
    );
}

#[test]
fn registry_peer_one_way_body_persists_and_compares_inbox_envelope() {
    use prefrontal_core::peer_messages::store::PeerMessageStore;
    let (store, _sender, recipient) = registry_peer_fixture();
    let body = br#"{"content":"warning","from_agent":"SENTINEL","from_session_id":"health-sentinel-mc","from_harness":"magic-context","kind":"peer_message","one_way":true}"#;
    let send = || {
        store.queue_agent_delivery(
            &recipient.agent_id,
            Some("pm_one_way_registry"),
            &"cd".repeat(32),
            body,
            "normal",
            None,
            None,
            None,
            false,
        )
    };
    send().unwrap();
    assert!(
        store
            .get_message("pm_one_way_registry")
            .unwrap()
            .unwrap()
            .one_way
    );
    send().unwrap();
    store
        .with_conn(|connection| {
            connection.execute(
                "UPDATE peer_messages SET one_way=0 WHERE id='pm_one_way_registry'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(
        send().is_err(),
        "same-envelope replay must compare the stored one-way flag"
    );
}

#[test]
fn same_registry_delivery_id_twice_creates_one_inbox_row() {
    let (store, sender, recipient) = registry_peer_fixture();
    for _ in 0..2 {
        store
            .queue_agent_delivery(
                &recipient.agent_id,
                Some("pm_registry_replay"),
                &"cd".repeat(32),
                &peer_delivery_body(),
                "normal",
                None,
                Some(&sender.agent_id),
                None,
                false,
            )
            .unwrap();
    }
    store
        .with_conn(|connection| {
            let count: i64 = connection.query_row(
                "SELECT COUNT(*) FROM peer_messages WHERE id='pm_registry_replay'",
                [],
                |row| row.get(0),
            )?;
            assert_eq!(count, 1);
            Ok(())
        })
        .unwrap();
}

#[test]
fn non_peer_registry_delivery_creates_no_inbox_row() {
    let (store, sender, recipient) = registry_peer_fixture();
    store
        .queue_agent_delivery(
            &recipient.agent_id,
            Some("notice_registry_delivery"),
            &"ef".repeat(32),
            br#"{"kind":"wake_digest","content":"not a peer message"}"#,
            "normal",
            None,
            Some(&sender.agent_id),
            None,
            false,
        )
        .unwrap();
    store
        .with_conn(|connection| {
            let count: i64 = connection.query_row(
                "SELECT COUNT(*) FROM peer_messages WHERE id='notice_registry_delivery'",
                [],
                |row| row.get(0),
            )?;
            assert_eq!(count, 0);
            Ok(())
        })
        .unwrap();
}

#[test]
fn recoverable_delivery_index_preserves_set_and_order() {
    let connection = migrated_connection();
    insert_role_shape(&connection, "agent-a", "assistant", None, None).unwrap();
    insert_role_shape(&connection, "agent-b", "assistant", None, None).unwrap();

    let insert = |agent_id: &str,
                  delivery_id: &str,
                  state: &str,
                  order: Option<i64>,
                  attempts: i64,
                  bounced_at_ms: Option<i64>,
                  failure_reason: Option<&str>| {
        connection
            .execute(
                "INSERT INTO agent_delivery(
                    agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,urgency,
                    state,accepted_disposition,committed_order,queued_at_ms,expires_at_ms,
                    attempts,bounced_at_ms,failure_reason
                 ) VALUES (?1,?2,?3,x'00','normal',?4,?5,?6,
                    CASE WHEN ?4='accepted_queued' THEN 1 ELSE NULL END,
                    CASE WHEN ?4='accepted_queued' THEN 2 ELSE NULL END,
                    ?7,?8,?9)",
                params![
                    agent_id,
                    delivery_id,
                    "a".repeat(64),
                    state,
                    match state {
                        "accepted_delivered" => Some("delivered"),
                        "accepted_queued" => Some("queued"),
                        _ => None,
                    },
                    order,
                    attempts,
                    bounced_at_ms,
                    failure_reason,
                ],
            )
            .unwrap();
    };

    insert(
        "agent-a",
        "a-order-2",
        "accepted_queued",
        Some(2),
        0,
        None,
        None,
    );
    insert(
        "agent-a",
        "a-order-1",
        "accepted_queued",
        Some(1),
        4,
        None,
        None,
    );
    insert("agent-a", "a-prepared", "prepared", None, 0, None, None);
    insert(
        "agent-a",
        "a-delivered",
        "accepted_delivered",
        Some(0),
        0,
        None,
        None,
    );
    insert(
        "agent-a",
        "a-bounced",
        "accepted_queued",
        Some(3),
        0,
        Some(10),
        Some("delivery_ttl_expired"),
    );
    insert(
        "agent-a",
        "a-exhausted",
        "accepted_queued",
        Some(4),
        DELIVERY_FAILURE_CAP,
        None,
        None,
    );
    insert(
        "agent-b",
        "b-order-1",
        "accepted_queued",
        Some(1),
        0,
        None,
        None,
    );
    insert("agent-b", "b-prepared", "prepared", None, 0, None, None);

    // Capture the oracle through the old table-scan path before checking the
    // same production query with the recovery index available.
    let pre_index_sql = LIST_RECOVERABLE_AGENT_DELIVERIES_SQL
        .replace("FROM agent_delivery", "FROM agent_delivery NOT INDEXED");
    let expected = connection
        .prepare(&pre_index_sql)
        .unwrap()
        .query_map(params![DELIVERY_FAILURE_CAP], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        expected,
        vec![
            ("agent-a".to_owned(), "a-order-1".to_owned()),
            ("agent-a".to_owned(), "a-order-2".to_owned()),
            ("agent-a".to_owned(), "a-prepared".to_owned()),
            ("agent-b".to_owned(), "b-order-1".to_owned()),
            ("agent-b".to_owned(), "b-prepared".to_owned()),
        ]
    );

    let actual = connection
        .prepare(LIST_RECOVERABLE_AGENT_DELIVERIES_SQL)
        .unwrap()
        .query_map(params![DELIVERY_FAILURE_CAP], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(actual, expected);
}

#[test]
fn recoverable_delivery_index_bounds_settled_history() {
    let connection = migrated_connection();
    insert_role_shape(&connection, "agent", "assistant", None, None).unwrap();
    let transaction = connection.unchecked_transaction().unwrap();
    {
        let mut insert = transaction
            .prepare(
                "INSERT INTO agent_delivery(
                        agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,urgency,
                        state,accepted_disposition,committed_order
                     ) VALUES ('agent',?1,?2,x'00','normal','accepted_delivered','delivered',?3)",
            )
            .unwrap();
        for order in 0..10_000_i64 {
            insert
                .execute(params![format!("settled-{order}"), "b".repeat(64), order,])
                .unwrap();
        }
    }
    transaction.commit().unwrap();

    let plan = connection
        .prepare(&format!(
            "EXPLAIN QUERY PLAN {LIST_RECOVERABLE_AGENT_DELIVERIES_SQL}"
        ))
        .unwrap()
        .query_map(params![DELIVERY_FAILURE_CAP], |row| row.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert!(
        plan.iter()
            .any(|detail| detail.contains("idx_agent_delivery_recovery")),
        "expected recovery index in plan, got {plan:?}"
    );

    let mut statement = connection
        .prepare(LIST_RECOVERABLE_AGENT_DELIVERIES_SQL)
        .unwrap();
    let returned = statement
        .query_map(params![DELIVERY_FAILURE_CAP], |_| Ok(()))
        .unwrap()
        .count();
    assert_eq!(returned, 0);
    let steps = statement.get_status(rusqlite::StatementStatus::VmStep);
    assert!(
        steps < 100,
        "empty recovery query over 10,000 settled rows took {steps} VM steps"
    );
}

#[test]
fn delivery_shape_and_internal_bounds_mutation_proof() {
    let connection = migrated_connection();
    insert_role_shape(&connection, "agent", "assistant", None, None).unwrap();
    let mut ordinal = 0_i64;
    for state in ["prepared", "accepted_delivered", "accepted_queued"] {
        for disposition in [None, Some("delivered"), Some("queued")] {
            for has_order in [false, true] {
                let order = has_order.then_some(ordinal);
                let expected = matches!(
                    (state, disposition, order),
                    ("prepared", None, None)
                        | ("accepted_delivered", Some("delivered"), Some(_))
                        | ("accepted_queued", Some("queued"), Some(_))
                );
                let result = insert_delivery(
                    &connection,
                    &format!("delivery-{ordinal}"),
                    state,
                    disposition,
                    order,
                );
                assert_eq!(
                    result.is_ok(),
                    expected,
                    "delivery shape state={state} disposition={disposition:?} order={order:?}"
                );
                ordinal += 1;
            }
        }
    }
    assert!(connection
            .execute(
                "INSERT INTO agent_delivery(agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,urgency,state) VALUES ('agent','uppercase-hash',?1,x'00','normal','prepared')",
                params!["A".repeat(64)],
            )
            .is_err());
    assert!(connection
            .execute(
                "INSERT INTO agent_delivery(
                    agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,urgency,
                    state,accepted_disposition,committed_order
                 ) VALUES ('agent','unbounded-queue',?1,x'00','normal','accepted_queued','queued',999)",
                params!["b".repeat(64)],
            )
            .is_err());
    assert!(connection
        .execute(
            "UPDATE agent_delivery SET bounced_at_ms=10
                  WHERE delivery_id=(
                    SELECT delivery_id FROM agent_delivery
                     WHERE state='accepted_queued' LIMIT 1
                  )",
            [],
        )
        .is_err());
}

#[test]
fn residence_flip_checks_pair_quarantine_and_restrict_terminal_fields() {
    let connection = migrated_connection();
    connection.execute("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('local','local','local')", []).unwrap();
    connection.execute("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('remote','remote','paired')", []).unwrap();
    let insert = |flip_id: &str,
                  phase: &str,
                  locator: Option<&str>,
                  digest: Option<&str>,
                  status: Option<&str>,
                  payload: Option<&str>,
                  completed: Option<&str>|
     -> rusqlite::Result<usize> {
        let agent_id = format!("agent-{flip_id}");
        insert_role_shape(&connection, &agent_id, "assistant", None, None)?;
        connection.execute(
                "INSERT INTO residence_flip(agent_id,flip_id,canonical_input_hash,starting_epoch,source_machine_id,source_harness,source_address_json,destination_machine_id,destination_harness,destination_address_json,mode,phase,quarantine_locator,quarantine_digest,terminal_status,terminal_payload_json,completed_agent_digest_json,started_at_ms,updated_at_ms) VALUES (?1,?2,?3,0,'local','opencode','{}','remote','broca','{}','forced',?4,?5,?6,?7,?8,?9,0,0)",
                params![agent_id, flip_id, "b".repeat(64), phase, locator, digest, status, payload, completed],
            )
    };
    let digest = "c".repeat(64);
    assert!(insert("prepared", "prepared", None, None, None, None, None).is_ok());
    assert!(insert(
        "one-half",
        "quarantined",
        Some("sidecar"),
        None,
        None,
        None,
        None
    )
    .is_err());
    assert!(insert("missing-pair", "quarantined", None, None, None, None, None).is_err());
    assert!(insert(
        "pair-nonquarantine",
        "failed",
        Some("sidecar"),
        Some(&digest),
        None,
        None,
        None
    )
    .is_err());
    assert!(insert(
        "quarantined",
        "quarantined",
        Some("sidecar"),
        Some(&digest),
        Some("quarantined"),
        Some("{}"),
        None
    )
    .is_ok());
    assert!(insert(
        "nonterminal-status",
        "source_drained",
        None,
        None,
        Some("failed"),
        None,
        None
    )
    .is_err());
    assert!(insert(
        "nonterminal-payload",
        "source_revoked",
        None,
        None,
        None,
        Some("{}"),
        None
    )
    .is_err());
    assert!(insert(
        "failed",
        "failed",
        None,
        None,
        Some("failed"),
        Some("{}"),
        None
    )
    .is_ok());
    assert!(insert(
        "bad-completed",
        "failed",
        None,
        None,
        None,
        None,
        Some("{}")
    )
    .is_err());
    assert!(insert(
        "completed",
        "completed",
        None,
        None,
        Some("completed"),
        Some("{}"),
        Some("{}")
    )
    .is_ok());
}

#[test]
fn live_flip_partial_index_ignores_terminal_history_only() {
    let connection = migrated_connection();
    insert_role_shape(&connection, "agent", "assistant", None, None).unwrap();
    connection.execute("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('local','local','local')", []).unwrap();
    connection.execute("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('remote','remote','paired')", []).unwrap();
    let insert = |flip_id: &str, phase: &str| {
        connection.execute(
                "INSERT INTO residence_flip(agent_id,flip_id,canonical_input_hash,starting_epoch,source_machine_id,source_harness,source_address_json,destination_machine_id,destination_harness,destination_address_json,mode,phase,started_at_ms,updated_at_ms) VALUES ('agent',?1,?2,0,'local','opencode','{}','remote','broca','{}','forced',?3,0,0)",
                params![flip_id, "d".repeat(64), phase],
            )
    };
    assert!(insert("terminal", "failed").is_ok());
    assert!(insert("live", "prepared").is_ok());
    assert!(insert("competing", "source_drained").is_err());
    assert!(insert("other-terminal", "completed").is_ok());
}

#[test]
fn normalization_pipeline_pins_nfc_case_fold_trim_and_scalar_order() {
    let decomposed = normalize_agent_name(" Cafe\u{301} ").unwrap();
    let composed = normalize_agent_name("CAFÉ").unwrap();
    assert_eq!(decomposed.stored_name, "Café");
    assert_eq!(decomposed.normalized_name, composed.normalized_name);

    let sharp_s = normalize_agent_name(" Straße ").unwrap();
    assert_eq!(sharp_s.stored_name, "Straße");
    assert_eq!(sharp_s.normalized_name, "strasse");
    assert_eq!(
        sharp_s.normalized_name,
        normalize_agent_name("STRASSE").unwrap().normalized_name
    );

    assert_eq!(
        normalize_agent_name("\u{3000}Alice\u{00A0}")
            .unwrap()
            .normalized_name,
        normalize_agent_name("alice").unwrap().normalized_name
    );
    assert_eq!(
        normalize_agent_name("İ").unwrap().normalized_name,
        "i\u{307}"
    );
    assert_eq!(
        normalize_agent_name("ẖ").unwrap().normalized_name,
        "h\u{331}",
        "fold output must not be normalized again"
    );

    let raw_over_limit = "e\u{301}".repeat(13);
    assert_eq!(raw_over_limit.chars().count(), 26);
    assert_eq!(
        normalize_agent_name(&raw_over_limit)
            .unwrap()
            .stored_name
            .chars()
            .count(),
        13
    );
    assert_eq!(
        normalize_agent_name(&"ß".repeat(13)),
        Err(AgentRegistryError::InvalidName {
            reason: InvalidNameReason::TooLong
        })
    );
}

#[test]
fn nfc_case_fold_and_trim_each_create_claim_collisions() {
    let connection = migrated_connection();
    let pairs = [
        ("nfc", "Café", "Cafe\u{301}"),
        ("fold", "Straße", "STRASSE"),
        ("trim", "\u{3000}Alice\u{00A0}", "alice"),
    ];
    for (index, (namespace_key, first, contender)) in pairs.into_iter().enumerate() {
        let first_id = format!("first-{index}");
        let contender_id = format!("contender-{index}");
        insert_role_shape(&connection, &first_id, "assistant", None, None).unwrap();
        insert_role_shape(&connection, &contender_id, "assistant", None, None).unwrap();
        let first = normalize_agent_name(first).unwrap();
        let contender = normalize_agent_name(contender).unwrap();
        assert_eq!(first.normalized_name, contender.normalized_name);
        connection
                .execute(
                    "INSERT INTO agent_name_claim(agent_id,namespace_kind,namespace_key,normalized_name,display_name,claimed_at_ms) VALUES (?1,'assistant',?2,?3,?4,0)",
                    params![first_id, namespace_key, first.normalized_name, first.stored_name],
                )
                .unwrap();
        assert!(connection
                .execute(
                    "INSERT INTO agent_name_claim(agent_id,namespace_kind,namespace_key,normalized_name,display_name,claimed_at_ms) VALUES (?1,'assistant',?2,?3,?4,0)",
                    params![
                        contender_id,
                        namespace_key,
                        contender.normalized_name,
                        contender.stored_name
                    ],
                )
                .is_err());
    }
}

#[test]
fn invalid_names_are_typed_and_never_truncated() {
    assert_eq!(
        normalize_agent_name("\u{3000}\u{00A0}"),
        Err(AgentRegistryError::InvalidName {
            reason: InvalidNameReason::Empty
        })
    );
    let too_long = normalize_agent_name(&"x".repeat(25));
    assert_eq!(
        too_long,
        Err(AgentRegistryError::InvalidName {
            reason: InvalidNameReason::TooLong
        })
    );
    assert_eq!(too_long.unwrap_err().code(), "invalid_name");
}

#[test]
fn invisible_and_bidi_characters_are_refused_at_claim_time_with_the_codepoint() {
    let store = fresh_store();
    insert_local_binding(&store);
    for (name, codepoint) in [
        ("ali\u{200B}ce", 0x200B),
        ("alice\u{202E}", 0x202E),
        ("alice\u{2060}", 0x2060),
    ] {
        let error = store
            .claim_for_create(&assistant(name, 1), None)
            .expect_err("format controls must be refused before a claim is written");
        assert_eq!(
            error,
            AgentRegistryError::InvalidName {
                reason: InvalidNameReason::DisallowedCharacter { codepoint }
            }
        );
        assert!(error.to_string().contains(&format!("U+{codepoint:04X}")));
    }

    let cyrillic = store
        .claim_for_create(&assistant("Алиса", 1), None)
        .expect("single-script Cyrillic names remain valid");
    assert_eq!(cyrillic.name, "Алиса");
}

#[test]
fn label_validator_trims_bounds_and_deduplicates_case_insensitively() {
    assert_eq!(
        validate_agent_labels(&[" Personal ".to_owned(), "Work".to_owned()]).unwrap(),
        vec!["Personal", "Work"]
    );
    assert_eq!(
        validate_agent_labels(&["work".to_owned(), "WORK".to_owned()]),
        Err(AgentRegistryError::InvalidLabels {
            reason: InvalidAgentLabelReason::Duplicate,
        })
    );
    assert_eq!(
        validate_agent_labels(&["x".repeat(33)]),
        Err(AgentRegistryError::InvalidLabels {
            reason: InvalidAgentLabelReason::TooLong,
        })
    );
    assert_eq!(
        validate_agent_labels(&vec!["x".to_owned(); 17]),
        Err(AgentRegistryError::InvalidLabels {
            reason: InvalidAgentLabelReason::TooMany,
        })
    );
}

#[test]
fn tag_validator_trims_unicode_whitespace_and_enforces_utf8_bytes() {
    assert_eq!(
        validate_agent_tag("\u{3000}builder\u{00A0}").unwrap(),
        "builder"
    );
    assert_eq!(
        validate_agent_tag("\u{3000}"),
        Err(AgentRegistryError::InvalidTag)
    );
    assert!(validate_agent_tag(&"é".repeat(128)).is_ok());
    assert_eq!(
        validate_agent_tag(&format!("{}x", "é".repeat(128))),
        Err(AgentRegistryError::InvalidTag)
    );
}

#[test]
fn labels_default_empty_and_replace_atomically_with_generation_bump() {
    let store = fresh_store();
    insert_local_binding(&store);
    let created = store
        .create_agent_row(&assistant("Labeled", 10))
        .expect("create label fixture");
    assert_eq!(created.labels, Vec::<String>::new());
    let updated = store
        .set_agent_labels(
            &created.agent_id,
            &[" Personal ".to_owned(), "Work".to_owned()],
            11,
        )
        .expect("replace labels");
    assert_eq!(updated.labels, vec!["Personal", "Work"]);
    assert_eq!(updated.generation, created.generation + 1);
    assert_eq!(
        store
            .get_agent_row(&created.agent_id)
            .expect("read labels")
            .expect("stored row")
            .labels,
        vec!["Personal", "Work"]
    );
}

#[test]
fn create_and_read_agent_rows_validate_and_preserve_display_name() {
    let store = fresh_store();
    insert_local_binding(&store);
    let created = store
        .create_agent_row(&assistant("  Cafe\u{301}  ", 10))
        .unwrap();
    assert_eq!(created.name, "Café");
    assert_eq!(created.tag, "assistant");
    assert!(created.labels.is_empty());
    assert_eq!(created.persona_ref.as_deref(), Some("persona/default"));
    assert_eq!(created.name_normalization_version, 1);
    assert_eq!(created.name_version, 1);
    assert_eq!(created.created_at_ms, 10);
    assert_eq!(created.updated_at_ms, 10);
    assert_eq!(
        store.get_agent_row(&created.agent_id).unwrap(),
        Some(created.clone())
    );
    assert_eq!(
        store.resolve_agent(&created.agent_id).unwrap(),
        ResolveAgent::Live(created.clone())
    );
    assert_eq!(
        store
            .resolve_agent(&created.agent_id.to_uppercase())
            .unwrap(),
        ResolveAgent::NotFound
    );
}

#[test]
fn create_validates_trimmed_scope_and_persona_byte_bounds() {
    let store = fresh_store();
    insert_local_binding(&store);

    let mut workspace_head = assistant("Workspace", 1);
    workspace_head.role = AgentRole::WorkspaceHead;
    workspace_head.workspace_id = Some("\u{3000}workspace-1\u{00A0}".to_owned());
    let created = store.create_agent_row(&workspace_head).unwrap();
    assert_eq!(created.workspace_id.as_deref(), Some("workspace-1"));

    let mut head = assistant("Head", 2);
    head.role = AgentRole::Head;
    head.project_id = Some("é".repeat(256));
    assert_eq!(head.project_id.as_ref().unwrap().len(), MAX_SCOPE_BYTES);
    assert!(store.create_agent_row(&head).is_ok());

    let mut oversized = assistant("Oversized", 3);
    oversized.role = AgentRole::Hiree;
    oversized.project_id = Some(format!("{}x", "é".repeat(256)));
    assert_eq!(
        store.create_agent_row(&oversized),
        Err(AgentRegistryError::InvalidProjectId)
    );

    let mut empty_persona = assistant("Empty Persona", 4);
    empty_persona.persona_ref = Some("\u{3000}".to_owned());
    assert_eq!(
        store.create_agent_row(&empty_persona),
        Err(AgentRegistryError::InvalidPersonaRef)
    );
}

/// A live agent without residence reads back as a DORMANT row, never an
/// error: head creation can produce this shape when its project has no live
/// provider, and the read projections must render it. Rejecting a
/// missing residence would make agent.list fail on the first dormant row.
#[test]
fn live_agent_without_residence_reads_back_dormant() {
    let store = fresh_store();
    store
        .with_board_write_for_test(|connection| {
            insert_role_shape(
                connection,
                "agent-without-residence",
                "assistant",
                None,
                None,
            )?;
            Ok(())
        })
        .unwrap();
    let row = store
        .get_agent_row("agent-without-residence")
        .expect("dormant row reads back")
        .expect("row exists");
    assert!(row.residence.is_none(), "dormant: no residence coordinates");
    assert!(row.terminal.is_none(), "dormant is live, not terminal");
}

#[test]
fn canonical_residence_address_guard_rejects_wrong_shapes_and_spelling() {
    assert!(validate_residence_address(
        ResidenceHarness::OpenCode,
        r#"{"server":"s","session":"x","version":1}"#
    )
    .is_ok());
    assert!(
        validate_residence_address(ResidenceHarness::Broca, r#"{"lineage":"l","version":1}"#)
            .is_ok()
    );
    assert_eq!(
        validate_residence_address(
            ResidenceHarness::OpenCode,
            r#"{"version":1,"server":"s","session":"x"}"#
        ),
        Err(AgentRegistryError::InvalidResidence {
            reason: InvalidResidenceReason::NonCanonicalAddressJson
        })
    );
    assert_eq!(
        validate_residence_address(
            ResidenceHarness::OpenCode,
            r#"{"server":" s","session":"x","version":1}"#
        ),
        Err(AgentRegistryError::InvalidResidence {
            reason: InvalidResidenceReason::InvalidAddressIdentifier
        })
    );
    assert!(validate_residence_address(
        ResidenceHarness::Broca,
        r#"{"lineage":"l","server":"extra","version":1}"#
    )
    .is_err());
}

#[test]
fn pi_import_root_only_residence_and_registered_plugin_address_are_valid() {
    let root = if cfg!(windows) {
        r"C:\project"
    } else {
        "/project"
    };
    for address in [
        serde_json::json!({"project_root":root}),
        serde_json::json!({"connection_epoch":1,"generation":1,"project_root":root,
            "registration_id":"reg-1","route":PI_PLUGIN_ROUTE,"session":"session-1","v":1}),
    ] {
        assert_eq!(
            validate_residence_address(ResidenceHarness::Pi, &address.to_string()),
            Ok(())
        );
    }
    for address in [
        serde_json::json!({"project_root":"relative"}),
        serde_json::json!({"project_root":root,"session":"partial"}),
    ] {
        assert!(validate_residence_address(ResidenceHarness::Pi, &address.to_string()).is_err());
    }
    #[cfg(windows)]
    assert!(
        validate_residence_address(ResidenceHarness::Pi, r#"{"project_root":"/project"}"#).is_err()
    );
}

#[test]
fn disposing_an_agent_closes_its_undelivered_wake_fires() {
    use crate::inbox::{InboxContext, InboxTarget};
    use crate::wake_delivery::CreateWakeFireInput;
    use crate::wake_policy::{UrgencyAction, WakeSourceKind};
    use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
    let store = fresh_store();
    insert_local_binding(&store);
    let agent = store
        .claim_for_create(&assistant("doomed", 1), None)
        .unwrap();
    let item_id = store
        .inbox_insert(
            &InboxContext::core("test", Attention::Wake),
            &InboxTarget::Head(agent.agent_id.clone()),
            &Notice::new("message", Content::text("Hi"), Attention::Wake),
            &[],
            1,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    let fire = store
        .seed_legacy_wake_for_test(&CreateWakeFireInput {
            episode_key: None,
            origin_flow_id: None,
            origin_flow_version: None,
            claimed_kind: None,
            requested_action: None,
            action_cap: None,
            agent_id: agent.agent_id.clone(),
            source_kind: WakeSourceKind::Condition,
            source_key: "condition".into(),
            input_key: "input".into(),
            user_prose: "Pending condition".into(),
            machine_value: serde_json::json!({}),
            delivery_directory: None,
            delivery_action: UrgencyAction::Wake,
            due_at: 5,
            created_at: 5,
        })
        .unwrap();
    assert_eq!(
        store
            .list_pending_wake_fires(&agent.agent_id)
            .unwrap()
            .len(),
        1
    );
    store.dispose_agent(&agent.agent_id, 10).unwrap();
    let item = store.inbox_get(&item_id).unwrap().unwrap();
    assert_eq!(
        item.state,
        cortexkit_role_agent_inbox::read::ItemState::Retired
    );
    assert_eq!(item.retired_reason.as_deref(), Some("target_terminal"));
    assert_eq!(item.terminal_at_ms, Some(10));
    // Check closure before retention can remove the evidence. Disposal must
    // supersede the fire without marking it as delivered or acknowledged.
    let closed = store
        .legacy_wake_by_input_for_test(&agent.agent_id, WakeSourceKind::Condition, "input")
        .unwrap()
        .expect("disposal retains the fire until its retention window expires");
    assert_eq!(closed.fire_id, fire.fire_id);
    assert_eq!(closed.superseded_at, Some(10));
    assert_eq!(closed.delivered_at, None);
    assert_eq!(closed.acked_at, None);
    assert!(
        store
            .list_pending_wake_fires(&agent.agent_id)
            .unwrap()
            .is_empty(),
        "a disposed agent must not keep an undeliverable pending wake obligation"
    );
    assert_eq!(store.prune_wake_fire_history(11, 1, 200).unwrap(), 0);
    assert_eq!(
        store
            .prune_wake_fire_history(100 * 86_400_000, 1, 200)
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .wake_tombstone_reason_for_test(&fire.fire_id)
            .unwrap()
            .as_deref(),
        Some("history_pruned")
    );
}

#[test]
fn disposed_and_merged_rows_resolve_as_typed_gone_without_deletion() {
    let store = fresh_store();
    insert_local_binding(&store);
    let deleted = store.create_agent_row(&assistant("Deleted", 1)).unwrap();
    store
            .with_board_write_for_test(|connection| {
                connection.execute(
                    "UPDATE agent SET terminal_reason='deleted',terminal_at_ms=2,updated_at_ms=2 WHERE agent_id=?1",
                    params![deleted.agent_id],
                )?;
                Ok(())
            })
            .unwrap();
    assert_eq!(
        store.resolve_agent(&deleted.agent_id).unwrap(),
        ResolveAgent::Gone(GoneTerminal {
            reason: GoneReason::Deleted,
            at: 2
        })
    );
    assert!(store.get_agent_row(&deleted.agent_id).unwrap().is_some());

    let source = store.create_agent_row(&assistant("Source", 3)).unwrap();
    let target = store.create_agent_row(&assistant("Target", 3)).unwrap();
    store
            .with_board_write_for_test(|connection| {
                connection.execute(
                    "UPDATE agent SET terminal_reason='merged',terminal_at_ms=4,merged_into_agent_id=?2,updated_at_ms=4 WHERE agent_id=?1",
                    params![source.agent_id, target.agent_id],
                )?;
                Ok(())
            })
            .unwrap();
    assert_eq!(
        store.resolve_agent(&source.agent_id).unwrap(),
        ResolveAgent::Gone(GoneTerminal {
            reason: GoneReason::Merged {
                into_agent_id: target.agent_id
            },
            at: 4
        })
    );
}

#[test]
fn historical_terminal_without_residence_remains_servable_as_gone() {
    let store = fresh_store();
    store.with_board_write_for_test(|connection| {
            connection.execute(
                "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms,terminal_reason,terminal_at_ms) VALUES ('gone','Gone','tag','assistant',0,1,'deleted',1)",
                [],
            )?;
            Ok(())
        }).unwrap();
    assert_eq!(
        store.resolve_agent("gone").unwrap(),
        ResolveAgent::Gone(GoneTerminal {
            reason: GoneReason::Deleted,
            at: 1
        })
    );
}

#[test]
fn list_agents_uses_agent_id_keysets_and_optional_terminal_rows() {
    let store = fresh_store();
    insert_local_binding(&store);
    let mut created = [
        store.create_agent_row(&assistant("Alpha", 1)).unwrap(),
        store.create_agent_row(&assistant("Beta", 2)).unwrap(),
        store.create_agent_row(&assistant("Gamma", 3)).unwrap(),
    ];
    created.sort_by(|left, right| left.agent_id.cmp(&right.agent_id));
    store
            .with_board_write_for_test(|connection| {
                connection.execute(
                    "UPDATE agent SET terminal_reason='deleted',terminal_at_ms=4,updated_at_ms=4 WHERE agent_id=?1",
                    params![created[1].agent_id],
                )?;
                Ok(())
            })
            .unwrap();

    let first = store
        .list_agents(&AgentListFilter {
            role: Some(AgentRole::Assistant),
            project_id: None,
            workspace_id: None,
            include_gone: true,
            after_agent_id: None,
            limit: 1,
        })
        .unwrap();
    assert_eq!(first.rows[0].agent_id, created[0].agent_id);
    assert_eq!(first.next_cursor, Some(created[0].agent_id.clone()));

    let rest = store
        .list_agents(&AgentListFilter {
            role: None,
            project_id: None,
            workspace_id: None,
            include_gone: false,
            after_agent_id: first.next_cursor,
            limit: 2,
        })
        .unwrap();
    assert_eq!(
        rest.rows
            .iter()
            .map(|row| row.agent_id.as_str())
            .collect::<Vec<_>>(),
        vec![created[2].agent_id.as_str()]
    );
    assert_eq!(rest.next_cursor, None);
}

#[test]
fn registry_mutation_bumps_generation_watermark_mutation_proof() {
    let store = fresh_store();
    insert_local_binding(&store);
    let agent = store.create_agent_row(&assistant("Tagged", 10)).unwrap();
    assert_eq!(agent.generation, 1);

    let updated = store
        .update_agent_tag(&agent.agent_id, "  Owns releases  ", 11)
        .unwrap();
    assert_eq!(updated.tag, "Owns releases");
    assert_eq!(updated.updated_at_ms, 11);
    let raw_generation = store
        .with_conn(|connection| {
            connection.query_row(
                "SELECT generation FROM agent WHERE agent_id=?1",
                params![agent.agent_id],
                |row| row.get::<_, i64>(0),
            )
        })
        .unwrap();
    assert_eq!(raw_generation, 2);
    assert_eq!(updated.generation, 2);

    let unchanged = store
        .update_agent_tag(&agent.agent_id, "Owns releases", 12)
        .unwrap();
    assert_eq!(unchanged.generation, 2);
    assert_eq!(
        store.update_agent_tag(&agent.agent_id, "", 13),
        Err(AgentRegistryError::InvalidTag)
    );
    assert_eq!(
        store
            .get_agent_row(&agent.agent_id)
            .unwrap()
            .unwrap()
            .generation,
        2
    );
}

#[test]
fn avatar_starts_absent_and_setter_stores_atomic_triple_with_generation_bump() {
    let store = fresh_store();
    insert_local_binding(&store);
    let row = store.create_agent_row(&assistant("Avatar", 10)).unwrap();
    assert_eq!(store.get_agent_avatar(&row.agent_id).unwrap(), None);

    let result = store
        .set_agent_avatar(
            &row.agent_id,
            &"a".repeat(2048),
            "creature.classic",
            Some(2),
            false,
            20,
        )
        .unwrap();
    assert!(result.applied);
    assert_eq!(result.avatar.genome, "a".repeat(2048));
    assert_eq!(
        result.avatar.avatar_type.as_deref(),
        Some("creature.classic")
    );
    assert_eq!(result.avatar.version, Some(2));
    assert_eq!(
        store.get_agent_avatar(&row.agent_id).unwrap(),
        Some(result.avatar)
    );
    assert_eq!(
        store
            .get_agent_row(&row.agent_id)
            .unwrap()
            .unwrap()
            .generation,
        row.generation + 1
    );
}

#[test]
fn github_identity_round_trips_both_kinds_and_null_clears() {
    let store = fresh_store();
    insert_local_binding(&store);
    let agent = store.create_agent_row(&assistant("GitHub", 10)).unwrap();
    assert!(
        agent.github_identity.is_none(),
        "unbound agents use the fleet fallback"
    );

    let app = GithubIdentity::App {
        app_id: 42,
        app_slug: "alfonso".to_owned(),
        installation_id: Some(99),
        client_id: Some("Iv1.testclient".into()),
        credential_ref: "github_app:alfonso".to_owned(),
        coauthor_line: "Co-authored-by: alfonso[bot] <42+alfonso[bot]@users.noreply.github.com>"
            .to_owned(),
    };
    let updated = store
        .set_agent_github_identity(&agent.agent_id, Some(&app), 11)
        .unwrap();
    assert_eq!(updated.github_identity, Some(app));
    assert_eq!(updated.updated_at_ms, 11);

    let user_token = GithubIdentity::UserToken {
        login: "mc".to_owned(),
        credential_ref: "github_user:mc".to_owned(),
        coauthor_line: None,
    };
    let updated = store
        .set_agent_github_identity(&agent.agent_id, Some(&user_token), 12)
        .unwrap();
    assert_eq!(updated.github_identity, Some(user_token));
    assert_eq!(updated.updated_at_ms, 12);

    let cleared = store
        .set_agent_github_identity(&agent.agent_id, None, 13)
        .unwrap();
    assert!(cleared.github_identity.is_none());
    assert_eq!(cleared.updated_at_ms, 13);
    assert!(store
        .get_agent_row(&agent.agent_id)
        .unwrap()
        .expect("agent remains readable")
        .github_identity
        .is_none());
}

#[test]
fn github_identity_accepts_absent_installation_and_rejects_non_positive_ids() {
    let store = fresh_store();
    insert_local_binding(&store);
    let agent = store
        .create_agent_row(&assistant("GitHub Pending", 10))
        .unwrap();
    let pending_install = GithubIdentity::App {
        app_id: 42,
        app_slug: "alfonso".to_owned(),
        installation_id: None,
        client_id: Some("Iv1.testclient".into()),
        credential_ref: "github_app:pending".to_owned(),
        coauthor_line: "Co-authored-by: alfonso[bot] <42+alfonso[bot]@users.noreply.github.com>"
            .to_owned(),
    };
    let stored = store
        .set_agent_github_identity(&agent.agent_id, Some(&pending_install), 11)
        .unwrap();
    assert_eq!(stored.github_identity, Some(pending_install));

    let negative = GithubIdentity::App {
        app_id: 42,
        app_slug: "alfonso".to_owned(),
        installation_id: Some(-1),
        client_id: Some("Iv1.testclient".into()),
        credential_ref: "github_app:pending".to_owned(),
        coauthor_line: "Co-authored-by: alfonso[bot] <42+alfonso[bot]@users.noreply.github.com>"
            .to_owned(),
    };
    assert_eq!(
        store.set_agent_github_identity(&agent.agent_id, Some(&negative), 12),
        Err(AgentRegistryError::InvalidGithubIdentity {
            field: "installation_id",
        })
    );

    let zero = GithubIdentity::App {
        app_id: 42,
        app_slug: "alfonso".to_owned(),
        installation_id: Some(0),
        client_id: Some("Iv1.testclient".into()),
        credential_ref: "github_app:pending".to_owned(),
        coauthor_line: "Co-authored-by: alfonso[bot] <42+alfonso[bot]@users.noreply.github.com>"
            .to_owned(),
    };
    assert_eq!(
        store.set_agent_github_identity(&agent.agent_id, Some(&zero), 12),
        Err(AgentRegistryError::InvalidGithubIdentity {
            field: "installation_id",
        })
    );
}

#[test]
fn residence_session_lookup_omits_disposed_agents_by_name() {
    let store = fresh_store();
    insert_local_binding(&store);
    let mut live = assistant("Resident", 1);
    live.residence.address_json =
        r#"{"server":"server-1","session":"session-resident","version":1}"#.to_owned();
    let live = store.create_agent_row(&live).unwrap();

    assert_eq!(
        store
            .find_live_agent_id_by_residence_session("opencode", "session-resident")
            .unwrap(),
        Some(live.agent_id.clone())
    );
    assert_eq!(
        store
            .find_live_agent_id_by_residence_session("opencode", "session-missing")
            .unwrap(),
        None
    );

    store
            .with_board_write_for_test(|connection| {
                connection.execute(
                    "UPDATE agent SET terminal_reason='deleted',terminal_at_ms=2,updated_at_ms=2 WHERE agent_id=?1",
                    params![live.agent_id],
                )?;
                Ok(())
            })
            .unwrap();
    assert_eq!(
        store
            .find_live_agent_id_by_residence_session("opencode", "session-resident")
            .unwrap(),
        None,
        "disposed agent rows must not project through a current residence"
    );
}

const HOUR_MS: i64 = 60 * 60 * 1000;

/// Queue registry peer message `id` from `sender` to `recipient`, and return
/// the time the registry queued it.
fn queue_registry_peer(
    store: &AlfonsoCoreStore,
    sender: &AgentRow,
    recipient: &AgentRow,
    id: &str,
) -> i64 {
    store
        .queue_agent_delivery(
            &recipient.agent_id,
            Some(id),
            &"ab".repeat(32),
            &peer_delivery_body(),
            "normal",
            None,
            Some(&sender.agent_id),
            None,
            false,
        )
        .unwrap();
    store
        .get_agent_delivery(&recipient.agent_id, id)
        .unwrap()
        .unwrap()
        .queued_at_ms
        .unwrap()
}

/// The inbox item that carries registry delivery `id` for `recipient`.
fn peer_item_for(store: &AlfonsoCoreStore, recipient: &str, id: &str) -> String {
    store
        .with_read(|c| {
            c.query_row(
                "SELECT item_id FROM inbox_peer_message WHERE recipient_agent_id=?1 AND message_id=?2",
                params![recipient, id],
                |r| r.get(0),
            )
        })
        .unwrap()
}

fn item_expiry(store: &AlfonsoCoreStore, item: &str) -> i64 {
    let expiry = store
        .inbox_get(item)
        .unwrap()
        .unwrap()
        .notice
        .expires_at_ms
        .unwrap();
    i64::try_from(expiry).unwrap()
}

fn delivery_expiry(store: &AlfonsoCoreStore, recipient: &str, id: &str) -> i64 {
    store
        .get_agent_delivery(recipient, id)
        .unwrap()
        .unwrap()
        .expires_at_ms
        .unwrap()
}

#[test]
fn peer_expiry_counts_only_available_hours_after_sleep_and_account_wait() {
    use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
    let (store, sender, recipient) = registry_peer_fixture();
    let id = "pm_after_sleep_and_account";
    let queued = queue_registry_peer(&store, &sender, &recipient, id);
    let item = peer_item_for(&store, &recipient.agent_id, id);
    let wake = queued + 60 * HOUR_MS;
    let sleeps = [(queued + HOUR_MS, wake)];
    let wait = store
        .inbox_insert(
            &crate::inbox::InboxContext::core(
                crate::inbox::account_continuation::FAMILY,
                Attention::Wake,
            )
            .with_source(
                serde_json::json!({"provider_code":"account_limit_exhausted"}),
                false,
            ),
            &crate::inbox::InboxTarget::Head(recipient.agent_id.clone()),
            &Notice::new("account-wait", Content::text("Continue"), Attention::Wake),
            &[],
            wake - HOUR_MS,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE inbox_item SET state='landed',terminal_at_ms=?2 WHERE item_id=?1",
                params![wait, wake + 2 * HOUR_MS],
            )?;
            Ok(())
        })
        .unwrap();

    for now in [wake + 60_000, wake + 47 * HOUR_MS, wake + 49 * HOUR_MS - 1] {
        store.record_head_awake_clock(Some(wake), now, &sleeps);
        assert!(store.expire_agent_deliveries(now).unwrap().is_empty());
        assert_eq!(store.inbox_sweep_stranded(now).unwrap().expired, 0);
        assert!(!store
            .agent_delivery_due_for_expiry(&recipient.agent_id, id, now)
            .unwrap());
    }
    let available = (wake + 49 * HOUR_MS).max(item_expiry(&store, &item) + 61 * HOUR_MS);
    store.record_head_awake_clock(Some(wake), available, &sleeps);
    assert!(store
        .agent_delivery_due_for_expiry(&recipient.agent_id, id, available)
        .unwrap());
    assert_eq!(store.expire_agent_deliveries(available).unwrap().len(), 1);
}

/// A laptop that is opened for half an hour at a time is always "just awake".
#[test]
fn a_message_expires_on_a_computer_that_is_never_awake_for_an_hour() {
    let (store, sender, recipient) = registry_peer_fixture();
    let id = "pm_short_wakes";
    let queued = queue_registry_peer(&store, &sender, &recipient, id);
    let sleeps = (0..100)
        .map(|hour| {
            let slept = queued + hour * HOUR_MS + HOUR_MS / 2;
            (slept, slept + HOUR_MS / 2)
        })
        .collect::<Vec<_>>();
    let now = queued + 100 * HOUR_MS + HOUR_MS / 4;
    store.record_head_awake_clock(Some(queued), now, &sleeps);
    assert!(store
        .agent_delivery_due_for_expiry(&recipient.agent_id, id, now)
        .unwrap());
    assert_eq!(store.expire_agent_deliveries(now).unwrap().len(), 1);
}

/// The person's do-not-disturb holds peer messages, and the inbox tells the
/// recipient a held item can be read once the hold ends. The message's 48-hour
/// clock must not run out under the hold, and only the time it was deliverable
/// counts against it.
#[test]
fn a_peer_message_held_by_do_not_disturb_keeps_the_time_it_could_not_be_taken() {
    let (store, sender, recipient) = registry_peer_fixture();
    let id = "pm_held_by_dnd";
    let queued = queue_registry_peer(&store, &sender, &recipient, id);
    let item = peer_item_for(&store, &recipient.agent_id, id);
    let item_ttl_end = item_expiry(&store, &item);
    let ttl_end = queued + PEER_DELIVERY_TTL_MS;
    assert_eq!(delivery_expiry(&store, &recipient.agent_id, id), ttl_end);
    // Deliverable for 20 hours, then held for 30 across its 48-hour mark.
    let (dnd_start, dnd_end) = (queued + 20 * HOUR_MS, queued + 50 * HOUR_MS);
    store
        .inbox_dnd_set(
            &crate::inbox::DndLayerKey::UserAgent(recipient.agent_id.clone()),
            dnd_end,
            dnd_start,
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        store
            .inbox_read_item(&recipient.agent_id, &item, ttl_end)
            .unwrap(),
        crate::inbox::InboxReadOutcome::HeldByUserDnd
    );
    store.inbox_sweep_stranded(ttl_end).unwrap();
    let bounces = store.expire_agent_deliveries(ttl_end).unwrap();
    let held = store.inbox_get(&item).unwrap().unwrap();
    assert!(
        bounces.is_empty() && held.state == cortexkit_role_agent_inbox::read::ItemState::Pending,
        "a peer message the person's do-not-disturb still holds was dropped at its TTL: \
         sender bounces {bounces:?}, inbox item {:?} ({:?})",
        held.state,
        held.retired_reason
    );
    // The hold's end gives both clocks back its 30 hours, leaving the 28 the
    // message had when the hold began, and releases the message.
    store.inbox_dnd_commit_expiries(dnd_end).unwrap();
    assert_eq!(item_expiry(&store, &item), item_ttl_end + 30 * HOUR_MS);
    assert_eq!(
        delivery_expiry(&store, &recipient.agent_id, id),
        ttl_end + 30 * HOUR_MS
    );
    assert!(store
        .inbox_open_releases()
        .unwrap()
        .iter()
        .any(|release| release.members.contains(&item)));
}

/// Sleep (a move hold) inside a do-not-disturb pauses a peer message's clock
/// once: the do-not-disturb episode already covers the Sleep. An item that
/// only a move hold pauses still gets the Sleep's time back.
#[test]
fn sleep_inside_a_do_not_disturb_gives_a_peer_message_its_held_time_once() {
    use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
    let (store, sender, recipient) = registry_peer_fixture();
    let id = "pm_sleep_inside_dnd";
    let queued = queue_registry_peer(&store, &sender, &recipient, id);
    let item = peer_item_for(&store, &recipient.agent_id, id);
    let item_ttl_end = item_expiry(&store, &item);
    let head = recipient.agent_id.clone();
    let at = |hours: i64| queued + hours * HOUR_MS;
    let mut notice = Notice::new("ordinary", Content::text("ordinary"), Attention::Wake);
    notice.expires_at_ms = Some(u64::try_from(at(48)).unwrap());
    let ordinary = store
        .inbox_insert(
            &crate::inbox::InboxContext::core("ordinary", Attention::Wake),
            &crate::inbox::InboxTarget::Head(head.clone()),
            &notice,
            &[],
            queued,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    store
        .inbox_dnd_set(
            &crate::inbox::DndLayerKey::UserAgent(head.clone()),
            at(40),
            at(10),
        )
        .unwrap()
        .unwrap();
    store
        .inbox_dnd_set_for(
            &crate::inbox::DndLayerKey::MoveHold(head.clone()),
            Some(at(30)),
            at(20),
            crate::inbox::MoveHoldOwner::Person,
        )
        .unwrap()
        .unwrap();
    store.inbox_dnd_commit_expiries(at(30)).unwrap();
    store.inbox_dnd_commit_expiries(at(40)).unwrap();
    assert_eq!(item_expiry(&store, &item), item_ttl_end + 30 * HOUR_MS);
    assert_eq!(delivery_expiry(&store, &head, id), at(48) + 30 * HOUR_MS);
    assert_eq!(item_expiry(&store, &ordinary), at(48) + 10 * HOUR_MS);
}

/// The TTL bounce must not tell the sender the recipient had no live
/// residence: expiry never reads the recipient's residence, and this
/// recipient's residence is live. The wire code stays the one senders read.
#[test]
fn a_ttl_bounce_for_a_live_recipient_does_not_claim_it_had_no_live_residence() {
    let (store, recipient, id) = bounce_probe_queued_peer();
    let state: String = store
        .with_read(|c| {
            c.query_row(
                "SELECT residence_state FROM agent WHERE agent_id=?1",
                [&recipient.agent_id],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(
        state, "live",
        "the fixture's recipient has a live residence"
    );
    let expiry = delivery_expiry(&store, &recipient.agent_id, &id);
    let bounces = store.expire_agent_deliveries(expiry).unwrap();
    assert_eq!(bounces.len(), 1, "the sender gets one bounce");
    let body: Vec<u8> = store
        .with_read(|c| {
            c.query_row(
                "SELECT canonical_body_bytes FROM agent_delivery WHERE delivery_id=?1",
                [&bounces[0]],
                |r| r.get(0),
            )
        })
        .unwrap();
    let body = serde_json::from_slice::<serde_json::Value>(&body).unwrap();
    assert_eq!(body["delivery_failure"]["reason"], "delivery_ttl_expired");
    let text = body["content"].as_str().unwrap();
    assert!(
        !text.contains("without a live residence"),
        "the bounce for a recipient whose residence was live says it had none: {text}"
    );
}

/// An item the recipient's inbox retires as `undeliverable` is never offered
/// again: a later injection finds the retired item. Its sender hears at once,
/// under the wire code for a delivery nothing will retry, with its own text,
/// not 48 hours later as a TTL expiry.
#[test]
fn a_peer_item_the_inbox_retires_undeliverable_bounces_to_its_sender_at_once() {
    let (store, sender, recipient) = registry_peer_fixture();
    let id = "pm_undeliverable";
    let queued = queue_registry_peer(&store, &sender, &recipient, id);
    let item = peer_item_for(&store, &recipient.agent_id, id);
    // The inbox sent it, and nothing confirmed the send within the bound.
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE inbox_item SET state='unconfirmed' WHERE item_id=?1",
                [&item],
            )
            .map(|_| ())
        })
        .unwrap();
    let created = store.inbox_get(&item).unwrap().unwrap().created_at_ms;
    let retired_at = created + crate::inbox::UNCONFIRMED_BOUND_MS;
    assert_eq!(
        store
            .inbox_reconcile_unconfirmed(retired_at)
            .unwrap()
            .undeliverable,
        1
    );
    let original = store
        .get_agent_delivery(&recipient.agent_id, id)
        .unwrap()
        .unwrap();
    assert_eq!(
        (original.bounced_at_ms, original.failure_reason.as_deref()),
        (Some(retired_at), Some("delivery_attempts_exhausted")),
        "the sender must hear when the inbox gives up, not at the TTL"
    );
    let bounce = store
        .get_agent_delivery(
            &sender.agent_id,
            &delivery_bounce_id(&recipient.agent_id, id),
        )
        .unwrap()
        .expect("the sender's bounce is queued");
    let body = serde_json::from_slice::<serde_json::Value>(&bounce.canonical_body_bytes).unwrap();
    assert_eq!(
        body["delivery_failure"]["reason"],
        "delivery_attempts_exhausted"
    );
    let text = body["content"].as_str().unwrap();
    assert!(
        !text.contains("five delivery attempts") && !text.contains("48 hours"),
        "the bounce must say the inbox gave up: {text}"
    );
    assert!(store
        .expire_agent_deliveries(queued + PEER_DELIVERY_TTL_MS)
        .unwrap()
        .is_empty());
}

fn point_primary_board_session(store: &AlfonsoCoreStore, session: &str) -> bool {
    let Ok(ResolveSessionAgent::Live(agent)) = store.resolve_live_agent_id_by_session_id(session)
    else {
        return false;
    };
    let Ok(Some(row)) = store.get_agent_row(&agent) else {
        return false;
    };
    if !matches!(row.role, AgentRole::Head | AgentRole::WorkspaceHead) {
        return false;
    }
    let Some(residence) = row.residence.as_ref() else {
        return false;
    };
    let Some(current) = residence_session_for_display(residence) else {
        return false;
    };
    current == session
        && store
            .board_caller_is_primary(&RoomIdentity::new(residence.harness.as_str(), current))
            .unwrap_or(false)
}

#[test]
fn primary_board_evidence_batch_matches_point_reads_for_both_registry_schemas() {
    for cut in [false, true] {
        let scratch = crate::ScratchDir::new(if cut {
            "primary-board-evidence-cut"
        } else {
            "primary-board-evidence-legacy"
        });
        let descriptor = dev_descriptor(
            if cut {
                "primary-board-evidence-cut"
            } else {
                "primary-board-evidence-legacy"
            },
            scratch.join("store.db").to_string_lossy(),
        );
        let store = if cut {
            crate::open_cut_migrated_for_tests(&descriptor)
        } else {
            crate::open_migrated_for_tests(&descriptor)
        }
        .unwrap()
        .with_test_scratch(scratch);
        for (agent, session, role) in [
            ("ag_primary", "ses_primary", AgentRole::Head),
            ("ag_invalid", "ses_invalid", AgentRole::Head),
            ("ag_moved", "ses_moved_new", AgentRole::Head),
            ("ag_ambiguous_head", "ses_ambiguous", AgentRole::Head),
            ("ag_ambiguous_hiree", "ses_ambiguous", AgentRole::Hiree),
            ("ag_managed", "ses_managed", AgentRole::Head),
            ("ag_assistant", "ses_assistant", AgentRole::Assistant),
            ("ag_ghost", "ses_ghost", AgentRole::Head),
        ] {
            store
                .seed_board_boot_agent_for_tests(agent, session, role)
                .unwrap();
        }
        store
            .with_conn(|conn| {
                let tx = crate::board_generations::transaction(conn)?;
                tx.execute(
                    "INSERT INTO manager_task(background_task_id,session_id,status_snapshot,time_created,time_updated)
                     VALUES('bg_managed','ses_managed','pending',1,1)",
                    [],
                )?;
                tx.commit()
            })
            .unwrap();
        for (session, directory, activity) in [
            ("ses_primary", "/projects/primary", 1),
            ("ses_moved_old", "/projects/old", 2),
            ("ses_moved_new", "/projects/moved", 3),
            ("ses_ambiguous", "/projects/ambiguous", 4),
            ("ses_managed", "/projects/managed", 5),
            ("ses_assistant", "/projects/assistant", 6),
            ("ses_ghost", "/nonexistent/raw-primary-path", 7),
            ("ses_invalid", "/projects/invalid", 8),
        ] {
            let identity =
                crate::ProjectIdentitySnapshot::new(directory, "fixture-project", false, None)
                    .unwrap();
            store
                .upsert_primary_session_evidence_with_project_identity(
                    session, directory, &identity, activity,
                )
                .unwrap();
        }

        let before = store.connection_access_call_count();
        let initial = store.list_primary_board_session_evidence().unwrap();
        assert_eq!(
            initial
                .iter()
                .map(|row| row.session_id.as_str())
                .collect::<Vec<_>>(),
            ["ses_primary", "ses_moved_new", "ses_ghost", "ses_invalid"],
            "cut={cut}: moved, ambiguous, managed and non-head sessions are excluded"
        );
        assert_eq!(
            store.connection_access_call_count() - before,
            1,
            "cut={cut}: one read snapshot for the whole batch"
        );

        for n in 0..20 {
            let agent = format!("ag_extra_{n}");
            let session = format!("ses_extra_{n}");
            store
                .seed_board_boot_agent_for_tests(&agent, &session, AgentRole::Head)
                .unwrap();
            let directory = format!("/projects/extra-{n}");
            let identity =
                crate::ProjectIdentitySnapshot::new(&directory, "fixture-project", false, None)
                    .unwrap();
            store
                .upsert_primary_session_evidence_with_project_identity(
                    &session,
                    &directory,
                    &identity,
                    100 + n,
                )
                .unwrap();
        }
        let before = store.connection_access_call_count();
        assert_eq!(
            store.list_primary_board_session_evidence().unwrap().len(),
            24
        );
        assert_eq!(
            store.connection_access_call_count() - before,
            1,
            "cut={cut}: read count does not grow with eligible sessions"
        );

        store
            .with_conn(|conn| {
                if cut {
                    conn.execute(
                        "UPDATE agent_identity_replica_agent SET tag='' WHERE agent_id='ag_invalid'",
                        [],
                    )
                } else {
                    conn.execute("UPDATE agent SET tag='' WHERE agent_id='ag_invalid'", [])
                }?;
                Ok(())
            })
            .unwrap();
        let expected: Vec<PrimarySessionEvidence> = store
            .list_primary_session_evidence()
            .unwrap()
            .into_iter()
            .filter(|candidate| point_primary_board_session(&store, &candidate.session_id))
            .collect();
        assert_eq!(expected.len(), 23, "cut={cut}: the corrupt row is refused");
        assert!(!expected.iter().any(|row| row.session_id == "ses_invalid"));
        let before = store.connection_access_call_count();
        assert_eq!(
            store.list_primary_board_session_evidence().unwrap(),
            expected,
            "cut={cut}: batch keeps point-read validity rules"
        );
        assert_eq!(store.connection_access_call_count() - before, 1);
    }
}
