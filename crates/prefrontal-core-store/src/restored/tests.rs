use std::{collections::BTreeSet, path::Path};

use prefrontal_core::manager::ManagerTaskStore;
use serde_json::json;

use super::{classes, *};
use crate::store_time::StoreTime;
use crate::ScratchDir;

mod piece_e;
mod settlement;
mod work;

const IMPLEMENTED: &[Area] = &[Area::Machine, Area::Rooms];
const INBOX_AREAS: &[Area] = &[Area::Questions, Area::Inbox, Area::Messages];

#[test]
fn mail_notice_restore_forgets_assignments_but_keeps_batch_outcomes() {
    use crate::mail_notice::{BatchReply, MailAssignment, MailNoticeAbout, SubmitRefusal};
    let root = ScratchDir::new("restored-mail-notice");
    let store = store(&root.join("store.db"));
    let about = MailNoticeAbout {
        assignment_id: "assigned".into(),
        revision: "1".into(),
        source: "gmail".into(),
        address: "billing@example.com".into(),
        count: 1,
        checked_at_ms: 30,
        reference: "ref".into(),
    };
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "INSERT INTO agent_identity_replica_agent(agent_id,name,name_version,
                   name_normalization_version,tag,labels_json,role,project_id,
                   created_at_ms,updated_at_ms,generation,row_json)
                 VALUES ('head','Head',1,1,'head','[]','head','project-head',1,1,1,'{}')",
                [],
            )
        })
        .unwrap();
    store
        .replace_mail_assignments(
            &[MailAssignment {
                assignment_id: about.assignment_id.clone(),
                agent_id: "head".into(),
                source: about.source.clone(),
                module_id: "plexus".into(),
                address: about.address.clone(),
                revision: about.revision.clone(),
            }],
            30,
        )
        .unwrap();
    store
        .submit_mail_notice("waiting", &about, 31)
        .unwrap()
        .unwrap();
    store.close_mail_notice("closed", 32).unwrap();
    let report = store
        .put_to_rest_areas(&restored(true, None), INBOX_AREAS, &mut |_| {})
        .unwrap();
    assert!(
        report.retired_items.is_empty(),
        "the restore must not announce old Mail"
    );
    assert_eq!(
        scalar::<i64>(&store, "SELECT count(*) FROM mail_assignment"),
        0
    );
    assert_eq!(
        store.submit_mail_notice("new", &about, 41).unwrap(),
        Err(SubmitRefusal::AssignmentsUnknown)
    );
    assert_eq!(
        store.read_mail_notice("waiting").unwrap(),
        BatchReply::Withdrawn { accepted_at_ms: 31 }
    );
    assert_eq!(
        store.read_mail_notice("closed").unwrap(),
        BatchReply::Closed
    );
}

#[test]
fn restored_questions_messages_and_sleep_stay_quiet_until_wake() {
    use crate::inbox::{self, DndLayerKey, InboxContext, InboxTarget, MoveHoldOwner};
    use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};

    let root = ScratchDir::new("restored-inbox");
    let store = store(&root.join("store.db"));
    store.with_board_write_for_test(|c| {
        let rows =
        "INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state)
           VALUES('old-machine','local','local');
         INSERT INTO agent_identity_replica_agent(agent_id,name,name_version,name_normalization_version,tag,labels_json,
           role,project_id,workspace_id,created_at_ms,updated_at_ms,generation,row_json)
         VALUES ('head','Head',1,1,'head','[]','head','project-head',NULL,1,1,1,'{}'),
                ('other','Other',1,1,'other','[]','workspace_head',NULL,'workspace-other',1,1,2,'{}'),
                ('legacy','Legacy',1,1,'legacy','[]','assistant',NULL,NULL,1,1,3,'{}');
         INSERT INTO agent_residence(agent_id,residence_machine_id,residence_harness,residence_address_json,
           residence_epoch,residence_state,updated_at_ms)
         VALUES ('head','old-machine','opencode2','{\"project_root\":\"/fixture\",\"session\":\"ses_head\"}',1,'live',10),
                ('other','old-machine','opencode','{\"version\":1,\"server\":\"fixture\",\"session\":\"other-chat\"}',1,'live',10),
                ('legacy','old-machine','opencode','{\"version\":1,\"server\":\"fixture\",\"session\":\"legacy-chat\"}',1,'live',10);
         INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms) VALUES('head','held_here',1,10);
         INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,
           model_json,plan_json,plan_identity,adopted_at_ms,created_at_ms,updated_at_ms)
         VALUES('head','thalamus-harness','opencode2','ses_head','/fixture','{}','{}','plan',10,10,10);";
        for statement in rows.split_terminator(';') {
            c.execute(statement, []).unwrap_or_else(|error| panic!("seed {statement}: {error}"));
        }
        Ok(())
    }).unwrap();
    store
        .inbox_dnd_set_for(
            &DndLayerKey::MoveHold("head".into()),
            Some(1_000),
            10,
            MoveHoldOwner::Person,
        )
        .unwrap()
        .unwrap();
    store
        .inbox_dnd_set_for(
            &DndLayerKey::MoveHold("head".into()),
            Some(2_000),
            11,
            MoveHoldOwner::Restart,
        )
        .unwrap()
        .unwrap();
    store
        .inbox_dnd_set(&DndLayerKey::AgentSelf("other".into()), 1_000, 12)
        .unwrap()
        .unwrap();
    store
        .inbox_dnd_set(&DndLayerKey::UserAgent("other".into()), 1_000, 13)
        .unwrap()
        .unwrap();
    let target = InboxTarget::Head("head".into());
    let post = |family, key: &str, body: &str, now| {
        store
            .with_board_write_for_test(|c| {
                Ok(inbox::item::insert_tx(
                    c,
                    &InboxContext::core(family, Attention::Wake),
                    &target,
                    &Notice::new(
                        key.to_owned(),
                        Content::text(body.to_owned()),
                        Attention::Wake,
                    ),
                    &[],
                    now,
                )?
                .unwrap()
                .item_id
                .unwrap())
            })
            .unwrap()
    };
    let old = post("worker_notice", "old-item", "A report\nfrom before", 20);
    store.with_conn(|c| c.execute_batch(
        "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,asker_agent_id,question,
            asked_at,default_decision,silence_policy_json,form_title,form_round)
         VALUES ('ask_one','user','head-chat','head','Do it?',20,'Yes','{\"mode\":\"veto_window\",\"effectiveAutonomy\":0.6}','Choose',1),
                ('ask_due','user','head-chat','head','Continue?',21,'Yes','{\"mode\":\"veto_window\",\"waitUntil\":30,\"effectiveAutonomy\":0.6}',NULL,NULL),
                ('ask_two','supervisor','other-chat','other','Ask the head?',21,NULL,NULL,NULL,NULL);
         INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,asker_agent_id,question,
            asked_at,purpose,blocking,silence_policy_json)
         VALUES ('ask_campaign','user','other-chat','other','Start the campaign?',22,'campaign_approval',1,'{\"mode\":\"block\",\"effectiveAutonomy\":0.0}');
         INSERT INTO ask_kept_for_later(request_id,at_ms) VALUES('ask_one',22);
         INSERT INTO tool_permission_notice(elicitation_id,purpose,round,body_json,created_at)
           VALUES('el_example','user_ask',1,'{\"purpose\":\"user_ask\"}',22);
         INSERT INTO peer_messages(id,from_name,to_name,body,created_at,sender_agent_id,recipient_agent_id,claim_id,claimed_at)
           VALUES('pm_queued','Other','Head','Keep my message',23,'other','head','sending',24);
         INSERT INTO agent_delivery(agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,urgency,state,
           accepted_disposition,committed_order,queued_at_ms,expires_at_ms)
           VALUES('head','pm_queued',lower(hex(zeroblob(32))),x'7b7d','normal','accepted_queued','queued',1,23,30);
         INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,residence_epoch,
            delivery_mode,phase,created_at_ms) VALUES ('inbox-test','send-test','head','head','wake','opencode','{}',1,'prompt','sending',25);
         UPDATE inbox_item SET state='in_flight',attempt_id='inbox-test' WHERE idempotency_key='old-item';"
    )).unwrap();
    store
        .with_conn(|c| {
            let peer = inbox::record_delivery_conn(c, "head", "pm_queued", 24)?.unwrap();
            c.execute(
                "UPDATE inbox_item SET state='in_flight',attempt_id='inbox-test' WHERE item_id=?1",
                [&peer],
            )?;
            Ok(())
        })
        .unwrap();
    let restore = restored(true, None);
    assert_eq!(
        store.due_user_veto_request_ids(restore.now, 10).unwrap(),
        ["ask_due"]
    );
    store
        .put_to_rest_areas(&restore, INBOX_AREAS, &mut |_| {})
        .unwrap();
    assert_eq!(scalar::<i64>(&store, "SELECT count(*) FROM ask_requests WHERE canceled_at=40 AND auto_proceeded_at IS NULL AND silence_policy_json IS NULL AND resolution='closed: this computer was brought back from a backup'"), 3);
    assert!(store
        .due_user_veto_request_ids(restore.now, 10)
        .unwrap()
        .is_empty());
    assert_eq!(
        scalar::<i64>(
            &store,
            "SELECT canceled_at FROM ask_requests WHERE request_id='ask_campaign'"
        ),
        40
    );
    assert_eq!(
        scalar::<i64>(&store, "SELECT count(*) FROM ask_kept_for_later"),
        0
    );
    assert_eq!(
        scalar::<i64>(
            &store,
            "SELECT count(*) FROM tool_permission_notice WHERE purpose='withdrawn' AND delivered=1"
        ),
        1
    );
    assert_eq!(
        scalar::<String>(
            &store,
            "SELECT phase FROM inbox_attempt WHERE attempt_id='inbox-test'"
        ),
        "abandoned"
    );
    assert_eq!(
        scalar::<String>(
            &store,
            "SELECT retired_reason FROM inbox_item WHERE idempotency_key='old-item'"
        ),
        "obsolete"
    );
    assert_eq!(scalar::<String>(&store, "SELECT body FROM peer_messages WHERE id='pm_queued' AND read_at IS NULL AND discarded_at IS NULL AND delivered_at IS NULL AND claim_id IS NULL"), "Keep my message");
    assert!(!store
        .agent_delivery_due_for_expiry("head", "pm_queued", 55)
        .unwrap());
    assert!(store
        .load_queued_agent_delivery_body("head", "pm_queued")
        .unwrap()
        .is_none());
    assert_eq!(
        store
            .with_conn(|c| crate::bus_peer::backfill(c, 56))
            .unwrap(),
        0
    );
    let reader = crate::peer_messages::PeerInboxRecipient {
        agent_id: "head".into(),
        name: "Head".into(),
    };
    let readable = store
        .get_inbox_message_for_recipient("pm_queued", "head-chat", "project-head", &reader)
        .unwrap()
        .unwrap();
    assert_eq!(readable.body, "Keep my message");
    assert!(store
        .mark_read_for_recipient("pm_queued", "head-chat", "project-head", &reader, 57)
        .unwrap());
    assert_eq!(scalar::<i64>(&store, "SELECT count(*) FROM inbox_alarm"), 0);
    assert_eq!(
        scalar::<i64>(
            &store,
            "SELECT count(*) FROM inbox_move_hold_claim WHERE claim='person' AND until_ms IS NULL"
        ),
        2
    );
    assert_eq!(
        scalar::<i64>(
            &store,
            "SELECT set_at_ms FROM inbox_move_hold_claim WHERE agent_id='head'"
        ),
        10
    );
    let layers = store.inbox_dnd_layers_for("head").unwrap();
    let sleep = layers
        .iter()
        .find(|layer| layer.key == DndLayerKey::MoveHold("head".into()))
        .unwrap();
    assert_eq!(sleep.held_by.len(), 1);
    assert_eq!(sleep.held_by[0].claim, MoveHoldOwner::Person);
    assert_eq!(sleep.held_by[0].until_ms, None);
    assert_eq!(
        scalar::<i64>(
            &store,
            "SELECT count(*) FROM inbox_dnd_layer WHERE layer='agent_self'"
        ),
        0
    );
    assert_eq!(
        scalar::<i64>(
            &store,
            "SELECT count(*) FROM inbox_dnd_layer WHERE layer='user_agent'"
        ),
        1
    );
    assert_eq!(
        scalar::<i64>(
            &store,
            "SELECT count(*) FROM inbox_dnd_interval WHERE ended_at_ms IS NULL"
        ),
        2
    );
    assert_eq!(
        store
            .put_to_rest_areas(&restore, INBOX_AREAS, &mut |_| {})
            .unwrap(),
        PutToRest::default()
    );
    assert_eq!(
        scalar::<i64>(
            &store,
            "SELECT count(*) FROM inbox_item WHERE family='computer_restored'"
        ),
        2
    );

    let newer = post("review", "new-item", "A report from after", 41);
    store
        .inbox_dnd_clear_for(
            &DndLayerKey::MoveHold("head".into()),
            42,
            MoveHoldOwner::Person,
        )
        .unwrap();
    let releases = store.inbox_open_releases_for("head").unwrap();
    let [release] = releases.as_slice() else {
        panic!("expected one release: {releases:?}")
    };
    let observation = inbox::ActivityObservation {
        boot_id: "here".into(),
        sequence: 1,
        idle: true,
        capabilities: json!({}),
    };
    store
        .with_read(|c| {
            assert!(
                inbox::claim::residence(c, &target)?.is_some(),
                "fixture head must have a readable runner residence"
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store
            .inbox_claim(&inbox::InboxClaim {
                target: target.clone(),
                candidate_ids: vec![old, newer],
                trigger: inbox::ClaimTrigger::Wake,
                expected_residence_epoch: 1,
                observation: observation.clone(),
                ride_only_ids: vec![],
                now_ms: 43,
            })
            .unwrap(),
        inbox::ClaimReply::NothingClaimable
    );
    let claim_release = || {
        store
            .inbox_release_claim(&inbox::ReleaseClaim {
                release_id: release.release_id.clone(),
                expected_residence_epoch: 1,
                observation: observation.clone(),
                now_ms: 43,
            })
            .unwrap()
    };
    // Awake isn't enough: this computer must also know that the Fonso lives here, its folder
    // must be allowed again, and its runner must have answered about the chat.
    assert_eq!(claim_release(), inbox::ReleaseClaimReply::Busy);
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms)
                 VALUES('head','held_here',1,41)",
                [],
            )?;
            c.execute(
                "DELETE FROM module_config WHERE key='restore_head_folder:head'",
                [],
            )?;
            let mut marker = super::read_marker(c)?.unwrap();
            marker
                .chats
                .agents
                .insert("head".into(), RestoreAbortAnswer::NothingHeld);
            super::marker::write(c, &marker, 42)
        })
        .unwrap();
    let claim = claim_release();
    let inbox::ReleaseClaimReply::Claimed(claim) = claim else {
        panic!("expected restore release: {claim:?}")
    };
    assert_eq!(claim.items.len(), 1);
    assert_eq!(claim.items[0].family, INBOX_FAMILY);
    let text: String = scalar(&store, "SELECT json_extract(notice_json,'$.content.text') FROM inbox_item WHERE target_id='head' AND family='computer_restored'");
    assert!(text.contains("- pm_queued from Other, 1970-01-01 00:00:00: read it with peer_inbox(action=\"read\", pmid=\"pm_queued\")"));
    assert!(text.contains("- Worker notice, 1970-01-01 00:00:00: \"A report from before\""));
    assert!(text.contains("- ask_one \"Do it?\""));
}

fn store(path: &Path) -> AlfonsoCoreStore {
    crate::open_cut_migrated_for_tests(&crate::dev_descriptor("restored", path.to_string_lossy()))
        .unwrap()
}

fn restored(this_computer: bool, here: Option<&Path>) -> Restored<'_> {
    Restored {
        run: "copy-run",
        document_sha256: None,
        old_name: "Old computer",
        old_machine_id: "old-machine",
        copied_at_ms: 20,
        this_computer,
        here,
        gone_fonsos: &[],
        now: 40,
    }
}

#[test]
fn table_classes_match_both_migrated_databases() {
    let root = ScratchDir::new("restore-classes");
    let store = store(&root.join("store.db"));
    store
        .with_conn(|live| {
            assert_classes(live, classes::TABLES)?;
            let archive = crate::payload_archive::open_archive_for_test(live)?;
            assert_classes(&archive, classes::ARCHIVE_TABLES)
        })
        .unwrap();
}

fn assert_classes(conn: &Connection, list: &[(classes::Class, &[&str])]) -> rusqlite::Result<()> {
    let mut classified = BTreeSet::new();
    for &table in list.iter().flat_map(|(_, names)| *names) {
        assert!(classified.insert(table), "{table} has more than one class");
    }
    let actual = conn
        .prepare(
            "SELECT name FROM sqlite_schema WHERE type='table' AND substr(name,1,7)<>'sqlite_'",
        )?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let actual: BTreeSet<&str> = actual.iter().map(String::as_str).collect();
    let missing: Vec<_> = actual.difference(&classified).collect();
    let stale: Vec<_> = classified.difference(&actual).collect();
    assert!(
        missing.is_empty() && stale.is_empty(),
        "tables without classes: {missing:?}; classes for missing tables: {stale:?}"
    );
    Ok(())
}

fn seed(store: &AlfonsoCoreStore) {
    store.with_conn(|conn| {
        // The fixture writes related rows directly, rather than through the domain writers.
        // Check the completed fixture before committing, then re-enable enforcement.
        conn.pragma_update(None, "foreign_keys", false)?;
        let tx = conn.unchecked_transaction()?;
        let seed_sql = "INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state)
             VALUES ('old-machine','local','local');
             INSERT INTO machine_binding(machine_id,binding_kind,pairing_state)
             VALUES ('other-machine','remote','never_paired');
             INSERT INTO agent_identity_replica_agent
                 (agent_id,name,name_version,name_normalization_version,tag,labels_json,role,
                  created_at_ms,updated_at_ms,generation,row_json)
             VALUES ('local-head','Local',1,1,'local','[]','head',1,1,1,'{}'),
                    ('remote-head','Remote',1,1,'remote','[]','head',1,1,2,'{}');
             INSERT INTO agent_residence VALUES
                ('remote-head','other-machine','broca','{\"session\":\"remote\"}',2,'live',10);
             INSERT INTO agent_residence
             SELECT 'local-head',machine_id,'broca','{\"session\":\"local\"}',1,'migrating',10
             FROM machine_binding WHERE binding_kind='local';
             INSERT INTO residence_flip(agent_id,flip_id,canonical_input_hash,starting_epoch,
                source_machine_id,source_harness,source_address_json,destination_machine_id,
                destination_harness,destination_address_json,mode,phase,started_at_ms,updated_at_ms)
             SELECT 'local-head','flip',lower(hex(zeroblob(32))),1,residence_machine_id,
                residence_harness,residence_address_json,'other-machine','broca','{}','graceful','prepared',5,5
             FROM agent_residence WHERE agent_id='local-head';
             INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms,holder_box)
             VALUES ('local-head','held_here',5,12,'old-box'),('remote-head','held_elsewhere',8,12,'other-box');
             INSERT INTO bus_outbox(msg_id,family,object_kind,object_key,created_at)
             VALUES ('out-1','room','post','out-key',12);
             INSERT INTO bus_reader_position(stream,ack_floor) VALUES ('EVENT',16);
             INSERT INTO write_ledger_process_minutes VALUES (1,20,30);
             INSERT INTO module_config VALUES
                 ('worktrees','{}',1),('remote_exec:/old','{}',1),
                 ('standalone-retry-launches','{}',1),('consent_client/v1','{}',1),
                 ('store_time','{\"at\":10,\"computer\":\"old-machine\"}',10);
             INSERT INTO push_phone_absence VALUES ('backup-phone',11);
             INSERT INTO room_hub_store(singleton,box_id,received_through) VALUES (1,'old-box',30)
             ON CONFLICT(singleton) DO UPDATE SET box_id='old-box',received_through=30;
             INSERT INTO rooms(room_id,title,created_by_harness,created_by_session_id,state,min_quorum,
                 start_deadline_at,entry_grace_ms,stage_timeout_ms,adjourn_deadline_ms,max_meeting_lifetime_ms,
                 start_policy,created_at,updated_at,state_changed_at,hub_mode)
             VALUES ('shared','Shared','broca','local','open',1,1,1,1,1,1,'manual',1,1,1,'hub'),
                    ('local','Local','broca','local','open',1,1,1,1,1,1,'manual',1,1,1,'local'),
                    ('creating','Creating','broca','local','open',1,1,1,1,1,1,'manual',1,1,1,'hub');
             INSERT INTO room_members(room_id,member_key,harness,session_id,role,rsvp,ack_cursor,
                 created_at,updated_at,agent_id)
             VALUES ('shared','local-seat','broca','local','member','yes',1,1,1,'local-head'),
                    ('local','local-seat','broca','local','member','yes',1,1,1,'local-head'),
                    ('creating','local-seat','broca','local','member','yes',0,1,1,'local-head');
             INSERT INTO room_hub_subject(room_id,subject,received_through)
             VALUES ('shared','shared-subject',23),('creating','creating-subject',0);
             INSERT INTO room_hub_residence VALUES ('local-head','old-box',5,2);
             INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at,event_id,hub_seq)
             VALUES ('shared',1,'post','agent','{}',1,'numbered',23),
                    ('shared',2,'post','agent','{}',2,'unsent',NULL),
                    ('local',1,'post','agent','{}',1,'local-post',NULL);
             INSERT INTO room_hub_receipt VALUES ('shared','numbered',23,'origin');
             INSERT INTO room_board_post_pending VALUES ('shared',2,'[]');
             INSERT INTO room_hub_request(room_id,caller_key,send_id,event_id,fingerprint,outcome)
             VALUES ('shared','head','one','unsent','f1','sending'),
                    ('shared','head','two','numbered','f2','committed'),
                    ('shared','head','three','refused','f3','rejected'),
                     ('creating','head','four','create','f4','sending');";
        for statement in seed_sql.split_terminator(';') {
            tx.execute(statement, []).unwrap_or_else(|error| panic!("seed {statement}: {error}"));
        }
        let record = json!({
            "event_id": "unsent", "room_id": "shared", "origin_box": "old-box", "created_at": 10,
            "payload": {"kind": "post", "author": {"harness": "broca", "sessionId": "local"},
                        "author_agent_id": "local-head", "input": {"text": "é".repeat(205)}, "urgent": false}
        });
        tx.execute(
            "INSERT INTO room_hub_pending(local_seq,room_id,event_id,payload_json,outbox_seq)
             SELECT 1,'shared','unsent',?1,outbox_seq FROM bus_outbox WHERE msg_id='out-1'",
             [record.to_string()]).expect("seed unnumbered post");
        tx.execute_batch(
            "INSERT INTO room_hub_pending(local_seq,room_id,event_id,payload_json,rejected)
             VALUES (2,'shared','refused','{}',1),
                    (3,'creating','create','{\"created_at\":12,\"payload\":{\"kind\":\"state\",\"command\":{\"command\":\"create\",\"input\":{\"chairAgentId\":\"local-head\"}}}}',0);",
        ).expect("seed create and rejected write");
        check_foreign_keys(&tx)?;
        tx.commit()?;
        conn.pragma_update(None, "foreign_keys", true)
    }).unwrap();
}

fn scalar<T: rusqlite::types::FromSql>(store: &AlfonsoCoreStore, sql: &str) -> T {
    store
        .with_read(|conn| conn.query_row(sql, [], |row| row.get(0)))
        .unwrap()
}

#[test]
fn new_computer_restores_rooms_machine_and_here_rows_once() {
    let root = ScratchDir::new("restore-copy");
    let here_root = root.join("here #1%");
    std::fs::create_dir(&here_root).unwrap();
    let here_path = here_root.join("store.db");
    let here = store(&here_path);
    here.with_conn(|c| c.execute_batch(
        "INSERT INTO push_phone_absence VALUES ('here-phone',22);
         INSERT INTO push_sender_key_ack(phone_fingerprint,key_id,acknowledged_at)
         VALUES ('here-phone','0123456789abcdef',22);
         INSERT INTO module_config VALUES ('remote_exec:/here','true',22),('worktrees','false',22);",
    )).unwrap();
    let backup = store(&root.join("copy.db"));
    seed(&backup);

    let mut progress = Vec::new();
    let report = backup
        .put_to_rest_areas(&restored(false, Some(&here_path)), IMPLEMENTED, &mut |n| {
            progress.push(n)
        })
        .unwrap();
    assert_eq!(progress, vec![1, 2, 3, 4, 5, 6]);
    assert_eq!(report.counts[&Area::Rooms], 3);
    assert_eq!(report.counts[&Area::Machine], 4);
    assert_eq!(report.dropped_room_posts.len(), 1);
    let post = &report.dropped_room_posts[0];
    assert_eq!(post.room_id, "shared");
    assert_eq!(post.author.session_id, "local");
    assert_eq!(post.author_agent_id.as_deref(), Some("local-head"));
    assert_eq!(post.text, "é".repeat(200));
    assert_eq!(
        report.dropped_room_writes,
        [DroppedRoomWrite {
            room_id: "creating".into(),
            room_title: "Creating".into(),
            kind: "create".into(),
            agent_id: Some("local-head".into()),
            invitee_name: None,
            at_ms: 12,
        }]
    );

    assert_eq!(
        scalar::<i64>(
            &backup,
            "SELECT count(*) FROM machine_binding WHERE binding_kind='remote'"
        ),
        0
    );
    assert_eq!(
        scalar::<i64>(
            &backup,
            "SELECT count(*) FROM machine_binding WHERE binding_kind='local'"
        ),
        1
    );
    assert_eq!(
        scalar::<Option<String>>(
            &backup,
            "SELECT residence_state FROM agent_residence WHERE agent_id='remote-head'"
        ),
        None
    );
    assert_eq!(
        scalar::<String>(
            &backup,
            "SELECT residence_state FROM agent_residence WHERE agent_id='local-head'"
        ),
        "live"
    );
    assert_eq!(
        scalar::<i64>(&backup, "SELECT count(*) FROM residence_flip"),
        0
    );
    for table in [
        "bus_outbox",
        "bus_reader_position",
        "write_ledger_process_minutes",
        "entorhinal_residence",
        "room_board_post_pending",
    ] {
        assert_eq!(
            scalar::<i64>(&backup, &format!("SELECT count(*) FROM {table}")),
            0,
            "{table}"
        );
    }
    assert_eq!(
        scalar::<String>(&backup, "SELECT phone_fingerprint FROM push_phone_absence"),
        "here-phone"
    );
    assert_eq!(
        scalar::<String>(&backup, "SELECT key_id FROM push_sender_key_ack"),
        "0123456789abcdef"
    );
    assert_eq!(
        scalar::<i64>(&here, "SELECT count(*) FROM push_phone_absence"),
        1
    );
    assert_eq!(
        backup
            .load_module_config("remote_exec:/here")
            .unwrap()
            .as_deref(),
        Some("true")
    );
    assert_eq!(
        backup.load_module_config("worktrees").unwrap().as_deref(),
        Some("{}")
    );
    for key in [
        "remote_exec:/old",
        "standalone-retry-launches",
        "consent_client/v1",
    ] {
        assert_eq!(backup.load_module_config(key).unwrap(), None, "{key}");
    }

    assert_eq!(
        scalar::<Option<String>>(&backup, "SELECT box_id FROM room_hub_store"),
        None
    );
    assert_eq!(
        scalar::<i64>(&backup, "SELECT received_through FROM room_hub_store"),
        30
    );
    assert_eq!(
        scalar::<i64>(
            &backup,
            "SELECT received_through FROM room_hub_subject WHERE room_id='shared'"
        ),
        23
    );
    assert_eq!(
        scalar::<i64>(
            &backup,
            "SELECT hub_seq FROM room_hub_receipt WHERE event_id='numbered'"
        ),
        23
    );
    assert_eq!(
        scalar::<i64>(
            &backup,
            "SELECT count(*) FROM room_hub_request WHERE outcome='sending'"
        ),
        0
    );
    assert_eq!(
        scalar::<i64>(&backup, "SELECT count(*) FROM room_hub_request"),
        2
    );
    assert_eq!(
        scalar::<String>(&backup, "SELECT event_id FROM room_hub_pending"),
        "refused"
    );
    assert_eq!(
        scalar::<i64>(
            &backup,
            "SELECT count(*) FROM rooms WHERE room_id='creating'"
        ),
        0
    );
    assert_eq!(
        scalar::<i64>(
            &backup,
            "SELECT count(*) FROM room_members WHERE room_id='creating'"
        ),
        0
    );
    assert_eq!(
        scalar::<String>(
            &backup,
            "SELECT event_id FROM room_events WHERE room_id='local'"
        ),
        "local-post"
    );
    assert_eq!(
        scalar::<String>(
            &backup,
            "SELECT event_id FROM room_events WHERE room_id='shared'"
        ),
        "numbered"
    );
    assert_eq!(
        scalar::<i64>(
            &backup,
            "SELECT left_generation FROM room_hub_takeover WHERE agent_id='local-head'"
        ),
        5
    );
    assert_eq!(
        scalar::<i64>(
            &backup,
            "SELECT hub_seq FROM room_hub_told WHERE catch_up=1 AND room_id='shared'"
        ),
        23
    );
    assert_eq!(
        scalar::<i64>(
            &backup,
            "SELECT count(*) FROM room_hub_told WHERE room_id='local'"
        ),
        0
    );
    assert_eq!(
        scalar::<i64>(&backup, "SELECT count(*) FROM pragma_foreign_key_check"),
        0
    );

    let marker = backup.restored_marker().unwrap().unwrap();
    assert_eq!(marker.run, "copy-run");
    assert_eq!(marker.restored_at_ms, 40);
    assert!(!marker.is_finished());
    assert_eq!(
        backup.store_time().unwrap(),
        Some(StoreTime {
            at: 40,
            computer: None
        })
    );
    progress.clear();
    let unavailable = root.join("irrelevant.db");
    let mut same_run = restored(false, Some(&unavailable));
    same_run.now = 90;
    assert_eq!(
        backup
            .put_to_rest_areas(&same_run, IMPLEMENTED, &mut |n| progress.push(n))
            .unwrap(),
        PutToRest::default()
    );
    assert_eq!(backup.restored_marker().unwrap(), Some(marker));
    assert!(progress.is_empty());
}

#[test]
fn same_computer_drops_unnumbered_writes_without_changing_its_identity() {
    let root = ScratchDir::new("restore-same-computer");
    let backup = store(&root.join("store.db"));
    seed(&backup);
    backup.with_conn(|conn| conn.execute_batch(
        "INSERT INTO room_hub_switch(room_id,staged_n,published_n,published_hub_seq,staged_through_seq)
         VALUES ('shared',2,1,23,5);
         INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at,event_id)
         VALUES ('shared',5,'post','agent','{}',2,'not-yet-copied');",
    )).unwrap();
    let report = backup
        .put_to_rest_areas(&restored(true, None), IMPLEMENTED, &mut |_| {})
        .unwrap();
    assert_eq!(report.counts[&Area::Machine], 0);
    assert_eq!(report.dropped_room_posts.len(), 1);
    assert_eq!(report.dropped_room_writes.len(), 1);
    assert_eq!(
        scalar::<String>(&backup, "SELECT box_id FROM room_hub_store"),
        "old-box"
    );
    assert_eq!(
        scalar::<String>(
            &backup,
            "SELECT residence_machine_id FROM agent_residence WHERE agent_id='remote-head'"
        ),
        "other-machine"
    );
    assert_eq!(
        scalar::<i64>(&backup, "SELECT count(*) FROM entorhinal_residence"),
        0
    );
    assert_eq!(
        scalar::<i64>(&backup, "SELECT count(*) FROM room_hub_takeover"),
        0
    );
    assert_eq!(
        scalar::<i64>(&backup, "SELECT count(*) FROM push_phone_absence"),
        0
    );
    assert_eq!(
        scalar::<i64>(
            &backup,
            "SELECT count(*) FROM room_events WHERE event_id='unsent'"
        ),
        0
    );
    assert_eq!(scalar::<i64>(&backup, "SELECT staged_through_seq FROM room_hub_switch WHERE staged_n=published_n AND published_hub_seq=23"), 1);
    assert_eq!(scalar::<i64>(&backup, "SELECT count(*) FROM bus_outbox"), 0);
}

#[test]
fn foreign_key_check_rolls_back_the_marker_and_the_emptying() {
    let root = ScratchDir::new("restore-fk-check");
    let backup = store(&root.join("store.db"));
    seed(&backup);
    backup
        .with_conn(|conn| {
            conn.pragma_update(None, "foreign_keys", false)?;
            let inserted = conn.execute(
                "INSERT INTO room_snapshot_checkpoints VALUES ('orphan',1,1,'{}',1)",
                [],
            );
            conn.pragma_update(None, "foreign_keys", true)?;
            inserted
        })
        .unwrap();

    let error = backup
        .put_to_rest_areas(&restored(false, None), IMPLEMENTED, &mut |_| {})
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("restore_foreign_key_check:room_snapshot_checkpoints:rooms"),
        "{error}"
    );
    assert_eq!(backup.restored_marker().unwrap(), None);
    assert_eq!(
        backup.store_time().unwrap(),
        Some(StoreTime {
            at: 10,
            computer: Some("old-machine".into())
        })
    );
    assert_eq!(
        scalar::<i64>(
            &backup,
            "SELECT count(*) FROM bus_outbox WHERE msg_id='out-1'"
        ),
        1
    );
    assert_eq!(
        scalar::<String>(&backup, "SELECT phone_fingerprint FROM push_phone_absence"),
        "backup-phone"
    );
}
