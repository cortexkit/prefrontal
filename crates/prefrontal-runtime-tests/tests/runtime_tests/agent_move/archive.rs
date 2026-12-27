use super::carried_content::{export, inbox, persona_inputs};
use super::incoming::{receive, receive_request, Receiver};
use super::*;
use cortexkit_role_agent_inbox::read::ItemState;
use prefrontal_core_store::inbox::{BytesCommit, BytesReply, ReceiptOutcome, RenderedMember};

const VECTORS: &str = include_str!(
    "../../../../../test-vectors/prefrontal-agent-data-v1/agent-data-0.4.0-archive.json"
);

fn vectors() -> Value {
    serde_json::from_str(VECTORS).unwrap()
}

fn archive_request(cut: &str) -> Value {
    let mut params = vectors()["release"].clone();
    params["refs"] = request(cut)["refs"].clone();
    params["cutId"] = json!(cut);
    params
}

fn restore_request(source: &str) -> Value {
    let mut params = request(OTHER_CUT);
    params["sourceCutId"] = json!(source);
    params
}

pub(super) async fn release(rig: &Rig, door: &Door) {
    assert_eq!(
        rig.call(door, "agent_data.release", &archive_request(CUT))
            .await
            .unwrap(),
        json!({"enforced":true})
    );
}

pub(super) fn archived(rig: &Rig) {
    rig.store.set_entorhinal_residence_current(true);
    rig.sql("UPDATE entorhinal_residence SET status='archived',epoch=42 WHERE agent_id='head'");
}

fn claim(rig: &Rig, ids: &[String], epoch: i64, sequence: i64) -> ClaimReply {
    rig.store
        .inbox_claim(&InboxClaim {
            target: InboxTarget::Head(AGENT.into()),
            candidate_ids: ids.to_vec(),
            trigger: ClaimTrigger::UserInput,
            expected_residence_epoch: epoch,
            observation: ActivityObservation {
                boot_id: "archive-fixture".into(),
                sequence,
                idle: true,
                capabilities: json!({}),
            },
            ride_only_ids: vec![],
            now_ms: 100 + sequence,
        })
        .unwrap()
}

pub(super) async fn import(rig: &Rig, door: &Door, receiver: &Receiver) {
    assert_eq!(
        rig.call(door, "agent_data.diverged", &request(OTHER_CUT))
            .await
            .unwrap()["refs"][0]["state"],
        "at_cut"
    );
    receive(rig, door, receiver, "agent_data.import", OTHER_CUT)
        .await
        .unwrap();
    rig.sql("UPDATE entorhinal_residence SET status='held_here',epoch=43 WHERE agent_id='head'");
}

fn seed_archived_head_content(rig: &Rig) {
    rig.sql(r#"INSERT INTO runner_head_plan VALUES
            ('old-plan','plan',CAST('{"senders":[{"templates":"old-bundle"}]}' AS BLOB),'[0]');
        INSERT INTO runner_head_template_bundle VALUES ('old-bundle',CAST('[{"template":"old"}]' AS BLOB));
        INSERT INTO runner_head_plan_bundle VALUES ('old-plan','old-bundle');
        INSERT INTO runner_head_text_item VALUES ('old-text',X'5B5D');
        INSERT INTO runner_head_state(agent_id,applied_ref,applied_system_text_key,state_json)
            VALUES ('head',0,'old-text','{}');
        INSERT INTO runner_head_journal(agent_id,generation,plan_identity,plan_key,outcome,effects_json,immediate)
            VALUES ('head',0,'plan','old-plan','accepted','{}',0);"#);
}

fn archived_head_content_count(rig: &Rig) -> i64 {
    rig.conn()
        .query_row(
            "SELECT (SELECT count(*) FROM runner_head_plan WHERE content_key='old-plan')
                  + (SELECT count(*) FROM runner_head_text_item WHERE content_key='old-text')
                  + (SELECT count(*) FROM runner_head_template_bundle WHERE content_key='old-bundle')",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

#[tokio::test]
async fn restore_reattaches_kept_head_and_delivers_carried_and_local_items_once() {
    let rig = Rig::new();
    rig.sql("INSERT INTO agent_configuration (agent_id,persona_id,revision,updated_at_ms,updated_by,autonomy_level,autonomy_only)
        VALUES ('head','persona',1,10,'person',0.4,1)");
    persona_inputs(&rig);
    rig.sql("INSERT INTO persona_active_revision VALUES ('agent:head','head','fixture-persona','fixture-activation',10);");
    let carried = inbox(&rig, "ordinary", "carried by archive", json!({}));
    let (header, door) = export(&rig, CUT).await;
    let post_cut = inbox(&rig, "ordinary", "post-cut", json!({}));
    archived(&rig);
    release(&rig, &door).await;
    door.restore(OTHER_CUT, Some(CUT));
    let room = inbox(&rig, "room_post", "room during archive", json!({}));
    assert!(rig.store.inbox_get(&carried).unwrap().is_none());
    assert_eq!(
        rig.store.inbox_get(&post_cut).unwrap().unwrap().state,
        ItemState::Pending
    );
    let ids = [carried, post_cut, room];
    assert!(!matches!(
        claim(&rig, &ids, header.residence_epoch, 1),
        ClaimReply::Claimed(_)
    ));

    let rig = rig.restart();
    let receiver = Receiver::new(&rig);
    import(&rig, &door, &receiver).await;
    for _ in 0..2 {
        receive(&rig, &door, &receiver, "agent_data.activate", OTHER_CUT)
            .await
            .unwrap();
    }
    let adopted = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
    assert_eq!(rig.store.agent_autonomy_level(AGENT).unwrap(), Some(0.4));
    assert!(
        rig.store
            .agent_configuration(AGENT)
            .unwrap()
            .unwrap()
            .autonomy_only
    );
    assert_eq!(adopted.native_session, header.native_session);
    assert!(adopted.adopted_at_ms.is_some());
    let (activation, reason): (String, String) = rig.conn().query_row(
        "SELECT e.activation_id,e.reason FROM persona_active_revision a JOIN persona_activation_event e USING(activation_id) WHERE a.target='agent:head'",
        [], |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    assert_ne!(activation, "fixture-activation");
    assert!(reason.contains(archive_request(CUT)["archive"].as_str().unwrap()));
    assert_eq!(rig.store.agent_move_destination(AGENT).unwrap(), None);
    assert_eq!(
        receiver.archive_calls.lock().unwrap().as_slice(),
        &[
            ("resume".into(), "session".into(), "plan".into()),
            ("start_and_adopt".into(), "session".into(), "plan".into()),
            ("refresh".into(), "session".into(), "plan".into()),
        ]
    );
    let ClaimReply::Claimed(claimed) = claim(&rig, &ids, header.residence_epoch + 1, 2) else {
        panic!("the restored inbox was not claimable")
    };
    let mut delivered: Vec<_> = claimed
        .items
        .iter()
        .map(|item| item.item_id.clone())
        .collect();
    delivered.sort();
    let mut expected = ids.to_vec();
    expected.sort();
    assert_eq!(delivered, expected);
    let attempt = claimed.attempt.attempt_id;
    assert_eq!(
        rig.store
            .inbox_commit_bytes(&BytesCommit {
                attempt_id: attempt.clone(),
                members: delivered
                    .into_iter()
                    .map(|item_id| RenderedMember {
                        item_id,
                        kept: true,
                        render_failed: false,
                        counted_only: false
                    })
                    .collect(),
                bytes: b"fixture".to_vec(),
                bytes_hash: "fixture".into(),
                wire_request: json!({}),
                named_unconfirmed: vec![],
                ride_only_ids: vec![],
                now_ms: 103,
            })
            .unwrap(),
        BytesReply::Ready
    );
    assert!(rig.store.inbox_mark_sending(&attempt, 103).unwrap());
    rig.store
        .inbox_receipt(&attempt, &ReceiptOutcome::Landed, 104)
        .unwrap();
    assert!(!matches!(
        claim(&rig, &ids, header.residence_epoch + 1, 5),
        ClaimReply::Claimed(_)
    ));
}

#[tokio::test]
async fn a_restored_chat_gets_its_persona_with_the_kept_plan_and_a_new_plan_when_that_is_stale() {
    use std::sync::atomic::Ordering::SeqCst;

    let rig = Rig::new();
    persona_inputs(&rig);
    rig.sql(r#"INSERT INTO persona_active_revision VALUES ('agent:head','head','fixture-persona','fixture-activation',10);
        INSERT INTO catalog_plan_applied VALUES ('head','{"persona":"fixture","material_key":"key","pins":{}}');
        UPDATE runner_head_binding SET plan_json='{"system_text_items":[{"provider":"prefrontal","params":{"options_revision":"fixture-persona"}}]}'
            WHERE agent_id='head';"#);
    let (_, door) = export(&rig, CUT).await;
    archived(&rig);
    release(&rig, &door).await;
    assert!(rig.store.applied_catalog_plan(AGENT).unwrap().is_none());
    door.restore(OTHER_CUT, Some(CUT));
    let receiver = Receiver::new(&rig);
    import(&rig, &door, &receiver).await;

    receiver.lose_adopt.store(true, SeqCst);
    receive(&rig, &door, &receiver, "agent_data.activate", OTHER_CUT)
        .await
        .unwrap_err();
    let kept = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
    assert!(kept.adopted_at_ms.is_none());
    assert_eq!(
        prefrontal_base::persona::ledger::applied_head_revision(&rig.store, AGENT)
            .unwrap()
            .as_deref(),
        Some("fixture-persona"),
        "the runner reads it before it takes the chat back"
    );

    // A module changed its tools while the Fonso was archived.
    receiver.stale_plans.store(1, SeqCst);
    receive(&rig, &door, &receiver, "agent_data.activate", OTHER_CUT)
        .await
        .unwrap();
    let binding = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
    assert_eq!(binding.native_session, kept.native_session);
    assert!(binding.adopted_at_ms.is_some());
    let calls = receiver.archive_calls.lock().unwrap().clone();
    let calls: Vec<_> = calls
        .iter()
        .map(|(op, _, plan)| (op.as_str(), plan.as_str()))
        .collect();
    assert_eq!(
        calls,
        [
            ("resume", "plan"),
            ("start_and_adopt", "plan"),
            ("resume", "plan"),
            ("start_and_adopt", "plan"),
            ("start_and_adopt", "plan-1"),
            ("refresh", "plan-1"),
        ]
    );
}

#[tokio::test]
async fn restore_starts_fresh_only_for_an_erased_or_released_runner_session() {
    let mut erased = subc_protocol::ErrorBody::new("plan_drift", "erased");
    erased.detail = Some(json!({"applied":null}));
    let released = subc_protocol::ErrorBody::new("session_released", "released");
    let mut drift = subc_protocol::ErrorBody::new("plan_drift", "actual drift");
    drift.detail = Some(json!({"applied":"different-plan"}));
    for reply in [erased, released] {
        let rig = Rig::new();
        seed_archived_head_content(&rig);
        super::results::finished_consult(&rig, "kept-consult", "session");
        let (_, door) = export(&rig, CUT).await;
        archived(&rig);
        release(&rig, &door).await;
        door.restore(OTHER_CUT, Some(CUT));
        let receiver = Receiver::new(&rig);
        import(&rig, &door, &receiver).await;
        *receiver.resume_error.lock().unwrap() = Some(drift.clone());
        assert_eq!(
            receive(&rig, &door, &receiver, "agent_data.activate", OTHER_CUT)
                .await
                .unwrap_err()
                .code,
            RefusalCode::Busy
        );
        assert_eq!(
            rig.store
                .runner_head_binding(AGENT)
                .unwrap()
                .unwrap()
                .native_session,
            "session"
        );
        assert_eq!(archived_head_content_count(&rig), 3);
        *receiver.resume_error.lock().unwrap() = Some(reply);
        receive(&rig, &door, &receiver, "agent_data.activate", OTHER_CUT)
            .await
            .unwrap();
        let binding = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
        assert!(binding.native_session.starts_with("ses_"));
        assert_eq!(
            rig.store
                .get_consult("kept-consult")
                .unwrap()
                .unwrap()
                .caller_session
                .as_ref(),
            Some(&binding.native_session),
            "a review the head started before it was archived follows it"
        );
        assert_eq!(binding.plan_identity, "plan-1");
        assert!(binding.adopted_at_ms.is_some());
        assert_eq!(archived_head_content_count(&rig), 0);
        assert_eq!(
            receiver.archive_calls.lock().unwrap().as_slice(),
            &[
                ("resume".into(), "session".into(), "plan".into()),
                ("resume".into(), "session".into(), "plan".into()),
                (
                    "start_and_adopt".into(),
                    binding.native_session,
                    "plan-1".into()
                ),
            ]
        );
    }
}

#[tokio::test]
async fn restore_installs_on_another_computer_using_the_verified_source_cut() {
    let (origin, destination) = super::incoming::two_stores();
    restore_on_another_computer(origin, destination, "prefrontal-agent/4").await;
}

#[tokio::test]
async fn restore_installs_an_archive_of_an_older_format() {
    for format in ["prefrontal-agent/2", "prefrontal-agent/3"] {
        let (origin, destination) = super::incoming::two_stores();
        origin.freeze_in(format);
        restore_on_another_computer(origin, destination, format).await;
    }
}

async fn restore_on_another_computer(origin: Rig, destination: Rig, format: &str) {
    let (header, door) = export(&origin, CUT).await;
    assert_eq!(header.format, format);
    archived(&origin);
    release(&origin, &door).await;
    door.restore(OTHER_CUT, Some(CUT));
    let receiver = Receiver::new(&destination);
    let params = restore_request(CUT);
    receive_request(&destination, &door, &receiver, "agent_data.import", &params)
        .await
        .unwrap();
    destination
        .sql("UPDATE entorhinal_residence SET status='held_here',epoch=43 WHERE agent_id='head'");

    let destination = destination.restart();
    receive_request(
        &destination,
        &door,
        &receiver,
        "agent_data.activate",
        &params,
    )
    .await
    .unwrap();
    let binding = destination
        .store
        .runner_head_binding(AGENT)
        .unwrap()
        .unwrap();
    assert!(binding.adopted_at_ms.is_some());
    assert_eq!(binding.native_session, header.native_session);
    assert_eq!(
        receiver.archive_calls.lock().unwrap().as_slice(),
        &[("start_and_adopt".into(), "session".into(), "plan-1".into())]
    );
}

#[tokio::test]
async fn local_persona_is_carried_through_archive_restore() {
    let (origin, destination) = super::incoming::two_stores();
    let package =
        super::incoming::local_persona::seed(&origin, AGENT, "origin-workspace", "Archive prompt");
    destination.sql("INSERT INTO agent_placement(project_id,workspace_id,roots_json) VALUES ('project-head','archive-target','[]')");
    let (header, door) = export(&origin, CUT).await;
    assert_eq!(header.format, "prefrontal-agent/4");
    archived(&origin);
    release(&origin, &door).await;
    door.restore(OTHER_CUT, Some(CUT));
    let receiver = Receiver::new(&destination);
    let params = restore_request(CUT);
    receive_request(&destination, &door, &receiver, "agent_data.import", &params)
        .await
        .unwrap();
    destination
        .sql("UPDATE entorhinal_residence SET status='held_here',epoch=43 WHERE agent_id='head'");
    receive_request(
        &destination,
        &door,
        &receiver,
        "agent_data.activate",
        &params,
    )
    .await
    .unwrap();
    let restored = destination
        .store
        .agent_local_persona(AGENT)
        .unwrap()
        .unwrap();
    assert_eq!(restored.digest, package.digest);
    assert_eq!(restored.package_json, package.package_json);
    assert_eq!(destination.store.retired_local_personas().unwrap().len(), 1);
}

#[tokio::test]
async fn remotely_restored_agent_can_move_back_to_the_computer_that_archived_it() {
    const RETURN_CUT: &str = "33333333333333333333333333333333";
    let (origin, destination) = super::incoming::two_stores();
    seed_archived_head_content(&origin);
    let (_, door) = export(&origin, CUT).await;
    archived(&origin);
    release(&origin, &door).await;
    assert!(origin.store.runner_head_binding(AGENT).unwrap().is_some());
    assert_eq!(archived_head_content_count(&origin), 3);

    door.restore(OTHER_CUT, Some(CUT));
    let receiver = Receiver::new(&destination);
    let params = restore_request(CUT);
    receive_request(&destination, &door, &receiver, "agent_data.import", &params)
        .await
        .unwrap();
    destination
        .sql("UPDATE entorhinal_residence SET status='held_here',epoch=43 WHERE agent_id='head'");
    receive_request(
        &destination,
        &door,
        &receiver,
        "agent_data.activate",
        &params,
    )
    .await
    .unwrap();

    let (_, back) = export(&destination, RETURN_CUT).await;
    let receiver = Receiver::new(&origin);
    receive(&origin, &back, &receiver, "agent_data.import", RETURN_CUT)
        .await
        .expect("the old archive head must not block a later cut");
    origin.sql("UPDATE entorhinal_residence SET status='held_here',epoch=44 WHERE agent_id='head'");
    receive(&origin, &back, &receiver, "agent_data.activate", RETURN_CUT)
        .await
        .unwrap();
    assert_eq!(origin.store.agent_move_archive_export(AGENT).unwrap(), None);
    let binding = origin.store.runner_head_binding(AGENT).unwrap().unwrap();
    assert_eq!(binding.plan_identity, "plan-1");
    assert!(binding.adopted_at_ms.is_some());
    assert_eq!(archived_head_content_count(&origin), 0);
    assert_eq!(
        receiver.archive_calls.lock().unwrap().as_slice(),
        &[(
            "start_and_adopt".into(),
            binding.native_session,
            "plan-1".into()
        )]
    );
}

async fn assert_mismatched_archive_header(rig: &Rig, door: &Door, params: &Value) {
    let refusal = receive_request(rig, door, &Receiver::new(rig), "agent_data.import", params)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, RefusalCode::DigestMismatch);
    assert_eq!(
        refusal.message,
        "This agent data belongs to a different move than the one being imported."
    );
    assert!(rig.store.agent_move_incoming(OTHER_CUT).unwrap().is_none());
}

#[tokio::test]
async fn restore_refuses_mismatched_header_when_verified_source_cut_is_wrong_or_missing() {
    let origin = Rig::with_machine("source-machine");
    let (_, door) = export(&origin, CUT).await;
    archived(&origin);
    release(&origin, &door).await;
    for source in [Some(OTHER_CUT), None] {
        door.restore(OTHER_CUT, source);
        let destination = super::carried_content::destination();
        assert_mismatched_archive_header(&destination, &door, &restore_request(CUT)).await;
    }

    // A matching local tombstone cannot substitute for the source cut in Engram's reply.
    assert_mismatched_archive_header(&origin, &door, &request(OTHER_CUT)).await;
}

#[tokio::test]
async fn restore_activation_requires_the_source_cut_verified_at_import() {
    let origin = Rig::with_machine("source-machine");
    let (_, door) = export(&origin, CUT).await;
    door.restore(OTHER_CUT, Some(CUT));
    for params in [restore_request(OTHER_CUT), request(OTHER_CUT)] {
        let destination = super::carried_content::destination();
        let receiver = Receiver::new(&destination);
        receive_request(
            &destination,
            &door,
            &receiver,
            "agent_data.import",
            &restore_request(CUT),
        )
        .await
        .unwrap();
        let refusal = receive_request(
            &destination,
            &door,
            &receiver,
            "agent_data.activate",
            &params,
        )
        .await
        .unwrap_err();
        assert_eq!(refusal.code, RefusalCode::DigestMismatch);
        assert!(receiver.archive_calls.lock().unwrap().is_empty());
        assert!(destination
            .store
            .runner_head_binding(AGENT)
            .unwrap()
            .is_none());
    }
}

// agent-data 0.4.2 decodes `sourceCutId` on a restore's import, activate and
// abort, and refuses it, even as null, on every other op.
#[tokio::test]
async fn restore_source_cut_is_decoded_on_import_activate_and_abort_and_refused_elsewhere() {
    let rig = Rig::new();
    let (_, door) = export(&rig, CUT).await;
    let invalid = restore_request("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
    for method in [
        "agent_data.import",
        "agent_data.activate",
        "agent_data.abort",
    ] {
        assert_eq!(
            rig.call(&door, method, &invalid).await.unwrap_err().code,
            RefusalCode::InvalidRequest,
            "{method}"
        );
    }

    let mut elsewhere = vec![];
    for method in [
        "agent_data.status",
        "agent_data.prepare",
        "agent_data.export",
        "agent_data.diverged",
    ] {
        let mut params = request(CUT);
        params["sourceCutId"] = json!(OTHER_CUT);
        elsewhere.push((method, params));
    }
    for source in [json!(OTHER_CUT), json!(null)] {
        let mut params = archive_request(CUT);
        params["sourceCutId"] = source;
        elsewhere.push(("agent_data.release", params));
    }
    for (method, params) in elsewhere {
        assert_eq!(
            rig.call(&door, method, &params).await.unwrap_err().code,
            RefusalCode::InvalidRequest,
            "{method} {params}"
        );
    }
    // The refused requests recorded nothing, so the release still goes through.
    release(&rig, &door).await;
}

#[tokio::test]
async fn release_to_archive_keeps_head_and_replays_after_restart() {
    let rig = Rig::new();
    let before = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
    let room = inbox(&rig, "room_post", "room before archive", json!({}));
    let (_, door) = export(&rig, CUT).await;
    let describe = rig
        .call(&door, "agent_data.describe", &json!({}))
        .await
        .unwrap();
    assert_eq!(describe["archive"], vectors()["describe"]["archive"]);
    release(&rig, &door).await;
    let rig = rig.restart();
    release(&rig, &door).await;
    let archived_at: (String, String, String) = rig.conn().query_row(
        "SELECT cut_id,archive_id,destination_machine_id FROM agent_move_tombstone WHERE agent_id='head'",
        [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).unwrap();
    assert_eq!(
        archived_at,
        (
            CUT.into(),
            archive_request(CUT)["archive"].as_str().unwrap().into(),
            String::new()
        )
    );
    assert_eq!(rig.store.runner_head_binding(AGENT).unwrap(), Some(before));
    assert!(rig
        .store
        .get_agent_row(AGENT)
        .unwrap()
        .unwrap()
        .residence
        .is_none());
    assert!(rig.store.released_here(AGENT).unwrap().is_none());
    assert_eq!(
        rig.store.inbox_get(&room).unwrap().unwrap().state,
        ItemState::Pending
    );
    let later_room = inbox(&rig, "room_post", "room during archive", json!({}));
    assert_eq!(
        rig.store.inbox_get(&later_room).unwrap().unwrap().state,
        ItemState::Pending
    );
    assert_eq!(
        rig.call(&door, "agent_data.status", &request(CUT))
            .await
            .unwrap(),
        json!({"step":"released"})
    );
}

#[tokio::test]
async fn release_queues_entorhinal_end_but_preserves_an_end_already_recorded_by_the_watch() {
    use prefrontal_core_store::{
        entorhinal_head_registration::{HeadRegistration, HeadSessionEnd},
        entorhinal_session_sync::EntorhinalSyncOutcome,
    };
    for ended_by_watch in [false, true] {
        let rig = Rig::new();
        let (header, door) = export(&rig, CUT).await;
        let registration = HeadRegistration {
            agent_id: AGENT.into(),
            harness: header.harness.clone(),
            native_session: header.native_session.clone(),
            residence_epoch: header.residence_epoch,
            runner: Some(header.runner_module.clone()),
            project_root: "/fixture".into(),
            attempts: 0,
        };
        rig.store
            .record_entorhinal_head_registration(&registration, 25, None)
            .unwrap();
        if ended_by_watch {
            // Exercise the state the watcher would leave if it completed before release.
            rig.store
                .record_entorhinal_head_end(
                    &HeadSessionEnd {
                        agent_id: registration.agent_id,
                        harness: registration.harness,
                        native_session: registration.native_session,
                        residence_epoch: registration.residence_epoch,
                        runner: registration.runner,
                        attempts: 0,
                    },
                    27,
                    Some(&EntorhinalSyncOutcome::Ended { ended_at_ms: 26 }),
                    None,
                )
                .unwrap();
        } else {
            rig.sql("DELETE FROM entorhinal_head_session_end WHERE agent_id='head'");
        }
        archived(&rig);
        for _ in 0..2 {
            release(&rig, &door).await;
        }
        let due = rig
            .store
            .entorhinal_head_end_candidates(40, Some(AGENT), 10)
            .unwrap();
        if ended_by_watch {
            assert!(due.is_empty());
        } else {
            assert_eq!(due.len(), 1);
            assert_eq!(due[0].native_session, header.native_session);
        }
        assert!(rig.store.released_here(AGENT).unwrap().is_none());
        assert!(rig.store.runner_head_binding(AGENT).unwrap().is_some());
    }
}

#[tokio::test]
async fn changing_an_archive_release_target_or_id_is_refused() {
    for case in vectors()["idempotency"].as_array().unwrap() {
        let rig = Rig::new();
        let cut = case["first"]["params"]["cutId"].as_str().unwrap();
        let (_, door) = export(&rig, cut).await;
        let call = |which: &str| {
            let mut params = case[which]["params"].clone();
            params["refs"] = request(cut)["refs"].clone();
            params
        };
        let first = call("first");
        let again = call("again");
        let original = rig.call(&door, "agent_data.release", &first).await.unwrap();
        assert_eq!(
            rig.call(&door, "agent_data.release", &again)
                .await
                .unwrap_err()
                .code
                .as_str(),
            case["outcome"].as_str().unwrap()
        );
        assert_eq!(
            rig.call(&door, "agent_data.release", &first).await.unwrap(),
            original
        );
    }
}

/// The archive's package names the chat's switches like a move's. The archived
/// chat stays readable here, so its older messages stay too.
#[tokio::test]
async fn an_archive_brings_back_where_the_chats_older_messages_are() {
    let rig = Rig::new();
    let sealed = json!({
        "fits": true, "through": {"mid": "m9", "source_entry": 9},
        "parts": [{"store": "thalamus-harness", "locator": "part", "incarnation": "one",
            "position": "end", "first": 1, "tag_before": 0,
            "through": {"ordinal": 5, "mid": "m5", "tag_checkpoint": 5}}],
    })
    .to_string();
    rig.sql(&format!(
        r#"INSERT INTO runner_head_harness_switch(switch_id,agent_id,source_binding_json,source_epoch,
             target_harness,target_model_json,phase,state,history,sealed_json)
           VALUES('switch','head','{{"agent_id":"head","runner_module":"thalamus-harness",
             "harness":"opencode2","native_session":"old","project_root":"/fixture","model":null,
             "plan":null,"plan_identity":"","host_started_at_ms":null,"adopted_at_ms":1}}',
             2,'pi','{{}}','committed','done','sealed','{sealed}')"#
    ));
    let parts = rig.store.runner_head_sealed_parts(AGENT).unwrap();
    assert_eq!(parts.as_ref().unwrap().len(), 1);
    let call = request(CUT);
    assert!(matches!(
        rig.store
            .begin_agent_move_with_sealed_parts(AGENT, CUT, &call["refs"], &call, 20)
            .unwrap(),
        PrepareSource::Frozen(_)
    ));
    let (_, door) = export(&rig, CUT).await;
    let (header, _) = super::carried_content::package(&door);
    assert_eq!(
        header["chat_switches"],
        json!([{
            "switch_id": "switch", "history": "sealed", "source_epoch": 2,
            "from": {"runner_module": "thalamus-harness", "harness": "opencode2", "session": "old"},
            "to": {"runner_module": "runner", "harness": "pi", "session": "session"},
            "sealed_json": sealed,
        }])
    );

    archived(&rig);
    release(&rig, &door).await;
    assert!(rig.store.list_history_part_releases().unwrap().is_empty());
    assert!(rig.store.list_runner_session_releases().unwrap().is_empty());
    // Only the package can bring the switch back.
    rig.sql("DELETE FROM runner_head_harness_switch");

    door.restore(OTHER_CUT, Some(CUT));
    let receiver = Receiver::new(&rig);
    import(&rig, &door, &receiver).await;
    receive(&rig, &door, &receiver, "agent_data.activate", OTHER_CUT)
        .await
        .unwrap();
    assert_eq!(rig.store.runner_head_sealed_parts(AGENT).unwrap(), parts);
    let left = rig.store.runner_head_left_sessions(AGENT).unwrap();
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].native_session, "old");
}
