use super::*;
use prefrontal_base::forwarding_provider::tool_display::{drain_ask_completions_to, DisplayPort};
use prefrontal_core::ask::types::{AskPurpose, PersistAnswerResult};
use prefrontal_core_store::agent_move::{
    record_move_tombstone, remove_carried_content, MoveBindingPlan, MoveContent, MoveHeader,
    RemovedMoveContent,
};
use prefrontal_core_store::policy_domain::PolicyParkAnswerResult;
use prefrontal_core_store::{AskCompletionCall, AskCompletionOrigin};
use rusqlite::params;

const FILE: &str = "art_0000000000000001";
const THREAD_FILE: &str = "art_0000000000000002";
const OTHER_FILE: &str = "art_0000000000000003";
const FILE_BYTES: &[u8] = b"pending attachment";
const THREAD_BYTES: &[u8] = b"attached only in a thread";

pub(super) fn destination() -> Rig {
    let rig = Rig::new();
    rig.sql("DELETE FROM ask_requests WHERE request_id='head-ask';
        DELETE FROM runner_head_binding WHERE agent_id='head';
        UPDATE agent_residence SET residence_machine_id=NULL,residence_harness=NULL,
           residence_address_json=NULL,residence_epoch=NULL,residence_state=NULL WHERE agent_id='head';
        INSERT INTO agent_runtime(agent_id,updated_at_ms) VALUES('head',1);");
    let deleted = rig
        .post_for("other", "deleted-sequence", json!({}))
        .unwrap();
    rig.conn()
        .execute("DELETE FROM inbox_receipt WHERE item_id=?1", [&deleted])
        .unwrap();
    rig.conn()
        .execute("DELETE FROM inbox_item WHERE item_id=?1", [&deleted])
        .unwrap();
    rig
}

pub(super) fn persona_inputs(rig: &Rig) {
    rig.sql("INSERT INTO persona_source_content(digest,source_utf8) VALUES('fixture-template','{}');
        INSERT INTO persona_source_revision(source_revision_hash,role,payload_json,template_bundle_digest,created_at)
        VALUES('fixture-persona','head','{}','fixture-template',3);
        INSERT INTO persona_activation_event(activation_id,actor_subject,actor_id,selector,created_at,reason)
        VALUES('fixture-activation','operator','person','agent:head',4,'fixture');");
}

fn writer(rig: &Rig) -> Connection {
    let c = rig.conn();
    c.pragma_update(None, "foreign_keys", "ON").unwrap();
    c
}

pub(super) async fn export(origin: &Rig, cut: &str) -> (MoveHeader, Door) {
    let door = Door::default();
    origin
        .call(&door, "agent_data.prepare", &request(cut))
        .await
        .unwrap();
    origin
        .call(&door, "agent_data.export", &request(cut))
        .await
        .unwrap();
    (origin.store.agent_move_header(cut).unwrap().unwrap(), door)
}

pub(super) fn next_frame<'a>(bytes: &mut &'a [u8]) -> &'a [u8] {
    let n = u64::from_be_bytes(bytes[..8].try_into().unwrap()) as usize;
    let (frame, rest) = bytes[8..].split_at(n);
    *bytes = rest;
    frame
}

pub(super) fn stream(door: &Door) -> Vec<u8> {
    let hex = door.0.lock().unwrap();
    hex.as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

/// The exported header and its carried rows, as they stand in the package.
pub(super) fn package(door: &Door) -> (Value, Vec<Value>) {
    let stream = stream(door);
    let mut bytes = stream.as_slice();
    let header: Value = serde_json::from_slice(next_frame(&mut bytes)).unwrap();
    let rows: u64 = header["counts"]
        .as_object()
        .unwrap()
        .values()
        .map(|n| n.as_u64().unwrap())
        .sum();
    let rows = (0..rows)
        .map(|_| serde_json::from_slice(next_frame(&mut bytes)).unwrap())
        .collect();
    (header, rows)
}

fn apply(destination: &Rig, door: &Door) {
    let stream = stream(door);
    let mut bytes = stream.as_slice();
    let header: MoveHeader = serde_json::from_slice(next_frame(&mut bytes)).unwrap();
    let content = MoveContent::decode(
        &header,
        (0..header.counts.values().sum::<usize>()).map(|_| next_frame(&mut bytes)),
    )
    .unwrap();
    let c = writer(destination);
    let tx = c.unchecked_transaction().unwrap();
    assert_eq!(content.check_collisions(&tx).unwrap(), None);
    for blob in content.blobs() {
        let info: Value = serde_json::from_slice(next_frame(&mut bytes)).unwrap();
        assert_eq!(info["digest"], blob.digest);
        let data = next_frame(&mut bytes);
        assert_eq!(data.len() as u64, blob.byte_count);
        assert_eq!(blake3::hash(data).to_hex().as_str(), blob.digest);
        let path = blob_path(destination, &blob.digest);
        if path.exists() {
            assert_eq!(std::fs::read(path).unwrap(), data);
        } else {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, data).unwrap();
        }
    }
    assert!(bytes.is_empty());
    assert_eq!(
        content
            .apply(
                &tx,
                &MoveBindingPlan {
                    project_root: "/destination-checkout",
                    plan_json: "{}",
                    plan_identity: "composed-plan",
                },
                33
            )
            .unwrap(),
        Ok(())
    );
    tx.commit().unwrap();
    destination.refcounts();
}

fn release(origin: &Rig, header: &MoveHeader) -> RemovedMoveContent {
    let c = writer(origin);
    let tx = c.unchecked_transaction().unwrap();
    let removed = remove_carried_content(&tx, header, 40).unwrap();
    record_move_tombstone(&tx, &header.agent_id, &header.cut_id, "next-computer").unwrap();
    tx.commit().unwrap();
    origin.refcounts();
    removed
}

fn blob_path(rig: &Rig, digest: &str) -> std::path::PathBuf {
    prefrontal_base::artifacts_v2::cas_path(&rig.dir.join("files"), digest)
}

pub(super) fn file(rig: &Rig, id: &str, owner: &str, bytes: &[u8]) -> String {
    let digest = blake3::hash(bytes).to_hex().to_string();
    let byte_count = i64::try_from(bytes.len()).unwrap();
    let c = writer(rig);
    let tx = c.unchecked_transaction().unwrap();
    tx.execute(
        "INSERT INTO artifact_blob(digest,byte_count,refcount,created_at) VALUES(?1,?2,1,4)
        ON CONFLICT(digest) DO UPDATE SET refcount=refcount+1",
        params![digest, byte_count],
    )
    .unwrap();
    tx.execute("INSERT INTO artifact(artifact_id,owner_agent_id,title,mime,kind,sealed,digest,byte_count,created_at,sealed_at)
        VALUES(?1,?2,'Attachment','text/plain','file',1,?3,?4,4,5)", params![id, owner, digest, byte_count]).unwrap();
    tx.commit().unwrap();
    let path = blob_path(rig, &digest);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, bytes).unwrap();
    rig.refcounts();
    digest
}

pub(super) fn inbox(rig: &Rig, family: &str, key: &str, source: Value) -> String {
    rig.store
        .inbox_insert(
            &InboxContext::core(family, Attention::Wake).with_source(source, false),
            &InboxTarget::Head(AGENT.into()),
            &Notice::new(key, Content::text(key), Attention::Wake),
            &[],
            12,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap()
}

fn peer_links(rig: &Rig, item: &str) -> Vec<(String, i64)> {
    rig.conn().prepare("SELECT message_id,insert_seq FROM inbox_peer_message WHERE item_id=?1 ORDER BY message_id")
        .unwrap().query_map([item], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().map(Result::unwrap).collect()
}

fn ask_question(rig: &Rig, id: &str) -> Option<String> {
    use rusqlite::OptionalExtension;
    rig.conn()
        .query_row(
            "SELECT question FROM ask_requests WHERE request_id=?1",
            [id],
            |r| r.get(0),
        )
        .optional()
        .unwrap()
}

#[tokio::test]
async fn carried_rows_match_fixtures_and_peer_links_follow_fresh_sequences() {
    let a = Rig::new();
    let b = destination();
    let digest = file(&a, FILE, AGENT, FILE_BYTES);
    let thread_digest = file(&a, THREAD_FILE, "other", THREAD_BYTES);
    file(&b, OTHER_FILE, "other", FILE_BYTES);
    persona_inputs(&a);
    a.sql(r#"
        INSERT INTO agent_runtime(agent_id,persona_ref,updated_at_ms) VALUES('head','persona://local',15);
        INSERT INTO head_model(agent_id,provider,model_id,variant,from_json,changed_at_ms)
          VALUES('head','fixture-provider','fixture-model','fixture-variant','{}',13);
        INSERT INTO scenario_route VALUES('head','{"fixture":"scenario"}');
        INSERT INTO persona_active_revision(target,role,source_revision_hash,activation_id,updated_at)
          VALUES('agent:head','head','fixture-persona','fixture-activation',10);
        INSERT INTO wake_policy(policy_id,scope_kind,scope_key,source_kind,source_key,urgency_action,created_by,created_at,updated_at)
          VALUES('wp_0000000000000001','agent','head','schedule','fixture-source','silent','person',2,3);
        INSERT INTO wake_schedule(schedule_id,scope_kind,scope_key,when_kind,when_expr,payload_kind,payload_json,created_by_kind,one_shot,created_by,created_at,updated_at)
          VALUES('ws_0000000000000001','agent','head','instant','150','wake_prompt','{}','user',1,'person',2,3);
        INSERT INTO inbox_dnd_layer VALUES('agent_self','head',300,11,12);
        INSERT INTO inbox_dnd_interval(agent_id,started_at_ms) VALUES('head',11);
        UPDATE runner_head_binding SET model_json='{"fixture":"model"}',probe=1,threads=1,
          system_append='fixture instructions',auth_json='{"fixture":"auth"}',refresh_generation=9 WHERE agent_id='head';
        INSERT INTO runner_head_observation(agent_id,observation_json) VALUES('head','{"primary_registered":true,"last_finished_run":"run-3","recent_finished_runs":["run-2","run-3"],"cursor":91}');
        INSERT INTO ask_artifact(request_id,ordinal,artifact_id) VALUES('head-ask',0,'art_0000000000000001');
        INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at,answered_at,answer,thread_json)
          VALUES('thread-ask','user','session','Closed with thread',7,8,'done',
                 '[{"who":"assistant","text":"see file","atMs":7,"artifactIds":["art_0000000000000002"]}]');
    "#);
    b.sql("INSERT INTO inbox_dnd_interval(agent_id,started_at_ms,ended_at_ms) VALUES('other',1,2)");
    let file_item = inbox(
        &a,
        "ordinary",
        "with-file",
        json!({"file_parts":[{"artifact_id":FILE}]}),
    );
    let peer_source = json!({"recipient_agent_id": AGENT, "message_ids":["peer-1","peer-2"]});
    let peer = inbox(&a, "peer_message", "peer-batch", peer_source.clone());
    let peer_stays = inbox(&a, "peer_message", "peer-previous", peer_source);
    a.conn()
        .execute(
            "UPDATE inbox_item SET state='landed' WHERE item_id=?1",
            [&peer_stays],
        )
        .unwrap();
    let stayed_links = peer_links(&a, &peer_stays);
    a.sql("INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,residence_epoch,delivery_mode,phase,created_at_ms)
        VALUES('inbox-old','send-old','head','head','wake','pi','{}',3,'prompt','abandoned',12);");
    let c = writer(&a);
    c.execute("UPDATE inbox_item SET attempt_id='inbox-old',notice_attempt_id='inbox-old',notice_state='named' WHERE item_id=?1", [&file_item]).unwrap();
    c.execute(
        "INSERT INTO inbox_attempt_member(attempt_id,item_id,ordinal) VALUES('inbox-old',?1,0)",
        [&file_item],
    )
    .unwrap();
    c.execute(
        "INSERT INTO inbox_attempt_notice VALUES('inbox-old',?1)",
        [&file_item],
    )
    .unwrap();
    c.execute(
        "INSERT INTO inbox_target_refusal(item_id,reason,created_at_ms) VALUES(?1,'fixture',12)",
        [&file_item],
    )
    .unwrap();
    let rooms = [
        inbox(&a, "room_post", "room-post", json!({})),
        inbox(&a, "room_lifecycle", "room-lifecycle", json!({})),
        inbox(&a, "room_fold", "room-fold", json!({})),
        inbox(&a, "ordinary", "room-fold-source", json!({"room_fold":{}})),
    ];
    b.sql("INSERT INTO peer_messages(id,from_name,to_name,body,created_at,recipient_agent_id)
        VALUES('peer-1','Sender','Head','first message',1,'head'),('peer-2','Sender','Head','second message',2,'head')");

    let (header, door) = export(&a, CUT).await;
    apply(&b, &door);
    a.refcounts();
    let c = b.conn();
    let (revision, event, reason): (String, String, String) = c
        .query_row(
            "SELECT p.source_revision_hash,p.activation_id,e.reason FROM persona_active_revision p
        JOIN persona_activation_event e USING(activation_id) WHERE p.target='agent:head'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(revision, "fixture-persona");
    assert_ne!(event, "fixture-activation");
    assert!(reason.contains("local-machine") && reason.contains(CUT));
    assert_eq!(c.query_row("SELECT s.source_utf8 FROM persona_source_revision r JOIN persona_source_content s ON s.digest=r.template_bundle_digest WHERE r.source_revision_hash='fixture-persona'", [], |r| r.get::<_,String>(0)).unwrap(), "{}");
    assert_eq!(c.query_row("SELECT count(*) FROM persona_activation_event WHERE activation_id='fixture-activation'", [], |r| r.get::<_,i64>(0)).unwrap(), 0);
    assert_eq!(c.query_row("SELECT source_key,urgency_action FROM wake_policy WHERE policy_id='wp_0000000000000001'", [],
        |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))).unwrap(), ("fixture-source".into(),"silent".into()));
    assert_eq!(c.query_row("SELECT when_expr,payload_kind FROM wake_schedule WHERE schedule_id='ws_0000000000000001'", [],
        |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))).unwrap(), ("150".into(),"wake_prompt".into()));
    assert_eq!(
        c.query_row(
            "SELECT persona_ref FROM agent_runtime WHERE agent_id='head'",
            [],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "persona://local"
    );
    assert_eq!(
        c.query_row(
            "SELECT provider||'/'||model_id||'/'||variant FROM head_model WHERE agent_id='head'",
            [],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "fixture-provider/fixture-model/fixture-variant"
    );
    assert_eq!(c.query_row("SELECT json_extract(routing_json,'$.fixture') FROM scenario_route WHERE agent_id='head'", [], |r| r.get::<_, String>(0)).unwrap(), "scenario");
    assert_eq!(c.query_row("SELECT episode_id,started_at_ms FROM inbox_dnd_interval WHERE agent_id='head' AND ended_at_ms IS NULL", [], |r| Ok((r.get::<_, i64>(0)?,r.get::<_, i64>(1)?))).unwrap(), (2,11));
    assert_eq!(
        c.query_row(
            "SELECT until_ms FROM inbox_dnd_layer WHERE agent_id='head' AND layer='agent_self'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        300
    );
    assert_eq!(c.query_row("SELECT project_root,plan_identity,model_json,probe,threads,system_append,auth_json,refresh_generation,host_started_at_ms,adopted_at_ms
        FROM runner_head_binding WHERE agent_id='head'", [], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,i64>(3)?,r.get::<_,i64>(4)?,r.get::<_,String>(5)?,r.get::<_,String>(6)?,r.get::<_,i64>(7)?,r.get::<_,Option<i64>>(8)?,r.get::<_,Option<i64>>(9)?))).unwrap(),
        ("/destination-checkout".into(),"composed-plan".into(),r#"{"fixture":"model"}"#.into(),1,1,"fixture instructions".into(),r#"{"fixture":"auth"}"#.into(),0,None,None));
    let observation: String = c
        .query_row(
            "SELECT observation_json FROM runner_head_observation WHERE agent_id='head'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&observation).unwrap(),
        json!({"primary_registered":true,"last_finished_run":"run-3","recent_finished_runs":["run-2","run-3"]})
    );
    assert_eq!(ask_question(&b, "head-ask").as_deref(), Some("Carried?"));
    assert_eq!(
        ask_question(&b, "thread-ask").as_deref(),
        Some("Closed with thread")
    );
    assert_eq!(
        c.query_row(
            "SELECT artifact_id FROM ask_artifact WHERE request_id='head-ask'",
            [],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        FILE
    );
    assert_eq!(std::fs::read(blob_path(&b, &digest)).unwrap(), FILE_BYTES);
    assert_eq!(
        std::fs::read(blob_path(&b, &thread_digest)).unwrap(),
        THREAD_BYTES
    );
    assert_eq!(b.store.artifact_blob(&digest).unwrap().unwrap().refcount, 2);
    let pending = b.store.inbox_get(&file_item).unwrap().unwrap();
    assert_eq!(pending.source, json!({"file_parts":[{"artifact_id":FILE}]}));
    assert_eq!(
        (
            pending.attempt_id,
            pending.notice_attempt_id,
            pending.notice_state.as_str()
        ),
        (None, None, "unnamed")
    );
    assert_eq!(
        pending.insert_seq, 3,
        "the deleted destination slot must not be reused"
    );
    assert_eq!(
        peer_links(&b, &peer),
        vec![("peer-1".into(), 4), ("peer-2".into(), 4)]
    );
    let b = b.restart();
    assert_eq!(b.store.inbox_adopt_group_c(34).unwrap().adopted, 0);
    b.refcounts();
    for room in &rooms {
        assert!(b.store.inbox_get(room).unwrap().is_none());
    }

    let released = release(&a, &header);
    assert_eq!(released.retired_room_items, rooms.len());
    assert_eq!(released.kept_changed + released.kept_for_child, 0);
    assert_eq!(released.unreferenced_blobs, vec![digest]);
    assert!(a.store.inbox_get(&file_item).unwrap().is_none());
    assert!(peer_links(&a, &peer).is_empty());
    assert_eq!(peer_links(&a, &peer_stays), stayed_links);
    assert!(a.store.artifact(THREAD_FILE).unwrap().is_some());
    let a = a.restart();
    let late = inbox(&a, "ordinary", "late-room", json!({"room_fold":{}}));
    for (room, at) in rooms.into_iter().map(|id| (id, 40)).chain([(late, 12)]) {
        let item = a.store.inbox_get(&room).unwrap().unwrap();
        assert_eq!(
            item.state,
            cortexkit_role_agent_inbox::read::ItemState::Retired
        );
        assert_eq!(item.retired_reason.as_deref(), Some("obsolete"));
        assert_eq!(item.terminal_at_ms, Some(at));
    }
    a.refcounts();
}

#[tokio::test]
async fn only_the_persons_move_hold_claim_travels_to_the_destination() {
    use prefrontal_core_store::inbox::{DndLayerKey, InboxTarget, MoveHoldClaim, MoveHoldOwner};
    let origin = Rig::new();
    let destination = destination();
    let key = DndLayerKey::MoveHold(AGENT.into());
    let now = 10;
    origin
        .store
        .inbox_dnd_set_for(&key, None, now, MoveHoldOwner::Person)
        .unwrap()
        .unwrap();
    origin
        .store
        .inbox_dnd_set_for(&key, Some(now + 60_000), now, MoveHoldOwner::Restart)
        .unwrap()
        .unwrap();
    let (header, door) = export(&origin, CUT).await;
    assert_eq!(header.counts["inbox_move_hold_claim"], 1);
    assert_eq!(
        origin.store.inbox_dnd_layers_for(AGENT).unwrap()[0]
            .held_by
            .len(),
        3
    );

    apply(&destination, &door);
    let layers = destination.store.inbox_dnd_layers_for(AGENT).unwrap();
    assert_eq!(layers[0].key, key);
    assert_eq!(
        layers[0].held_by,
        [MoveHoldClaim {
            claim: MoveHoldOwner::Person,
            until_ms: None
        }]
    );
    assert!(destination
        .store
        .inbox_move_hold_active(&InboxTarget::Head(AGENT.into()))
        .unwrap());
    assert_eq!(
        destination
            .store
            .inbox_dnd_effective_age(AGENT, now, 50)
            .unwrap(),
        0
    );

    release(&origin, &header);
    let layers = origin.store.inbox_dnd_layers_for(AGENT).unwrap();
    assert_eq!(
        layers[0].held_by,
        [MoveHoldClaim {
            claim: MoveHoldOwner::Restart,
            until_ms: Some(now + 60_000)
        }]
    );
}

#[test]
fn person_wake_refuses_a_frozen_source_and_preserves_move_hold_claims() {
    use prefrontal_core_store::{
        inbox::{DndLayerKey, MoveHoldOwner},
        CoreStoreError,
    };

    let origin = Rig::new();
    let key = DndLayerKey::MoveHold(AGENT.into());
    for (owner, deadline) in [
        (MoveHoldOwner::Person, None),
        (MoveHoldOwner::Restart, Some(100)),
    ] {
        origin
            .store
            .inbox_dnd_set_for(&key, deadline, 10, owner)
            .unwrap()
            .unwrap();
    }
    origin.freeze();
    let frozen_layers = origin.store.inbox_dnd_layers_for(AGENT).unwrap();
    assert_eq!(frozen_layers[0].held_by.len(), 3);

    let error = origin
        .store
        .inbox_dnd_clear_for(&key, 30, MoveHoldOwner::Person)
        .unwrap_err();
    assert!(
        CoreStoreError::is_move_frozen_message(&error.to_string()),
        "{error}"
    );
    assert_eq!(
        origin.store.inbox_dnd_layers_for(AGENT).unwrap(),
        frozen_layers
    );
}

#[tokio::test]
async fn moving_a_restart_only_hold_resumes_the_ask_clock_at_import() {
    use prefrontal_core_store::inbox::{DndLayerKey, MoveHoldOwner};

    let origin = Rig::new();
    let destination = destination();
    origin
        .store
        .inbox_dnd_set_for(
            &DndLayerKey::MoveHold(AGENT.into()),
            Some(60_000),
            10,
            MoveHoldOwner::Restart,
        )
        .unwrap()
        .unwrap();
    let (_, door) = export(&origin, CUT).await;
    apply(&destination, &door);

    assert!(destination
        .store
        .inbox_dnd_layers_for(AGENT)
        .unwrap()
        .is_empty());
    let end: Option<i64> = destination
        .conn()
        .query_row(
            "SELECT ended_at_ms FROM inbox_dnd_interval WHERE agent_id=?1",
            [AGENT],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(end, Some(33));
    assert_eq!(
        destination
            .store
            .inbox_dnd_effective_age(AGENT, 10, 50)
            .unwrap(),
        17
    );
}

#[tokio::test]
async fn ask_attribution_survives_rebinds_and_two_moves_without_local_history() {
    let a = Rig::new();
    let b = destination();
    let c = destination();
    a.sql(r#"
        UPDATE runner_head_binding SET native_session='before-rebind' WHERE agent_id='head';
        INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at)
          VALUES('pre-head-agent','user','before-rebind','Filed before head_agent_id',2),
                ('pre-rebind','user','before-rebind','Filed before rebind',3);
        UPDATE runner_head_binding SET native_session='session' WHERE agent_id='head';
        UPDATE agent_residence SET residence_address_json=json_set(residence_address_json,'$.lineage','plugin-era') WHERE agent_id='head';
        INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at)
          VALUES('session-owner-only','user','plugin-era','Filed through session_owner',4);
        UPDATE agent_residence SET residence_address_json=json_remove(residence_address_json,'$.lineage') WHERE agent_id='head';
        INSERT INTO residence_flip(agent_id,flip_id,canonical_input_hash,starting_epoch,source_machine_id,
          source_harness,source_address_json,destination_machine_id,destination_harness,destination_address_json,
          mode,phase,started_at_ms,updated_at_ms)
          VALUES('head','historical-flip',printf('%064d',0),1,'local-machine','broca','{"session":"only-on-a"}',
          'local-machine','broca','{"session":"second-old-session"}','graceful','completed',1,2);
        INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at,answered_at,answer)
          VALUES('flip-only','user','only-on-a','Closed on A',1,2,'yes');
    "#);
    let (ab, door) = export(&a, CUT).await;
    apply(&b, &door);
    release(&a, &ab);
    let proof: i64 = b
        .conn()
        .query_row(
            "SELECT count(*) FROM ask_session_agent WHERE session='only-on-a'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(proof, 0, "B must not have A's attribution evidence");
    // Stand in for the runner's successful adopt and the residence transition.
    b.sql(r#"UPDATE runner_head_binding SET adopted_at_ms=34 WHERE agent_id='head';
        UPDATE agent_residence SET residence_machine_id='local-machine',residence_harness='pi',
            residence_address_json='{"session":"session"}',residence_epoch=4,residence_state='live' WHERE agent_id='head';"#);
    let (bc, door) = export(&b, OTHER_CUT).await;
    apply(&c, &door);
    release(&b, &bc);
    for (id, question) in [
        ("pre-head-agent", "Filed before head_agent_id"),
        ("pre-rebind", "Filed before rebind"),
        ("session-owner-only", "Filed through session_owner"),
        ("flip-only", "Closed on A"),
    ] {
        assert_eq!(ask_question(&c, id).as_deref(), Some(question));
        assert_eq!(ask_question(&a, id), None);
        assert_eq!(ask_question(&b, id), None);
        let attribution = c
            .conn()
            .query_row(
                "SELECT head_agent_id,asker_agent_id FROM ask_requests WHERE request_id=?1",
                [id],
                |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, String>(1)?)),
            )
            .unwrap();
        assert_eq!(attribution, (None, AGENT.into()));
    }
    let answer: String = c
        .conn()
        .query_row(
            "SELECT answer FROM ask_requests WHERE request_id='flip-only'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(answer, "yes");
}

struct Display(tokio::sync::mpsc::UnboundedSender<Value>);

#[async_trait::async_trait]
impl DisplayPort for Display {
    async fn server(
        &self,
    ) -> Option<prefrontal_core_module::forwarding_provider::tool_display::DisplayServer> {
        Some(
            prefrontal_core_module::forwarding_provider::tool_display::DisplayServer::new(
                "test-display".into(),
            ),
        )
    }

    async fn request(
        &self,
        module: &str,
        request: Value,
    ) -> Result<Value, subc_client_rs::CallError> {
        assert_eq!(module, "test-display");
        if request["name"] == "role.describe" {
            Ok(
                json!({"tool_display":{"max_record_bytes":16384,"max_detail_bytes":0,
                "max_completion_bytes":16384,"loading_window_ms":1}}),
            )
        } else {
            assert_eq!(request["name"], "display.write");
            self.0.send(request["arguments"].clone()).unwrap();
            Ok(json!({"result":"stored"}))
        }
    }
}

#[tokio::test]
async fn staying_asks_answer_on_origin_and_armed_completion_writes_only_on_destination() {
    let a = Rig::new();
    let b = destination();
    a.sql("INSERT INTO manager_task(background_task_id,session_id,substrate,task_state,status_snapshot,time_created,time_updated)
        VALUES('local-task-1','worker-1','broca','running','running',1,1),('local-task-2','worker-2','broca','running','running',1,1);
        INSERT INTO agent_sidekick_work(request_id,agent_id,title,status,started_at_ms,ended_at_ms,session_id)
          VALUES('sidekick','head','Research','answered',1,2,'sidekick-session');
        INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,asker_agent_id,question,asked_at)
          VALUES('sidekick-ask-1','user','alfonso:sidekick-session','head','Sidekick one',1),
                ('sidekick-ask-2','user','alfonso:sidekick-session','head','Sidekick two',1),
                ('policy-ask-1','user','session','head','Policy one',1),
                ('policy-ask-2','user','session','head','Policy two',1);
        INSERT INTO policy_parked_ask(ask_id,domain,gate_id,subject_agent_id,project_root,created_at_ms)
          VALUES('policy-ask-1','approval','fixture.first','head','/fixture',1),
                ('policy-ask-2','approval','fixture.second','head','/fixture',1);");
    let call = AskCompletionCall {
        options: vec![Some("yes".into()), Some("no".into())],
        origin: AskCompletionOrigin {
            runner_json: r#"{"kind":"reserved","module_id":"runner"}"#.into(),
            call_key: "host-call".into(),
            schema_pin:
                "tp1:ask:a7196294faa662ecca5ed170ab5645ac11a1d6c4ff1da24b00c75daaa72ea7c6:1".into(),
        },
    };
    let input = serde_json::from_value(json!({"recipientKind":"user","askerSessionID":"session",
        "question":"Should we proceed?","askedAt":2,"options":[{"label":"yes"},{"label":"no"}]}))
    .unwrap();
    let armed = a
        .store
        .record_with_tool_completion(AskPurpose::General, &input, &[], &[], 262_144, Some(&call))
        .unwrap();
    a.freeze();
    // Model worker questions arriving after the move has taken its cutoff.
    a.sql("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,asker_agent_id,parent_session_id,question,asked_at)
          VALUES('worker-ask-1','parent_session','worker-1','local-task-1','head','session','Worker one',21),
                ('worker-ask-2','parent_session','worker-2','local-task-2','head','session','Worker two',21);");
    let (header, door) = export(&a, CUT).await;
    apply(&b, &door);
    assert_eq!(
        ask_question(&b, &armed.request_id).as_deref(),
        Some("Should we proceed?")
    );
    let answer_staying = |suffix: u8, at| {
        for family in ["worker", "sidekick", "policy"] {
            let id = format!("{family}-ask-{suffix}");
            assert_eq!(ask_question(&b, &id), None);
            if family == "policy" {
                assert!(matches!(
                    a.store
                        .answer_parked_policy_ask(&id, "allow", at, Some("session"))
                        .unwrap(),
                    Some(PolicyParkAnswerResult::Authored { .. })
                ));
            } else {
                assert!(matches!(
                    a.store
                        .persist_answer_by(&id, "proceed", at, Some("session"))
                        .unwrap(),
                    PersistAnswerResult::Ok {
                        already_answered: false,
                        ..
                    }
                ));
            }
        }
    };
    answer_staying(1, 35);
    release(&a, &header);
    answer_staying(2, 41);
    assert_eq!(ask_question(&a, &armed.request_id), None);
    assert!(matches!(
        b.store
            .persist_answer_by(&armed.request_id, "no", 42, None)
            .unwrap(),
        PersistAnswerResult::Ok {
            already_answered: false,
            ..
        }
    ));
    let (send, mut received) = tokio::sync::mpsc::unbounded_channel();
    assert_eq!(
        drain_ask_completions_to(&a.store, || panic!("no origin completion")),
        0
    );
    assert_eq!(
        drain_ask_completions_to(&b.store, || Arc::new(Display(send))),
        1
    );
    let body = tokio::time::timeout(std::time::Duration::from_secs(5), received.recv())
        .await
        .unwrap()
        .unwrap();
    let write: cortexkit_role_tool_display::DisplayWrite = serde_json::from_value(body).unwrap();
    assert_eq!(
        write.kind,
        cortexkit_role_tool_display::DisplayKind::Completion
    );
    assert_eq!(write.call_key, "host-call");
    assert_eq!(write.body["state"], "answered");
    assert_eq!(write.body["option"], 1);
    assert_eq!(
        drain_ask_completions_to(&b.store, || panic!("already drained")),
        0
    );
    assert!(received.recv().await.is_none());
    a.refcounts();
    b.refcounts();
}

#[tokio::test]
async fn artifact_made_by_a_module_moves_to_a_receiver_without_the_maker_column() {
    let origin = Rig::new();
    let older = destination();
    let digest = file(&origin, FILE, AGENT, FILE_BYTES);
    origin
        .conn()
        .execute(
            "UPDATE artifact SET maker_module='colliculus' WHERE artifact_id=?1",
            [FILE],
        )
        .unwrap();
    assert_eq!(
        origin
            .store
            .artifact(FILE)
            .unwrap()
            .unwrap()
            .maker_module
            .as_deref(),
        Some("colliculus")
    );

    // The older receiver expects exactly the columns its artifact table has.
    older.sql("ALTER TABLE artifact DROP COLUMN maker_module");
    let (_, door) = export(&origin, CUT).await;
    apply(&older, &door);

    let artifact: (String, String) = older
        .conn()
        .query_row(
            "SELECT owner_agent_id,digest FROM artifact WHERE artifact_id=?1",
            [FILE],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(artifact, (AGENT.to_owned(), digest.clone()));
    assert_eq!(
        std::fs::read(blob_path(&older, &digest)).unwrap(),
        FILE_BYTES
    );
}

#[tokio::test]
async fn alternate_collisions_write_nothing_and_matching_artifact_ids_do_not_recount() {
    let a = Rig::new();
    let b = destination();
    for (rig, review, agent) in [(&a, "carried", AGENT), (&b, "local", "other")] {
        rig.sql(&format!("INSERT INTO review(review_id,agent_id,opened_by_kind,subject_kind,subject_json,ask_request_id,created_at_ms,updated_at_ms)
            VALUES('{review}','{agent}','user','file','{{}}','head-ask',1,1)"));
    }
    let digest = file(&a, FILE, AGENT, FILE_BYTES);
    file(&a, OTHER_FILE, "other", FILE_BYTES);
    file(&b, FILE, AGENT, FILE_BYTES);
    let (header, _) = export(&a, CUT).await;
    let snapshot = a.store.agent_move_snapshot(&header).unwrap().unwrap();
    let content =
        MoveContent::decode(&header, snapshot.records.iter().map(|r| r.json.as_slice())).unwrap();
    let plan = MoveBindingPlan {
        project_root: "/b",
        plan_json: "{}",
        plan_identity: "plan",
    };
    let c = writer(&b);
    let tx = c.unchecked_transaction().unwrap();
    let collision = content.check_collisions(&tx).unwrap().unwrap();
    assert_eq!(collision.table, "review");
    assert_eq!(content.apply(&tx, &plan, 33).unwrap(), Err(collision));
    let bindings: i64 = tx
        .query_row(
            "SELECT count(*) FROM runner_head_binding WHERE agent_id='head'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(bindings, 0);
    tx.execute("DELETE FROM review WHERE review_id='local'", [])
        .unwrap();
    assert_eq!(content.apply(&tx, &plan, 33).unwrap(), Ok(()));
    tx.commit().unwrap();
    b.refcounts();
    assert_eq!(b.store.artifact_blob(&digest).unwrap().unwrap().refcount, 1);

    let removed = release(&a, &header);
    assert!(removed.unreferenced_blobs.is_empty());
    assert_eq!(a.store.artifact_blob(&digest).unwrap().unwrap().refcount, 1);
    assert!(a.store.artifact(FILE).unwrap().is_none());
    assert!(a.store.artifact(OTHER_FILE).unwrap().is_some());
}

#[tokio::test]
async fn a_move_that_ends_a_fleet_dnd_episode_keeps_the_held_peer_message_time() {
    let a = Rig::new();
    let b = destination();
    a.sql(
        "INSERT INTO inbox_dnd_layer VALUES('user_fleet','',1000000,10,10);
         INSERT INTO inbox_dnd_interval(agent_id,started_at_ms) VALUES('head',10);",
    );
    let peer = inbox(
        &a,
        "peer_message",
        "peer-held",
        json!({"recipient_agent_id": AGENT, "message_ids":["peer-1"]}),
    );
    let another_peer = inbox(&a, "peer_message", "peer-held-longer", json!({}));
    // One deadline falls before the move hold, the other overlaps it. Both
    // clocks stopped when the messages first arrived during fleet DND.
    for (item, expiry) in [(&peer, 25), (&another_peer, 35)] {
        a.conn()
            .execute(
                "UPDATE inbox_item SET expires_at_ms=?2,
                   notice_json=json_set(notice_json,'$.expires_at_ms',?2) WHERE item_id=?1",
                rusqlite::params![item, expiry],
            )
            .unwrap();
    }
    b.sql(
        "INSERT INTO peer_messages(id,from_name,to_name,body,created_at,recipient_agent_id)
        VALUES('peer-1','Sender','Head','held message',12,'head')",
    );

    let (header, door) = export(&a, CUT).await;
    assert_eq!(header.inbox_hold_started_at_ms, Some(30));
    apply(&b, &door);

    let (expires, ended): (i64, Option<i64>) = b
        .conn()
        .query_row(
            "SELECT i.expires_at_ms,(SELECT ended_at_ms FROM inbox_dnd_interval WHERE agent_id='head')
             FROM inbox_item i WHERE i.item_id=?1",
            [&peer],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(
        ended,
        Some(33),
        "no layer covers the head at the destination"
    );
    assert_eq!(
        expires, 46,
        "the episode held the message from 12 to 33, so its clock resumes with 13 ms left"
    );
    let longer_expiry: i64 = b
        .conn()
        .query_row(
            "SELECT expires_at_ms FROM inbox_item WHERE item_id=?1",
            [&another_peer],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        longer_expiry, 56,
        "the move hold must not be credited twice"
    );
    let members: i64 = b
        .conn()
        .query_row(
            "SELECT COUNT(*) FROM inbox_release r JOIN inbox_release_member m USING(release_id)
         WHERE r.agent_id='head' AND r.episode_end_ms=33 AND r.state='pending'
           AND m.item_id IN (?1,?2)",
            [&peer, &another_peer],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        members, 2,
        "both held messages belong to the episode's release"
    );
}
