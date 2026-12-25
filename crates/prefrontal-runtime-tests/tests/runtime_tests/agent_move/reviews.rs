use super::carried_content::{export, file};
use super::incoming::{receive, two_stores, Receiver};
use super::release::{release_request, BOX_B};
use super::*;
use prefrontal_core_store::reviews::{NoteInput, SendKey};

const SNAPSHOT: &str = "art_00000000000000a1";
const NOTE_FILE: &str = "art_00000000000000a2";
const SHARED: &str = "art_00000000000000a3";

fn seed_linked_reviews(a: &Rig) {
    a.sql(
        "INSERT INTO manager_task(background_task_id,session_id,substrate,task_state,status_snapshot,time_created,time_updated)
         VALUES ('task-1','worker-1','broca','running','running',1,1),('task-2','worker-2','broca','running','running',1,1);
         INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,asker_agent_id,parent_session_id,question,asked_at)
         VALUES ('freeze-ask','parent_session','worker-1','task-1','head',NULL,'Stays during freeze',1),
                ('release-ask','parent_session','worker-2','task-2','head',NULL,'Stays after release',1);
         INSERT INTO review(review_id,agent_id,opened_by_kind,subject_kind,subject_json,ask_request_id,created_at_ms,updated_at_ms,next_note,next_reply)
         VALUES ('carried','head','agent','diff','{\"kind\":\"diff\",\"base\":\"base\"}','head-ask',4,19,2,2),
                ('stay-freeze','head','agent','file','{\"kind\":\"file\"}','freeze-ask',5,5,1,1),
                ('stay-release','head','agent','file','{\"kind\":\"file\"}','release-ask',5,5,1,1);
         INSERT INTO review_round(review_id,number,version,sender_kind,send_id,snapshot_artifact_id,created_at_ms)
         VALUES ('carried',1,'v1','agent',NULL,'art_00000000000000a1',4),
                ('carried',2,'v2','user','send-round','art_00000000000000a3',9),
                ('stay-freeze',1,'initial','agent',NULL,NULL,5),
                ('stay-release',1,'initial','agent',NULL,NULL,5);
         INSERT INTO review_note(review_id,note_id,seq,round,client_note_id,author_kind,kind,text,attachments_json,state,state_by_kind,state_at_ms,created_at_ms)
         VALUES ('carried','n1',1,2,'client-note','user','finding','Look here','[\"art_00000000000000a2\"]','done','user',19,9),
                ('stay-release','n0',0,1,NULL,'user','comment','Retains snapshot','[\"art_00000000000000a3\"]','open',NULL,NULL,5);
         INSERT INTO review_reply(review_id,reply_id,note_id,author_kind,author_id,text,created_at_ms)
         VALUES ('carried','r1','n1','agent','head','Acknowledged',15);
         INSERT INTO review_send VALUES ('user','send-round','review.round','same-input','carried',
             '{\"review\":\"carried\",\"round\":2,\"notes\":[[\"client-note\",\"n1\"]]}',9);
         INSERT INTO review_event(seq,review_id,kind,body_json,at_ms)
         VALUES (2,'carried','round','{\"round\":1}',4),
                (3,'carried','state','{\"state\":\"done\"}',19),
                (4,'carried','state','{\"state\":\"done\"}',19),
                (5,'carried','reply','{\"reply\":\"r1\"}',15);",
    );
}

fn answer_worker_review(a: &Rig, ask: &str, at: i64) {
    let (answer, round) = a
        .store
        .persist_answer_with_review_round_at_revision(
            ask,
            "proceed",
            at,
            Some("session"),
            None,
            &[NoteInput {
                client_note_id: None,
                kind: "comment".into(),
                anchor: None,
                text: "Worker answer".into(),
                replacement: None,
                severity: None,
                attachments: Vec::new(),
            }],
        )
        .unwrap();
    assert!(matches!(
        answer,
        prefrontal_core::ask::types::PersistAnswerResult::Ok {
            already_answered: false,
            ..
        }
    ));
    assert_eq!(round.unwrap().unwrap().round, Some(2));
}

fn events(rig: &Rig, review: &str) -> Vec<(i64, String, Value, i64)> {
    rig.conn()
        .prepare(
            "SELECT seq,kind,body_json,at_ms FROM review_event WHERE review_id=?1 ORDER BY seq",
        )
        .unwrap()
        .query_map([review], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                serde_json::from_str(&r.get::<_, String>(2)?).unwrap(),
                r.get(3)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn review_round_params(review: &str, version: &str, send: &str) -> Value {
    json!({"review": review, "version": version, "sendId": send,
        "notes":[{"kind":"comment", "text":"Ordinary round"}]})
}

#[tokio::test]
async fn reviews_move_with_fresh_events_scoped_notes_and_their_artifacts() {
    use prefrontal_base::{artifacts_v2::cas_path, reviews};
    let (a, b) = two_stores();
    seed_linked_reviews(&a);
    b.sql("INSERT INTO review_round(review_id,number,version,sender_kind,created_at_ms) VALUES('other-review',1,'existing','user',3);
         INSERT INTO review_note(review_id,note_id,seq,round,author_kind,kind,text,created_at_ms) VALUES('other-review','n1',1,1,'user','comment','Local note',3);
         INSERT INTO review_event(seq,review_id,kind,body_json,at_ms)
         VALUES (2,'other-review','round','{}',3),(4,'other-review','state','{}',3),(8,'other-review','state','{}',3);
         DELETE FROM review_event WHERE seq IN (4,8);");
    let bytes = [
        (
            SNAPSHOT,
            file(&a, SNAPSHOT, AGENT, b"stored diff snapshot"),
            &b"stored diff snapshot"[..],
        ),
        (
            NOTE_FILE,
            file(&a, NOTE_FILE, "other", b"note attachment"),
            &b"note attachment"[..],
        ),
        (
            SHARED,
            file(&a, SHARED, AGENT, b"shared with staying review"),
            &b"shared with staying review"[..],
        ),
    ];
    let (header, door) = export(&a, CUT).await;
    // The local reviews link to freeze-ask and release-ask before the parent session is assigned.
    a.sql("UPDATE ask_requests SET parent_session_id='session' WHERE request_id IN ('freeze-ask','release-ask')");
    assert_eq!(header.counts["review"], 1);
    assert_eq!(header.counts["review_event"], 4);
    a.refcounts();
    b.refcounts();
    let a = a.restart();
    for (review, version) in [("carried", "v2"), ("stay-freeze", "initial")] {
        let refusal = reviews::dispatch(
            reviews::OP_ROUND,
            &review_round_params(review, version, "ordinary"),
            &a.store,
            35,
        )
        .unwrap_err();
        assert_eq!(refusal.code, "agent_move_frozen", "{review}: {refusal:?}");
        assert_eq!(
            a.store
                .review_get(review)
                .unwrap()
                .unwrap()
                .rounds
                .last()
                .unwrap()
                .version,
            version
        );
    }
    answer_worker_review(&a, "freeze-ask", 36);
    assert_eq!(
        a.store
            .review_get("stay-freeze")
            .unwrap()
            .unwrap()
            .answer_round,
        Some(2)
    );
    let runner = Receiver::new(&b);
    receive(&b, &door, &runner, "agent_data.import", CUT)
        .await
        .unwrap();
    assert!(b.store.review_get("carried").unwrap().is_none());
    a.refcounts();
    b.refcounts();
    receive(&b, &door, &runner, "agent_data.activate", CUT)
        .await
        .unwrap();
    let moved = b.store.review_get("carried").unwrap().unwrap();
    assert_eq!(moved.ask_request_id.as_deref(), Some("head-ask"));
    assert_eq!(
        moved
            .rounds
            .iter()
            .map(|r| (
                r.number,
                r.version.as_str(),
                r.snapshot_artifact_id.as_deref()
            ))
            .collect::<Vec<_>>(),
        [(1, "v1", Some(SNAPSHOT)), (2, "v2", Some(SHARED))]
    );
    let note = &moved.notes[0];
    assert_eq!(
        (&*note.note_id, note.round, &*note.text, &*note.state),
        ("n1", 2, "Look here", "done")
    );
    assert_eq!(note.attachments, [NOTE_FILE]);
    assert_eq!(
        (&*note.replies[0].reply_id, &*note.replies[0].text),
        ("r1", "Acknowledged")
    );
    let replay = b
        .store
        .review_send_replay(&SendKey {
            sender: "user".into(),
            send_id: "send-round".into(),
            operation: "review.round",
            fingerprint: "same-input".into(),
        })
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(replay.replayed);
    assert_eq!(
        (
            replay.review_id.as_str(),
            replay.round,
            replay.notes.as_slice()
        ),
        (
            "carried",
            Some(2),
            &[(Some("client-note".to_owned()), "n1".to_owned())][..]
        )
    );
    assert_eq!(
        events(&b, "carried"),
        [
            (9, "round".into(), json!({"round":1}), 4),
            (10, "state".into(), json!({"state":"done"}), 19),
            (11, "state".into(), json!({"state":"done"}), 19),
            (12, "reply".into(), json!({"reply":"r1"}), 15),
        ]
    );
    assert_eq!(
        b.store.review_get("other-review").unwrap().unwrap().notes[0].text,
        "Local note"
    );
    assert_eq!(
        events(&b, "other-review"),
        [
            (1, "created".into(), json!({}), 3),
            (2, "round".into(), json!({}), 3)
        ]
    );
    for (id, digest, expected) in &bytes {
        assert_eq!(
            b.store.artifact(id).unwrap().unwrap().digest.as_deref(),
            Some(digest.as_str())
        );
        assert_eq!(
            std::fs::read(cas_path(&b.dir.join("files"), digest)).unwrap(),
            *expected
        );
    }
    a.refcounts();
    b.refcounts();
    a.call(&door, "agent_data.release", &release_request(CUT, BOX_B))
        .await
        .unwrap();
    let a = a.restart();
    assert!(a.store.review_get("carried").unwrap().is_none());
    assert!(events(&a, "carried").is_empty());
    assert!(a
        .store
        .review_send_replay(&SendKey {
            sender: "user".into(),
            send_id: "send-round".into(),
            operation: "review.round",
            fingerprint: "same-input".into()
        })
        .unwrap()
        .is_none());
    assert!(a.store.artifact(SNAPSHOT).unwrap().is_none());
    assert!(!cas_path(&a.dir.join("files"), &bytes[0].1).exists());
    for (id, digest, expected) in &bytes[1..] {
        assert!(a.store.artifact(id).unwrap().is_some());
        assert_eq!(
            std::fs::read(cas_path(&a.dir.join("files"), digest)).unwrap(),
            *expected
        );
    }
    answer_worker_review(&a, "release-ask", 55);
    for id in ["stay-freeze", "stay-release"] {
        assert_eq!(
            a.store.review_get(id).unwrap().unwrap().answer_round,
            Some(2)
        );
        assert!(b.store.review_get(id).unwrap().is_none());
    }
    a.refcounts();
    b.refcounts();
}

#[tokio::test]
async fn review_ask_alias_collisions_refuse_import_and_are_rechecked_at_activate() {
    let (a, b) = two_stores();
    seed_linked_reviews(&a);
    let (_, door) = export(&a, CUT).await;
    let runner = Receiver::new(&b);
    let insert_collision = "INSERT INTO review(review_id,agent_id,opened_by_kind,subject_kind,subject_json,ask_request_id,created_at_ms,updated_at_ms)
        VALUES ('local-alias','other','user','file','{}','head-ask',1,1)";
    b.sql(insert_collision);
    let refused = receive(&b, &door, &runner, "agent_data.import", CUT)
        .await
        .unwrap_err();
    assert_eq!(refused.code, RefusalCode::LocalAdvanced);
    assert!(refused.message.contains("review"));
    assert!(!b.store.agent_move_reserved(AGENT).unwrap());
    assert!(b.store.review_get("carried").unwrap().is_none());
    a.refcounts();
    b.refcounts();
    b.sql("DELETE FROM review WHERE review_id='local-alias'");
    let cut = OTHER_CUT;
    a.call(&door, "agent_data.abort", &request(CUT))
        .await
        .unwrap();
    a.refcounts();
    b.refcounts();
    let (_, door) = export(&a, cut).await;
    receive(&b, &door, &runner, "agent_data.import", cut)
        .await
        .unwrap();
    a.refcounts();
    b.refcounts();
    b.sql(insert_collision);
    let refused = receive(&b, &door, &runner, "agent_data.activate", cut)
        .await
        .unwrap_err();
    assert_eq!(refused.code, RefusalCode::LocalAdvanced);
    assert!(refused.message.contains("review"));
    assert!(b.store.review_get("carried").unwrap().is_none());
    assert_eq!(
        b.store.review_get("local-alias").unwrap().unwrap().agent_id,
        "other"
    );
    assert!(b.store.runner_head_binding(AGENT).unwrap().is_none());
    receive(&b, &door, &runner, "agent_data.abort", cut)
        .await
        .unwrap();
    a.call(&door, "agent_data.abort", &request(cut))
        .await
        .unwrap();
    a.refcounts();
    b.refcounts();
}

#[tokio::test]
async fn review_references_refuse_carried_uploads_and_preserve_changed_children_on_release() {
    let a = Rig::new();
    seed_linked_reviews(&a);
    let upload = a
        .store
        .create_artifact(&artifact(ArtifactKind::File))
        .unwrap()
        .artifact_id;
    a.conn().execute("UPDATE review_round SET snapshot_artifact_id=?1 WHERE review_id='carried' AND number=1", [&upload]).unwrap();
    let door = Door::default();
    assert_eq!(
        a.call(&door, "agent_data.prepare", &request(CUT))
            .await
            .unwrap_err()
            .code,
        RefusalCode::Busy
    );
    a.refcounts();
    a.conn().execute("UPDATE review_round SET snapshot_artifact_id=NULL WHERE review_id='carried' AND number=1", []).unwrap();
    a.conn().execute("UPDATE review_note SET attachments_json=json_array(?1) WHERE review_id='carried' AND note_id='n1'", [&upload]).unwrap();
    assert_eq!(
        a.call(&door, "agent_data.prepare", &request(CUT))
            .await
            .unwrap_err()
            .code,
        RefusalCode::Busy
    );
    a.conn().execute("UPDATE review_note SET attachments_json='[]' WHERE review_id='carried' AND note_id='n1'", []).unwrap();
    a.conn().execute("UPDATE review_note SET attachments_json=json_array(?1) WHERE review_id='stay-release' AND note_id='n0'", [&upload]).unwrap();
    let (_, door) = export(&a, CUT).await;
    assert_eq!(
        a.store
            .record_artifact_chunk(&upload, 0, 1)
            .unwrap()
            .byte_count,
        Some(1)
    );
    // Change a row out of band to exercise digest comparison and retained dependencies.
    a.sql(
        "UPDATE review_reply SET text='Changed reply' WHERE review_id='carried' AND reply_id='r1'",
    );
    a.call(&door, "agent_data.release", &release_request(CUT, BOX_B))
        .await
        .unwrap();
    let kept = a.store.review_get("carried").unwrap().unwrap();
    assert_eq!(
        kept.rounds.iter().map(|r| r.number).collect::<Vec<_>>(),
        [2]
    );
    assert_eq!(kept.notes[0].note_id, "n1");
    assert_eq!(kept.notes[0].replies[0].text, "Changed reply");
    let error = prefrontal_base::reviews::dispatch(
        prefrontal_base::reviews::OP_ROUND,
        &review_round_params("carried", "v2", "released"),
        &a.store,
        60,
    )
    .unwrap_err();
    assert_eq!(error.code, "agent_move_released");
    assert!(error.message.contains(BOX_B), "{error:?}");
    let counts: (i64, i64) = a
        .conn()
        .query_row(
            "SELECT kept_changed,kept_for_child FROM agent_move_release WHERE cut_id=?1",
            [CUT],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(counts, (1, 4)); // the note, round, review and its ask depend on the changed reply
    assert_eq!(
        a.store
            .record_artifact_chunk(&upload, 1, 1)
            .unwrap()
            .byte_count,
        Some(2)
    );
    a.refcounts();
}
