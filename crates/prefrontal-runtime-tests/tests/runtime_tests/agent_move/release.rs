use super::carried_content::{export, file, inbox};
use super::*;
use cortexkit_role_agent_data::request::Request;
use prefrontal_base::artifacts_v2::{cas_path, create_staging_file};
use rusqlite::params;

pub(super) const BOX_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
pub(super) const BOX_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

pub(super) fn release_request(cut: &str, holder: &str) -> Value {
    let mut params = request(cut);
    params["holder"] = json!("other-computer");
    params["holderBox"] = json!(holder);
    params
}

fn count(rig: &Rig, sql: &str) -> i64 {
    rig.conn().query_row(sql, [], |r| r.get(0)).unwrap()
}

#[test]
fn agent_data_holder_release_request_bytes_are_unchanged() {
    for bytes in [
        r#"{"refs":[{"ref_kind":"agent","ref":"head"}],"cutId":"11111111111111111111111111111111","holder":"other-computer"}"#,
        r#"{"refs":[{"ref_kind":"agent","ref":"head"}],"cutId":"11111111111111111111111111111111","holder":"other-computer","holderBox":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}"#,
    ] {
        let params = serde_json::from_str(bytes).unwrap();
        let Request::Release(request) = Request::decode("agent_data.release", &params).unwrap()
        else {
            panic!("expected a release request");
        };
        assert_eq!(serde_json::to_string(&request).unwrap(), bytes);
    }
}

/// Right after a start the index over inbox items with files may still be missing. A
/// release reads the whole inbox then and must keep the same files.
#[tokio::test]
async fn release_rolls_back_upload_chunks_and_recovers_committed_file_removals() {
    check_release_and_recovery(false).await;
}

#[tokio::test]
async fn release_keeps_the_same_files_once_the_inbox_file_index_is_ready() {
    check_release_and_recovery(true).await;
}

async fn check_release_and_recovery(file_index_ready: bool) {
    let a = Rig::new();
    if file_index_ready {
        a.store.prepare_deferred_migration_indexes().unwrap();
    }
    assert_eq!(
        count(
            &a,
            "SELECT COUNT(*) FROM sqlite_schema WHERE name='inbox_item_files_idx'"
        ),
        i64::from(file_index_ready)
    );
    let root = a.dir.join("files");
    let unshared = file(&a, "art_0000000000000010", AGENT, b"move this blob");
    let shared = file(&a, "art_0000000000000020", AGENT, b"keep this blob");
    let history = file(&a, "art_0000000000000030", AGENT, b"keep history bytes");
    let landed = inbox(
        &a,
        "ordinary",
        "landed history",
        json!({"file_parts":[{"artifact_id":"art_0000000000000030"}]}),
    );
    a.conn()
        .execute(
            "UPDATE inbox_item SET state='landed' WHERE item_id=?1",
            [&landed],
        )
        .unwrap();
    let carried = inbox(&a, "ordinary", "carried item", json!({}));
    let room = inbox(&a, "room_fold", "room item", json!({}));
    let paused = a
        .store
        .create_artifact(&artifact(ArtifactKind::File))
        .unwrap()
        .artifact_id;
    let staying = a
        .store
        .create_artifact(&artifact(ArtifactKind::File))
        .unwrap()
        .artifact_id;
    for id in [&paused, &staying] {
        create_staging_file(&root, id).unwrap();
        std::fs::write(root.join(".staging").join(id), b"chunk").unwrap();
        a.store.record_artifact_chunk(id, 0, 5).unwrap();
    }
    a.sql("INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,residence_epoch,delivery_mode,phase,created_at_ms)
        VALUES('inbox-old','old-send','head','head','wake','pi','{}',3,'prompt','abandoned',12);
         INSERT INTO ask_tool_completion(request_id,runner_json,call_key,schema_pin,original_options_json)
        VALUES('head-ask','{}','call','schema','[]');
         INSERT INTO ask_artifact(request_id,ordinal,artifact_id) VALUES('other-ask',0,'art_0000000000000020');
         INSERT INTO inbox_dnd_interval(agent_id,started_at_ms) VALUES('head',9);
         INSERT INTO head_reader_lease(agent_id,reader_module,app_route,granted_at,expires_at,runner_module,native_session,residence_epoch)
             VALUES('head','reader','phone',1,100,'runner','session',3);
          INSERT INTO runner_head_probe_retry(agent_id,binding_json,threads) VALUES('head','{}',0);");
    a.conn().execute("UPDATE inbox_item SET attempt_id='inbox-old',notice_attempt_id='inbox-old',notice_state='named' WHERE item_id=?1", [&carried]).unwrap();
    a.conn()
        .execute(
            "INSERT INTO inbox_attempt_notice VALUES ('inbox-old',?1)",
            [&carried],
        )
        .unwrap();
    a.conn()
        .execute(
            "INSERT INTO ask_artifact(request_id,ordinal,artifact_id) VALUES('other-ask',1,?1)",
            [&staying],
        )
        .unwrap();
    let (_, door) = export(&a, CUT).await;
    a.sql("CREATE TRIGGER fail_release BEFORE INSERT ON agent_move_tombstone BEGIN SELECT RAISE(ABORT, 'injected release failure'); END;");
    let call = release_request(CUT, BOX_B);
    assert_eq!(
        a.call(&door, "agent_data.release", &call)
            .await
            .unwrap_err()
            .code,
        RefusalCode::Unavailable
    );
    assert_eq!(
        a.store.artifact(&paused).unwrap().unwrap().staging_chunks[0].byte_count,
        5
    );
    assert_eq!(
        std::fs::read(root.join(".staging").join(&paused)).unwrap(),
        b"chunk"
    );
    assert!(a.store.agent_move_upload_garbage().unwrap().is_empty());
    assert!(a.store.artifact_blob_garbage().unwrap().is_empty());
    assert_eq!(
        a.store.agent_move_cut(CUT).unwrap().unwrap().step,
        "exported"
    );
    a.refcounts();

    a.sql("DROP TRIGGER fail_release");
    let reply = json!({"enforced":true});
    // Commit through the store to stop before the participant's first unlink pass.
    assert!(matches!(
        a.store
            .release_agent_move(
                CUT,
                prefrontal_core_store::agent_move::MoveReleaseTarget::Holder(Some(BOX_B)),
                &call,
                &reply,
                30
            )
            .unwrap(),
        prefrontal_core_store::agent_move::MoveRelease::Committed(_)
    ));
    assert_eq!(
        a.store.artifact_blob_garbage().unwrap(),
        vec![unshared.clone()]
    );
    assert_eq!(
        a.store.agent_move_upload_garbage().unwrap(),
        vec![paused.clone()]
    );
    assert!(cas_path(&root, &unshared).is_file());
    assert!(root.join(".staging").join(&paused).is_file());
    assert!(a.store.artifact(&paused).unwrap().is_none());
    a.refcounts();

    let a = a.restart();
    crate::agent_move::sweep(&a.store, &root, 31);
    assert!(!cas_path(&root, &unshared).exists());
    assert!(cas_path(&root, &shared).is_file());
    assert!(cas_path(&root, &history).is_file());
    assert!(!root.join(".staging").join(&paused).exists());
    assert!(root.join(".staging").join(&staying).is_file());
    assert!(a.store.artifact_blob_garbage().unwrap().is_empty());
    assert!(a.store.agent_move_upload_garbage().unwrap().is_empty());
    assert_eq!(
        a.store
            .record_artifact_chunk(&paused, 5, 1)
            .unwrap_err()
            .refusal(),
        Some(StoreRefusal::AgentMoveReleased)
    );
    assert!(a.store.record_artifact_chunk(&staying, 5, 1).is_ok());
    let err = a
        .store
        .create_artifact(&artifact(ArtifactKind::Link))
        .unwrap_err();
    assert_eq!(
        prefrontal_core_store::CoreStoreError::move_released_detail(&err.to_string()),
        Some(BOX_B)
    );
    assert_eq!(count(&a, "SELECT COUNT(*) FROM entorhinal_head_session_end WHERE agent_id='head' AND release_reason='moved' AND released_at_ms=30"), 1);
    assert_eq!(
        count(
            &a,
            "SELECT COUNT(*) FROM head_reader_lease WHERE end_reason='head_moved' AND ended_at=30"
        ),
        1
    );
    assert_eq!(count(&a, "SELECT COUNT(*) FROM runner_head_probe_retry"), 0);
    assert_eq!(count(&a, "SELECT COUNT(*) FROM ask_tool_completion"), 0);
    assert_eq!(
        count(
            &a,
            "SELECT COUNT(*) FROM ask_requests WHERE request_id='head-ask'"
        ),
        0
    );
    assert_eq!(count(&a, "SELECT COUNT(*) FROM inbox_attempt_notice"), 0);
    assert_eq!(
        count(
            &a,
            "SELECT COUNT(*) FROM inbox_dnd_interval WHERE ended_at_ms=30"
        ),
        1
    );
    assert_eq!(count(&a, "SELECT COUNT(*) FROM agent_residence WHERE agent_id='head' AND residence_machine_id IS NULL AND residence_harness IS NULL AND residence_address_json IS NULL AND residence_epoch IS NULL AND residence_state IS NULL"), 1);
    assert_eq!(
        a.store.agent_move_destination(AGENT).unwrap().as_deref(),
        Some(BOX_B)
    );
    assert_eq!(
        a.call(&door, "agent_data.release", &call).await.unwrap(),
        reply
    );
    assert_eq!(
        a.call(&door, "agent_data.status", &request(CUT))
            .await
            .unwrap()["step"],
        "released"
    );
    assert_eq!(
        a.call(&door, "agent_data.release", &release_request(CUT, BOX_A))
            .await
            .unwrap_err()
            .code,
        RefusalCode::IdReused
    );
    assert_eq!(
        a.conn()
            .query_row(
                "SELECT retired_reason FROM inbox_item WHERE item_id=?1",
                [&room],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
        "obsolete"
    );
    assert_eq!(
        a.conn()
            .query_row(
                "SELECT COUNT(*) FROM inbox_item WHERE item_id=?1",
                [&carried],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );
    a.refcounts();
}

#[tokio::test]
async fn release_removes_typed_runner_head_state() {
    let source = Rig::new();
    let binding = source.store.runner_head_binding(AGENT).unwrap().unwrap();
    source.sql("DELETE FROM runner_head_binding WHERE agent_id='head'");
    source.store.record_runner_head_plan(&binding, 1).unwrap();
    assert!(source
        .store
        .mark_runner_head_adopted(AGENT, &binding.plan_identity, 1)
        .unwrap());
    assert!(source.store.typed_runner_head(AGENT).unwrap().is_some());

    let (_, door) = export(&source, CUT).await;
    source
        .call(&door, "agent_data.release", &release_request(CUT, BOX_B))
        .await
        .unwrap();
    assert_eq!(
        count(
            &source,
            "SELECT COUNT(*) FROM runner_head_state WHERE agent_id='head'"
        ),
        0
    );
    assert_eq!(count(&source, "SELECT COUNT(*) FROM agent_move_release"), 1);
    assert_eq!(count(&source, "SELECT COUNT(*) FROM agent_move_freeze"), 0);
}

/// A move doesn't carry the files of a Fonso's private folder, so the person has to know
/// where they are. Nobody is told about an empty folder.
#[tokio::test]
async fn the_person_hears_of_the_files_that_a_moved_fonso_leaves_behind() {
    for (files, told) in [(false, 0), (true, 1)] {
        let source = Rig::new();
        let folder = source
            .store
            .module_data_dir()
            .unwrap()
            .unwrap()
            .join("agents")
            .join(AGENT)
            .join("workspace");
        std::fs::create_dir_all(&folder).unwrap();
        if files {
            std::fs::write(folder.join("list.md"), "milk").unwrap();
        }
        let (_, door) = export(&source, CUT).await;
        for _ in 0..2 {
            source
                .call(&door, "agent_data.release", &release_request(CUT, BOX_B))
                .await
                .unwrap();
        }
        assert_eq!(
            count(
                &source,
                &format!(
                    "SELECT COUNT(*) FROM user_notice WHERE key='left-files:{CUT}'
                     AND instr(body,'{}')>0",
                    folder.display()
                )
            ),
            told
        );
        assert_eq!(folder.join("list.md").exists(), files);
    }
}

#[tokio::test]
async fn release_keeps_changed_item_and_parent_of_changed_ask_child() {
    let a = Rig::new();
    let changed = inbox(&a, "ordinary", "changed", json!({}));
    file(&a, "art_0000000000000040", "other", b"original attachment");
    file(&a, "art_0000000000000041", "other", b"changed attachment");
    a.sql("INSERT INTO ask_artifact(request_id,ordinal,artifact_id) VALUES('head-ask',0,'art_0000000000000040');");
    let (_, door) = export(&a, CUT).await;
    let above = inbox(&a, "ordinary", "above", json!({}));
    a.sql(
        "DROP TRIGGER move_fence_inbox_item_UPDATE;
           DROP TRIGGER move_fence_ask_artifact_UPDATE;
           UPDATE ask_artifact SET artifact_id='art_0000000000000041' WHERE request_id='head-ask';",
    );
    a.conn()
        .execute(
            "UPDATE inbox_item SET created_at_ms=11 WHERE item_id=?1",
            [&changed],
        )
        .unwrap();
    a.call(&door, "agent_data.release", &release_request(CUT, BOX_B))
        .await
        .unwrap();
    let a = a.restart();
    a.sql(&format!("UPDATE entorhinal_residence SET status='held_elsewhere',holder_box='{BOX_B}' WHERE agent_id='head'"));
    assert_eq!(count(&a, "SELECT kept_changed FROM agent_move_release"), 2);
    assert_eq!(
        count(&a, "SELECT kept_for_child FROM agent_move_release"),
        1
    );
    assert_eq!(
        count(
            &a,
            "SELECT COUNT(*) FROM ask_requests WHERE request_id='head-ask'"
        ),
        1
    );
    assert_eq!(
        count(
            &a,
            "SELECT COUNT(*) FROM ask_artifact WHERE request_id='head-ask' AND artifact_id='art_0000000000000041'"
        ),
        1
    );
    let candidates = a.store.fed_candidates(0, 100).unwrap();
    assert_eq!(
        candidates
            .iter()
            .map(|c| &c.item.item_id)
            .collect::<Vec<_>>(),
        [&above]
    );
    prefrontal_base::bus::handoff::pass(a.store.clone(), &format!("box_{BOX_A}"), 0, 100).unwrap();
    assert_eq!(count(&a, "SELECT COUNT(*) FROM fed_handoff"), 1);
    assert_eq!(
        a.conn()
            .query_row(
                "SELECT state FROM inbox_item WHERE item_id=?1",
                [&changed],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
        "pending"
    );
    a.refcounts();
}

#[tokio::test]
async fn abandonment_requires_a_current_post_deadline_reading_and_notices_only_once() {
    const HOUR: i64 = 3_600_000;
    let a = Rig::new();
    let door = Door::default();
    a.freeze();
    a.call(&door, "agent_data.status", &request(CUT))
        .await
        .unwrap();
    let set_reading = |rig: &Rig, status: &str, epoch: i64, at: i64| {
        rig.conn().execute("UPDATE entorhinal_residence SET status=?1,epoch=?2,observed_at_ms=?3,moving=0 WHERE agent_id='head'", params![status,epoch,at]).unwrap();
    };
    let now = HOUR + 100;
    a.store.set_entorhinal_residence_current(true);
    for (status, epoch, at) in [
        ("held_here", 41, HOUR + 25),
        ("held_here", 41, HOUR + 30),
        ("held_here", 42, HOUR + 31),
        ("unknown", 41, HOUR + 31),
    ] {
        set_reading(&a, status, epoch, at);
        assert!(a.store.sweep_abandoned_agent_moves(now).unwrap().is_empty());
        assert_eq!(count(&a, "SELECT COUNT(*) FROM agent_move_freeze"), 1);
        assert_eq!(count(&a, "SELECT COUNT(*) FROM user_notice"), 0);
    }
    set_reading(&a, "held_elsewhere", 42, HOUR + 31);
    a.store.set_entorhinal_residence_current(false);
    assert!(a.store.sweep_abandoned_agent_moves(now).unwrap().is_empty());
    assert_eq!(count(&a, "SELECT COUNT(*) FROM user_notice"), 0);
    a.store.set_entorhinal_residence_current(true);
    assert!(a.store.sweep_abandoned_agent_moves(now).unwrap().is_empty());
    assert_eq!(count(&a, "SELECT COUNT(*) FROM user_notice WHERE sender_kind='system' AND subject_agent_id='head'"), 1);
    let a = a.restart();
    a.store.set_entorhinal_residence_current(true);
    a.sql("DELETE FROM user_notice");
    assert!(a.store.sweep_abandoned_agent_moves(now).unwrap().is_empty());
    assert_eq!(count(&a, "SELECT COUNT(*) FROM user_notice"), 0);
    assert_eq!(count(&a, "SELECT COUNT(*) FROM agent_move_freeze"), 1);
    set_reading(&a, "held_here", 41, HOUR + 32);
    assert_eq!(
        a.store.sweep_abandoned_agent_moves(now).unwrap(),
        [(CUT.into(), AGENT.into())]
    );
    assert!(a.store.sweep_abandoned_agent_moves(now).unwrap().is_empty());
    assert_eq!(count(&a, "SELECT COUNT(*) FROM agent_move_member"), 0);
    assert_eq!(
        count(
            &a,
            "SELECT COUNT(*) FROM ask_requests WHERE request_id='head-ask'"
        ),
        1
    );
    assert_eq!(
        a.store.agent_move_cut(CUT).unwrap().unwrap().step,
        "aborted"
    );
    a.refcounts();
}

#[tokio::test]
async fn destination_confirmation_resolves_the_stalled_move_notice() {
    let a = Rig::new();
    let (_, door) = export(&a, CUT).await;
    let now = 3_600_100;
    a.conn()
        .execute(
            "UPDATE entorhinal_residence SET status='held_elsewhere',epoch=42,observed_at_ms=?1 WHERE agent_id=?2",
            params![now, AGENT],
        )
        .unwrap();
    a.store.set_entorhinal_residence_current(true);
    a.store.sweep_abandoned_agent_moves(now).unwrap();
    let notice = || {
        a.store
            .get_user_notice_by_key("system", "system", &format!("stalled-move:{CUT}"))
            .unwrap()
            .unwrap()
    };
    assert_eq!(notice().resolved_at, None);

    a.call(&door, "agent_data.release", &release_request(CUT, BOX_B))
        .await
        .unwrap();
    let row = notice();
    assert_eq!(row.state, "resolved");
    assert!(row.resolved_at.is_some());
    assert!(row.resolution.is_some());
}
