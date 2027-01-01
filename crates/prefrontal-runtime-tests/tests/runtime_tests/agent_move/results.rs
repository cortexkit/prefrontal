use super::carried_content::{destination, export, inbox};
use super::incoming::{receive, two_stores, Receiver};
use super::release::{release_request, BOX_A, BOX_B};
use super::*;
use prefrontal_base::inbox::family_a::{worker_completion_notice, CoreTemplates};
use prefrontal_base::inbox::render::{render_body, RenderMode};
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::types::{ConsultCasOutcome, ConsultPhase, TerminalNotifyIntent};
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_store::fed_handoff::{Custody, CustodyOutcome, Frame, Receive, INBOX_FAMILY};
use prefrontal_core_store::inbox::{CoreNotice, CoreNoticeOutcome};
use rusqlite::params;

const NOW: i64 = 100;

fn head() -> InboxTarget {
    InboxTarget::Head(AGENT.into())
}

async fn activate_and_release(a: &Rig, b: &Rig, door: &Door) {
    let receiver = Receiver::new(b);
    receive(b, door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    receive(b, door, &receiver, "agent_data.activate", CUT)
        .await
        .unwrap();
    a.call(door, "agent_data.release", &release_request(CUT, BOX_B))
        .await
        .unwrap();
    a.sql(&format!("UPDATE entorhinal_residence SET status='held_elsewhere',holder_box='{BOX_B}',epoch=42 WHERE agent_id='head'"));
    b.sql("UPDATE entorhinal_residence SET status='held_here',holder_box=NULL,epoch=42 WHERE agent_id='head'");
    a.store.set_entorhinal_residence_current(true);
    b.store.set_entorhinal_residence_current(true);
}

fn completion(rig: &Rig, task: &str, run: i64, body: &str) -> String {
    let payload = json!({"parts": [{"type":"text", "text":body}]});
    let completion = worker_completion_notice(&payload, task, run, "wi_test", "session");
    inserted(
        rig.store
            .inbox_insert_core_notice(&head(), &completion.notice, 12)
            .unwrap(),
    )
}

fn inserted(outcome: CoreNoticeOutcome) -> String {
    let CoreNoticeOutcome::Inserted {
        item_id, target, ..
    } = outcome
    else {
        panic!("expected a queued result, got {outcome:?}");
    };
    assert_eq!(target, head());
    item_id
}

#[tokio::test]
async fn prepare_retry_reuses_uploaded_bytes_even_when_a_work_ledger_changes() {
    let a = Rig::new();
    a.sql("INSERT INTO manager_task(background_task_id,parent_session_id,parent_directory,description,
              substrate,task_state,status_snapshot,recovery_state,session_id,started_at,row_version,
              time_created,time_updated,finalized_at)
            VALUES('worker','session','/fixture','finished','broca','completed','completed','terminal','worker-session',6,1,1,10,10)");
    completion(&a, "worker", 5, "the worker's result");
    a.sql(
        "CREATE TRIGGER fail_prepare_recording BEFORE UPDATE OF step ON agent_move_cut
           WHEN NEW.step='prepared' BEGIN SELECT RAISE(ABORT,'prepare recording interrupted'); END",
    );
    let door = Door::default();
    let params = request(CUT);
    assert_eq!(
        a.call(&door, "agent_data.prepare", &params)
            .await
            .unwrap_err()
            .code,
        RefusalCode::Unavailable
    );
    let uploaded = door.0.lock().unwrap().clone();
    assert!(!uploaded.is_empty());
    let spool = std::fs::read_dir(a.dir.join("files/.agent-moves"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    a.sql(
        "DROP TRIGGER fail_prepare_recording;
           UPDATE manager_task SET started_at=5 WHERE background_task_id='worker'",
    );
    let a = a.restart();
    let orphan = spool.with_file_name("prepare-fixture-orphan");
    std::fs::write(&orphan, b"uncheckpointed bytes").unwrap();
    crate::agent_move::sweep(&a.store, &a.dir.join("files"), NOW);
    assert!(!orphan.exists());
    assert!(spool.is_file());
    let reply = a
        .call(&door, "agent_data.prepare", &params)
        .await
        .expect("retry must use the same bytes rather than recheck notice currentness");
    assert_eq!(*door.0.lock().unwrap(), uploaded);
    assert!(!spool.exists());
    assert_eq!(
        reply["items"][0]["endOffset"].as_u64(),
        Some((uploaded.len() / 2) as u64)
    );
    assert_eq!(
        a.call(&door, "agent_data.prepare", &params).await.unwrap(),
        reply
    );
}

#[tokio::test]
async fn concurrent_duplicate_prepare_replays_without_uploading_again() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    #[derive(Default)]
    struct PausedDoor {
        door: Door,
        admit_calls: AtomicUsize,
        admitting: Notify,
        resume: Notify,
    }

    #[async_trait::async_trait]
    impl MoveDoor for PausedDoor {
        async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
            if method == "session.admit" && self.admit_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                self.admitting.notify_one();
                self.resume.notified().await;
            }
            self.door.call(method, params).await
        }
    }

    let a = Rig::new();
    let door = PausedDoor::default();
    let params = request(CUT);
    let prepare = || a.call(&door, "agent_data.prepare", &params);
    let (first, duplicate) = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        tokio::join!(prepare(), async {
            door.admitting.notified().await;
            let duplicate = prepare();
            tokio::pin!(duplicate);
            assert!(futures_util::poll!(&mut duplicate).is_pending());
            door.resume.notify_one();
            duplicate.await
        })
    })
    .await
    .expect("the first prepare did not reach the upload");
    assert_eq!(first.unwrap(), duplicate.unwrap());
    assert_eq!(door.admit_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn abort_removes_a_checkpointed_prepare_spool() {
    #[derive(Default)]
    struct RefusingDoor(Door);

    #[async_trait::async_trait]
    impl MoveDoor for RefusingDoor {
        async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
            if matches!(method, "session.admit" | "session.read") {
                return Err(ErrorBody::new(
                    RefusalCode::Unavailable,
                    "fixture takes no bytes",
                ));
            }
            self.0.call(method, params).await
        }
    }

    let a = Rig::new();
    let door = RefusingDoor::default();
    let params = request(CUT);
    assert_eq!(
        a.call(&door, "agent_data.prepare", &params)
            .await
            .unwrap_err()
            .code,
        RefusalCode::Unavailable
    );
    let staged = a.store.load_move_prepare_checkpoint(CUT).unwrap().unwrap();
    let path = a
        .dir
        .join("files/.agent-moves")
        .join(staged.spool_name.unwrap());
    assert!(path.is_file());
    a.call(&door, "agent_data.abort", &params).await.unwrap();
    assert!(!path.exists());
    assert!(a.store.load_move_prepare_checkpoint(CUT).unwrap().is_none());
}

#[tokio::test]
async fn unread_worker_result_is_claimable_once_as_text_after_the_move() {
    let (a, b) = two_stores();
    a.sql("INSERT INTO manager_task(background_task_id,parent_session_id,parent_directory,description,
              substrate,task_state,status_snapshot,recovery_state,session_id,started_at,row_version,
              time_created,time_updated,finalized_at)
            VALUES('worker','session','/fixture','finished','broca','completed','completed','terminal','worker-session',5,1,1,10,10)");
    let worker = completion(&a, "worker", 5, "the worker's result");
    let stale = completion(&a, "worker", 4, "obsolete worker result");
    let ordinary = inbox(
        &a,
        "ordinary",
        "unchanged regular notice",
        json!({"typed":true}),
    );
    let (header, door) = export(&a, CUT).await;
    activate_and_release(&a, &b, &door).await;

    assert!(a.store.fed_candidates(0, NOW).unwrap().is_empty());
    assert!(a.store.inbox_pending_items(&head()).unwrap().is_empty());
    assert!(b.store.get_task("worker").unwrap().is_none());
    let reply = b
        .store
        .inbox_claim(&InboxClaim {
            target: head(),
            candidate_ids: vec![worker.clone(), stale, ordinary.clone()],
            trigger: ClaimTrigger::UserInput,
            expected_residence_epoch: header.residence_epoch + 1,
            observation: ActivityObservation {
                boot_id: "boot".into(),
                sequence: 1,
                idle: true,
                capabilities: json!({}),
            },
            ride_only_ids: vec![],
            now_ms: NOW,
        })
        .unwrap();
    let ClaimReply::Claimed(claim) = reply else {
        panic!("destination did not claim inbox: {reply:?}")
    };
    assert_eq!(claim.items.len(), 2);
    let moved = claim.items.iter().find(|i| i.item_id == worker).unwrap();
    assert_eq!(moved.family, INBOX_FAMILY);
    assert!(
        matches!(&moved.notice.content, Content::Text(body) if body.text == "the worker's result")
    );
    let rendered = render_body(
        moved,
        None,
        RenderMode::Idle,
        &CoreTemplates::new(Arc::clone(&b.store)),
    )
    .unwrap();
    assert_eq!(rendered.matches("the worker's result").count(), 1);
    let regular = claim.items.iter().find(|i| i.item_id == ordinary).unwrap();
    assert_eq!(regular.family, "ordinary");
    assert_eq!(regular.source["typed"], true);
}

fn consult(a: &Rig, id: &str, kind: &str) {
    let c = a.conn();
    c.execute(
        "INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,
           caller_directory,caller_origin_dir,caller_project_id,caller_project_id_provisional,
           prompt_json,resolved_scope_json,phase,created_at,updated_at,phase_epoch,round)
         VALUES(?1,?2,'primary','session','/fixture','/fixture','project-head',0,
           '{}','{}','gather',10,10,0,-1)",
        params![id, kind],
    )
    .unwrap();
    c.execute("INSERT OR IGNORE INTO work_owner(kind,id,agent_id,created_at) VALUES('consult',?1,'head',10)", [id]).unwrap();
}

/// A finished consult that the moving head owns, started from `session`.
pub(super) fn finished_consult(a: &Rig, id: &str, session: &str) {
    consult(a, id, "verdict");
    a.conn()
        .execute(
            "UPDATE consult SET caller_session=?2,phase='done' WHERE consult_id=?1",
            [id, session],
        )
        .unwrap();
}

fn finish_consult(a: &Rig, id: &str) {
    let intent = TerminalNotifyIntent {
        effect_id: format!("notify-consult-{id}"),
        target_session: Some("session".into()),
        owner_provider: "fixture-provider".into(),
        intent_epoch: 0,
        transport: Some("live_server".into()),
        payload_json: json!({"parts":[{"type":"text","text":"Athena verdict"}]}).to_string(),
        next_reconcile_at: NOW,
        reconcile_deadline: NOW + 100,
    };
    assert!(matches!(
        a.store
            .terminalize_consult_with_intents(
                id,
                ConsultPhase::Gather,
                0,
                ConsultPhase::Failed,
                "fixture",
                &intent,
                NOW,
            )
            .unwrap(),
        ConsultCasOutcome::Applied { .. }
    ));
}

fn spec_notice(a: &Rig, id: &str, key: &str) -> CoreNoticeOutcome {
    a.store
        .inbox_group_f_notice(
            "spec_caller_notice",
            key,
            None,
            "session",
            &json!({"campaign_id":id,"parts":[{"type":"text","text":"Spec report"}]}),
            NOW,
        )
        .unwrap()
}

#[tokio::test]
async fn consult_and_spec_results_follow_the_stored_owner_after_release() {
    let (a, b) = two_stores();
    consult(&a, "local-consult", "verdict");
    finish_consult(&a, "local-consult");
    let local = a.store.inbox_pending_items(&head()).unwrap();
    assert_eq!(local.len(), 1);
    assert_eq!(local[0].family, "consult_completion");
    assert!(matches!(local[0].notice.content, Content::Template(_)));

    let (_, door) = export(&a, CUT).await;
    activate_and_release(&a, &b, &door).await;
    // Seed late results against historical work ownership, not a launch during the freeze.
    consult(&a, "late-consult", "verdict");
    consult(&a, "late-spec", "spec");
    a.sql("INSERT INTO campaign(campaign_id,phase,round_cursor,created_at,updated_at) VALUES('late-spec','done',-1,10,10)");

    finish_consult(&a, "late-consult");
    let spec = inserted(spec_notice(&a, "late-spec", "notify-spec-late"));
    let candidates = a.store.fed_candidates(0, NOW).unwrap();
    assert_eq!(candidates.len(), 2);
    assert!(candidates
        .iter()
        .all(|c| c.item.target == head() && c.dest_box == BOX_B));
    assert!(candidates
        .iter()
        .any(|c| c.item.family == "consult_completion"
            && c.item.source["consult_id"] == "late-consult"));
    assert!(candidates.iter().any(|c| c.item.item_id == spec));

    a.sql("UPDATE agent_identity_replica_agent SET terminal_reason='deleted',terminal_at_ms=101 WHERE agent_id='head'");
    assert!(matches!(
        spec_notice(&a, "late-spec", "notify-spec-retired"),
        CoreNoticeOutcome::Unresolved { .. }
    ));
}

fn admit_awaited(a: &Rig, expected_text: &str) -> String {
    let pending = a.store.awaited_work_pending_admissions().unwrap();
    assert_eq!(pending.len(), 1);
    let handed = a
        .store
        .hand_off_awaited_work_notice(&pending[0], None, NOW)
        .unwrap()
        .expect("a moved head can still receive its awaited-work notice");
    assert_eq!(handed.text.as_deref(), Some(expected_text));
    let notice = CoreNotice {
        family: "awaited_work_result",
        idempotency_key: handed.idempotency_key(),
        text: expected_text.into(),
        read_more: String::new(),
        source: json!({"module": handed.module, "work_key": handed.key, "progress_seq": handed.progress_seq}),
        template: None,
        slots: Default::default(),
        replace_key: None,
        attention: Attention::Wake,
    };
    inserted(
        a.store
            .admit_awaited_work_notice(&pending[0], &handed, None, &notice, NOW)
            .unwrap()
            .expect("awaited work has an inbox recipient"),
    )
}

fn begin_forward(a: &Rig, item: &str, text: &str) -> Frame {
    let candidates = a.store.fed_candidates(0, NOW).unwrap();
    assert!(candidates
        .iter()
        .any(|c| c.item.item_id == item && c.dest_box == BOX_B));
    let account_a = format!("box_{BOX_A}");
    prefrontal_base::bus::handoff::pass(a.store.clone(), &account_a, 0, NOW).unwrap();
    let body: String = a
        .conn()
        .query_row(
            "SELECT frame_json FROM fed_handoff WHERE item_id=?1",
            [item],
            |r| r.get(0),
        )
        .unwrap();
    let frame: Frame = serde_json::from_str(&body).unwrap();
    assert_eq!(frame.item.text, text);
    frame
}

fn accept_forward(a: &Rig, b: &Rig, frame: &Frame) {
    let account_a = format!("box_{BOX_A}");
    let account_b = format!("box_{BOX_B}");
    assert_eq!(
        b.store.fed_receive(&account_b, BOX_A, frame, NOW).unwrap(),
        Receive::Ack
    );
    let body: String = b
        .conn()
        .query_row(
            "SELECT payload_json FROM bus_outbox WHERE object_kind='custody' AND object_key=?1",
            [&frame.delivery_id],
            |r| r.get(0),
        )
        .unwrap();
    let custody: Custody = serde_json::from_str(&body).unwrap();
    assert_eq!(custody.outcome, CustodyOutcome::Accepted);
    a.store
        .fed_custody(&account_a, BOX_B, &custody, NOW)
        .unwrap();
}

fn forward(a: &Rig, b: &Rig, item: &str, text: &str) {
    accept_forward(a, b, &begin_forward(a, item, text));
}

#[tokio::test]
async fn a_wake_after_the_snapshot_is_redirected_without_a_second_forward() {
    const BOX_C: &str = "cccccccccccccccccccccccccccccccc";
    let (a, b) = two_stores();
    let c = destination();
    let (_, out) = export(&a, CUT).await;
    activate_and_release(&a, &b, &out).await;
    let text = "Finished during the move";
    let item = a.post_for(AGENT, text, json!({})).unwrap();
    let frame = begin_forward(&a, &item, text);

    let (_, next) = export(&b, OTHER_CUT).await;
    let account_b = format!("box_{BOX_B}");
    let arrival = b.store.fed_receive(&account_b, BOX_A, &frame, NOW).unwrap();

    let on_c = Receiver::new(&c);
    for op in ["agent_data.import", "agent_data.activate"] {
        receive(&c, &next, &on_c, op, OTHER_CUT).await.unwrap();
    }
    b.call(
        &next,
        "agent_data.release",
        &release_request(OTHER_CUT, BOX_C),
    )
    .await
    .unwrap();
    for rig in [&a, &b] {
        rig.sql(&format!("UPDATE entorhinal_residence SET status='held_elsewhere',holder_box='{BOX_C}',epoch=43 WHERE agent_id='head'"));
    }
    c.sql("UPDATE entorhinal_residence SET status='held_here',holder_box=NULL,epoch=43 WHERE agent_id='head'");
    c.store.set_entorhinal_residence_current(true);

    // The sender learns the new residence without getting an acceptance from B.
    let account_c = format!("box_{BOX_C}");
    for (rig, origin) in [(&a, BOX_A), (&b, BOX_B)] {
        prefrontal_base::bus::handoff::pass(rig.store.clone(), &format!("box_{origin}"), 0, NOW)
            .unwrap();
        let conn = rig.conn();
        let mut stmt = conn
            .prepare("SELECT frame_json FROM fed_handoff WHERE state='sent' AND dest_box=?1")
            .unwrap();
        for wire in stmt.query_map([BOX_C], |r| r.get::<_, String>(0)).unwrap() {
            let frame: Frame = serde_json::from_str(&wire.unwrap()).unwrap();
            assert_eq!(
                c.store
                    .fed_receive(&account_c, origin, &frame, NOW)
                    .unwrap(),
                Receive::Ack
            );
        }
    }
    let pending = c.store.inbox_pending_items(&head()).unwrap();
    let wakes: Vec<_> = pending
        .iter()
        .filter(|item| item.family == INBOX_FAMILY)
        .collect();
    assert_eq!(wakes.len(), 1);
    assert_eq!(wakes[0].notice.idempotency_key, frame.delivery_id);
    assert_eq!(arrival, Receive::Delay);
}

fn head_scope(a: &Rig) -> String {
    a.store.register_head_session_scope(AGENT, 5).unwrap();
    a.conn()
        .query_row(
            "SELECT scope_ref FROM session_scope WHERE kind='head' AND agent_id='head'",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

fn await_progress(a: &Rig, scope: &str) -> String {
    a.store
        .sync_awaited_work(
            "aft",
            &serde_json::from_value(json!({"instance":"one","open":[]})).unwrap(),
            25,
        )
        .unwrap()
        .unwrap();
    a.store
        .open_awaited_work(
            "aft",
            Some(scope),
            &serde_json::from_value(json!({"instance":"one","key":"research","label":"Research"}))
                .unwrap(),
            26,
        )
        .unwrap()
        .unwrap();
    a.store
        .progress_awaited_work(
            "aft",
            &serde_json::from_value(json!({"instance":"one","key":"research","text":"progress"}))
                .unwrap(),
        )
        .unwrap()
        .unwrap();
    admit_awaited(a, "progress")
}

fn finish_awaited(a: &Rig) {
    a.store
        .finish_awaited_work(
            "aft",
            &serde_json::from_value(
                json!({"instance":"one","key":"research","outcome":"done","summary":"finished"}),
            )
            .unwrap(),
            NOW,
        )
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn awaited_work_finishes_after_the_source_scope_is_removed_and_progress_is_forwarded() {
    let (a, b) = two_stores();
    let scope = head_scope(&a);
    let door = Door::default();
    a.call(&door, "agent_data.prepare", &request(CUT))
        .await
        .unwrap();
    // Work admitted after the freeze can still finish, but export ends the
    // head scope and does not allow new work to open through it.
    let progress = await_progress(&a, &scope);
    a.call(&door, "agent_data.export", &request(CUT))
        .await
        .unwrap();

    activate_and_release(&a, &b, &door).await;
    a.store.register_head_session_scope(AGENT, NOW).unwrap();
    let removed_at: Option<i64> = a
        .conn()
        .query_row(
            "SELECT removed_at FROM session_scope WHERE scope_ref=?1",
            [&scope],
            |r| r.get(0),
        )
        .unwrap();
    assert!(removed_at.is_some());
    let progress = begin_forward(&a, &progress, "progress");
    finish_awaited(&a);
    assert!(a
        .store
        .awaited_work_pending_admissions()
        .unwrap()
        .is_empty());
    accept_forward(&a, &b, &progress);
    let result = admit_awaited(&a, "finished");
    forward(&a, &b, &result, "finished");
    assert_eq!(b.store.inbox_pending_items(&head()).unwrap().len(), 2);
    let delivery: (Option<i64>, Option<String>) = a.conn().query_row(
        "SELECT delivered_at_ms,notice_inbox_id FROM awaited_work WHERE module_id='aft' AND work_key='research'", [], |r| Ok((r.get(0)?, r.get(1)?)),
    ).unwrap();
    assert_eq!(delivery, (Some(NOW), None));
}

#[tokio::test]
async fn carried_progress_releases_its_source_slot_for_the_result() {
    let (a, b) = two_stores();
    let progress = await_progress(&a, &head_scope(&a));
    let source_slot = || -> Option<String> {
        a.conn()
            .query_row(
                "SELECT notice_inbox_id FROM awaited_work WHERE module_id='aft' AND work_key='research'",
                [],
                |r| r.get(0),
            )
            .unwrap()
    };
    // Agent move preparation refuses open work. Finish it, then export the
    // move before admitting the result can supersede the progress.
    finish_awaited(&a);
    assert_eq!(a.store.awaited_work_pending_admissions().unwrap().len(), 1);
    assert_eq!(source_slot().as_deref(), Some(progress.as_str()));

    let (_, door) = export(&a, CUT).await;
    activate_and_release(&a, &b, &door).await;
    assert_eq!(source_slot(), None, "release must clear the carried slot");
    a.store.register_head_session_scope(AGENT, NOW).unwrap();
    let pending = b.store.inbox_pending_items(&head()).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].item_id, progress);
    assert_eq!(pending[0].family, INBOX_FAMILY);
    assert!(matches!(&pending[0].notice.content, Content::Text(body) if body.text == "progress"));
    let result = admit_awaited(&a, "finished");
    forward(&a, &b, &result, "finished");
}
