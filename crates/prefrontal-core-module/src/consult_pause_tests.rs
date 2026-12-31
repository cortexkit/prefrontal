use super::super::tests::runtime;
use super::*;
use crate::llm_runner_consumer::LlmRunnerLineageRunState;
use crate::runtime_tests::consult_worktree::consult::{
    artifact_child, create_runtime_consult, FakeRouteCooldownRecorder,
};
use crate::runtime_tests::spec_campaign::campaign_scaffolding::runtime_behavior_tests::{
    continuation_valid_reply, seed_continuation_merge,
};
use prefrontal_campaign::consult::runtime::{
    cancel_consult_attempt_run, consult_active_turn_marker, consult_continuation_marker,
};
use prefrontal_campaign::consult::service_items::ConsultProbeScript;
use prefrontal_campaign::spec::runtime::{
    SPEC_MERGE_REPLY_CONTINUATION_KEY, SPEC_MINT_ONLY_AGGREGATOR_SUBJECT,
    SPEC_SLICE_PLAN_REASK_SUBJECT,
};
use prefrontal_core::consult::types::PanelRoundInput;
use prefrontal_core_store::SPEC_RULING_APPLICATION_SUBJECT;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

fn active_script(rt: &ManagerRuntime) {
    *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
        send_acknowledged: true,
        status: LlmRunnerStatusSnapshot {
            state: Some(LlmRunnerLineageRunState::Active),
            run_id: Some("original-run".into()),
            ..Default::default()
        },
        read: LlmRunnerReadSnapshot {
            messages: Vec::new(),
            lineage_state: crate::llm_runner_consumer::LlmRunnerLineageState {
                last_run_id: Some("original-run".into()),
                state: Some(LlmRunnerLineageRunState::Active),
                reason: None,
                pause_reason: None,
                error: None,
                usage: None,
            },
        },
    });
}

fn stop_probe(
    rt: &ManagerRuntime,
    unknown: bool,
) -> Arc<super::super::worker_pause::SafeStopProbe> {
    let probe = Arc::new(super::super::worker_pause::SafeStopProbe {
        person_stopped: Default::default(),
        entered: Default::default(),
        release: Default::default(),
        block: false,
        unknown,
    });
    *rt.work.pause_safe_stop_probe.lock().unwrap() = Some(probe.clone());
    probe
}

fn seats(rt: &ManagerRuntime, id: &str) -> Vec<LlmAttemptRecord> {
    let consult = create_runtime_consult(rt, id, &[]);
    let now = now_ms();
    rt.store
        .enter_fanout(
            ConsultPhase::Classify,
            consult.phase_epoch,
            &PanelRoundInput {
                consult_id: id.into(),
                round: 0,
                panel_json: json!([{"routeKey":"mock/member","promptParams":{}}]).to_string(),
                runner_up_json: "[]".into(),
                admission_snapshot_ref: "fixture".into(),
                shortfall_json: None,
                selection_meta_json: None,
            },
            now,
        )
        .unwrap();
    pause_seats(rt, id, ConsultPhase::Fanout, 0, now, 2)
}

fn pause_seats(
    rt: &ManagerRuntime,
    id: &str,
    phase: ConsultPhase,
    round: i64,
    now: i64,
    seats: usize,
) -> Vec<LlmAttemptRecord> {
    let mut attempts = Vec::new();
    for slot in 0..seats {
        let attempt_id = format!("{id}-seat-{slot}");
        let send_id = format!("{id}-send-{slot}");
        let payload = json!({"send_id":send_id,"prompt":"review","model":{"providerID":"mock","modelID":"member"},"tools":[{"name":"read"}]}).to_string();
        rt.store
            .prepare_llm_attempt(
                &PrepareLlmAttemptInput {
                    attempt_id: attempt_id.clone(),
                    consult_id: id.into(),
                    phase,
                    round,
                    subject_key: format!("slot{slot}:mock/member"),
                    attempt_n: 1,
                    input_evidence_watermark: 0,
                    payload_digest: payload_digest(&payload).unwrap(),
                    send_payload_json: payload,
                    registry_context_json: None,
                    session_id: format!("{id}-session-{slot}"),
                    send_id: send_id.clone(),
                    next_action_at: now,
                },
                now,
            )
            .unwrap();
        if slot == 0 {
            rt.store
                .transition_llm_attempt(
                    &attempt_id,
                    prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                    now,
                )
                .unwrap();
            rt.store
                .record_attempt_broca_receipt(
                    &attempt_id,
                    &send_id,
                    &json!({"state":"active","run_id":"original-run"}).to_string(),
                    None,
                )
                .unwrap();
        }
        attempts.push(rt.store.get_llm_attempt(&attempt_id).unwrap().unwrap());
    }
    active_script(rt);
    attempts
}

fn control(id: &str) -> Value {
    json!({"consultId":id,"callerSessionID":"parent","reason":"fixture owner hold"})
}

fn restart(previous: &ManagerRuntime) -> Arc<ManagerRuntime> {
    let next = Arc::new(ManagerRuntime::new_with_cooldown_for_tests(
        previous.store.clone(),
        previous.core_ctx.project_root.join("conn.json"),
        previous.core_ctx.sqlite_path.clone(),
        previous.core_ctx.project_root.clone(),
        Arc::new(FakeRouteCooldownRecorder::default()),
    ));
    active_script(&next);
    next
}

struct PauseOwnerClock(i64, tokio::time::Instant);

impl crate::schedule_driver_contract::RecoveryClock for PauseOwnerClock {
    fn now_ms(&self) -> i64 {
        self.0 + self.1.elapsed().as_millis() as i64
    }
}

fn pause_partition_child(rt: &ManagerRuntime, parent: &str) -> String {
    let child = artifact_child(rt, parent).consult;
    pause_seats(
        rt,
        &child.consult_id,
        ConsultPhase::Gather,
        child.round,
        now_ms(),
        1,
    );
    child.consult_id
}

#[tokio::test(start_paused = true)]
async fn consult_pause_quiet_partition_does_not_rearm_the_owner_or_check_children() {
    use prefrontal_core_store::background_pass::PassOwner;

    let mut rt = runtime();
    Arc::get_mut(&mut rt).unwrap().shared_ctx.clock =
        Arc::new(PauseOwnerClock(now_ms(), tokio::time::Instant::now()));
    let parent = "ct_pause_quiet_partition";
    let child = pause_partition_child(&rt, parent);
    stop_probe(&rt, false);
    let reply = rt
        .campaign
        .pause_consult_op(rt.owned_campaign_ports(), control(parent))
        .await
        .unwrap();
    assert_eq!(reply["stopOutcomeUnknown"], false);
    let held = rt.store.consult_pause(&child).unwrap().unwrap();
    assert_eq!(
        held.parent_pause_id.as_deref(),
        reply["pause"]["pauseId"].as_str()
    );
    assert_eq!(
        rt.store.consult_pause_attempts(&held.pause_id).unwrap()[0].stop_state,
        "stopped"
    );

    let owner = PassOwner::Consult;
    let revision = rt.store.background_pass_checkpoint(owner).unwrap().revision;
    let reads = rt.store.connection_access_call_count();
    rt.campaign
        .run_consult_pause_recovery(rt.owned_campaign_ports())
        .await;
    assert_eq!(
        rt.store.connection_access_call_count() - reads,
        1,
        "only the candidate query, no child checks"
    );
    assert_eq!(
        rt.store.background_pass_checkpoint(owner).unwrap().revision,
        revision
    );

    let mut loop_ = crate::background_owner::OwnerLoop::new(owner);
    assert!(loop_
        .run_if_due(&rt.store, rt.shared_ctx.clock.now_ms(), || rt
            .campaign
            .run_consult_owner_pass(rt.owned_campaign_ports()))
        .await
        .unwrap());
    // The pass starts the check of recently ended consults' reports beside itself.
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let reads = rt.store.connection_access_call_count();
    tokio::time::advance(Duration::from_secs(61)).await;
    assert!(!loop_
        .run_if_due(&rt.store, rt.shared_ctx.clock.now_ms(), || rt
            .campaign
            .run_consult_owner_pass(rt.owned_campaign_ports()))
        .await
        .unwrap());
    assert_eq!(rt.store.connection_access_call_count(), reads);
    assert_eq!(
        rt.store.background_pass_checkpoint(owner).unwrap().revision,
        revision
    );
}

#[tokio::test]
async fn consult_pause_inherited_unconfirmed_stop_is_recovered_after_restart() {
    let rt = runtime();
    let parent = "ct_pause_partition_retry";
    let child = pause_partition_child(&rt, parent);
    stop_probe(&rt, true);
    let reply = rt
        .campaign
        .pause_consult_op(rt.owned_campaign_ports(), control(parent))
        .await
        .unwrap();
    assert_eq!(reply["stopOutcomeUnknown"], true);
    let held = rt.store.consult_pause(&child).unwrap().unwrap();
    assert_eq!(
        rt.store.consult_pause_attempts(&held.pause_id).unwrap()[0].stop_state,
        "stopping"
    );
    assert!(rt
        .campaign
        .consult
        .recovery_deadline(rt.shared_ctx.clock.now_ms())
        .is_some());

    let next = restart(&rt);
    assert_eq!(
        next.campaign
            .consult
            .recovery_deadline(next.shared_ctx.clock.now_ms()),
        None
    );
    stop_probe(&next, false);
    next.campaign
        .run_consult_pause_recovery(next.owned_campaign_ports())
        .await;
    assert_eq!(
        next.store.consult_pause_attempts(&held.pause_id).unwrap()[0].stop_state,
        "stopped"
    );
    assert!(next.store.is_consult_paused(&child).unwrap());
    assert!(next.store.is_consult_paused(parent).unwrap());
    assert_eq!(
        next.campaign
            .consult
            .recovery_deadline(next.shared_ctx.clock.now_ms()),
        None
    );
}

#[tokio::test]
async fn consult_pause_stops_sent_holds_unsent_and_freezes_driver_after_restart() {
    let rt = runtime();
    let attempts = seats(&rt, "ct_pause_frontier");
    let probe = stop_probe(&rt, false);
    let before = rt
        .store
        .get_consult_snapshot("ct_pause_frontier")
        .unwrap()
        .unwrap();
    let reply = rt
        .campaign
        .pause_consult_op(rt.owned_campaign_ports(), control("ct_pause_frontier"))
        .await
        .unwrap();
    assert_eq!(reply["stopOutcomeUnknown"], false);
    assert!(
        tokio::time::timeout(Duration::from_millis(20), probe.entered.notified())
            .await
            .is_ok(),
        "sent run reached the shared worker safe-stop path"
    );
    let pause = rt
        .store
        .consult_pause("ct_pause_frontier")
        .unwrap()
        .unwrap();
    let frontier = rt.store.consult_pause_attempts(&pause.pause_id).unwrap();
    assert_eq!(
        frontier
            .iter()
            .map(|row| row.stop_state.as_str())
            .collect::<Vec<_>>(),
        ["stopped", "held"]
    );
    let next = restart(&rt);
    stop_probe(&next, false);
    for attempt in &attempts {
        next.campaign
            .drive_due_consult_attempt(
                next.owned_campaign_ports(),
                attempt,
                attempt.next_action_at + 1,
            )
            .await;
    }
    next.campaign
        .drive_consult(next.owned_campaign_ports(), "ct_pause_frontier")
        .await;
    next.campaign
        .run_consult_recovery(next.owned_campaign_ports())
        .await;
    let after = rt
        .store
        .get_consult_snapshot("ct_pause_frontier")
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            after.consult.phase,
            after.consult.phase_epoch,
            after.consult.round
        ),
        (
            before.consult.phase,
            before.consult.phase_epoch,
            before.consult.round
        )
    );
    assert_eq!(after.attempts, before.attempts);
    assert!(rt
        .store
        .list_due_attempts("ct_pause_frontier", i64::MAX, 100)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn consult_resume_shifts_probe_clocks_and_dispatches_one_frozen_continuation_across_restart()
{
    let rt = runtime();
    let attempts = seats(&rt, "ct_pause_resume");
    stop_probe(&rt, false);
    rt.campaign
        .pause_consult_op(rt.owned_campaign_ports(), control("ct_pause_resume"))
        .await
        .unwrap();
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE consult_pause SET paused_at=paused_at-90000 WHERE consult_id='ct_pause_resume'",
            [],
        )
        .unwrap();
    let pause = rt.store.consult_pause("ct_pause_resume").unwrap().unwrap();
    assert_eq!(
        rt.campaign
            .resume_consult_op(rt.owned_campaign_ports(), control("ct_pause_resume"))
            .await
            .unwrap()["paused"],
        false
    );
    let _guard = rt.campaign.consult.claim_drive("ct_pause_resume").unwrap();
    let resumed = rt.store.consult_pause("ct_pause_resume").unwrap().unwrap();
    let elapsed = resumed.resumed_at.unwrap() - pause.paused_at;
    let stopped = rt
        .store
        .get_llm_attempt(&attempts[0].attempt_id)
        .unwrap()
        .unwrap();
    let held = rt
        .store
        .get_llm_attempt(&attempts[1].attempt_id)
        .unwrap()
        .unwrap();
    assert_eq!(stopped.next_action_at, attempts[0].next_action_at + elapsed);
    assert_eq!(held.next_action_at, attempts[1].next_action_at + elapsed);
    assert_eq!(held.state, LlmAttemptState::Prepared);
    assert!(consult_continuation_marker(&held).is_none());
    let (_, marker) = consult_continuation_marker(&stopped).unwrap();
    let send_id = marker["sendId"].as_str().unwrap().to_owned();
    assert!(send_id.contains(&pause.pause_id));
    let admitted = Arc::new(AtomicBool::new(false));
    let sends = Arc::new(AtomicUsize::new(0));
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new({
                let admitted = admitted.clone();
                let sends = sends.clone();
                let session = stopped.session_id.clone();
                let send_id = send_id.clone();
                move |actual, request| {
                    let admitted = admitted.clone();
                    let sends = sends.clone();
                    let session = session.clone();
                    let send_id = send_id.clone();
                    Box::pin(async move {
                        assert_eq!(actual, format!("alfonso:{session}"));
                        match request["method"].as_str().unwrap() {
                            cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS => {
                                assert_eq!(request["params"]["send_id"], send_id);
                                if admitted.load(Ordering::SeqCst) {
                                    Ok(json!({"state":"active","run_id":"continued-run"}))
                                } else {
                                    Err(
                                        json!({"code":"unknown_send","message":"fixture unknown send"}),
                                    )
                                }
                            }
                            "session.send" => {
                                assert_eq!(request["params"]["send_id"], send_id);
                                for key in ["plan", "tools", "system"] {
                                    assert!(request["params"].get(key).is_none());
                                }
                                assert!(!admitted.swap(true, Ordering::SeqCst));
                                sends.fetch_add(1, Ordering::SeqCst);
                                Ok(json!({"state":"active","run_id":"continued-run"}))
                            }
                            "session.baseline" => Ok(json!({"state":"ready","baseline":{}})),
                            other => panic!("unexpected continuation op {other}: {request}"),
                        }
                    })
                }
            }),
        );
    *broca.description.lock().unwrap() =
        json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["send_status"]});
    rt.campaign
        .follow_consult_attempt(
            rt.campaign_ports(),
            &rt.core_ctx.project_root,
            &broca.consumer(),
            &stopped,
        )
        .await
        .unwrap();
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute("UPDATE llm_attempt SET registry_context_json=json_remove(registry_context_json,'$.pauseResume.receipt') WHERE attempt_id=?1",[&stopped.attempt_id]).unwrap();
    let next = restart(&rt);
    let saved = next
        .store
        .get_llm_attempt(&stopped.attempt_id)
        .unwrap()
        .unwrap();
    next.campaign
        .follow_consult_attempt(
            next.campaign_ports(),
            &next.core_ctx.project_root,
            &broca.consumer(),
            &saved,
        )
        .await
        .unwrap();
    assert_eq!(
        next.campaign
            .resume_consult_op(next.owned_campaign_ports(), control("ct_pause_resume"))
            .await
            .unwrap()["paused"],
        false
    );
    assert_eq!(sends.load(Ordering::SeqCst), 1);
    assert_eq!(
        next.store
            .get_llm_attempt(&saved.attempt_id)
            .unwrap()
            .unwrap()
            .next_action_at,
        stopped.next_action_at
    );
}

#[tokio::test]
async fn consult_pause_unknown_stop_is_retried_and_cannot_resume_early() {
    let rt = runtime();
    seats(&rt, "ct_pause_unknown");
    stop_probe(&rt, true);
    assert_eq!(
        rt.campaign
            .pause_consult_op(rt.owned_campaign_ports(), control("ct_pause_unknown"))
            .await
            .unwrap()["stopOutcomeUnknown"],
        true
    );
    assert_eq!(
        rt.campaign
            .resume_consult_op(rt.owned_campaign_ports(), control("ct_pause_unknown"))
            .await
            .unwrap_err()
            .code,
        "pause_stop_unconfirmed"
    );
    assert!(rt.store.is_consult_paused("ct_pause_unknown").unwrap());
    let next = restart(&rt);
    stop_probe(&next, false);
    next.campaign
        .run_consult_pause_recovery(next.owned_campaign_ports())
        .await;
    assert!(!next.store.is_consult_paused("ct_pause_unknown").unwrap());
    assert!(consult_continuation_marker(
        &next
            .store
            .get_llm_attempt("ct_pause_unknown-seat-0")
            .unwrap()
            .unwrap()
    )
    .is_some());
}

#[tokio::test]
async fn consult_pause_keeps_a_result_accepted_before_the_stop_returns() {
    let rt = runtime();
    let attempts = seats(&rt, "ct_pause_finished");
    let probe = Arc::new(super::super::worker_pause::SafeStopProbe {
        person_stopped: Default::default(),
        entered: Default::default(),
        release: Default::default(),
        block: true,
        unknown: false,
    });
    *rt.work.pause_safe_stop_probe.lock().unwrap() = Some(probe.clone());
    let stopping = tokio::spawn({
        let rt = rt.clone();
        async move {
            rt.campaign
                .pause_consult_op(rt.owned_campaign_ports(), control("ct_pause_finished"))
                .await
                .unwrap()
        }
    });
    probe.entered.notified().await;
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE llm_attempt SET state='replied',result_ref='kept-panel-result' WHERE attempt_id=?1",
            [&attempts[0].attempt_id],
        )
        .unwrap();
    probe.release.notify_one();
    assert_eq!(stopping.await.unwrap()["stopOutcomeUnknown"], false);
    let pause = rt
        .store
        .consult_pause("ct_pause_finished")
        .unwrap()
        .unwrap();
    assert_eq!(
        rt.store.consult_pause_attempts(&pause.pause_id).unwrap()[0].stop_state,
        "completed"
    );
    assert_eq!(
        rt.campaign
            .resume_consult_op(rt.owned_campaign_ports(), control("ct_pause_finished"))
            .await
            .unwrap()["paused"],
        false
    );
    let result = rt
        .store
        .get_llm_attempt(&attempts[0].attempt_id)
        .unwrap()
        .unwrap();
    assert_eq!(result.state, LlmAttemptState::Replied);
    assert_eq!(result.result_ref.as_deref(), Some("kept-panel-result"));
    assert!(consult_continuation_marker(&result).is_none());
}

#[tokio::test]
async fn consult_parent_pause_cascades_but_does_not_release_a_childs_own_hold() {
    let rt = runtime();
    let child = artifact_child(&rt, "ct_pause_parent");
    let child_id = &child.consult.consult_id;
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE consult SET caller_harness='opencode',caller_session='parent'",
            [],
        )
        .unwrap();
    let items = rt
        .store
        .session_consult_stop_items("opencode", "parent")
        .unwrap();
    assert!(items.iter().any(|(id, _, _)| id == "ct_pause_parent"));
    assert!(!items.iter().any(|(id, _, _)| id == child_id));
    let stoppable = |harness: &str| {
        let items = rt.store.session_consult_stop_items(harness, "parent");
        items.unwrap().len()
    };
    assert_eq!(stoppable("claude-code"), 0);
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute("UPDATE consult SET caller_harness=NULL", [])
        .unwrap();
    assert_eq!(stoppable("claude-code"), items.len());
    rt.campaign
        .pause_consult_op(rt.owned_campaign_ports(), control(child_id))
        .await
        .unwrap();
    rt.campaign
        .pause_consult_op(rt.owned_campaign_ports(), control("ct_pause_parent"))
        .await
        .unwrap();
    assert_eq!(
        rt.campaign
            .resume_consult_op(rt.owned_campaign_ports(), control("ct_pause_parent"))
            .await
            .unwrap()["paused"],
        false
    );
    let _guard = rt.campaign.consult.claim_drive("ct_pause_parent").unwrap();
    assert!(rt.store.is_consult_paused(child_id).unwrap());
    assert!(rt
        .store
        .consult_pause(child_id)
        .unwrap()
        .unwrap()
        .parent_pause_id
        .is_none());
    rt.campaign
        .resume_consult_op(rt.owned_campaign_ports(), control(child_id))
        .await
        .unwrap();
    let _child_guard = rt.campaign.consult.claim_drive(child_id).unwrap();
    drop(_guard);
    drop(_child_guard);
    rt.campaign
        .pause_consult_op(rt.owned_campaign_ports(), control("ct_pause_parent"))
        .await
        .unwrap();
    let child_pause = rt.store.consult_pause(child_id).unwrap().unwrap();
    assert!(child_pause.resumed_at.is_none());
    assert_eq!(
        child_pause.parent_pause_id,
        Some(
            rt.store
                .consult_pause("ct_pause_parent")
                .unwrap()
                .unwrap()
                .pause_id
        )
    );
    rt.campaign
        .resume_consult_op(rt.owned_campaign_ports(), control("ct_pause_parent"))
        .await
        .unwrap();
    assert!(!rt.store.is_consult_paused(child_id).unwrap());
}

#[tokio::test]
async fn consult_child_direct_hold_after_parent_pause_keeps_its_own_attribution_and_survives_resume(
) {
    let rt = runtime();
    let child = artifact_child(&rt, "ct_pause_adopt_parent");
    let id = &child.consult.consult_id;
    rt.campaign
        .pause_consult_op(rt.owned_campaign_ports(), control("ct_pause_adopt_parent"))
        .await
        .unwrap();
    let inherited = rt.store.consult_pause(id).unwrap().unwrap();
    assert!(inherited.parent_pause_id.is_some());
    rt.campaign.pause_consult_op(rt.owned_campaign_ports(), json!({"consultId":id,"callerSessionID":"operator:phone","reason":"independent child hold"})).await.unwrap();
    rt.campaign
        .resume_consult_op(rt.owned_campaign_ports(), control("ct_pause_adopt_parent"))
        .await
        .unwrap();
    let own = rt.store.consult_pause(id).unwrap().unwrap();
    assert!(own.resumed_at.is_none());
    assert!(own.parent_pause_id.is_none());
    assert_eq!(own.pause_id, inherited.pause_id);
    assert_eq!(own.paused_by, "operator:phone");
    assert_eq!(own.reason, "independent child hold");
}

#[tokio::test]
async fn consult_cancel_while_a_pause_stop_is_pending_wins_without_a_false_pause_confirmation() {
    let rt = runtime();
    seats(&rt, "ct_pause_cancel_race");
    let probe = Arc::new(super::super::worker_pause::SafeStopProbe {
        person_stopped: Default::default(),
        entered: Default::default(),
        release: Default::default(),
        block: true,
        unknown: false,
    });
    *rt.work.pause_safe_stop_probe.lock().unwrap() = Some(probe.clone());
    let stopping = tokio::spawn({
        let rt = rt.clone();
        async move {
            rt.campaign
                .pause_consult_op(rt.owned_campaign_ports(), control("ct_pause_cancel_race"))
                .await
        }
    });
    probe.entered.notified().await;
    rt.campaign
        .athena_cancel_op(rt.owned_campaign_ports(), control("ct_pause_cancel_race"))
        .await
        .unwrap();
    probe.release.notify_one();
    assert_eq!(
        stopping.await.unwrap().unwrap_err().code,
        "pause_consult_not_live"
    );
    assert!(!rt.store.is_consult_paused("ct_pause_cancel_race").unwrap());
    assert!(rt
        .store
        .get_consult("ct_pause_cancel_race")
        .unwrap()
        .unwrap()
        .phase
        .is_terminal());
}

#[tokio::test]
async fn campaign_pause_holds_dispatch_and_resumes_only_its_slice_workers() {
    use prefrontal_core_store::work_graph_fixtures as fx;
    let rt = runtime();
    seed_executable_campaign(&rt);
    let id = fx::CAMPAIGN;
    let owner = rt
        .store
        .get_consult(id)
        .unwrap()
        .unwrap()
        .caller_session
        .unwrap();
    let params = json!({"consultId":id,"callerSessionID":owner,"reason":"fixture campaign hold"});
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"state":"active","run_id":"slice-run"}),
        ),
    );
    rt.store
        .set_task_substrate_run_json(
            "bg_wg_s2b",
            Some(&json!({"active_run_id":"slice-run","latest_run_id":"slice-run","plan":{"identity":"fixture","composition_digest":"fixture","send_id":"initial","baseline":{}}}).to_string()),
            now_ms(),
        )
        .unwrap();
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute("UPDATE manager_task SET substrate='broca',agent='mason',owner_provider_id='substrate:broca',parent_session_id=?1 WHERE background_task_id IN ('bg_wg_s1','bg_wg_s2b')",[&owner]).unwrap();
    assert_eq!(conn.execute("UPDATE work_items SET status='in_progress',completed_at=NULL,delivery_execution_id=NULL WHERE campaign_id=?1 AND campaign_role='s1'",[id]).unwrap(), 1);
    conn.execute("UPDATE work_item_executions SET terminal_state=NULL,terminalized_at=NULL WHERE background_task_id='bg_wg_s1'", []).unwrap();
    assert!(rt
        .store
        .consult_campaign_workers(id)
        .unwrap()
        .iter()
        .any(|worker| worker == "bg_wg_s1"));
    stop_probe(&rt, false);
    let reply = rt
        .campaign
        .pause_consult_op(rt.owned_campaign_ports(), params.clone())
        .await
        .unwrap();
    assert_eq!(reply["stopOutcomeUnknown"], false, "{reply}");
    assert!(rt.store.is_task_paused("bg_wg_s2b").unwrap());
    assert!(!rt.store.is_task_paused("bg_wg_s1").unwrap());
    assert!(rt.store.get_task_pause("bg_wg_s1").unwrap().is_none());
    rt.campaign
        .run_consult_pause_recovery(rt.owned_campaign_ports())
        .await;
    let parses = prefrontal_core_store::task_run_heartbeat::run_parses_on_this_thread;
    let before = parses();
    for _ in 0..3 {
        rt.campaign
            .run_consult_pause_recovery(rt.owned_campaign_ports())
            .await;
    }
    assert_eq!(
        parses(),
        before,
        "confirmed paused workers must reuse revision-validated snapshots"
    );
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    assert!(!rt
        .campaign
        .spec_runtime_spec_drive_dispatch_seam(rt.owned_campaign_ports(), &snapshot)
        .await
        .unwrap());
    let next = restart(&rt);
    stop_probe(&next, false);
    *next.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    assert_eq!(
        next.campaign
            .resume_consult_op(next.owned_campaign_ports(), params)
            .await
            .unwrap()["paused"],
        false
    );
    assert!(!next.store.is_task_paused("bg_wg_s2b").unwrap());
    assert!(next.store.get_task_pause("bg_wg_s1").unwrap().is_none());
    assert!(!next.store.is_consult_paused(id).unwrap());
}

#[tokio::test]
async fn campaign_pause_takes_over_a_slice_workers_automatic_hold() {
    use prefrontal_core_store::{work_graph_fixtures as fx, TaskHold};
    let rt = runtime();
    seed_executable_campaign(&rt);
    let (id, worker) = (fx::CAMPAIGN, "bg_wg_s2b");
    let owner = rt
        .store
        .get_consult(id)
        .unwrap()
        .unwrap()
        .caller_session
        .unwrap();
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"state":"active","run_id":"slice-run"}),
        ),
    );
    rt.store
        .set_task_substrate_run_json(
            worker,
            Some(r#"{"active_run_id":"slice-run","latest_run_id":"slice-run"}"#),
            now_ms(),
        )
        .unwrap();
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute("UPDATE manager_task SET substrate='broca',agent='mason',owner_provider_id='substrate:broca',parent_session_id=?1 WHERE background_task_id=?2",[owner.as_str(), worker]).unwrap();
    assert!(rt
        .store
        .record_task_account_pause(
            worker,
            &owner,
            "no account",
            "account_limit_exhausted",
            now_ms()
        )
        .unwrap());
    stop_probe(&rt, false);
    let reply = rt
        .campaign
        .pause_consult_op(rt.owned_campaign_ports(), control(id))
        .await
        .unwrap();
    assert_eq!(reply["stopOutcomeUnknown"], false, "{reply}");
    assert_eq!(
        rt.store.task_hold(worker).unwrap(),
        Some(TaskHold::Explicit),
        "a free account must not continue a worker of a paused campaign"
    );
}

#[tokio::test]
async fn consult_and_campaign_cancel_close_an_active_pause() {
    for spec in [false, true] {
        let rt = runtime();
        let id = if spec {
            seed_executable_campaign(&rt);
            prefrontal_core_store::work_graph_fixtures::CAMPAIGN
        } else {
            create_runtime_consult(&rt, "ct_pause_cancel", &[]);
            "ct_pause_cancel"
        };
        rt.campaign
            .pause_consult_op(rt.owned_campaign_ports(), control(id))
            .await
            .unwrap();
        rt.campaign
            .athena_cancel_op(rt.owned_campaign_ports(), control(id))
            .await
            .unwrap();
        let canceled = rt.store.get_consult(id).unwrap().unwrap();
        assert!(canceled.phase.is_terminal());
        assert_eq!(canceled.terminal_reason.as_deref(), Some("canceled"));
        assert!(!rt.store.is_consult_paused(id).unwrap());
    }
}

/// The drive can create the campaign's work items between a cancel's read and
/// its write. That write ends nothing, so the cancel follows the campaign into
/// its new step. If the campaign moves every time, the reply has to say that
/// nothing was cancelled, because nothing would cancel it later either.
#[tokio::test]
async fn campaign_cancel_follows_the_step_that_won_or_says_that_it_did_not_cancel() {
    use prefrontal_campaign::consult::runtime::set_before_cancel_hook_for_test;
    use prefrontal_core_store::work_graph_fixtures as fx;
    let id = fx::CAMPAIGN;
    for (moves, expected) in [(1, "canceled"), (3, "racing")] {
        let rt = runtime();
        seed_executable_campaign(&rt);
        let open = || rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        for table in [("consult", "consult_id"), ("campaign", "campaign_id")] {
            open()
                .execute(
                    &format!("UPDATE {} SET phase='mint' WHERE {}=?1", table.0, table.1),
                    [id],
                )
                .unwrap();
        }
        open()
            .execute(
                "UPDATE work_items SET parent_id=?2 WHERE campaign_id=?1 AND id!=?2",
                [id, "wi:ct_wg_campaign:0:e"],
            )
            .unwrap();
        let tries = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&tries);
        let drive = open();
        set_before_cancel_hook_for_test(id, move || {
            if seen.fetch_add(1, Ordering::SeqCst) < moves {
                for table in [("consult", "consult_id"), ("campaign", "campaign_id")] {
                    drive
                        .execute(
                            &format!(
                                "UPDATE {} SET phase='dispatch',phase_epoch=phase_epoch+1 WHERE {}=?1",
                                table.0, table.1
                            ),
                            [id],
                        )
                        .unwrap();
                }
            }
        });
        let cancel = || {
            rt.campaign
                .athena_cancel_op(rt.owned_campaign_ports(), control(id))
        };
        let reply = cancel().await.unwrap();
        assert_eq!(reply["state"], expected, "{reply}");
        if expected == "racing" {
            assert_eq!(tries.load(Ordering::SeqCst), 3);
            let live = rt.store.get_consult(id).unwrap().unwrap();
            assert!(!live.phase.is_terminal());
            assert_eq!(cancel().await.unwrap()["state"], "canceled");
        }
        let ended = rt.store.get_consult(id).unwrap().unwrap();
        assert_eq!(ended.phase.token(), "failed");
        let verifier: String = open()
            .query_row(
                "SELECT status FROM work_items WHERE id='wi:ct_wg_campaign:0:s1v'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(verifier, "cancelled");
    }
}

fn seed_executable_campaign(rt: &ManagerRuntime) {
    use prefrontal_core_store::work_graph_fixtures as fx;
    fx::seed_campaign(&rt.store).unwrap();
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
        "INSERT INTO campaign(campaign_id,phase,phase_epoch,spec_draft_path,spec_rounds_used,spec_round_cap,
            spec_document_json,clarifications_json,workspace_profile_json,gate_schema_json,
            objective_json,panel_policy_json,budget_json,frozen_base_sha,current_best_sha,
            authority_revision,authority_plan_hash,authority_decision,round_cursor,created_at,updated_at)
         VALUES(?1,'dispatch',0,'/fixture/draft.md',0,1,'{}','[]','{}','{}','{}','{}','{}','','',1,'hash','operator_raw',0,?2,?2)",
        rusqlite::params![fx::CAMPAIGN,now_ms()]).unwrap();
}

fn queued_fixture(
    id: &str,
    outcome: Arc<AtomicUsize>,
) -> (
    Arc<ManagerRuntime>,
    Arc<crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca>,
    Arc<AtomicUsize>,
    String,
) {
    let rt = runtime();
    let attempts = seats(&rt, id);
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "DELETE FROM llm_attempt WHERE attempt_id=?1",
            [&attempts[0].attempt_id],
        )
        .unwrap();
    let attempt = &attempts[1];
    let saved = crate::llm_runner_consumer::RecordedSend {
        send_id: attempt.send_id.clone(),
        project_root: Some(rt.core_ctx.project_root.clone()),
        scope: None,
        request: json!({"send_id":attempt.send_id,"prompt":"frozen initial question","model":{"provider":"mock","model":"member"},"tools":[{"name":"original-tool"}]}).into(),
    };
    assert!(rt
        .store
        .record_attempt_pending_broca_request(
            &attempt.session_id,
            &attempt.send_id,
            &serde_json::to_string(&saved).unwrap()
        )
        .unwrap());
    *rt.campaign.consult_probe_script.lock().unwrap() = None;
    let sends = Arc::new(AtomicUsize::new(0));
    let admitted = Arc::new(AtomicBool::new(false));
    let started = Arc::new(AtomicBool::new(false));
    let original = attempt.send_id.clone();
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new({
                let sends = sends.clone();
                let original = original.clone();
                move |_, request| {
                    let outcome = outcome.clone();
                    let sends = sends.clone();
                    let admitted = admitted.clone();
                    let started = started.clone();
                    let original = original.clone();
                    Box::pin(async move {
                        match request["method"].as_str().unwrap() {
                            cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS => {
                                let send = request["params"]["send_id"].as_str().unwrap();
                                if send == original {
                                    if outcome.load(Ordering::SeqCst) == 3 {
                                        Err(
                                            json!({"code":"unknown_send","message":"fixture send was not admitted"}),
                                        )
                                    } else if started.load(Ordering::SeqCst) {
                                        Ok(json!({"state":"active","run_id":"queued-run"}))
                                    } else {
                                        Ok(
                                            json!({"state":"pending","submission_id":"queued-submission"}),
                                        )
                                    }
                                } else if admitted.load(Ordering::SeqCst) {
                                    Ok(json!({"state":"active","run_id":"resumed-queued-run"}))
                                } else {
                                    Err(
                                        json!({"code":"unknown_send","message":"fixture send was not admitted"}),
                                    )
                                }
                            }
                            "session.retract" => {
                                assert_eq!(
                                    request["params"],
                                    json!({"submission_id":"queued-submission"})
                                );
                                match outcome.load(Ordering::SeqCst) {
                                    0 => Ok(json!({"state":"retracted"})),
                                    1 => {
                                        started.store(true, Ordering::SeqCst);
                                        Ok(json!({"state":"already_started"}))
                                    }
                                    _ => Err(
                                        json!({"code":"temporary_failure","message":"fixture retract outcome unknown"}),
                                    ),
                                }
                            }
                            "run.status" => Ok(json!({"state":"active","run_id":"queued-run"})),
                            "session.send" => {
                                assert_ne!(request["params"]["send_id"], original);
                                assert_eq!(request["params"]["prompt"], "frozen initial question");
                                assert_eq!(
                                    request["params"]["tools"],
                                    json!([{"name":"original-tool"}])
                                );
                                assert!(!admitted.swap(true, Ordering::SeqCst));
                                sends.fetch_add(1, Ordering::SeqCst);
                                Ok(json!({"state":"active","run_id":"resumed-queued-run"}))
                            }
                            "session.baseline" => Ok(json!({"state":"ready","baseline":{}})),
                            other => {
                                panic!("unexpected queued consult operation {other}: {request}")
                            }
                        }
                    })
                }
            }),
        );
    *broca.description.lock().unwrap() =
        json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["send_status","retract"]});
    *rt.work.llm_runner_consumer_override.lock().unwrap() = Some(broca.consumer());
    stop_probe(&rt, false);
    (rt, broca, sends, attempt.attempt_id.clone())
}

fn restart_queued(
    rt: &ManagerRuntime,
    broca: &Arc<crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca>,
) -> Arc<ManagerRuntime> {
    let next = restart(rt);
    *next.campaign.consult_probe_script.lock().unwrap() = None;
    *next.work.llm_runner_consumer_override.lock().unwrap() = Some(broca.consumer());
    stop_probe(&next, false);
    next
}

#[tokio::test]
async fn consult_pause_keeps_cancel_admission_and_records_the_operator_attribution() {
    let rt = runtime();
    create_runtime_consult(&rt, "ct_pause_operator", &[]);
    rt.campaign
        .pause_consult_op(
            rt.owned_campaign_ports(),
            json!({"consultId":"ct_pause_operator","callerSessionID":"operator:phone"}),
        )
        .await
        .unwrap();
    assert_eq!(
        rt.store
            .consult_pause("ct_pause_operator")
            .unwrap()
            .unwrap()
            .paused_by,
        "operator:phone"
    );
    assert_eq!(
        rt.campaign
            .resume_consult_op(
                rt.owned_campaign_ports(),
                json!({"consultId":"ct_pause_operator"})
            )
            .await
            .unwrap()["paused"],
        false
    );
}

#[tokio::test]
async fn consult_cancel_after_resume_targets_the_latest_continuation_not_the_original_run() {
    let rt = runtime();
    let attempts = seats(&rt, "ct_pause_cancel_turn");
    stop_probe(&rt, false);
    rt.campaign
        .pause_consult_op(rt.owned_campaign_ports(), control("ct_pause_cancel_turn"))
        .await
        .unwrap();
    rt.campaign
        .resume_consult_op(rt.owned_campaign_ports(), control("ct_pause_cancel_turn"))
        .await
        .unwrap();
    let _guard = rt
        .campaign
        .consult
        .claim_drive("ct_pause_cancel_turn")
        .unwrap();
    let attempt = rt
        .store
        .get_llm_attempt(&attempts[0].attempt_id)
        .unwrap()
        .unwrap();
    let send = consult_continuation_marker(&attempt).unwrap().1["sendId"]
        .as_str()
        .unwrap()
        .to_owned();
    let cancelled = Arc::new(AtomicBool::new(false));
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new({
                let cancelled = cancelled.clone();
                move |_, request| {
                    let send = send.clone();
                    let cancelled = cancelled.clone();
                    Box::pin(async move {
                        match request["method"].as_str().unwrap() {
                            cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS => {
                                assert_eq!(request["params"]["send_id"], send);
                                Ok(json!({"state":"active","run_id":"continued-run"}))
                            }
                            "run.cancel" => {
                                assert_eq!(request["params"]["run_id"], "continued-run");
                                cancelled.store(true, Ordering::SeqCst);
                                Ok(json!({"state":"ack"}))
                            }
                            other => {
                                panic!("unexpected continuation cancellation op {other}: {request}")
                            }
                        }
                    })
                }
            }),
        );
    *broca.description.lock().unwrap() =
        json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["send_status"]});
    cancel_consult_attempt_run(
        &broca.consumer(),
        &rt.store,
        &rt.core_ctx.project_root,
        &attempt,
    )
    .await
    .unwrap();
    assert!(cancelled.load(Ordering::SeqCst));
}

#[test]
fn consult_pause_uses_the_current_merge_or_repair_turn_even_when_the_clock_moves_backwards() {
    let rt = runtime();
    let mut attempt = seats(&rt, "ct_pause_sequence")[0].clone();
    let mut context = json!({"replyRepair":{"attemptId":attempt.attempt_id,"claimedAt":1000,"continuationSeq":1},"mergeReplyContinuation":{"attemptId":attempt.attempt_id,"claimedAt":900,"continuationSeq":2}});
    attempt.registry_context_json = Some(context.to_string());
    assert_eq!(
        consult_active_turn_marker(&attempt).unwrap().0,
        SPEC_MERGE_REPLY_CONTINUATION_KEY
    );
    context["pauseResume"] =
        json!({"attemptId":attempt.attempt_id,"claimedAt":800,"continuationSeq":3});
    attempt.registry_context_json = Some(context.to_string());
    assert_eq!(
        consult_active_turn_marker(&attempt).unwrap().0,
        "pauseResume"
    );
    context["replyRepair"]["continuationSeq"] = json!(4);
    attempt.registry_context_json = Some(context.to_string());
    assert_eq!(
        consult_active_turn_marker(&attempt).unwrap().0,
        "replyRepair"
    );
}

#[test]
fn consult_pause_reads_the_current_episode_when_the_clock_moves_backwards() {
    let rt = runtime();
    create_runtime_consult(&rt, "ct_pause_clock", &[]);
    rt.store
        .record_consult_pause("ct_pause_clock", "old", "parent", "fixture old hold", 300)
        .unwrap();
    rt.store.complete_consult_resume("old", &[], 400).unwrap();
    rt.store
        .record_consult_pause(
            "ct_pause_clock",
            "current",
            "parent",
            "fixture current hold",
            200,
        )
        .unwrap();
    assert_eq!(
        rt.store
            .consult_pause("ct_pause_clock")
            .unwrap()
            .unwrap()
            .pause_id,
        "current"
    );
}

fn deferred_spec_fixture(
    id: &str,
    expired: bool,
) -> (
    Arc<ManagerRuntime>,
    Arc<crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca>,
    Arc<AtomicUsize>,
    LlmAttemptRecord,
) {
    let rt = runtime();
    let mut attempt = seed_continuation_merge(&rt, id, now_ms(), true);
    let mut payload: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
    crate::structured_output::attach_to_send(
        &crate::consult::reply_contracts::SPEC_AGGREGATOR_CONTRACT,
        &mut payload,
    )
    .unwrap();
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE llm_attempt_body SET send_payload_json=?2 WHERE attempt_id=?1",
            rusqlite::params![attempt.attempt_id, payload.to_string()],
        )
        .unwrap();
    attempt = rt
        .store
        .get_llm_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap();
    active_script(&rt);
    {
        let mut script = rt.campaign.consult_probe_script.lock().unwrap();
        let script = script.as_mut().unwrap();
        script.status.state = Some(LlmRunnerLineageRunState::Completed);
        script.read.lineage_state.state = Some(LlmRunnerLineageRunState::Completed);
    }
    let sends = Arc::new(AtomicUsize::new(0));
    let admitted = Arc::new(AtomicBool::new(false));
    let original = attempt.send_id.clone();
    let value: Value = serde_json::from_str(&continuation_valid_reply()).unwrap();
    let result_reads = Arc::new(AtomicUsize::new(0));
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new({
                let sends = sends.clone();
                move |_, request| {
                    let sends = sends.clone();
                    let admitted = admitted.clone();
                    let original = original.clone();
                    let value = value.clone();
                    let result_reads = result_reads.clone();
                    Box::pin(async move {
                        match request["method"].as_str().unwrap() {
                            "run.result"
                                if expired || result_reads.fetch_add(1, Ordering::SeqCst) > 0 =>
                            {
                                Err(
                                    json!({"code":"not_found","message":"fixture completed result expired during the pause"}),
                                )
                            }
                            "run.result" => Ok(
                                json!({"run_id":request["params"]["run_id"],"state":"completed","final_message":{"ordinal":1,"mid":"m1","text":"submitted"},"structured_output":{"mode":"submit_tool","enforcement":"enforced","validation":"passed","value":value}}),
                            ),
                            cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS => {
                                if request["params"]["send_id"] == original {
                                    Ok(
                                        json!({"state":"finished","run_id":"original-run","reason":"completed"}),
                                    )
                                } else if admitted.load(Ordering::SeqCst) {
                                    Ok(json!({"state":"active","run_id":"replayed-run"}))
                                } else {
                                    Err(
                                        json!({"code":"unknown_send","message":"fixture replay is not yet admitted"}),
                                    )
                                }
                            }
                            "session.send" => {
                                assert_eq!(request["params"]["prompt"], "merge the round");
                                for key in ["plan", "system", "tools"] {
                                    assert!(request["params"].get(key).is_none());
                                }
                                assert!(!admitted.swap(true, Ordering::SeqCst));
                                sends.fetch_add(1, Ordering::SeqCst);
                                Ok(json!({"state":"active","run_id":"replayed-run"}))
                            }
                            "run.status" => Ok(
                                json!({"run_id":request["params"]["run_id"],"state":"completed"}),
                            ),
                            "session.baseline" => Ok(json!({"state":"ready","baseline":{}})),
                            other => {
                                panic!("unexpected deferred spec operation {other}: {request}")
                            }
                        }
                    })
                }
            }),
        );
    *broca.description.lock().unwrap() =
        json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["send_status"]});
    *rt.work.llm_runner_consumer_override.lock().unwrap() = Some(broca.consumer());
    (rt, broca, sends, attempt)
}

#[tokio::test]
async fn paused_spec_merge_result_is_kept_but_accepted_only_after_resume() {
    let (rt, broca, sends, attempt) = deferred_spec_fixture("ct_pause_spec_result", false);
    let before = rt.store.get_consult(&attempt.consult_id).unwrap().unwrap();
    rt.campaign
        .pause_consult_op(rt.owned_campaign_ports(), control(&attempt.consult_id))
        .await
        .unwrap();
    assert!(
        !rt.campaign
            .harvest_terminal_consult_attempt(
                rt.owned_campaign_ports(),
                &attempt,
                &rt.core_ctx.project_root,
                Some(&broca.consumer()),
                now_ms()
            )
            .await
    );
    let held = rt
        .store
        .consult_pause(&attempt.consult_id)
        .unwrap()
        .unwrap();
    assert_eq!(
        rt.store.consult_pause_attempts(&held.pause_id).unwrap()[0].stop_state,
        "completed"
    );
    let paused = rt.store.get_consult(&attempt.consult_id).unwrap().unwrap();
    assert_eq!(
        (paused.phase, paused.phase_epoch),
        (before.phase, before.phase_epoch)
    );
    assert_eq!(
        rt.campaign
            .resume_consult_op(rt.owned_campaign_ports(), control(&attempt.consult_id))
            .await
            .unwrap()["paused"],
        false
    );
    let _guard = rt
        .campaign
        .consult
        .claim_drive(&attempt.consult_id)
        .unwrap();
    assert!(
        rt.campaign
            .harvest_terminal_consult_attempt(
                rt.owned_campaign_ports(),
                &attempt,
                &rt.core_ctx.project_root,
                Some(&broca.consumer()),
                now_ms()
            )
            .await
    );
    assert_eq!(
        rt.store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap()
            .state,
        LlmAttemptState::Replied
    );
    assert!(
        rt.store
            .get_consult(&attempt.consult_id)
            .unwrap()
            .unwrap()
            .phase_epoch
            > before.phase_epoch
    );
    assert_eq!(sends.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn paused_spec_expired_result_replays_the_frozen_question_once_across_restart() {
    let (rt, broca, sends, attempt) = deferred_spec_fixture("ct_pause_spec_expired", true);
    rt.campaign
        .pause_consult_op(rt.owned_campaign_ports(), control(&attempt.consult_id))
        .await
        .unwrap();
    let next = restart(&rt);
    *next.work.llm_runner_consumer_override.lock().unwrap() = Some(broca.consumer());
    assert_eq!(
        next.campaign
            .resume_consult_op(next.owned_campaign_ports(), control(&attempt.consult_id))
            .await
            .unwrap()["paused"],
        false
    );
    let _guard = next
        .campaign
        .consult
        .claim_drive(&attempt.consult_id)
        .unwrap();
    let replay = next
        .store
        .get_llm_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap();
    let marker = consult_continuation_marker(&replay).unwrap().1;
    assert_eq!(marker["replayedExpiredResult"], true);
    assert_eq!(replay.state, LlmAttemptState::Sent);
    assert_ne!(marker["sendId"], attempt.send_id);
    next.campaign
        .follow_consult_attempt(
            next.campaign_ports(),
            &next.core_ctx.project_root,
            &broca.consumer(),
            &replay,
        )
        .await
        .unwrap();
    rusqlite::Connection::open(&next.core_ctx.sqlite_path).unwrap().execute("UPDATE llm_attempt SET registry_context_json=json_remove(registry_context_json,'$.pauseResume.receipt') WHERE attempt_id=?1",[&attempt.attempt_id]).unwrap();
    let recovered = restart(&next);
    let replay = recovered
        .store
        .get_llm_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap();
    recovered
        .campaign
        .follow_consult_attempt(
            recovered.campaign_ports(),
            &recovered.core_ctx.project_root,
            &broca.consumer(),
            &replay,
        )
        .await
        .unwrap();
    assert_eq!(sends.load(Ordering::SeqCst), 1);
    let consult = recovered
        .store
        .get_consult(&attempt.consult_id)
        .unwrap()
        .unwrap();
    assert_eq!(consult.phase, ConsultPhase::Merge.into());
    assert!(consult.terminal_reason.is_none());
}

#[tokio::test]
async fn paused_spec_defers_only_the_result_acceptance_paths_that_move_a_phase() {
    let (rt, _broca, _sends, mut attempt) = deferred_spec_fixture("ct_pause_spec_paths", false);
    for (phase, subject, deferred) in [
        (ConsultPhase::Merge, SPEC_MINT_ONLY_AGGREGATOR_SUBJECT, true),
        (ConsultPhase::Merge, "spec-aggregator", true),
        (ConsultPhase::Merge, SPEC_RULING_APPLICATION_SUBJECT, false),
        (
            ConsultPhase::Synthesize,
            SPEC_SLICE_PLAN_REASK_SUBJECT,
            true,
        ),
        (ConsultPhase::Synthesize, "ordinary-synthesis", false),
        (
            ConsultPhase::Fanout,
            "slot0:test-provider/test-model",
            false,
        ),
    ] {
        attempt.phase = phase;
        attempt.subject_key = subject.into();
        assert_eq!(
            rt.campaign
                .pause_defers_spec_result(rt.campaign_ports(), &attempt),
            deferred
        );
    }
}

#[tokio::test]
async fn consult_queued_retraction_resends_its_frozen_request_once_across_restart() {
    let (rt, broca, sends, attempt) =
        queued_fixture("ct_pause_queued", Arc::new(AtomicUsize::new(0)));
    assert_eq!(
        rt.campaign
            .pause_consult_op(rt.owned_campaign_ports(), control("ct_pause_queued"))
            .await
            .unwrap()["stopOutcomeUnknown"],
        false
    );
    let pause = rt.store.consult_pause("ct_pause_queued").unwrap().unwrap();
    assert_eq!(
        rt.store.consult_pause_attempts(&pause.pause_id).unwrap()[0].stop_state,
        "retracted"
    );
    let next = restart_queued(&rt, &broca);
    next.campaign
        .resume_consult_op(next.owned_campaign_ports(), control("ct_pause_queued"))
        .await
        .unwrap();
    let _guard = next
        .campaign
        .consult
        .claim_drive("ct_pause_queued")
        .unwrap();
    let current = next.store.get_llm_attempt(&attempt).unwrap().unwrap();
    next.campaign
        .follow_consult_attempt(
            next.campaign_ports(),
            &next.core_ctx.project_root,
            &broca.consumer(),
            &current,
        )
        .await
        .unwrap();
    let recovered = restart_queued(&next, &broca);
    let current = recovered.store.get_llm_attempt(&attempt).unwrap().unwrap();
    recovered
        .campaign
        .follow_consult_attempt(
            recovered.campaign_ports(),
            &recovered.core_ctx.project_root,
            &broca.consumer(),
            &current,
        )
        .await
        .unwrap();
    assert_eq!(sends.load(Ordering::SeqCst), 1);
    let send = consult_continuation_marker(&current).unwrap().1["sendId"].clone();
    recovered
        .campaign
        .pause_consult_op(recovered.owned_campaign_ports(), control("ct_pause_queued"))
        .await
        .unwrap();
    recovered
        .campaign
        .resume_consult_op(recovered.owned_campaign_ports(), control("ct_pause_queued"))
        .await
        .unwrap();
    let current = recovered.store.get_llm_attempt(&attempt).unwrap().unwrap();
    assert_ne!(
        consult_continuation_marker(&current).unwrap().1["sendId"],
        send
    );
}

#[tokio::test]
async fn consult_queued_retract_started_stops_the_new_run_at_the_worker_safe_point() {
    let (rt, _broca, sends, _) = queued_fixture("ct_pause_started", Arc::new(AtomicUsize::new(1)));
    let probe = stop_probe(&rt, false);
    assert_eq!(
        rt.campaign
            .pause_consult_op(rt.owned_campaign_ports(), control("ct_pause_started"))
            .await
            .unwrap()["stopOutcomeUnknown"],
        false
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(20), probe.entered.notified())
            .await
            .is_ok()
    );
    let pause = rt.store.consult_pause("ct_pause_started").unwrap().unwrap();
    let held = rt.store.consult_pause_attempts(&pause.pause_id).unwrap();
    assert_eq!(held[0].stop_state, "stopped");
    assert_eq!(held[0].stop_run_id.as_deref(), Some("queued-run"));
    assert_eq!(sends.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn consult_queued_unknown_retraction_never_resends_until_confirmed_after_restart() {
    let outcome = Arc::new(AtomicUsize::new(2));
    let (rt, broca, sends, attempt) = queued_fixture("ct_pause_unknown_retract", outcome.clone());
    assert_eq!(
        rt.campaign
            .pause_consult_op(
                rt.owned_campaign_ports(),
                control("ct_pause_unknown_retract")
            )
            .await
            .unwrap()["stopOutcomeUnknown"],
        true
    );
    assert_eq!(
        rt.campaign
            .resume_consult_op(
                rt.owned_campaign_ports(),
                control("ct_pause_unknown_retract")
            )
            .await
            .unwrap_err()
            .code,
        "pause_stop_unconfirmed"
    );
    let next = restart_queued(&rt, &broca);
    next.campaign
        .run_consult_pause_recovery(next.owned_campaign_ports())
        .await;
    assert!(next
        .store
        .is_consult_paused("ct_pause_unknown_retract")
        .unwrap());
    assert!(
        consult_continuation_marker(&next.store.get_llm_attempt(&attempt).unwrap().unwrap())
            .is_none()
    );
    assert_eq!(sends.load(Ordering::SeqCst), 0);
    assert_eq!(
        broca
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, _, request)| request["method"] == "session.send_status")
            .count(),
        1,
        "the retry uses the persisted runner-owned submission ID"
    );
    outcome.store(0, Ordering::SeqCst);
    next.campaign
        .run_consult_pause_recovery(next.owned_campaign_ports())
        .await;
    assert!(!next
        .store
        .is_consult_paused("ct_pause_unknown_retract")
        .unwrap());
    let current = next.store.get_llm_attempt(&attempt).unwrap().unwrap();
    next.campaign
        .follow_consult_attempt(
            next.campaign_ports(),
            &next.core_ctx.project_root,
            &broca.consumer(),
            &current,
        )
        .await
        .unwrap();
    assert_eq!(sends.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn consult_pause_retries_without_status_then_settles_unknown_after_restart() {
    let id = "ct_pause_never_admitted";
    let (rt, broca, sends, _) = queued_fixture(id, Arc::new(AtomicUsize::new(3)));
    *broca.description.lock().unwrap() =
        json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["retract"]});
    assert_eq!(
        rt.campaign
            .pause_consult_op(rt.owned_campaign_ports(), control(id))
            .await
            .unwrap()["stopOutcomeUnknown"],
        true
    );
    let current = rt.store.consult_pause(id).unwrap().unwrap();
    assert_eq!(
        rt.store.consult_pause_attempts(&current.pause_id).unwrap()[0].stop_state,
        "stopping"
    );
    *broca.description.lock().unwrap() =
        json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["retract","send_status"]});
    let next = restart_queued(&rt, &broca);
    next.campaign
        .run_consult_pause_recovery(next.owned_campaign_ports())
        .await;
    assert_eq!(
        next.store
            .consult_pause_attempts(&current.pause_id)
            .unwrap()[0]
            .stop_state,
        "retracted"
    );
    assert_eq!(sends.load(Ordering::SeqCst), 0);
    assert!(!broca
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(_, _, request)| request["method"] == "session.retract"));
}

#[tokio::test]
async fn consult_cancel_retries_runner_owned_pending_submission_after_restart() {
    let outcome = Arc::new(AtomicUsize::new(2));
    let (rt, broca, sends, id) = queued_fixture("ct_cancel_opaque", outcome.clone());
    let attempt = rt.store.get_llm_attempt(&id).unwrap().unwrap();
    assert!(cancel_consult_attempt_run(
        &broca.consumer(),
        &rt.store,
        &rt.core_ctx.project_root,
        &attempt
    )
    .await
    .is_err());
    let next = restart_queued(&rt, &broca);
    let attempt = next.store.get_llm_attempt(&id).unwrap().unwrap();
    outcome.store(0, Ordering::SeqCst);
    cancel_consult_attempt_run(
        &broca.consumer(),
        &next.store,
        &next.core_ctx.project_root,
        &attempt,
    )
    .await
    .unwrap();
    assert_eq!(sends.load(Ordering::SeqCst), 0);
    let calls = broca.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|(_, _, request)| request["method"] == "session.send_status")
            .count(),
        1
    );
    assert_eq!(
        calls
            .iter()
            .filter(|(_, _, request)| request["method"] == "session.retract")
            .count(),
        2
    );
}
