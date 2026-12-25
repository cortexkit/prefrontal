use crate::clock::now_ms;
use crate::manager_runtime::worker_pause::OWNER_RESUME_TEXT;
use crate::work_run_state::parse_llm_runner_run_state;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::types::RecordAskInput;
use prefrontal_core::effects::dispatch::DispatchOutcome;
use prefrontal_core::effects::store::EffectStore;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

use crate::llm_runner_consumer::PendingSteer;
use crate::runtime_tests::lifecycle::worker_pause::tests::{params, runtime, seed, stop};

#[test]
fn resumed_mason_host_run_submission_completes_without_another_nudge() {
    let daemon = crate::runtime_tests::runner::llm_runner_consumer_stream::FakeSubcDaemon::for_refused_send_tests(
        "resumed-mason-host-submit",
    );
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            for observation in ["control", "status", "terminal_recovery"] {
                let id = format!("bg_resumed_mason_{observation}");
                let rt = crate::runtime_tests::lifecycle::worker_pause::tests::paused_with_active_broca(&id, &daemon).await;
                rt.store.register_inbox_test_heads_for_parents().unwrap();
                let task = rt.store.get_task(&id).unwrap().unwrap();
                let mut state = parse_llm_runner_run_state(&task);
                state.mason_submit_tool = Some(true);
                rt.store.set_task_substrate_run_json(
                    &id, Some(&serde_json::to_string(&state).unwrap()), now_ms(),
                ).unwrap();
                let mut resume = params(&id);
                resume["prompt"] = json!("Continue the original work");
                let sends_before = daemon.sends().len();
                rt.work.resume_worker_op(rt.owned_work_context(), resume).await.unwrap();
                assert!(!rt.work.worker_is_paused(&id));
                let sends = daemon.sends();
                assert_eq!(sends.len(), sends_before + 1);
                assert_eq!(sends.last().unwrap()["structured_output"],
                    crate::finalization_contract::MASON_RESULT_CONTRACT.send_member());

                // A host continuation need not name a send from core's journal. The
                // live observation must still retain the run that can accept a submit.
                let run = "run-unrecorded-resume";
                let live = crate::llm_runner_consumer::decode_run_status_reply_for_test(
                    json!({"state":"active", "run_id":run}),
                );
                *rt.work.llm_runner_status_override.lock().unwrap() = Some(live);
                let task = rt.store.get_task(&id).unwrap().unwrap();
                match observation {
                    "control" => {
                        let event = crate::llm_runner_consumer::parse_subscription_event(
                            "worker-session",
                            &serde_json::to_vec(&json!({"kind":"control", "event":{
                                "type":"run_started", "run_id":run, "send_id":null,
                            }})).unwrap(),
                            false,
                        ).unwrap();
                        rt.work.task_lifecycle_reconcile_broca_run(rt.work_context().ports, "worker-session", &event).await;
                    }
                    "status" => {
                        rt.work.llm_runner_status_snapshot_for_task(rt.work_context().ports, &task, "worker-session").await.unwrap();
                    }
                    "terminal_recovery" => {
                        let ended = crate::llm_runner_consumer::decode_run_status_reply_for_test(
                            json!({"state":"completed", "run_id":"run-after-restart"}),
                        );
                        assert!(!rt.work.worker_liveness_apply_broca_terminal(rt.work_context().ports,
                            &task, &ended, now_ms(), false,
                        ).await);
                    }
                    _ => unreachable!(),
                }
                let task = rt.store.get_task(&id).unwrap().unwrap();
                let state = parse_llm_runner_run_state(&task);
                assert_eq!(state.active_run_id.as_deref(), Some(run), "{observation}");
                assert_eq!(state.mason_run_anchors.get(run),
                    Some(&task.started_at.unwrap_or(task.time_created)), "{observation}");
                assert!(!state.run_sends.contains_key(run));

                // The submit is carried only by run.status, never a transcript tag.
                let submission = json!({"state":"completed", "run_id":run, "structured_output":{
                    "mode":"submit_tool", "enforcement":"enforced", "validation":"passed",
                    "value":{"status":"completed", "changed_files":[], "commit_sha":"",
                        "verified":[], "notes":["submitted after resume"], "mutation_evidence":[],
                        "confidence":null, "least_confident":[]},
                }});
                *rt.work.llm_runner_status_override.lock().unwrap() = Some(
                    crate::llm_runner_consumer::decode_run_status_reply_for_test(submission),
                );
                rt.work.capture_pending_mason_reports(&task).await;
                let task = rt.store.get_task(&id).unwrap().unwrap();
                let state = parse_llm_runner_run_state(&task);
                let saved = &state.mason_submissions[run];
                assert_eq!(saved.report["validation"], "passed");
                assert!(saved.snapshotted_at >= task.started_at.unwrap_or(task.time_created));
                assert!(crate::finalization_contract::mason_delivery_for_task(&task, &[]).is_some());

                // A later empty run must not hide the earlier submitted value.
                *rt.work.llm_runner_status_override.lock().unwrap() = Some(
                    crate::llm_runner_consumer::decode_run_status_reply_for_test(
                        json!({"state":"active", "run_id":"run-empty-after-submit"}),
                    ),
                );
                rt.work.llm_runner_status_snapshot_for_task(rt.work_context().ports, &task, "worker-session").await.unwrap();
                *rt.work.llm_runner_status_override.lock().unwrap() = Some(
                    crate::llm_runner_consumer::decode_run_status_reply_for_test(json!({
                        "state":"completed", "run_id":"run-empty-after-submit", "structured_output":{
                            "mode":"submit_tool", "enforcement":"enforced", "validation":"absent",
                        },
                    })),
                );
                rt.work.unconditional_completion_sweep_transcripts.lock().unwrap()
                    .insert("worker-session".into(), vec![]);
                *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
                    result_json: "{}".into(),
                });
                rt.work.drive_contract_stall_action(rt.work_context().ports, "worker-session", "substrate:broca", 0, None,
                    Some("missing declaration"), Some("missing declaration"), now_ms()).await;
                let task = rt.store.get_task(&id).unwrap().unwrap();
                let (fresh, ended) = rt.work.llm_runner_probe_missed_terminal(rt.work_context().ports,
                    &task, "worker-session", now_ms(), true,
                ).await.unwrap().unwrap();
                assert!(rt.work.worker_liveness_apply_broca_terminal(rt.work_context().ports, &fresh, &ended, now_ms(), false).await,
                    "{observation}");
                let task = rt.store.get_task(&id).unwrap().unwrap();
                assert_eq!(task.task_state.as_deref(), Some("completed"));
                let results = rt.store.list_task_result_declarations(&id).unwrap();
                assert_eq!(results.len(), 1);
                let text = results[0].result_text.as_deref().unwrap();
                assert!(text.contains("submitted after resume"));
                assert!(text.contains("submit_tool"));
                let family = prefrontal_core_store::inbox::WORKER_COMPLETION;
                let key = format!("{family}:{id}:{}", task.started_at.unwrap_or(task.time_created));
                assert!(rt.store.inbox_core_item_by_key(family, &key).unwrap().is_some(),
                    "the parent receives the ordinary completion notice");
                for attempts in 0..3 {
                    rt.work.drive_contract_stall_action(rt.work_context().ports, "worker-session", "substrate:broca", attempts,
                        None, Some("missing declaration"), Some("missing declaration"), now_ms()).await;
                }
                assert_eq!(rt.store.count_effect_intents_with_prefix(&format!("contract-nudge-{id}-")).unwrap(), 0);
                assert_eq!(daemon.sends().len(), sends_before + 1);
            }
        });
}

#[test]
fn live_mason_anchor_keeps_old_runs_fenced_and_legacy_workers_unchanged() {
    let mut task = ManagerTaskRecord {
        agent: Some("mason".into()),
        task_state: Some("running".into()),
        time_created: 100,
        started_at: Some(200),
        substrate_run_json: Some(json!({"mason_submit_tool":true}).to_string()),
        ..Default::default()
    };
    let mut state = parse_llm_runner_run_state(&task);
    state.mason_run_anchors.insert("old-run".into(), 100);
    state.anchor_live_mason_run(&task, "old-run");
    assert_eq!(state.mason_run_anchors["old-run"], 100);
    assert!(!crate::finalization_contract::mason_run_in_task_window(
        &task, &state, "old-run", 100
    ));
    for (agent, status, offered) in [
        ("mason", "running", false),
        ("mason", "completed", true),
        ("alfonso", "running", true),
    ] {
        task.agent = Some(agent.into());
        task.task_state = Some(status.into());
        task.substrate_run_json = Some(json!({"mason_submit_tool":offered}).to_string());
        state.anchor_live_mason_run(&task, "not-a-live-mason");
        assert!(!state.mason_run_anchors.contains_key("not-a-live-mason"));
    }
}

#[test]
fn unknown_steer_does_not_block_a_bare_resume_or_its_next_opening() {
    let daemon = crate::runtime_tests::runner::llm_runner_consumer_stream::FakeSubcDaemon::for_refused_send_tests(
        "audit-unknown-resume",
    );
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let id = "bg_audit_unknown";
            let rt =
                crate::runtime_tests::lifecycle::worker_pause::tests::paused_with_active_broca(
                    id, &daemon,
                )
                .await;
            let mut state = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
            state.pending_steers.insert("unknown-steer".into(), PendingSteer {
            request:json!({"send_id":"unknown-steer","prompt":"do not duplicate uncertain text"}),
            run_id:Some("run-before-pause".into()), ..Default::default()
        });
            state.unknown_send_ids.insert("unknown-steer".into());
            rt.store
                .set_task_substrate_run_json(
                    id,
                    Some(&serde_json::to_string(&state).unwrap()),
                    now_ms(),
                )
                .unwrap();
            assert_eq!(
                rt.work
                    .resume_worker_op(rt.owned_work_context(), params(id))
                    .await
                    .unwrap()["paused"],
                false
            );
            assert_eq!(
                daemon.sends().len(),
                1,
                "the continuation must actually reach Broca despite an unknown steer"
            );
            assert!(!daemon.sends()[0]["prompt"]
                .as_str()
                .unwrap()
                .contains("do not duplicate uncertain text"));
            let state = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
            assert!(state.pending_steers.contains_key("unknown-steer"));
            assert!(!state.folded_sends.contains_key("unknown-steer"));
            assert!(state.unknown_send_ids.contains("unknown-steer"));
        });
}

#[tokio::test]
async fn replayed_live_start_repairs_a_committed_run_and_stale_pause_before_dedup() {
    let rt = runtime();
    let id = "bg_audit_start_replay";
    seed(&rt, id);
    stop(&rt, false, false);
    rt.work
        .pause_worker_op(rt.work_context(), params(id))
        .await
        .unwrap();
    let mut state = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
    state.active_run_id = Some("escaped-run".into());
    state.latest_run_id = Some("escaped-run".into());
    state.control_started_runs.push("escaped-run".into());
    rt.store
        .set_task_substrate_run_json(id, Some(&serde_json::to_string(&state).unwrap()), now_ms())
        .unwrap();
    let event = crate::llm_runner_consumer::parse_subscription_event("worker-session", &serde_json::to_vec(&json!({
        "kind":"control","event":{"type":"run_started","run_id":"escaped-run","send_id":"old-notice","sender":prefrontal_core::MODULE_ID}
    })).unwrap(), false).unwrap();
    assert!(
        !rt.work
            .task_lifecycle_reconcile_broca_run(rt.work_context().ports, "worker-session", &event)
            .await
    );
    assert!(
        !rt.work.worker_is_paused(id),
        "a deduplicated replay must repair the stale pause"
    );
    assert!(
        rt.work.slot_guards.lock().unwrap().contains_key(id),
        "a deduplicated replay must repair the live reservation"
    );
    rt.work.release_slot(id);
    rt.work
        .task_lifecycle_reconcile_broca_run(rt.work_context().ports, "worker-session", &event)
        .await;
    assert!(rt.work.slot_guards.lock().unwrap().contains_key(id));
}

#[test]
fn terminal_resume_without_last_refusal_can_be_renewed_by_the_owner() {
    let daemon = crate::runtime_tests::runner::llm_runner_consumer_stream::FakeSubcDaemon::for_refused_send_tests(
        "audit-terminal-renewal",
    );
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        for reason in ["plan_unavailable", "run_paused"] {
            let id = "bg_audit_terminal_renewal";
            let rt = crate::runtime_tests::lifecycle::worker_pause::tests::paused_with_active_broca(id, &daemon).await;
            let pause = rt.store.get_task_pause(id).unwrap().unwrap();
            let old = format!("owner-resume-{id}-{}", pause.paused_at);
            rt.store.prepare_task_resume(id, OWNER_RESUME_TEXT, &old, "[]").unwrap();
            use prefrontal_core::effects::types::{RecordIntentInput, IntentOutcome};
            rt.store.record_intent(&RecordIntentInput {
                effect_id:old.clone(), task_id:Some(id.into()), effect_type:"prompt_session".into(),
                target_session:Some("worker-session".into()), owner_provider:"substrate:broca".into(),
                intent_epoch:1, transport:None, payload_json:"{}".into(), reconcile_deadline:None,
            }, now_ms()).unwrap();
            rt.store.settle_intent(&old, 1, &IntentOutcome::Terminal { error_code:Some(reason.into()), error_json:None }, now_ms()).unwrap();
            let mut state = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
            state.last_send_refusal = None;
            rt.store.set_task_substrate_run_json(id, Some(&serde_json::to_string(&state).unwrap()), now_ms()).unwrap();
            assert_eq!(rt.work.resume_worker_op(rt.owned_work_context(), params(id)).await.unwrap()["paused"], false,
                "the resume intent's own terminal refusal must permit a new attempt even without the global refusal slot");
            assert_ne!(rt.store.get_task_pause(id).unwrap().unwrap().resume_send_id.as_deref(), Some(old.as_str()));
        }
    });
}

#[tokio::test]
async fn inbox_handoff_and_fallback_are_fenced_and_admitted_queue_is_retracted() {
    use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca;
    let rt = runtime();
    let id = "bg_audit_inbox_hold";
    seed(&rt, id);
    let wire = ScriptedBroca::new(Arc::new(|_, request| {
        Box::pin(async move {
            Ok(match request["method"].as_str().unwrap() {
                "session.baseline" => {
                    json!({"state":"ready","baseline":{"items":[],"tool_names":[]}})
                }
                "session.send" => json!({"state":"pending","submission_id":"inbox-submission"}),
                "session.retract" => json!({"state":"retracted"}),
                other => panic!("unexpected inbox pause call {other}"),
            })
        })
    }));
    *wire.description.lock().unwrap() =
        json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["retract"]});
    let consumer = wire.consumer();
    rt.work.set_llm_runner_consumer_for_test(consumer.clone());
    stop(&rt, false, false);
    let executor = rt.work.llm_runner_effect_executor(consumer);
    let request = json!({"send_id":"inbox-audit-send","prompt":"claimed before pause"});
    executor.inbox_send(id, &request).await.unwrap();
    let state = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
    assert!(state.inbox_queued_sends.contains_key("inbox-audit-send"));
    assert!(
        state.queued_send_ids.is_empty(),
        "inbox retries remain owned by its scheduler"
    );
    rt.work
        .pause_worker_op(rt.work_context(), params(id))
        .await
        .unwrap();
    let calls_before = wire.calls.lock().unwrap().len();
    let reply = executor
        .inbox_send(id, &json!({"send_id":"claimed-late","prompt":"late claim"}))
        .await
        .unwrap();
    assert_eq!(
        crate::inbox::broca::reply_verdict(&reply),
        crate::inbox::broca::BrocaVerdict::Unsent(crate::inbox::broca::UnsentCause::Backoff)
    );
    assert!(matches!(
        executor.inbox_follow(id, &request).await.unwrap(),
        crate::llm_runner_consumer::LlmRunnerSendFollow::TimedOut
    ));
    assert_eq!(
        wire.calls.lock().unwrap().len(),
        calls_before,
        "neither a claimed send nor an old-runner follow may cross the paused handoff"
    );
    assert!(wire
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(_, _, call)| call["method"] == "session.retract"
            && call["params"]["submission_id"] == "inbox-submission"));
}

#[tokio::test(start_paused = true)]
async fn broca_control_frames_reuse_their_own_decoded_run() {
    let rt = runtime();
    let id = "bg_control_frame_cache";
    seed_large_run(&rt, id);
    let frame = |index: usize| {
        crate::llm_runner_consumer::parse_subscription_event("worker-session", &serde_json::to_vec(&json!({
            "kind":"control", "cursor":{"wal_seq":index+1,"sub_index":0},
            "unit":{"type":"tool_result","run_id":"run-before-pause",
                "result":{"tool_call_id":format!("tool-result-{index}"),"output":{"kind":"text","text":"ok"}}}
        })).unwrap(), false).unwrap()
    };
    let first = rt.work.worker_reads.by_id(&rt.store, id).unwrap().unwrap();
    let before = run_document_counts();
    for index in 0..20 {
        assert!(
            rt.work
                .task_lifecycle_reconcile_broca_run(
                    rt.work_context().ports,
                    "worker-session",
                    &frame(index)
                )
                .await
        );
    }
    tokio::time::advance(Duration::from_secs(5)).await;
    tokio::task::yield_now().await;
    let last = rt.work.worker_reads.by_id(&rt.store, id).unwrap().unwrap();
    assert_eq!(
        run_document_counts() - before,
        RunDocumentCounts(0, 0, 0),
        "20 warmed control frames"
    );
    assert!(
        Arc::ptr_eq(
            &first.state.send_requests["send-0"].request,
            &last.state.send_requests["send-0"].request
        ),
        "the recorded request must not be copied by control frames"
    );
    assert_eq!(last.state.control_tool_results.len(), 20);
    let stored = rt.store.get_task(id).unwrap().unwrap();
    assert_eq!(last.task.substrate_run_json, stored.substrate_run_json);
    assert_eq!(
        parse_llm_runner_run_state(&stored).control_tool_results,
        last.state.control_tool_results
    );
}

#[path = "runner_control_windows.rs"]
mod runner_control_windows;

fn seed_large_run(rt: &Arc<crate::manager_runtime::ManagerRuntime>, id: &str) {
    seed(rt, id);
    let send = |index: usize| {
        json!({
            "send_id":format!("send-{index}"),
            "request":{"payload":"p".repeat(55_000),"parameters":vec![json!({"key":"value"});140]}
        })
    };
    rt.store
        .set_task_substrate_run_json(
            id,
            Some(
                &json!({
                    "active_run_id":"run-before-pause", "latest_run_id":"run-before-pause",
                    "send_requests":{"send-0":send(0),"send-1":send(1)}
                })
                .to_string(),
            ),
            now_ms(),
        )
        .unwrap();
}

#[derive(Debug, PartialEq, Eq)]
struct RunDocumentCounts(usize, usize, usize);

fn run_document_counts() -> RunDocumentCounts {
    use prefrontal_core_store::task_run_heartbeat::{
        run_parses_on_this_thread, run_write_parses_on_this_thread,
    };
    RunDocumentCounts(
        run_parses_on_this_thread(),
        prefrontal_base::task_lifecycle::RUN_STATE_PARSES.with(std::cell::Cell::get),
        run_write_parses_on_this_thread(),
    )
}

impl std::ops::Sub for RunDocumentCounts {
    type Output = Self;

    fn sub(self, before: Self) -> Self {
        Self(self.0 - before.0, self.1 - before.1, self.2 - before.2)
    }
}

#[tokio::test(start_paused = true)]
async fn inbox_follow_skips_pending_saves_and_refreshes_when_another_writer_moves_the_run() {
    use crate::llm_runner_consumer::{LlmRunnerSendFollow, LlmRunnerSendResponse};
    use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca;
    let rt = runtime();
    let id = "bg_inbox_follow_snapshot";
    seed_large_run(&rt, id);
    let edit = Arc::new(std::sync::Mutex::new(None));
    let wire = ScriptedBroca::new(Arc::new({
        let store = rt.store.clone();
        let edit = edit.clone();
        move |_, request| {
            let store = store.clone();
            let edit = edit.clone();
            Box::pin(async move {
                Ok(match request["method"].as_str().unwrap() {
                    "session.baseline" => {
                        json!({"state":"ready","baseline":{"items":[],"tool_names":[]}})
                    }
                    "session.send" => json!({"state":"pending","submission_id":"queued"}),
                    "session.send_status" => {
                        if let Some(value) = edit.lock().unwrap().take() {
                            store.set_task_run_value(id, value, now_ms()).unwrap();
                            json!({"state":"not_delivered","reason":"retracted"})
                        } else {
                            json!({"state":"pending","submission_id":"queued"})
                        }
                    }
                    other => panic!("unexpected inbox follow call {other}"),
                })
            })
        }
    }));
    *wire.description.lock().unwrap() =
        json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["retract", "send_status"]});
    let consumer = wire.consumer();
    rt.work.set_llm_runner_consumer_for_test(consumer.clone());
    let executor = rt.work.llm_runner_effect_executor(consumer);
    let request = json!({"send_id":"inbox-send","payload":"queued"});
    executor.inbox_send(id, &request).await.unwrap();
    let original = rt.store.get_task(id).unwrap().unwrap();
    for _ in 0..3 {
        let before = run_document_counts();
        let follow = executor.inbox_follow(id, &request).await.unwrap();
        assert!(matches!(follow, LlmRunnerSendFollow::Reply(reply)
            if matches!(reply.response, LlmRunnerSendResponse::Pending { .. })));
        assert_eq!(
            run_document_counts() - before,
            RunDocumentCounts(1, 1, 0),
            "an unchanged pending follow"
        );
    }
    let still_pending = rt.store.get_task(id).unwrap().unwrap();
    assert_eq!(still_pending.row_version, original.row_version);
    assert_eq!(
        still_pending.substrate_run_json,
        original.substrate_run_json
    );
    let mut changed: serde_json::Value =
        serde_json::from_str(still_pending.substrate_run_json.as_deref().unwrap()).unwrap();
    changed["send_requests"]["sent-during-follow"] =
        json!({"send_id":"sent-during-follow","request":{"payload":"new"}});
    *edit.lock().unwrap() = Some(changed);
    let before = run_document_counts();
    let follow = executor.inbox_follow(id, &request).await.unwrap();
    assert!(matches!(follow, LlmRunnerSendFollow::Reply(reply)
        if matches!(reply.response, LlmRunnerSendResponse::NotDelivered { .. })));
    assert_eq!(
        run_document_counts() - before,
        RunDocumentCounts(2, 2, 1),
        "a changed revision needs one refresh, then one parse to save"
    );
    let state = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
    assert!(
        state.send_requests.contains_key("sent-during-follow"),
        "reply must not overwrite a newer run snapshot"
    );
    assert!(!state.inbox_queued_sends.contains_key("inbox-send"));
    assert!(!state.inbox_queued_submissions.contains_key("inbox-send"));
}

#[tokio::test]
async fn completed_resume_report_survives_retry_and_does_not_claim_a_refused_follow_up_started() {
    let rt = runtime();
    let id = "bg_audit_retirement_retry";
    seed(&rt, id);
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
        "UPDATE manager_task SET task_state='completed',status_snapshot='completed' WHERE background_task_id=?1", [id]).unwrap();
    rt.work
        .pause_worker_op(rt.work_context(), params(id))
        .await
        .unwrap();
    rt.store
        .queue_paused_task_message(id, "owner-note", "unseen owner instruction", now_ms())
        .unwrap();
    let first = rt
        .work
        .resume_worker_op(rt.owned_work_context(), params(id))
        .await
        .unwrap();
    let second = rt
        .work
        .resume_worker_op(rt.owned_work_context(), params(id))
        .await
        .unwrap();
    assert_eq!(
        first["retiredWorkerMessages"], second["retiredWorkerMessages"],
        "retry after a lost reply must return the persisted retirement report"
    );
    assert_eq!(
        first["retiredWorkerMessages"][0]["label"],
        "unseen owner instruction"
    );
    let ask: RecordAskInput = serde_json::from_value(json!({
        "requestID":"audit-follow-up-refusal","recipientKind":"parent_session","askerSessionID":"worker-session", "taskID":id,
        "parentSessionID":"head","question":"Which change?","blocking":true,"askedAt":now_ms()
    })).unwrap();
    AskStore::record(rt.store.as_ref(), &ask).unwrap();
    let mut resume = params(id);
    resume["prompt"] = json!("a new owner instruction");
    let reply = rt
        .work
        .resume_worker_op(rt.owned_work_context(), resume)
        .await
        .unwrap();
    assert_eq!(reply["followUp"]["ok"], false);
    assert_eq!(
        reply["followUpStarted"], false,
        "an Ok transport result containing ok:false did not start work"
    );
}

#[tokio::test]
async fn queued_bare_resume_releases_a_submission_instead_of_sending_a_turn() {
    let rt = runtime();
    let id = "bg_audit_queued_completion";
    let task = seed(&rt, id);
    stop(&rt, false, false);
    rt.work
        .pause_worker_op(rt.work_context(), params(id))
        .await
        .unwrap();
    let blocker = crate::manager_runtime::tests::hold_task_project_pool(&rt, &task);
    assert_eq!(
        rt.work
            .resume_worker_op(rt.owned_work_context(), params(id))
            .await
            .unwrap()["state"],
        "queued"
    );
    let submitted = crate::finalization_contract::submitted_mason_task(
        "passed",
        json!({"status":"completed","changed_files":[]}),
    );
    let mut state = parse_llm_runner_run_state(&submitted);
    state
        .mason_submissions
        .get_mut("run-mason")
        .unwrap()
        .started_at = task.time_created;
    state
        .mason_submissions
        .get_mut("run-mason")
        .unwrap()
        .snapshotted_at = now_ms();
    state
        .mason_run_anchors
        .insert("run-mason".into(), task.time_created);
    crate::llm_runner_consumer::hold_worker_send(
        &mut state,
        "sidekick-answer-retire",
        json!({"prompt":"obsolete research"}),
    );
    rt.store
        .set_task_substrate_run_json(id, Some(&serde_json::to_string(&state).unwrap()), now_ms())
        .unwrap();
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"state":"completed","run_id":"run-mason"}),
        ),
    );
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert("worker-session".into(), vec![]);
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    drop(blocker);
    assert_eq!(rt.work.promote_queued(rt.owned_work_ports()).await, 1);
    tokio::time::timeout(Duration::from_secs(10), async {
        while rt.work.prompts_in_flight.lock().unwrap().contains(id) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let task = rt.store.get_task(id).unwrap().unwrap();
    assert_eq!(
        task.task_state.as_deref(),
        Some("completed"),
        "promotion must release a finished outcome before dispatching its frozen resume"
    );
    let prompts: i64 = rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM effect_intent WHERE task_id=?1 AND effect_type='prompt_session'",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(prompts, 0);
    let report = parse_llm_runner_run_state(&task)
        .owner_pause_retirement
        .unwrap();
    assert_eq!(report["messages"][0]["label"], "obsolete research");
}

#[tokio::test]
async fn pause_stop_reply_cannot_release_a_new_runs_reservation() {
    let rt = runtime();
    let id = "bg_audit_pause_slot_race";
    seed(&rt, id);
    rt.work.acquire_slot_for_recovery(id);
    let probe = stop(&rt, true, false);
    let paused = tokio::spawn({
        let rt = rt.clone();
        async move { rt.work.pause_worker_op(rt.work_context(), params(id)).await }
    });
    probe.entered.notified().await;
    let event = crate::llm_runner_consumer::parse_subscription_event("worker-session", &serde_json::to_vec(&json!({
        "kind":"control","event":{"type":"run_started","run_id":"escaped-slot-run","send_id":"notice","sender":prefrontal_core::MODULE_ID}
    })).unwrap(), false).unwrap();
    rt.work
        .task_lifecycle_reconcile_broca_run(rt.work_context().ports, "worker-session", &event)
        .await;
    probe.release.notify_one();
    assert!(paused.await.unwrap().is_err());
    assert!(
        rt.work.slot_guards.lock().unwrap().contains_key(id),
        "the old run's delayed stop cannot release the escaped live run's reservation"
    );
    assert!(!rt.work.worker_is_paused(id));
}
