pub(crate) mod tests {
    use crate::clock::now_ms;
    use crate::manager_runtime::work_delivery_items::slot_prompt;
    use crate::manager_runtime::worker_nudge_payload;
    use crate::manager_runtime::worker_pause::{SafeStopProbe, OWNER_RESUME_TEXT};
    use crate::manager_runtime::ManagerRuntime;
    use crate::work_run_state::parse_llm_runner_run_state;
    use prefrontal_core::ask::store::AskStore;
    use prefrontal_core::ask::types::RecordAskInput;
    use prefrontal_core::effects::dispatch::DispatchOutcome;
    use prefrontal_core::effects::store::EffectStore;
    use prefrontal_core::effects::types::EffectStatus;
    use prefrontal_core::manager::candidacy::SessionCandidacy;
    use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart};
    use prefrontal_core::manager::session_status::CanonicalStatus;
    use prefrontal_core::manager::store::ManagerTaskStore;
    use prefrontal_core::manager::task_record::{ManagerTaskRecord, RecordTaskInput};
    use serde_json::{json, Value};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    #[test]
    fn session_pause_projection_skips_hydration_and_fails_closed() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static DENIED: AtomicUsize = AtomicUsize::new(0);
        let rt = runtime();
        seed(&rt, "bg_pause_projection");
        assert!(rt
            .store
            .record_task_pause("bg_pause_projection", "head", "reason", None, now_ms())
            .unwrap());
        rt.store
            .deny_sql_table_read("manager_task_run_heartbeat", &DENIED);
        assert!(rt.work.worker_session_is_paused("worker-session"));
        assert!(!rt.work.worker_session_is_paused("missing"));
        assert_eq!(DENIED.load(Ordering::SeqCst), 0);
        rt.store.clear_sql_fault();
        rt.store.deny_sql_table_read("manager_task_pause", &DENIED);
        assert!(rt.work.worker_session_is_paused("worker-session"));
        assert!(DENIED.load(Ordering::SeqCst) > 0);
        rt.store.clear_sql_fault();
    }

    #[tokio::test]
    async fn message_marks_bare_owner_resume_keeps_its_head_on_the_wire() {
        for group in [true, false] {
            let rt = runtime();
            let id = "bg_pause_marks";
            seed(&rt, id);
            rt.store
                .register_inbox_test_head("resuming-head", "opencode", "head")
                .unwrap();
            stop(&rt, false, false);
            rt.work
                .pause_worker_op(rt.work_context(), params(id))
                .await
                .unwrap();
            *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
                result_json: "{}".into(),
            });
            rt.work
                .resume_worker_op(rt.owned_work_context(), params(id))
                .await
                .unwrap();
            let pause = rt.store.get_task_pause(id).unwrap().unwrap();
            assert_eq!(pause.resume_prompt.as_deref(), Some(OWNER_RESUME_TEXT));
            let intent = rt
                .store
                .get_intent(pause.resume_send_id.as_deref().unwrap())
                .unwrap()
                .unwrap();
            let payload: Value = serde_json::from_str(&intent.payload_json).unwrap();
            assert!(payload
                .get(crate::llm_runner_consumer::SEND_INPUT_REQUEST_KEY)
                .is_none());
            let sent =
                crate::llm_runner_consumer::message_marks_tests::send_worker_payload_for_test(
                    payload, group,
                )
                .await;
            assert_eq!(
                sent["prompt"],
                format!("<system-reminder>\n{OWNER_RESUME_TEXT}\n</system-reminder>")
            );
            assert_eq!(
                sent.get("speaks_for"),
                group.then(|| json!({"agent_id":"resuming-head"})).as_ref()
            );
            assert!(sent.get("notice").is_none());
        }
    }

    pub(crate) fn seed(rt: &Arc<ManagerRuntime>, id: &str) -> ManagerTaskRecord {
        *rt.work.llm_runner_status_override.lock().unwrap() = Some(
            crate::llm_runner_consumer::decode_run_status_reply_for_test(
                json!({"state":"active", "run_id":"run-before-pause"}),
            ),
        );
        let record = rt
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    parent_session_id: Some("head".into()),
                    parent_directory: Some(rt.core_ctx.project_root.to_string_lossy().into()),
                    agent: Some("mason".into()),
                    substrate: Some("broca".into()),
                    status_snapshot: "running".into(),
                    task_state: Some("running".into()),
                    owner_provider_id: Some("substrate:broca".into()),
                    ..Default::default()
                },
                now_ms() - 1000,
            )
            .unwrap();
        rt.store
            .set_task_session(id, "worker-session", record.row_version, now_ms())
            .unwrap();
        rt.store
            .set_task_substrate_run_json(
                id,
                Some(
                    &json!({"active_run_id":"run-before-pause","latest_run_id":"run-before-pause"})
                        .to_string(),
                ),
                now_ms(),
            )
            .unwrap();
        rt.store.get_task(id).unwrap().unwrap()
    }

    pub(crate) fn runtime() -> Arc<ManagerRuntime> {
        crate::manager_runtime::tests::runtime()
    }
    pub(crate) fn stop(rt: &ManagerRuntime, block: bool, unknown: bool) -> Arc<SafeStopProbe> {
        let probe = Arc::new(SafeStopProbe {
            person_stopped: Default::default(),
            entered: Default::default(),
            release: Default::default(),
            block,
            unknown,
        });
        *rt.work.pause_safe_stop_probe.lock().unwrap() = Some(probe.clone());
        probe
    }
    pub(crate) fn params(id: &str) -> Value {
        json!({"backgroundTaskId":id,"callerSessionID":"head","reason":"design discussion"})
    }
    pub(super) fn effect_count(rt: &ManagerRuntime, id: &str) -> i64 {
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM effect_intent WHERE task_id=?1",
                [id],
                |row| row.get(0),
            )
            .unwrap()
    }

    #[tokio::test]
    async fn owner_pause_waits_for_in_flight_tool_then_cancelled_echo_is_inert() {
        let rt = runtime();
        let before = seed(&rt, "bg_pause_tool");
        let probe = stop(&rt, true, false);
        let pending = tokio::spawn({
            let rt = rt.clone();
            async move {
                rt.work
                    .pause_worker_op(rt.work_context(), params("bg_pause_tool"))
                    .await
            }
        });
        probe.entered.notified().await;
        assert!(
            !pending.is_finished(),
            "pause cannot report its safe point before the tool result settles"
        );
        assert!(
            rt.work.worker_is_paused("bg_pause_tool"),
            "the cancel echo fence is durable before runner I/O"
        );
        let queued = rt.prompt_op(json!({"backgroundTaskId":"bg_pause_tool","parentSessionId":"head","prompt":"use the reviewed design","idempotencyKey":"queued-steer"})).await.unwrap();
        assert_eq!(queued["delivery"], "queued_until_resume");
        assert_eq!(effect_count(&rt, "bg_pause_tool"), 0);
        probe.release.notify_one();
        assert_eq!(pending.await.unwrap().unwrap()["paused"], true);
        let snapshot = crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"state":"cancelled","run_id":"run-before-pause","reason":"cancelled"}),
        );
        let task = rt.store.get_task("bg_pause_tool").unwrap().unwrap();
        assert!(snapshot.matches_current_run(&parse_llm_runner_run_state(&task)));
        *rt.work.llm_runner_status_override.lock().unwrap() = Some(snapshot);
        rt.work.working_set.remember(&task);
        rt.work
            .poll_one_session(rt.owned_work_ports(), "worker-session", "substrate:broca")
            .await;
        assert_eq!(
            rt.work
                .pause_ingress_probe
                .status_reads
                .load(Ordering::SeqCst),
            2
        );
        assert_eq!(
            rt.work
                .pause_ingress_probe
                .terminal_callbacks
                .load(Ordering::SeqCst),
            0
        );
        let after = rt.store.get_task("bg_pause_tool").unwrap().unwrap();
        assert_eq!(after.task_state, before.task_state);
        assert_eq!(
            after.progress_json, task.progress_json,
            "no retry budget or failure detector writes"
        );
        assert_eq!(
            effect_count(&rt, "bg_pause_tool"),
            0,
            "no parent notice, abort intent or automatic continuation"
        );
        stop(&rt, false, false);
        *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
            result_json: "{}".into(),
        });
        let resumed = rt
            .work
            .resume_worker_op(rt.owned_work_context(), params("bg_pause_tool"))
            .await
            .unwrap();
        assert_eq!(resumed["sessionId"], "worker-session");
        assert!(!rt.work.worker_is_paused("bg_pause_tool"));
        assert_eq!(
            effect_count(&rt, "bg_pause_tool"),
            1,
            "exactly one continue turn"
        );
    }

    /// Core ends the hold it opened for a missing model account by itself. After the head
    /// or the person stopped that worker, only a resume may continue it.
    #[tokio::test]
    async fn a_stop_during_an_automatic_account_hold_outlives_its_recheck() {
        use prefrontal_base::worker_control::{Action, State};
        use prefrontal_core::effects::types::RecordIntentInput;

        for stopped_by in [None, Some("head"), Some("person")] {
            let rt = runtime();
            let id = "bg_stop_automatic_hold";
            seed(&rt, id);
            rt.store
                .register_inbox_test_head("stopping-head", "opencode", "head")
                .unwrap();
            stop(&rt, false, false);
            let opened = now_ms();
            let wait = crate::routing_wait::mason_account_wait(
                "account_limit_exhausted",
                Some(&json!({"reset_at_ms":opened + 60_000})),
                opened,
                0,
            )
            .unwrap();
            rt.store
                .record_routing_retry_effect(
                    &RecordIntentInput {
                        effect_id: "waiting-send".into(),
                        task_id: Some(id.into()),
                        effect_type: "prompt_session".into(),
                        target_session: Some("worker-session".into()),
                        owner_provider: "substrate:broca".into(),
                        intent_epoch: 0,
                        transport: None,
                        payload_json: json!({"target_session_id":"worker-session"}).to_string(),
                        reconcile_deadline: None,
                    },
                    &wait.reason,
                    &wait.error_json(),
                    wait.retry_at,
                    opened,
                )
                .unwrap();
            assert!(rt
                .store
                .record_task_account_pause(
                    id,
                    "head",
                    "no account",
                    "account_limit_exhausted",
                    opened
                )
                .unwrap());
            match stopped_by {
                Some("head") => {
                    let reply = rt
                        .work
                        .pause_worker_op(rt.work_context(), params(id))
                        .await
                        .unwrap();
                    assert_eq!(reply["paused"], true, "{reply}");
                }
                Some(_) => {
                    let state = rt.work.operator_control_state(id, false).unwrap();
                    let after = rt
                        .work
                        .operator_control(
                            rt.work_context(),
                            rt.owned_work_context(),
                            state,
                            Action::Pause,
                        )
                        .await
                        .unwrap();
                    assert!(after == State::Paused);
                    assert!(
                        rt.store
                            .get_task_pause(id)
                            .unwrap()
                            .unwrap()
                            .operator_paused
                    );
                }
                None => {}
            }
            let task = rt.store.get_task(id).unwrap().unwrap();
            rt.work
                .reconcile_mason_account_pause(
                    rt.work_context().ports,
                    &task,
                    opened + crate::routing_wait::ACCOUNT_WAIT_RECHECK_MS,
                )
                .await;
            assert_eq!(
                rt.work.worker_is_paused(id),
                stopped_by.is_some(),
                "stopped by {stopped_by:?}"
            );
        }
    }

    #[tokio::test]
    async fn owner_pause_lost_cancel_reply_stays_paused_and_explicit_resume_recovers() {
        let rt = runtime();
        seed(&rt, "bg_pause_unknown");
        assert!(rt.work.acquire_slot_for_recovery("bg_pause_unknown"));
        stop(&rt, false, true);
        let paused = rt
            .work
            .pause_worker_op(rt.work_context(), params("bg_pause_unknown"))
            .await
            .unwrap();
        assert_eq!(paused["stopOutcomeUnknown"], true);
        assert!(rt.work.worker_is_paused("bg_pause_unknown"));
        assert_eq!(effect_count(&rt, "bg_pause_unknown"), 0);
        let repeated = rt
            .work
            .pause_worker_op(rt.work_context(), params("bg_pause_unknown"))
            .await
            .unwrap();
        assert_eq!(repeated["stopOutcomeUnknown"], true);
        assert!(
            rt.work
                .slot_guards
                .lock()
                .unwrap()
                .contains_key("bg_pause_unknown"),
            "a repeated hold cannot release an unconfirmed run"
        );
        stop(&rt, false, false);
        *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
            result_json: "{}".into(),
        });
        rt.work
            .resume_worker_op(rt.owned_work_context(), params("bg_pause_unknown"))
            .await
            .unwrap();
        assert!(!rt.work.worker_is_paused("bg_pause_unknown"));
    }

    pub(crate) async fn paused_with_active_broca(
        id: &str,
        daemon: &crate::runtime_tests::runner::llm_runner_consumer_stream::FakeSubcDaemon,
    ) -> Arc<ManagerRuntime> {
        paused_with_active_broca_and_held_steer(id, daemon, None).await
    }

    async fn paused_with_active_broca_and_held_steer(
        id: &str,
        daemon: &crate::runtime_tests::runner::llm_runner_consumer_stream::FakeSubcDaemon,
        held: Option<(&str, &str)>,
    ) -> Arc<ManagerRuntime> {
        let rt = runtime();
        seed(&rt, id);
        if let Some((send_id, text)) = held {
            let mut state = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
            crate::llm_runner_consumer::hold_worker_send(
                &mut state,
                send_id,
                json!({
                    "target_session_id":"worker-session", "parts":[{"type":"text","text":text}],
                    "substrate_send_delivery":"steer"
                }),
            );
            rt.store
                .set_task_substrate_run_json(
                    id,
                    Some(&serde_json::to_string(&state).unwrap()),
                    now_ms(),
                )
                .unwrap();
        }
        stop(&rt, false, false);
        rt.work
            .pause_worker_op(rt.work_context(), params(id))
            .await
            .unwrap();
        let mut state = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
        state.plan = Some(crate::fetch_plan::admission::PlanRecord {
            identity: "loaded".into(),
            composition_digest: "loaded".into(),
            send_id: "first-send".into(),
            baseline: Some(json!({})),
            granted_capabilities: vec![],
        });
        rt.store
            .set_task_substrate_run_json(
                id,
                Some(&serde_json::to_string(&state).unwrap()),
                now_ms(),
            )
            .unwrap();
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE manager_task SET routing_json=?2,model_json=?3 WHERE background_task_id=?1",
                rusqlite::params![
                    id,
                    json!({"decisionID":"decision-after-restart"}).to_string(),
                    json!({"providerID":"openai","modelID":"test"}).to_string()
                ],
            )
            .unwrap();

        daemon.set_prompt_status(
            json!({"state":"active","run_id":"run-after-restart"}),
            json!({"state":"cancelled","run_id":"run-before-pause"}),
        );
        daemon.set_send_reply(
            json!({"state":"active","run_id":"run-after-restart","delivered":{"as":"step"}}),
        );
        rt.work.set_llm_runner_consumer_for_test(Arc::new(
            crate::llm_runner_consumer::LlmRunnerConsumer::connect(daemon.connection_file())
                .await
                .unwrap()
                .with_worker_store(rt.store.clone()),
        ));
        *rt.work.dispatch_outcome_override.lock().unwrap() = None;
        rt
    }

    #[test]
    fn owner_resume_without_prompt_folds_a_held_steer_once_by_send_id() {
        use crate::effect_dispatch::EffectExecutor;
        let daemon =
            crate::runtime_tests::runner::llm_runner_consumer_stream::FakeSubcDaemon::for_refused_send_tests(
                "owner-resume-held-steer",
            );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let id = "bg_pause_held_steer";
            let text = "Your last bash call was lost; declare the finished result";
            let rt =
                paused_with_active_broca_and_held_steer(id, &daemon, Some(("held-steer", text)))
                    .await;
            let reply = rt
                .work
                .resume_worker_op(rt.owned_work_context(), params(id))
                .await
                .unwrap();
            assert_eq!(reply["paused"], false);
            let sends = daemon.sends();
            assert_eq!(sends.len(), 1);
            assert_eq!(
                sends[0]["prompt"].as_str().unwrap().matches(text).count(),
                1,
                "the bare resume must carry the earlier local steer exactly once"
            );
            let task = rt.store.get_task(id).unwrap().unwrap();
            let state = parse_llm_runner_run_state(&task);
            assert!(state
                .completed_steers
                .iter()
                .any(|send| send == "held-steer"));
            assert!(state.held_sends.is_empty());
            assert!(
                !rt.work
                    .flush_held_broca_sends(
                        rt.work_context().ports,
                        &task,
                        CanonicalStatus::Idle,
                        now_ms()
                    )
                    .await
            );
            let consumer = rt
                .work
                .llm_runner_consumer_for_session("worker-session")
                .await
                .unwrap();
            let executor = rt.work.llm_runner_effect_executor(consumer);
            executor
                .execute_effect(
                    "held-steer",
                    "prompt_session",
                    json!({
                        "target_session_id":"worker-session", "parts":[{"type":"text","text":text}],
                        "substrate_send_delivery":"steer"
                    }),
                    None,
                )
                .await
                .unwrap();
            assert_eq!(
                daemon.sends().len(),
                1,
                "folded send ids must never get an independent replay"
            );
        });
    }

    #[tokio::test]
    async fn owner_resume_releases_a_stored_submission_without_a_continuation_turn() {
        for mode in ["bare", "stored", "stale_sends", "new_prompt"] {
            let rt = runtime();
            let id = "bg_pause_stored_submission";
            let task = seed(&rt, id);
            stop(&rt, false, false);
            rt.work
                .pause_worker_op(rt.work_context(), params(id))
                .await
                .unwrap();
            let submitted = crate::finalization_contract::submitted_mason_task(
                "passed",
                json!({
                    "status":"completed", "changed_files":[], "notes":["finished during the hold"]
                }),
            );
            let mut state = parse_llm_runner_run_state(&submitted);
            if mode == "new_prompt" {
                state.plan = Some(crate::fetch_plan::admission::PlanRecord {
                    identity: "loaded".into(),
                    composition_digest: "loaded".into(),
                    send_id: "initial".into(),
                    baseline: Some(json!({})),
                    granted_capabilities: vec![],
                });
                rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
                    "UPDATE manager_task SET model_json=?2,routing_json=?3 WHERE background_task_id=?1",
                    rusqlite::params![id, json!({"providerID":"openai","modelID":"test"}).to_string(),
                        json!({"decisionID":"test-decision"}).to_string()]).unwrap();
            }
            if mode == "stale_sends" {
                state.pending_steers.insert("old-owner-steer".into(), crate::llm_runner_consumer::PendingSteer {
                    request:json!({"send_id":"retracted-owner-steer", "prompt":"old undelivered owner instruction"}),
                    replaying:true, ..Default::default()
                });
                crate::llm_runner_consumer::hold_worker_send(
                    &mut state,
                    "sidekick-answer-old",
                    json!({
                        "parts":[{"type":"text","text":"old sidekick findings"}]
                    }),
                );
            }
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
            rt.store
                .set_task_substrate_run_json(
                    id,
                    Some(&serde_json::to_string(&state).unwrap()),
                    now_ms(),
                )
                .unwrap();
            *rt.work.llm_runner_status_override.lock().unwrap() = Some(
                crate::llm_runner_consumer::decode_run_status_reply_for_test(json!({
                    "state":"completed", "run_id":"run-mason", "reason":"stop"
                })),
            );
            rt.work
                .unconditional_completion_sweep_transcripts
                .lock()
                .unwrap()
                .insert("worker-session".into(), vec![]);
            *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
                result_json: "{}".into(),
            });
            let mut resume = params(id);
            if mode == "stored" {
                rt.store
                    .prepare_task_resume(id, "old lost-bash steer", "old-resume", "[]")
                    .unwrap();
            } else if mode == "new_prompt" {
                resume["prompt"] = json!("Also review the next change");
            }
            let reply = rt
                .work
                .resume_worker_op(rt.owned_work_context(), resume)
                .await
                .unwrap();
            if mode == "new_prompt" {
                assert_eq!(reply["releasedOutcome"], true);
                assert_eq!(reply["followUpStarted"], true, "{reply}");
                let prompts: i64 = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().query_row(
                    "SELECT COUNT(*) FROM effect_intent WHERE task_id=?1 AND effect_type='prompt_session'", [id], |row| row.get(0)).unwrap();
                assert_eq!(
                    prompts, 1,
                    "a new owner instruction must actually create its follow-up prompt"
                );
            } else {
                assert_eq!(
                    reply["state"], "completed",
                    "resume must release the recorded submission, not continue it"
                );
                assert_eq!(
                    rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().query_row(
                        "SELECT COUNT(*) FROM effect_intent WHERE task_id=?1 AND effect_type='prompt_session'",
                        [id], |row| row.get::<_, i64>(0)).unwrap(),
                    0,
                    "a completed held outcome needs no prompt_session intent"
                );
                assert_eq!(
                    rt.store
                        .get_task(id)
                        .unwrap()
                        .unwrap()
                        .task_state
                        .as_deref(),
                    Some("completed")
                );
            }
            assert_eq!(rt.store.list_task_result_declarations(id).unwrap().len(), 1);
            assert!(!rt.work.worker_is_paused(id));
            if mode == "stale_sends" {
                let retired = reply["retiredWorkerMessages"].as_array().unwrap();
                assert_eq!(retired.len(), 2);
                assert!(retired
                    .iter()
                    .any(|message| message["kind"] == "owner_steer"
                        && message["label"] == "old undelivered owner instruction"));
                assert!(retired
                    .iter()
                    .any(|message| message["kind"] == "sidekick_answer"
                        && message["label"] == "old sidekick findings"));
                assert!(reply["rendered_text"].as_str().unwrap().contains(
                    "- owner steer (never reached it): old undelivered owner instruction"
                ));
                let state = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
                assert!(state.pending_steers.is_empty());
                assert!(state.held_sends.is_empty());
                assert!(state.retired_sends.contains("old-owner-steer"));
                assert!(state.retired_sends.contains("sidekick-answer-old"));
            }
        }
    }

    #[tokio::test]
    async fn owner_pause_retracts_only_declared_core_queue_and_blocks_new_sends() {
        use crate::effect_dispatch::EffectExecutor;
        use crate::llm_runner_consumer::{LlmRunnerRunState, RecordedSend};
        for (declared, fate) in [
            (true, "retracted"),
            (true, "already_started"),
            (true, "not_pending"),
            (true, "unknown"),
            (false, "retracted"),
        ] {
            let rt = runtime();
            let id = "bg_pause_core_queue";
            seed(&rt, id);
            let paused_on_wire = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let paused_for_handler = paused_on_wire.clone();
            let resuming = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let resuming_for_handler = resuming.clone();
            let wire = crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
                Arc::new(move |_, request| {
                    let paused = paused_for_handler.clone();
                    let resuming = resuming_for_handler.clone();
                    Box::pin(async move {
                        Ok(match request["method"].as_str().unwrap() {
                            "session.retract" => json!({"state":fate}),
                            "session.send_status" => {
                                json!({"state":"pending","submission_id":"submission-notice"})
                            }
                            "run.cancel" => json!("ack"),
                            "run.status" => {
                                json!({"state":"cancelled", "run_id":"run-before-pause"})
                            }
                            "session.send" => {
                                if resuming.load(Ordering::SeqCst) {
                                    assert!(request["params"]["send_id"]
                                        .as_str()
                                        .unwrap()
                                        .starts_with("owner-resume-"));
                                    return Ok(
                                        json!({"state":"active", "run_id":"resumed-run", "delivered":{"as":"turn","ref":"resumed-run"}}),
                                    );
                                }
                                assert!(
                                    !paused.load(Ordering::SeqCst),
                                    "a paused worker must not receive another send"
                                );
                                assert_eq!(request["params"]["send_id"], "sidekick-notice");
                                json!({"state":"pending", "submission_id":"submission-notice"})
                            }
                            other => panic!("unexpected pause request {other}"),
                        })
                    })
                }),
            );
            *wire.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1"}], "capabilities": if declared {vec!["retract", "step_boundary_cancel"]} else {vec!["step_boundary_cancel"]}});
            let consumer = wire.consumer();
            rt.work.set_llm_runner_consumer_for_test(consumer.clone());
            let mut state: LlmRunnerRunState =
                parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
            state.plan = Some(crate::fetch_plan::admission::PlanRecord {
                identity: "loaded".into(),
                composition_digest: "loaded".into(),
                send_id: "initial".into(),
                baseline: Some(json!({})),
                granted_capabilities: vec![],
            });
            rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
                .unwrap()
                .execute(
                    "UPDATE manager_task SET model_json=?2 WHERE background_task_id=?1",
                    rusqlite::params![
                        id,
                        json!({"providerID":"openai","modelID":"test"}).to_string()
                    ],
                )
                .unwrap();
            let send = RecordedSend {
                send_id: "sidekick-notice".into(),
                request: json!({"send_id":"sidekick-notice", "prompt":"sidekick findings", "model":{"providerID":"openai","modelID":"test"}}).into(),
                project_root: Some(rt.core_ctx.project_root.clone()),
                scope: None,
            };
            state.last_send = Some(send.clone());
            state.send_requests.insert(send.send_id.clone(), send);
            state.queued_send_ids.push("sidekick-notice".into());
            state.queued_submission_ids.push("submission-notice".into());
            state
                .send_submissions
                .insert("sidekick-notice".into(), "submission-notice".into());
            rt.store
                .set_task_substrate_run_json(
                    id,
                    Some(&serde_json::to_string(&state).unwrap()),
                    now_ms(),
                )
                .unwrap();
            rt.work
                .pause_worker_op(rt.work_context(), params(id))
                .await
                .unwrap();
            paused_on_wire.store(true, Ordering::SeqCst);
            let task = rt.store.get_task(id).unwrap().unwrap();
            let state = parse_llm_runner_run_state(&task);
            assert_eq!(
                state
                    .pending_steers
                    .get("sidekick-notice")
                    .is_some_and(|pending| pending.replaying),
                declared && fate == "retracted"
            );
            let calls = wire
                .calls
                .lock()
                .unwrap()
                .iter()
                .map(|(_, _, request)| request.clone())
                .collect::<Vec<_>>();
            let retracts = calls
                .iter()
                .filter(|call| call["method"] == "session.retract")
                .collect::<Vec<_>>();
            assert_eq!(retracts.len(), usize::from(declared));
            if declared {
                assert_eq!(
                    retracts[0]["params"],
                    json!({"submission_id":"submission-notice"})
                );
                assert!(
                    calls
                        .iter()
                        .position(|call| call["method"] == "session.retract")
                        .unwrap()
                        < calls
                            .iter()
                            .position(|call| call["method"] == "run.cancel")
                            .unwrap()
                );
            }
            let executor = rt.work.llm_runner_effect_executor(consumer);
            executor
                .follow_queued_sends("worker-session")
                .await
                .unwrap();
            let outcome = executor.execute_effect("late-core-notice", "prompt_session", json!({
                "target_session_id":"worker-session", "parts":[{"type":"text","text":"late sidekick answer"}]
            }), None).await.unwrap();
            assert!(
                matches!(outcome.0, DispatchOutcome::NotSent),
                "core's queued messages must remain unsent during the hold"
            );
            if declared && fate == "retracted" {
                resuming.store(true, Ordering::SeqCst);
                rt.work
                    .resume_worker_op(rt.owned_work_context(), params(id))
                    .await
                    .unwrap();
                let task = rt.store.get_task(id).unwrap().unwrap();
                let state = parse_llm_runner_run_state(&task);
                assert!(state.completed_steers.contains(&"sidekick-notice".into()));
                assert!(state.completed_steers.contains(&"late-core-notice".into()));
                assert!(state.pending_steers.is_empty());
                assert!(state.held_sends.is_empty());
                assert!(
                    !rt.work
                        .flush_held_broca_sends(
                            rt.work_context().ports,
                            &task,
                            CanonicalStatus::Idle,
                            now_ms()
                        )
                        .await
                );
                let calls = wire.calls.lock().unwrap();
                let resume_sends = calls
                    .iter()
                    .filter(|(_, _, call)| {
                        call["method"] == "session.send"
                            && call["params"]["send_id"]
                                .as_str()
                                .is_some_and(|send| send.starts_with("owner-resume-"))
                    })
                    .collect::<Vec<_>>();
                assert_eq!(resume_sends.len(), 1);
                let text = resume_sends[0].2["params"]["prompt"].as_str().unwrap();
                assert_eq!(text.matches("sidekick findings").count(), 1);
                assert_eq!(text.matches("late sidekick answer").count(), 1);
                assert!(
                    text.find("sidekick findings").unwrap()
                        < text.find("late sidekick answer").unwrap()
                );
                continue;
            }
            let same_run = crate::llm_runner_consumer::parse_subscription_event("worker-session", &serde_json::to_vec(&json!({
                "kind":"control", "event":{"type":"run_started", "run_id":"run-before-pause", "send_id":"initial", "sender":prefrontal_core::MODULE_ID}
            })).unwrap(), false).unwrap();
            rt.work
                .task_lifecycle_reconcile_broca_run(
                    rt.work_context().ports,
                    "worker-session",
                    &same_run,
                )
                .await;
            assert!(
                rt.work.worker_is_paused(id),
                "replaying the stopped run's start must keep the hold"
            );
            // A send already admitted before the fence can still win the race.
            let event = crate::llm_runner_consumer::parse_subscription_event("worker-session", &serde_json::to_vec(&json!({
                "kind":"control", "event":{"type":"run_started", "run_id":"run-escaped-pause", "send_id":"sidekick-notice", "sender":prefrontal_core::MODULE_ID}
            })).unwrap(), false).unwrap();
            rt.work
                .task_lifecycle_reconcile_broca_run(
                    rt.work_context().ports,
                    "worker-session",
                    &event,
                )
                .await;
            assert!(
                !rt.work.worker_is_paused(id),
                "the actual run start must retire the stale paused projection"
            );
            let task = rt.store.get_task(id).unwrap().unwrap();
            assert_eq!(
                parse_llm_runner_run_state(&task).active_run_id.as_deref(),
                Some("run-escaped-pause")
            );
            assert_eq!(task.task_state.as_deref(), Some("running"));
            assert!(
                rt.work.slot_guards.lock().unwrap().contains_key(id),
                "the escaped live run must count against concurrency too"
            );
            assert_eq!(
                wire.calls
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(_, _, call)| call["method"] == "run.cancel")
                    .count(),
                1
            );
        }
    }

    #[test]
    fn owner_resume_steers_the_active_broca_run_without_a_new_route_decision() {
        let daemon =
            crate::runtime_tests::runner::llm_runner_consumer_stream::FakeSubcDaemon::for_refused_send_tests(
                "owner-resume-active-run",
            );
        let executor = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        executor.block_on(async {
            let id = "bg_pause_active_resume";
            let rt = paused_with_active_broca(id, &daemon).await;
            let mut resume = params(id);
            resume["prompt"] = json!("Deliver the reviewed change in this run");
            let reply = rt
                .work
                .resume_worker_op(rt.owned_work_context(), resume)
                .await
                .unwrap();
            assert_eq!(reply["paused"], false);
            let sends = daemon.sends();
            assert_eq!(sends.len(), 1);
            let sent = &sends[0];
            assert_eq!(
                crate::llm_runner_consumer::SendDelivery::of_request(sent),
                crate::llm_runner_consumer::SendDelivery::Steer
            );
            assert!(sent["prompt"]
                .as_str()
                .unwrap()
                .contains("Deliver the reviewed change in this run"));
            assert!(sent.get("route_decision_id").is_none(), "{sent}");
            assert!(sent.get("model").is_none(), "{sent}");
            let task = rt.store.get_task(id).unwrap().unwrap();
            let state = parse_llm_runner_run_state(&task);
            assert_eq!(state.current_run_id(), Some("run-after-restart"));
            assert!(!rt.work.worker_is_paused(id));
        });
    }

    #[test]
    fn owner_resume_terminal_refusal_keeps_the_pause_and_a_later_attempt_can_succeed() {
        let daemon =
            crate::runtime_tests::runner::llm_runner_consumer_stream::FakeSubcDaemon::for_refused_send_tests(
                "owner-resume-refusal",
            );
        let executor = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        executor.block_on(async {
            let id = "bg_pause_terminal_resume";
            let rt = paused_with_active_broca(id, &daemon).await;
            daemon.set_send_error(Some(json!({
                "code": "invalid_params",
                "detail": {"field": "route_decision_id"},
                "message": "route_decision_id is fixed for the active run"
            })));
            let mut resume = params(id);
            resume["prompt"] = json!("Continue in the retained session");
            let error = rt
                .work
                .resume_worker_op(rt.owned_work_context(), resume.clone())
                .await
                .unwrap_err();
            assert_eq!(error.code, "resume_refused");
            assert!(!error.message.contains("Retry resume with the same prompt"));
            assert!(!error.message.contains("continue_from"));
            assert!(rt.work.worker_is_paused(id));
            let pause = rt.store.get_task_pause(id).unwrap().unwrap();
            assert!(pause.resumed_at.is_none());
            let first_send_id = pause.resume_send_id.unwrap();
            daemon.set_send_error(None);
            let reply = rt
                .work
                .resume_worker_op(rt.owned_work_context(), resume)
                .await
                .unwrap();
            assert_eq!(reply["paused"], false);
            let pause = rt.store.get_task_pause(id).unwrap().unwrap();
            assert_ne!(
                pause.resume_send_id.as_deref(),
                Some(first_send_id.as_str())
            );
            assert_eq!(
                rt.store.get_intent(&first_send_id).unwrap().unwrap().status,
                EffectStatus::Terminal
            );
            assert_eq!(
                rt.store
                    .get_intent(pause.resume_send_id.as_deref().unwrap())
                    .unwrap()
                    .unwrap()
                    .status,
                EffectStatus::Completed
            );
            assert!(pause.resumed_at.is_some());
            assert_eq!(effect_count(&rt, id), 2);
            let sends = daemon.sends();
            assert_eq!(sends.len(), 2);
            assert_ne!(sends[0]["send_id"], sends[1]["send_id"]);
            assert_eq!(sends[0]["prompt"], sends[1]["prompt"]);
            assert!(sends[1].get("route_decision_id").is_none());
        });
    }

    #[test]
    fn broca_samples_owner_resume_final_or_retained() {
        for sample in crate::broca_refusal_samples::CONVERTING
            .iter()
            .chain(std::iter::once(&crate::broca_refusal_samples::CONCURRENCY))
        {
            let daemon =
                crate::runtime_tests::runner::llm_runner_consumer_stream::FakeSubcDaemon::for_refused_send_tests(
                    "broca-sample-owner-resume",
                );
            let executor = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            executor.block_on(async {
                let id = "bg_broca_sample_resume";
                let rt = paused_with_active_broca(id, &daemon).await;
                daemon.set_send_error(Some(sample.body()));
                let mut resume = params(id);
                resume["prompt"] = json!("Continue in the retained session");
                let reply = rt
                    .work
                    .resume_worker_op(rt.owned_work_context(), resume)
                    .await;
                if sample.retryable {
                    assert_eq!(reply.unwrap()["paused"], false, "{}", sample.name);
                    let task = rt.store.get_task(id).unwrap().unwrap();
                    let queue = slot_prompt(&task).unwrap();
                    assert_eq!(queue.refused_sends.len(), 1);
                    assert_eq!(queue.refused_sends[0].refusal, sample.body());
                } else {
                    assert_eq!(reply.unwrap_err().code, "resume_refused", "{}", sample.name);
                    assert!(rt.work.worker_is_paused(id));
                }
                assert_eq!(daemon.sends().len(), 1);
            });
        }
    }

    #[tokio::test]
    async fn owner_resume_unknown_outcome_keeps_its_identity_and_is_not_sent_twice() {
        let rt = runtime();
        let id = "bg_pause_unknown_resume";
        seed(&rt, id);
        stop(&rt, false, false);
        rt.work
            .pause_worker_op(rt.work_context(), params(id))
            .await
            .unwrap();
        *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::OutcomeUnknown);
        let mut resume = params(id);
        resume["prompt"] = json!("Continue in the retained session");
        rt.work
            .resume_worker_op(rt.owned_work_context(), resume.clone())
            .await
            .unwrap();
        let pause = rt.store.get_task_pause(id).unwrap().unwrap();
        let error = rt
            .work
            .resume_worker_op(rt.owned_work_context(), resume)
            .await
            .unwrap_err();
        assert_eq!(error.code, "task_not_paused");
        assert_eq!(
            rt.store.get_task_pause(id).unwrap().unwrap().resume_send_id,
            pause.resume_send_id
        );
        assert!(!rt
            .store
            .renew_refused_task_resume(
                id,
                pause.resume_send_id.as_deref().unwrap(),
                "replacement-must-not-be-used"
            )
            .unwrap());
        assert_eq!(
            rt.store
                .get_intent(pause.resume_send_id.as_deref().unwrap())
                .unwrap()
                .unwrap()
                .status,
            EffectStatus::OutcomeUnknown
        );
        assert_eq!(effect_count(&rt, id), 1);
    }

    /// A Broca that the first sends never reach. Core learns only what the errors say.
    struct FirstSendsLost {
        broca: Arc<crate::test_support::runner::ScriptedBroca>,
        errors: std::sync::Mutex<std::collections::VecDeque<subc_client_rs::CallError>>,
    }

    impl crate::llm_runner_consumer::RawCallTransport for FirstSendsLost {
        fn call<'a>(
            &'a self,
            target: subc_protocol::RouteTarget,
            identity: subc_protocol::BindIdentity,
            body: Vec<u8>,
            options: subc_client_rs::CallOptions,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = Result<Vec<u8>, subc_client_rs::CallError>>
                    + Send
                    + 'a,
            >,
        > {
            let request: Value = serde_json::from_slice(&body).unwrap();
            if request["method"] == "session.send" {
                if let Some(error) = self.errors.lock().unwrap().pop_front() {
                    return Box::pin(async move { Err(error) });
                }
            }
            self.broca.call(target, identity, body, options)
        }
    }

    #[tokio::test]
    async fn a_persons_resume_that_did_not_get_out_goes_on_by_itself() {
        use prefrontal_base::worker_control::{Action, State};
        use subc_client_rs::CallError;
        let not_sent = || CallError::NotSent("no route".into());
        for (errors, keeps_place) in [
            (vec![not_sent()], false),
            // One try sends again at once after a lost reply, and gives up if that can't leave.
            (
                vec![CallError::OutcomeUnknown("lost reply".into()), not_sent()],
                true,
            ),
        ] {
            let rt = runtime();
            let id = "bg_pause_lost_resume";
            seed(&rt, id);
            stop(&rt, false, false);
            let broca = crate::test_support::runner::ScriptedBroca::new(Arc::new(|_, request| {
                Box::pin(async move {
                    match request["method"].as_str().unwrap() {
                        "session.send" => Ok(json!({"state":"active", "run_id":"resumed-run",
                            "delivered":{"as":"turn","ref":"resumed-run"}})),
                        "session.send_status" => {
                            Err(json!({"code":"unknown_send","message":"no such send"}))
                        }
                        "run.status" => {
                            Ok(json!({"state":"cancelled", "run_id":"run-before-pause"}))
                        }
                        other => panic!("unexpected resume request {other}"),
                    }
                })
            }));
            *broca.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1"}],
                "capabilities":["send_status", "step_boundary_cancel"]});
            rt.work.set_llm_runner_consumer_for_test(Arc::new(
                prefrontal_base::test_support::runner::consumer_with_raw_call_transport(Arc::new(
                    FirstSendsLost {
                        broca: broca.clone(),
                        errors: std::sync::Mutex::new(errors.into()),
                    },
                )),
            ));
            *rt.work.dispatch_outcome_override.lock().unwrap() = None;
            let mut run = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
            run.plan = Some(crate::fetch_plan::admission::PlanRecord {
                identity: "loaded".into(),
                composition_digest: "loaded".into(),
                send_id: "initial".into(),
                baseline: Some(json!({})),
                granted_capabilities: vec![],
            });
            rt.store
                .set_task_substrate_run_json(
                    id,
                    Some(&serde_json::to_string(&run).unwrap()),
                    now_ms(),
                )
                .unwrap();
            rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
                .unwrap()
                .execute(
                    "UPDATE manager_task SET model_json=?2 WHERE background_task_id=?1",
                    rusqlite::params![
                        id,
                        json!({"providerID":"openai","modelID":"test"}).to_string()
                    ],
                )
                .unwrap();
            for (action, answer) in [
                (Action::Pause, State::Paused),
                (Action::Resume, State::Resuming),
            ] {
                let state = rt.work.operator_control_state(id, false).unwrap();
                let after = rt
                    .work
                    .operator_control(rt.work_context(), rt.owned_work_context(), state, action)
                    .await
                    .unwrap();
                assert!(after == answer);
            }
            let sends = || {
                let calls = broca.calls.lock().unwrap();
                calls
                    .iter()
                    .filter(|(_, _, request)| request["method"] == "session.send")
                    .map(|(_, _, request)| request["params"]["send_id"].clone())
                    .collect::<Vec<_>>()
            };
            let has_place = || rt.work.slot_guards.lock().unwrap().contains_key(id);
            assert_eq!(has_place(), keeps_place);
            assert_eq!(
                rt.work.promote_queued(rt.owned_work_ports()).await,
                0,
                "the next try waits for its pause"
            );
            rt.work.run_paused_stop_recovery().await;
            assert_eq!(sends(), Vec::<Value>::new());
            let send_id = rt.store.get_task_pause(id).unwrap().unwrap().resume_send_id;

            {
                let mut queue = rt.work.queued.lock().unwrap();
                let tries = &mut queue.get_mut(id).unwrap().resume_tries;
                let (count, at) = tries.unwrap();
                assert_eq!(count, 1);
                *tries = Some((count, at - 30_000));
            }
            assert_eq!(rt.work.promote_queued(rt.owned_work_ports()).await, 1);
            tokio::time::timeout(Duration::from_secs(10), async {
                while rt.work.prompts_in_flight.lock().unwrap().contains(id) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(sends(), [json!(send_id)]);
            assert!(rt.work.operator_control_state(id, false).unwrap().state == State::Running);
            assert!(has_place());
            assert!(!rt.work.queued.lock().unwrap().contains_key(id));
        }
    }

    #[test]
    fn owner_resume_terminal_queued_attempt_waits_for_another_owner_call() {
        let daemon =
            crate::runtime_tests::runner::llm_runner_consumer_stream::FakeSubcDaemon::for_refused_send_tests(
                "owner-resume-terminal-queue",
            );
        let executor = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        executor.block_on(async {
            let id = "bg_pause_terminal_queue";
            let rt = paused_with_active_broca(id, &daemon).await;
            let task = rt.store.get_task(id).unwrap().unwrap();
            let blocker = crate::manager_runtime::tests::hold_task_project_pool(&rt, &task);
            assert_eq!(
                rt.work
                    .resume_worker_op(rt.owned_work_context(), params(id))
                    .await
                    .unwrap()["state"],
                "queued"
            );
            let pause = rt.store.get_task_pause(id).unwrap().unwrap();
            let first_id = pause.resume_send_id.clone().unwrap();
            // Model a previously frozen opening that was built against an idle
            // snapshot, before Broca exposed the session's still-active run.
            let mut state = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
            let frozen =
                worker_nudge_payload(&task, "worker-session", "held queued steer and resume")
                    .unwrap();
            crate::llm_runner_consumer::hold_worker_send(&mut state, &first_id, frozen);
            state
                .folded_sends
                .insert(first_id.clone(), first_id.clone());
            state
                .folded_sends
                .insert("earlier-steer".into(), first_id.clone());
            rt.store
                .set_task_substrate_run_json(
                    id,
                    Some(&serde_json::to_string(&state).unwrap()),
                    now_ms(),
                )
                .unwrap();
            daemon.set_send_error(Some(
                json!({"code":"invalid_params", "detail":{"field":"route_decision_id"},
                "message":"route_decision_id is fixed for the active run"}),
            ));
            drop(blocker);
            assert_eq!(rt.work.promote_queued(rt.owned_work_ports()).await, 1);
            tokio::time::timeout(Duration::from_secs(10), async {
                while rt.work.prompts_in_flight.lock().unwrap().contains(id) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(daemon.sends().len(), 1);
            assert_eq!(
                rt.store.get_intent(&first_id).unwrap().unwrap().status,
                EffectStatus::Terminal
            );
            for _ in 0..5 {
                assert_eq!(rt.work.promote_queued(rt.owned_work_ports()).await, 0);
                rt.run_reconcile_tick().await;
                rt.work.run_paused_stop_recovery().await;
            }
            let task = rt.store.get_task(id).unwrap().unwrap();
            assert!(rt.work.queued_owner_resume(&task).is_none());
            assert!(rt.work.worker_is_paused(id));
            assert_eq!(
                daemon.sends().len(),
                1,
                "recovery must not redrive a terminal queued resume attempt"
            );
            daemon.set_send_error(None);
            assert_eq!(
                rt.work
                    .resume_worker_op(rt.owned_work_context(), params(id))
                    .await
                    .unwrap()["paused"],
                false
            );
            let sends = daemon.sends();
            assert_eq!(
                sends.len(),
                2,
                "only another owner call can dispatch the next attempt"
            );
            assert_ne!(sends[0]["send_id"], sends[1]["send_id"]);
            assert_eq!(sends[0]["prompt"], sends[1]["prompt"]);
            assert_eq!(
                crate::llm_runner_consumer::SendDelivery::of_request(&sends[1]),
                crate::llm_runner_consumer::SendDelivery::Steer
            );
            assert!(
                sends[1].get("route_decision_id").is_none(),
                "a live-run join cannot change routing settings"
            );
            assert!(sends[1].get("model").is_none());
            let state = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
            assert!(state.completed_steers.contains(&"earlier-steer".into()));
        });
    }

    #[tokio::test]
    async fn owner_pause_natural_completion_wins_the_cancel_race() {
        let rt = runtime();
        seed(&rt, "bg_pause_completed");
        stop(&rt, false, false);
        rt.work
            .pause_worker_op(rt.work_context(), params("bg_pause_completed"))
            .await
            .unwrap();
        let task = rt.store.get_task("bg_pause_completed").unwrap().unwrap();
        let snapshot = crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"state":"completed","run_id":"run-before-pause","reason":"stop"}),
        );
        assert!(snapshot.matches_current_run(&parse_llm_runner_run_state(&task)));
        *rt.work.llm_runner_status_override.lock().unwrap() = Some(snapshot);
        rt.work.unconditional_completion_sweep_transcripts
            .lock()
            .unwrap()
            .insert("worker-session".into(), vec![CanonicalMessage { notice: false, message_id: None,
                role: "assistant".into(),
                parts: vec![CanonicalPart::Text { text: "<alfonso_background_result>{\"status\":\"completed\",\"changed_files\":[],\"commit_sha\":\"\",\"verified\":[],\"confidence\":null,\"least_confident\":[],\"notes\":[]}</alfonso_background_result>".into() }],
                created_at: task.time_created + 100,
                completed_at: Some(now_ms()),
                is_compaction: false,
                error: None,
                seq: None,
            }]);
        *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
            result_json: "{}".into(),
        });
        rt.work.working_set.remember(&task);
        rt.work
            .poll_one_session(rt.owned_work_ports(), "worker-session", "substrate:broca")
            .await;
        assert_eq!(
            rt.work
                .pause_ingress_probe
                .status_reads
                .load(Ordering::SeqCst),
            3
        );
        assert!(!rt.work.worker_is_paused("bg_pause_completed"));
        assert_eq!(
            rt.store
                .get_task("bg_pause_completed")
                .unwrap()
                .unwrap()
                .task_state
                .as_deref(),
            Some("completed")
        );
        assert_eq!(
            rt.work
                .resume_worker_op(rt.owned_work_context(), params("bg_pause_completed"))
                .await
                .unwrap_err()
                .code,
            "task_not_paused"
        );
        assert_eq!(
            rt.store.task_pause_events("bg_pause_completed").unwrap()[1]["kind"],
            "completed_before_pause"
        );
    }

    #[tokio::test]
    async fn owner_pause_refuses_already_finished_run_and_reconciles_delivery() {
        let rt = runtime();
        let task = seed(&rt, "bg_pause_already_finished");
        stop(&rt, false, false);
        *rt.work.llm_runner_status_override.lock().unwrap() = Some(
            crate::llm_runner_consumer::decode_run_status_reply_for_test(
                json!({"state":"completed", "run_id":"run-before-pause", "reason":"completed", "undelivered_steers":[]}),
            ),
        );
        let declaration = "<alfonso_background_result>{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\",\"changed_files\":[],\"commit_sha\":\"\",\"verified\":[],\"artifacts\":{},\"notes\":[\"delivery before pause\"]}</alfonso_background_result>";
        rt.work
            .unconditional_completion_sweep_transcripts
            .lock()
            .unwrap()
            .insert(
                "worker-session".into(),
                vec![CanonicalMessage {
                    notice: false,
                    message_id: None,
                    role: "assistant".into(),
                    parts: vec![CanonicalPart::Text {
                        text: declaration.into(),
                    }],
                    created_at: task.time_created + 100,
                    completed_at: None,
                    is_compaction: false,
                    error: None,
                    seq: None,
                }],
            );
        *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
            result_json: "{}".into(),
        });
        let error = rt
            .work
            .pause_worker_op(rt.work_context(), params(&task.background_task_id))
            .await
            .unwrap_err();
        assert_eq!(error.code, "pause_run_already_finished");
        assert_eq!(
            error.message,
            "Worker bg_pause_already_finished has finished and delivered its result (state completed); there is no run left to hold. Review the delivery with work(action=\"show\")."
        );
        assert!(!rt.work.worker_is_paused(&task.background_task_id));
        assert!(rt
            .store
            .get_task_pause(&task.background_task_id)
            .unwrap()
            .is_none());
        assert_eq!(
            rt.store
                .get_task(&task.background_task_id)
                .unwrap()
                .unwrap()
                .task_state
                .as_deref(),
            Some("completed")
        );
        assert!(rt
            .store
            .get_result(&task.background_task_id)
            .unwrap()
            .unwrap()
            .result_text
            .unwrap()
            .contains("delivery before pause"));
        assert_eq!(
            rt.work
                .pause_ingress_probe
                .status_reads
                .load(Ordering::SeqCst),
            1
        );
    }

    #[tokio::test]
    async fn owner_paused_broca_completion_without_submission_waits_for_resume() {
        for open_ask in [false, true] {
            let rt = runtime();
            let id = "bg_pause_no_submission";
            let task = seed(&rt, id);
            stop(&rt, false, false);
            rt.work
                .pause_worker_op(rt.work_context(), params(id))
                .await
                .unwrap();
            if open_ask {
                let ask: RecordAskInput = serde_json::from_value(json!({
                    "requestID":"ask-build-hold", "recipientKind":"parent_session",
                    "askerSessionID":"worker-session", "taskID":id,
                    "parentSessionID":"head", "question":"Please report the build findings",
                    "blocking":true, "askedAt":now_ms(),
                }))
                .unwrap();
                AskStore::record(rt.store.as_ref(), &ask).unwrap();
            }
            *rt.work.llm_runner_status_override.lock().unwrap() = Some(
                crate::llm_runner_consumer::decode_run_status_reply_for_test(
                    json!({"state":"completed", "run_id":"run-before-pause", "reason":"stop"}),
                ),
            );
            let messages = vec![CanonicalMessage {
                notice: false,
                message_id: None,
                role: "assistant".into(),
                parts: vec![CanonicalPart::Text {
                    text: "Waiting for the outer build findings".into(),
                }],
                created_at: task.time_created + 100,
                completed_at: Some(task.time_created + 100),
                is_compaction: false,
                error: None,
                seq: Some("hold-turn".into()),
            }];
            rt.work
                .unconditional_completion_sweep_transcripts
                .lock()
                .unwrap()
                .insert("worker-session".into(), messages.clone());
            let mut candidate =
                SessionCandidacy::new(task.time_created, "substrate:broca".into(), None);
            candidate.last_status = CanonicalStatus::Idle;
            candidate.soft_gate_since = Some(task.time_created);
            candidate.soft_gate_reason = Some("contract:missing_contract".into());
            candidate.contract_nudge_attempts = 3;
            candidate.contract_last_nudge_ms = Some(task.time_created);
            candidate.contract_nudge_text = Some("Call submit_result".into());
            candidate.contract_refusal = Some("missing_contract: no submit_result".into());
            rt.work
                .candidacy
                .lock()
                .unwrap()
                .insert("worker-session".into(), candidate);
            rt.work.working_set.remember(&task);

            for pass in 1..=4 {
                let now = now_ms() + pass * 600_000;
                rt.work
                    .poll_one_session(rt.owned_work_ports(), "worker-session", "substrate:broca")
                    .await;
                let fresh = rt.store.get_task(id).unwrap().unwrap();
                if let Some((fresh, snapshot)) = rt
                    .work
                    .llm_runner_probe_missed_terminal(
                        rt.work_context().ports,
                        &fresh,
                        "worker-session",
                        now,
                        true,
                    )
                    .await
                    .unwrap()
                {
                    rt.work
                        .worker_liveness_apply_broca_terminal(
                            rt.work_context().ports,
                            &fresh,
                            &snapshot,
                            now,
                            false,
                        )
                        .await;
                }
                rt.run_unconditional_completion_sweep(now).await;
                assert!(
                    !rt.work
                        .maybe_nudge_undeclared_idle(
                            rt.work_context().ports,
                            &fresh,
                            "worker-session",
                            &messages,
                            now,
                            false
                        )
                        .await
                );
                assert!(
                    !rt.work
                        .issue_committed_idle_finalize_nudge(
                            rt.work_context().ports,
                            id,
                            "worker-session",
                            "substrate:broca",
                            now,
                            crate::manager_runtime::AssistantCheckpoint::default()
                        )
                        .await
                );
                rt.work
                    .worker_liveness_run_worker_post_prompt_liveness(rt.work_context().ports, now)
                    .await;
                rt.work
                    .worker_liveness_run_stall_watchdog(rt.work_context().ports, now)
                    .await;
                rt.recover_idle_masons(now, None).await;
                rt.work
                    .drive_contract_stall_action(
                        rt.work_context().ports,
                        "worker-session",
                        "substrate:broca",
                        3,
                        Some(task.time_created),
                        Some("Call submit_result"),
                        Some("missing_contract"),
                        now,
                    )
                    .await;
                assert!(
                    rt.work.worker_is_paused(id),
                    "pass {pass}, open_ask={open_ask}"
                );
                assert_eq!(effect_count(&rt, id), 0);
                assert_eq!(
                    rt.store
                        .count_effect_intents_with_prefix("idle-mason:")
                        .unwrap(),
                    0
                );
                let active = AskStore::get_active_for_task(rt.store.as_ref(), id).unwrap();
                assert_eq!(
                    active.as_ref().map(|ask| ask.request_id.as_str()),
                    open_ask.then_some("ask-build-hold")
                );
                assert_eq!(
                    rt.work.candidacy.lock().unwrap()["worker-session"].contract_nudge_attempts,
                    3
                );
            }
            assert_eq!(rt.store.task_pause_events(id).unwrap().len(), 1);
            *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
                result_json: "{}".into(),
            });
            let mut resume = params(id);
            resume["prompt"] = json!("The build is done; continue");
            rt.work
                .resume_worker_op(rt.owned_work_context(), resume)
                .await
                .unwrap();
            assert!(!rt.work.worker_is_paused(id));
            {
                let candidates = rt.work.candidacy.lock().unwrap();
                let candidate = &candidates["worker-session"];
                assert_eq!(candidate.contract_nudge_attempts, 0);
                assert_eq!(candidate.contract_last_nudge_ms, None);
                assert_eq!(candidate.contract_refusal, None);
                assert_eq!(candidate.soft_gate_since, None);
            }
            rt.work
                .drive_contract_stall_action(
                    rt.work_context().ports,
                    "worker-session",
                    "substrate:broca",
                    0,
                    None,
                    Some("Call submit_result"),
                    Some("missing_contract"),
                    now_ms(),
                )
                .await;
            assert_eq!(
                rt.store
                    .count_effect_intents_with_prefix(&format!("contract-nudge-{id}-"))
                    .unwrap(),
                1
            );
            assert_eq!(
                rt.work.candidacy.lock().unwrap()["worker-session"].contract_nudge_attempts,
                1
            );
        }
    }

    #[tokio::test]
    async fn owner_pause_does_not_report_success_after_durable_hold_ended() {
        let rt = runtime();
        seed(&rt, "bg_pause_hold_ended");
        let probe = stop(&rt, true, false);
        let pending = tokio::spawn({
            let rt = rt.clone();
            async move {
                rt.work
                    .pause_worker_op(rt.work_context(), params("bg_pause_hold_ended"))
                    .await
            }
        });
        probe.entered.notified().await;
        assert!(rt.work.worker_is_paused("bg_pause_hold_ended"));
        rt.store
            .end_task_pause("bg_pause_hold_ended", "completed_before_pause", now_ms())
            .unwrap();
        probe.release.notify_one();
        let error = pending.await.unwrap().unwrap_err();
        assert_eq!(error.code, "pause_run_already_finished");
        assert!(!rt.work.worker_is_paused("bg_pause_hold_ended"));
    }

    #[tokio::test]
    async fn owner_pause_queues_steer_and_ask_answer_into_one_resume_turn() {
        let rt = runtime();
        seed(&rt, "bg_pause_ask");
        stop(&rt, false, false);
        let input: RecordAskInput = serde_json::from_value(json!({"requestID":"ask-paused","recipientKind":"parent_session","askerSessionID":"worker-session","taskID":"bg_pause_ask","parentSessionID":"head","question":"Which design?","blocking":true,"askedAt":now_ms()})).unwrap();
        AskStore::record(rt.store.as_ref(), &input).unwrap();
        rt.work
            .pause_worker_op(rt.work_context(), params("bg_pause_ask"))
            .await
            .unwrap();
        assert!(
            AskStore::get_active_for_task(rt.store.as_ref(), "bg_pause_ask")
                .unwrap()
                .is_some(),
            "pause keeps the ask open"
        );
        assert!(matches!(
            rt.wait_for_broca_ask("ask-paused", Duration::from_secs(1))
                .await
                .unwrap(),
            crate::broca_ask::WaitOutcome::StillWaiting
        ));
        let prompt = json!({"backgroundTaskId":"bg_pause_ask","parentSessionId":"head","prompt":"queued design constraint","idempotencyKey":"steer-once"});
        rt.prompt_op(prompt.clone()).await.unwrap();
        rt.prompt_op(prompt).await.unwrap();
        AskStore::persist_answer(rt.store.as_ref(), "ask-paused", "choose design B", now_ms())
            .unwrap();
        rt.work
            .deliver_answered_llm_runner_parent_asks(&rt.work_context(), now_ms())
            .await;
        let waiting = AskStore::get(rt.store.as_ref(), "ask-paused")
            .unwrap()
            .unwrap();
        assert_eq!(
            rt.store.paused_task_answer_ids("bg_pause_ask").unwrap(),
            ["ask-paused"]
        );
        assert!(waiting.consumed_at.is_none());
        assert_eq!(effect_count(&rt, "bg_pause_ask"), 0);
        *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
            result_json: "{}".into(),
        });
        rt.work.resume_worker_op(rt.owned_work_context(), json!({"backgroundTaskId":"bg_pause_ask","callerSessionID":"head","prompt":"resume steer"})).await.unwrap();
        let pause = rt.store.get_task_pause("bg_pause_ask").unwrap().unwrap();
        let text = pause.resume_prompt.unwrap();
        assert_eq!(text.matches("queued design constraint").count(), 1);
        assert!(text.contains("choose design B"));
        assert!(text.contains("resume steer"));
        assert!(rt
            .store
            .paused_task_answer_ids("bg_pause_ask")
            .unwrap()
            .is_empty());
        assert!(AskStore::get(rt.store.as_ref(), "ask-paused")
            .unwrap()
            .unwrap()
            .consumed_at
            .is_some());
        assert_eq!(effect_count(&rt, "bg_pause_ask"), 1);
        assert_eq!(
            rt.store
                .task_pause_events("bg_pause_ask")
                .unwrap()
                .iter()
                .map(|event| event["kind"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["paused", "resumed"]
        );
    }

    #[tokio::test]
    async fn owner_pause_and_resume_refuse_non_owner_and_unsupported_harness_by_name() {
        let rt = runtime();
        seed(&rt, "bg_pause_auth");
        stop(&rt, false, false);
        assert_eq!(
            rt.work
                .pause_worker_op(
                    rt.work_context(),
                    json!({"backgroundTaskId":"bg_pause_auth","callerSessionID":"other-head"})
                )
                .await
                .unwrap_err()
                .code,
            "not_owner"
        );
        assert_eq!(
            rt.work
                .resume_worker_op(rt.owned_work_context(), params("bg_pause_auth"))
                .await
                .unwrap_err()
                .code,
            "task_not_paused"
        );
        assert!(!rt.work.worker_is_paused("bg_pause_auth"));
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        for harness in ["pi", "opencode"] {
            conn.execute("UPDATE manager_task SET substrate=?2,owner_provider_id=?3 WHERE background_task_id=?1", rusqlite::params!["bg_pause_auth",harness,format!("substrate:{harness}")]).unwrap();
            assert_eq!(
                rt.work
                    .pause_worker_op(rt.work_context(), params("bg_pause_auth"))
                    .await
                    .unwrap_err()
                    .code,
                "pause_unsupported_harness"
            );
            assert!(!rt.work.worker_is_paused("bg_pause_auth"));
        }
    }

    #[tokio::test]
    async fn owner_paused_restart_retracts_only_runner_owned_inbox_submissions() {
        use crate::llm_runner_consumer::RecordedSend;
        let rt = runtime();
        let id = "bg_pause_opaque";
        let task = seed(&rt, id);
        let mut state = parse_llm_runner_run_state(&task);
        let send = |id: &str| RecordedSend {
            send_id: id.into(),
            request: json!({"send_id":id,"prompt":"held input"}).into(),
            project_root: Some(rt.core_ctx.project_root.clone()),
            scope: None,
        };
        state
            .inbox_queued_sends
            .insert("inbox-pending".into(), send("inbox-pending"));
        state
            .inbox_queued_sends
            .insert("inbox-unknown".into(), send("inbox-unknown"));
        state.queued_send_ids.push("steer-started".into());
        state
            .send_requests
            .insert("steer-started".into(), send("steer-started"));
        rt.store
            .set_task_substrate_run_json(
                id,
                Some(&serde_json::to_string(&state).unwrap()),
                now_ms(),
            )
            .unwrap();
        assert!(rt
            .store
            .record_task_pause(id, "head", "fixture owner hold", None, now_ms())
            .unwrap());
        let retract_ok = Arc::new(AtomicBool::new(false));
        let wire =
            crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
                Arc::new({
                    let retract_ok = retract_ok.clone();
                    move |_, request| {
                        let retract_ok = retract_ok.clone();
                        Box::pin(async move {
                            match request["method"].as_str().unwrap() {
                                "session.send_status" => {
                                    match request["params"]["send_id"].as_str().unwrap() {
                                        "inbox-pending" => Ok(
                                            json!({"state":"pending","submission_id":"ticket-opaque"}),
                                        ),
                                        "inbox-unknown" => Err(
                                            json!({"code":"unknown_send","message":"not admitted"}),
                                        ),
                                        "steer-started" => Ok(
                                            json!({"state":"active","run_id":"hold-covers-this-run"}),
                                        ),
                                        other => panic!("unexpected paused send {other}"),
                                    }
                                }
                                "session.retract" => {
                                    assert_eq!(
                                        request["params"],
                                        json!({"submission_id":"ticket-opaque"})
                                    );
                                    if retract_ok.load(Ordering::SeqCst) {
                                        Ok(json!("retracted"))
                                    } else {
                                        Err(
                                            json!({"code":"temporary_failure","message":"try again"}),
                                        )
                                    }
                                }
                                other => panic!("unexpected paused queue operation {other}"),
                            }
                        })
                    }
                }),
            );
        let recover = || {
            let restarted = Arc::new(ManagerRuntime::new_for_tests(
                rt.store.clone(),
                rt.core_ctx.connection_file.clone(),
                rt.core_ctx.sqlite_path.clone(),
                rt.core_ctx.project_root.clone(),
            ));
            restarted
                .work
                .set_llm_runner_consumer_for_test(wire.consumer());
            restarted
        };
        let persisted = || parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
        *wire.description.lock().unwrap() =
            json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["retract"]});
        recover().work.run_paused_stop_recovery().await;
        assert_eq!(persisted().inbox_queued_sends.len(), 2);
        assert_eq!(persisted().queued_send_ids, ["steer-started"]);
        *wire.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["retract","send_status"]});
        recover().work.run_paused_stop_recovery().await;
        assert_eq!(
            persisted().inbox_queued_submissions["inbox-pending"],
            "ticket-opaque"
        );
        assert!(!persisted().inbox_queued_sends.contains_key("inbox-unknown"));
        assert!(persisted()
            .completed_steers
            .iter()
            .any(|id| id == "steer-started"));
        assert!(persisted().pending_steers.is_empty());
        retract_ok.store(true, Ordering::SeqCst);
        recover().work.run_paused_stop_recovery().await;
        assert!(persisted().inbox_queued_sends.is_empty());
        let calls = wire.calls.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .filter(|(_, _, request)| request["method"] == "session.send_status")
                .count(),
            3
        );
        assert_eq!(
            calls
                .iter()
                .filter(|(_, _, request)| request["method"] == "session.retract")
                .count(),
            2
        );
    }

    #[tokio::test]
    async fn owner_paused_restart_rehydrates_no_launch_or_continuation() {
        let rt = runtime();
        seed(&rt, "bg_pause_restart");
        rt.work.acquire_slot_for_recovery("bg_pause_restart");
        stop(&rt, false, true);
        rt.work
            .pause_worker_op(rt.work_context(), params("bg_pause_restart"))
            .await
            .unwrap();
        let restarted = Arc::new(ManagerRuntime::new_for_tests(
            rt.store.clone(),
            rt.core_ctx.connection_file.clone(),
            rt.core_ctx.sqlite_path.clone(),
            rt.core_ctx.project_root.clone(),
        ));
        stop(&restarted, false, false);
        assert_eq!(
            restarted.task_lifecycle_rehydrate_on_boot().unwrap(),
            (0, 0)
        );
        assert_eq!(
            restarted.task_lifecycle_rehydrate_on_boot().unwrap(),
            (0, 0)
        );
        assert_eq!(restarted.work.slot_guards.lock().unwrap().len(), 1);
        restarted.work.run_paused_stop_recovery().await;
        restarted
            .work
            .drain_session_error_auto_resumes(restarted.work_context().ports, now_ms())
            .await;
        restarted
            .work
            .task_lifecycle_run_revival_prompt_delivery_checks(
                restarted.work_context().ports,
                now_ms(),
            )
            .await;
        assert!(restarted.work.worker_is_paused("bg_pause_restart"));
        assert_eq!(
            restarted
                .store
                .get_task("bg_pause_restart")
                .unwrap()
                .unwrap()
                .task_state
                .as_deref(),
            Some("running")
        );
        assert_eq!(effect_count(&restarted, "bg_pause_restart"), 0);
        assert!(!restarted
            .work
            .slot_guards
            .lock()
            .unwrap()
            .contains_key("bg_pause_restart"));
    }

    #[tokio::test]
    async fn owner_paused_discard_looks_at_the_checkout_before_stopping_the_worker() {
        use crate::test_runtime::git::{leftover_commit, leftover_fixture, leftover_git};
        for case in ["rebase", "renamed branch"] {
            let rt = runtime();
            let id = "bg_pause_checkout";
            let seeded = seed(&rt, id);
            let fixture = leftover_fixture("pause-checkout", id);
            let checkout = std::path::Path::new(&fixture.wt.path);
            leftover_git(&fixture.repo, &["config", "user.name", "Pause Test"]);
            leftover_git(&fixture.repo, &["config", "user.email", "pause@test"]);
            std::fs::write(checkout.join("README.md"), "worker\n").unwrap();
            leftover_commit(checkout, "worker edit");
            std::fs::write(fixture.repo.join("README.md"), "main\n").unwrap();
            leftover_commit(&fixture.repo, "main edit");
            rt.store
                .set_worktree(
                    id,
                    &serde_json::to_string(&fixture.wt).unwrap(),
                    seeded.worktree_version,
                    now_ms(),
                )
                .unwrap();
            stop(&rt, false, false);
            rt.work
                .pause_worker_op(rt.work_context(), params(id))
                .await
                .unwrap();
            let (code, error) = if case == "rebase" {
                let rebase = prefrontal_process::native_git_command()
                    .args(["rebase", "main"])
                    .current_dir(checkout)
                    .output()
                    .unwrap();
                assert!(!rebase.status.success(), "both sides changed the same line");
                (
                    "worktree_operation_in_progress",
                    "The checkout has an unfinished rebase. Finish or abort it there, then discard again. Nothing was stopped.".to_string(),
                )
            } else {
                leftover_git(checkout, &["branch", "-m", "renamed"]);
                (
                    "worktree_head_mismatch",
                    format!("The checkout is on branch renamed, not on {}. Switch it back, then discard again. Nothing was stopped.", fixture.wt.branch),
                )
            };

            let reply = rt
                .discard_op(json!({"backgroundTaskId": id, "outcome": "discarded"}))
                .await
                .unwrap();

            assert_eq!(reply["ok"], false, "{case}: {reply}");
            assert_eq!(reply["code"], code, "{case}: {reply}");
            assert_eq!(reply["error"], error, "{case}");
            assert!(rt.work.worker_is_paused(id), "{case}");
            let task = rt.store.get_task(id).unwrap().unwrap();
            assert_eq!(task.task_state.as_deref(), Some("running"), "{case}");
            assert!(task.finalized_at.is_none(), "{case}");
            assert!(checkout.join("README.md").exists(), "{case}");
            let _ = std::fs::remove_dir_all(&fixture.dir);
        }
    }

    #[tokio::test]
    async fn owner_paused_explicit_cancel_discard_and_reject_still_work() {
        for action in ["cancel", "discard", "reject"] {
            let rt = runtime();
            seed(&rt, "bg_pause_close");
            stop(&rt, false, false);
            rt.work
                .pause_worker_op(rt.work_context(), params("bg_pause_close"))
                .await
                .unwrap();
            *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
                result_json: "{}".into(),
            });
            let result = if action == "cancel" {
                rt.cancel_op(params("bg_pause_close")).await
            } else {
                rt.discard_op(json!({"backgroundTaskId":"bg_pause_close","outcome":if action=="reject" {"rejected"} else {"cancelled"},"score":10,"notes":"owner stopped the held work"})).await
            };
            assert_eq!(result.unwrap()["ok"], true, "{action}");
            assert!(!rt.work.worker_is_paused("bg_pause_close"), "{action}");
            assert!(
                rt.store
                    .get_task_pause("bg_pause_close")
                    .unwrap()
                    .unwrap()
                    .resumed_at
                    .is_some(),
                "{action}"
            );
            assert!(
                rt.store.paused_tasks_for_parent("head").unwrap().is_empty(),
                "{action}"
            );
            assert!(
                rt.store
                    .get_task("bg_pause_close")
                    .unwrap()
                    .unwrap()
                    .finalized_at
                    .is_some(),
                "{action}"
            );
        }
    }
}

#[cfg(test)]
mod inert_tests {
    use crate::clock::now_ms;
    use crate::llm_runner_consumer::LlmRunnerLineageRunState;
    use crate::runtime_tests::lifecycle::worker_pause::tests::{
        effect_count, params, runtime, seed, stop,
    };
    use prefrontal_core::ask::store::AskStore;
    use prefrontal_core::ask::types::RecordAskInput;
    use prefrontal_core::effects::store::EffectStore;
    use prefrontal_core::effects::types::RecordIntentInput;
    use prefrontal_core::manager::store::ManagerTaskStore;
    use serde_json::json;
    use std::sync::atomic::Ordering;

    #[tokio::test]
    async fn owner_paused_broca_interrupt_resume_spends_no_budget() {
        let rt = runtime();
        let before = seed(&rt, "bg_pause_interrupt");
        rt.work.seed_liveness_probe_population_from(
            rt.work_context().ports,
            &[before.clone()],
            now_ms(),
        );
        rt.work
            .candidacy
            .lock()
            .unwrap()
            .get_mut("worker-session")
            .unwrap()
            .pending_error = Some("the previous Broca process ended before sealing its run".into());
        stop(&rt, false, false);
        rt.work
            .pause_worker_op(rt.work_context(), params("bg_pause_interrupt"))
            .await
            .unwrap();
        let paused = rt.store.get_task("bg_pause_interrupt").unwrap().unwrap();
        let snapshot = crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"state":"interrupted","run_id":"run-before-pause","reason":"interrupted","indeterminate_tool_calls":[],"error":{"provider_code":"previous_process_ended_unsealed","class":"transient","message":"the previous process ended without sealing the run"}}),
        );
        assert_eq!(snapshot.state, Some(LlmRunnerLineageRunState::Interrupted));
        assert!(snapshot
            .error
            .as_ref()
            .is_some_and(crate::llm_runner_consumer::is_previous_process_ended_unsealed));
        *rt.work.llm_runner_status_override.lock().unwrap() = Some(snapshot);
        rt.work
            .unconditional_completion_sweep_transcripts
            .lock()
            .unwrap()
            .insert("worker-session".into(), vec![]);
        rt.work.drain_pending_errors(rt.work_context().ports).await;
        assert_eq!(
            rt.work
                .pause_ingress_probe
                .status_reads
                .load(Ordering::SeqCst),
            2
        );
        assert_eq!(
            rt.work
                .pause_ingress_probe
                .terminal_callbacks
                .load(Ordering::SeqCst),
            1
        );
        assert_eq!(
            rt.work
                .pause_ingress_probe
                .transcript_reads
                .load(Ordering::SeqCst),
            0
        );
        let after = rt.store.get_task("bg_pause_interrupt").unwrap().unwrap();
        assert_eq!(after.progress_json, paused.progress_json);
        assert_eq!(effect_count(&rt, "bg_pause_interrupt"), 0);
        assert!(rt.work.worker_is_paused("bg_pause_interrupt"));
    }

    #[tokio::test]
    async fn owner_paused_reconcile_leaves_worker_prompt_pending_without_retry() {
        let rt = runtime();
        seed(&rt, "bg_pause_reconcile");
        stop(&rt, false, false);
        let now = now_ms();
        rt.store
            .record_intent(
                &RecordIntentInput {
                    effect_id: "old-worker-prompt".into(),
                    task_id: Some("bg_pause_reconcile".into()),
                    effect_type: "prompt_session".into(),
                    target_session: Some("worker-session".into()),
                    owner_provider: "substrate:broca".into(),
                    intent_epoch: 0,
                    transport: Some("in_process".into()),
                    payload_json: json!({"prompt":"old scheduled continuation"}).to_string(),
                    reconcile_deadline: Some(now - 1),
                },
                now - 1000,
            )
            .unwrap();
        rt.work
            .pause_worker_op(rt.work_context(), params("bg_pause_reconcile"))
            .await
            .unwrap();
        let before = rt.store.get_intent("old-worker-prompt").unwrap().unwrap();
        assert_eq!(rt.run_reconcile_tick().await, 0);
        let after = rt.store.get_intent("old-worker-prompt").unwrap().unwrap();
        assert_eq!(after.reconcile_attempts, before.reconcile_attempts);
        assert_eq!(after.status, before.status);
        assert_eq!(effect_count(&rt, "bg_pause_reconcile"), 1);
    }

    #[tokio::test]
    async fn owner_paused_parent_renudge_preserves_an_expired_open_ask() {
        let rt = runtime();
        seed(&rt, "bg_pause_reminder");
        stop(&rt, false, false);
        let input: RecordAskInput = serde_json::from_value(json!({"requestID":"ask-held-open","recipientKind":"parent_session","askerSessionID":"worker-session","taskID":"bg_pause_reminder","parentSessionID":"head","question":"Which design?","blocking":true,"askedAt":now_ms()-10*86_400_000})).unwrap();
        AskStore::record(rt.store.as_ref(), &input).unwrap();
        rt.work
            .pause_worker_op(rt.work_context(), params("bg_pause_reminder"))
            .await
            .unwrap();
        rt.work
            .run_parent_renudge(rt.work_context().ports, now_ms() + 20 * 86_400_000)
            .await;
        let ask = AskStore::get(rt.store.as_ref(), "ask-held-open")
            .unwrap()
            .unwrap();
        assert!(ask.canceled_at.is_none());
        assert!(ask.answered_at.is_none());
        assert!(ask.auto_proceeded_at.is_none());
        assert_eq!(effect_count(&rt, "bg_pause_reminder"), 0);
    }
}

#[cfg(test)]
mod visibility_tests {
    use crate::clock::now_ms;
    use crate::runtime_tests::lifecycle::worker_pause::tests::{params, runtime, seed, stop};
    use crate::work_view_render;
    use serde_json::json;

    #[tokio::test]
    async fn owner_paused_show_list_and_board_render_the_owner_hold_without_stale_verdicts() {
        let rt = runtime();
        seed(&rt, "bg_pause_view");
        stop(&rt, false, false);
        rt.work
            .pause_worker_op(rt.work_context(), params("bg_pause_view"))
            .await
            .unwrap();
        let task_view = rt
            .work
            .task_lifecycle_get_task_op(
                rt.work_context().ports,
                json!({"backgroundTaskId":"bg_pause_view"}),
            )
            .unwrap();
        let annotation = task_view["pausedStatus"].as_str().unwrap();
        assert!(annotation.starts_with("paused by head at "));
        assert!(annotation.ends_with(": design discussion"));
        assert_eq!(task_view["pauseEvents"][0]["kind"], "paused");
        let execution = json!({"backgroundTaskId":"bg_pause_view","state":"running","stallWatch":{"status":"possibly_stalled","summary":"old verdict"}});
        let mut shown = json!({"item":{"id":"wi_pause","title":"held work","status":"open"},"executions":[execution]});
        rt.work
            .decorate_project_cap_waits(rt.work_context().ports, &mut shown);
        assert!(
            shown["executions"][0]["pause"].get("pause").is_none(),
            "pause metadata does not recursively decorate itself"
        );
        let rendered = work_view_render::dispatch(
            "work.render_show",
            &json!({"value":shown,"now_ms":now_ms()}),
        )
        .unwrap();
        assert!(rendered["rendered_text"]
            .as_str()
            .unwrap()
            .contains(annotation));
        assert!(!rendered["rendered_text"]
            .as_str()
            .unwrap()
            .contains("possibly stalled"));
        let listed = work_view_render::dispatch(
            "work.render_scoped_list",
            &json!({"value":{"standaloneLeaves":[shown]},"now_ms":now_ms()}),
        )
        .unwrap();
        assert!(listed["rendered_text"]
            .as_str()
            .unwrap()
            .contains(annotation));
        assert!(!listed["rendered_text"]
            .as_str()
            .unwrap()
            .contains("possibly stalled"));
        let board = crate::board_render::render(&json!({"args":{"verb":"show"},"reply":{"state":{"pausedWorkers":[{"id":"bg_pause_view","status":annotation}]}},"now_ms":now_ms()})).unwrap();
        assert!(board["rendered_text"]
            .as_str()
            .unwrap()
            .contains(annotation));

        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE manager_task SET task_state='cancelled',status_snapshot='cancelled',time_updated=?1
                 WHERE background_task_id='bg_pause_view'",
                [now_ms()],
            )
            .unwrap();
        assert!(rt.store.paused_tasks_for_parent("head").unwrap().is_empty());
        let task_view = rt
            .work
            .task_lifecycle_get_task_op(
                rt.work_context().ports,
                json!({"backgroundTaskId":"bg_pause_view"}),
            )
            .unwrap();
        assert!(task_view.get("pausedStatus").is_none());
        assert_eq!(task_view["pauseEvents"][1]["kind"], "cancelled");

        let mut closed = json!({"item":{"id":"wi_pause","title":"held work","status":"open"},"executions":[{"backgroundTaskId":"bg_pause_view","state":"cancelled"}]});
        rt.work
            .decorate_project_cap_waits(rt.work_context().ports, &mut closed);
        for (renderer, value) in [
            ("work.render_show", closed.clone()),
            (
                "work.render_scoped_list",
                json!({"standaloneLeaves":[closed]}),
            ),
        ] {
            let rendered =
                work_view_render::dispatch(renderer, &json!({"value":value,"now_ms":now_ms()}))
                    .unwrap();
            assert!(
                !rendered["rendered_text"]
                    .as_str()
                    .unwrap()
                    .contains(annotation),
                "{renderer}"
            );
        }
    }
}

#[cfg(test)]
mod reminder_pause_tests {
    use crate::clock::now_ms;
    use crate::manager_runtime::ManagerRuntime;
    use crate::runtime_tests::lifecycle::worker_pause::tests::{params, runtime, seed, stop};
    use prefrontal_core::ask::store::AskStore;
    use prefrontal_core::ask::types::RecordAskInput;
    use prefrontal_core::effects::dispatch::DispatchOutcome;
    use prefrontal_core::effects::store::EffectStore;
    use prefrontal_core::effects::types::RecordIntentInput;
    use prefrontal_core::manager::store::ManagerTaskStore;
    use prefrontal_core::manager::task_record::RecordTaskInput;
    use serde_json::json;
    use std::sync::Arc;
    use std::time::Duration;

    #[tokio::test]
    async fn owner_paused_pending_ask_reminder_is_held_without_delivery_or_retry_budget() {
        let rt = runtime();
        seed(&rt, "bg_pause_queued_reminder");
        stop(&rt, false, false);
        let now = now_ms();
        let input: RecordAskInput = serde_json::from_value(json!({"requestID":"ask-queued-held","recipientKind":"parent_session","askerSessionID":"worker-session","taskID":"bg_pause_queued_reminder","parentSessionID":"head","question":"Which design?","blocking":true,"askedAt":now-3_600_000})).unwrap();
        AskStore::record(rt.store.as_ref(), &input).unwrap();
        let payload = json!({"ask_reminder":{"asks":[{"ask_id":"ask-queued-held","revision":1,"full":true}]},"parts":[{"type":"text","text":"Which design?"}]});
        rt.store
            .record_intent(
                &RecordIntentInput {
                    effect_id: "queued-parent-reminder".into(),
                    task_id: None,
                    effect_type: "renudge_parent".into(),
                    target_session: Some("head".into()),
                    owner_provider: "head-provider".into(),
                    intent_epoch: 0,
                    transport: Some("live_server".into()),
                    payload_json: payload.to_string(),
                    reconcile_deadline: Some(now - 1),
                },
                now - 1000,
            )
            .unwrap();
        rt.work
            .pause_worker_op(rt.work_context(), params("bg_pause_queued_reminder"))
            .await
            .unwrap();
        let before = rt
            .store
            .get_intent("queued-parent-reminder")
            .unwrap()
            .unwrap();
        assert!(matches!(
            crate::ask_reminder::release_ask_reminder(
                rt.store.as_ref(),
                "queued-parent-reminder",
                &payload,
                now
            )
            .unwrap(),
            prefrontal_core_store::AskReminderRecheck::OwnerPaused
        ));
        rt.run_reconcile_tick().await;
        let after = rt
            .store
            .get_intent("queued-parent-reminder")
            .unwrap()
            .unwrap();
        assert_eq!(after.reconcile_attempts, before.reconcile_attempts);
        assert_eq!(after.payload_json, before.payload_json);
        assert_eq!(after.status, before.status);
        assert_eq!(
            rt.store
                .ask_reminder_state("ask-queued-held")
                .unwrap()
                .unwrap()
                .count,
            0
        );
    }

    #[tokio::test]
    async fn owner_paused_explicit_resume_racing_promotion_keeps_its_slot() {
        let rt = runtime();
        let task = seed(&rt, "bg_pause_resume_race");
        stop(&rt, false, false);
        assert!(rt.work.acquire_slot_for_recovery("bg_pause_resume_race"));
        rt.work
            .pause_worker_op(rt.work_context(), params("bg_pause_resume_race"))
            .await
            .unwrap();
        let held = crate::manager_runtime::tests::hold_task_project_pool(&rt, &task);
        assert_eq!(
            rt.work
                .resume_worker_op(rt.owned_work_context(), params("bg_pause_resume_race"))
                .await
                .unwrap()["state"],
            "queued"
        );
        drop(held);
        let probe = stop(&rt, true, false);
        let explicit = tokio::spawn({
            let rt = rt.clone();
            async move {
                rt.work
                    .resume_worker_op(rt.owned_work_context(), params("bg_pause_resume_race"))
                    .await
            }
        });
        probe.entered.notified().await;
        assert_eq!(
            rt.work.promote_queued(rt.owned_work_ports()).await,
            0,
            "the explicit resume owns prompt admission"
        );
        *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
            result_json: "{}".into(),
        });
        probe.release.notify_one();
        assert_eq!(explicit.await.unwrap().unwrap()["paused"], false);
        assert!(rt
            .work
            .slot_guards
            .lock()
            .unwrap()
            .contains_key("bg_pause_resume_race"));
        assert_eq!(
            rt.work
                .project_slots
                .project_running(task.parent_directory.as_deref().unwrap()),
            1
        );
    }

    #[tokio::test]
    async fn owner_pause_releases_slot_and_resume_queues_when_capacity_is_full() {
        let rt = runtime();
        let task = seed(&rt, "bg_pause_slots");
        stop(&rt, false, false);
        assert!(rt.work.acquire_slot_for_recovery("bg_pause_slots"));
        rt.work
            .pause_worker_op(rt.work_context(), params("bg_pause_slots"))
            .await
            .unwrap();
        assert!(!rt
            .work
            .slot_guards
            .lock()
            .unwrap()
            .contains_key("bg_pause_slots"));
        let another_worker = crate::manager_runtime::tests::hold_task_project_pool(&rt, &task);
        assert!(rt
            .work
            .project_slots
            .reserve(task.parent_directory.as_deref().unwrap(), Some(1))
            .is_none());
        *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
            result_json: "{}".into(),
        });
        let queued = rt
            .work
            .resume_worker_op(rt.owned_work_context(), params("bg_pause_slots"))
            .await
            .unwrap();
        assert_eq!(queued["state"], "queued");
        assert!(rt.work.worker_is_paused("bg_pause_slots"));
        assert_eq!(
            crate::runtime_tests::lifecycle::worker_pause::tests::effect_count(
                &rt,
                "bg_pause_slots"
            ),
            0
        );
        let restarted = Arc::new(ManagerRuntime::new_for_tests(
            rt.store.clone(),
            rt.core_ctx.connection_file.clone(),
            rt.core_ctx.sqlite_path.clone(),
            rt.core_ctx.project_root.clone(),
        ));
        assert_eq!(
            restarted.task_lifecycle_rehydrate_on_boot().unwrap(),
            (0, 1)
        );
        assert!(restarted.work.queued.lock().unwrap()["bg_pause_slots"].resume);
        assert!(restarted.work.slot_guards.lock().unwrap().is_empty());
        drop(another_worker);
        assert_eq!(rt.work.promote_queued(rt.owned_work_ports()).await, 1);
        tokio::time::timeout(Duration::from_secs(5), async {
            while rt.work.worker_is_paused("bg_pause_slots") {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the queued resume is dispatched after admission");
        assert!(!rt.work.worker_is_paused("bg_pause_slots"));
        assert_eq!(
            rt.work.slot_guards.lock().unwrap().len(),
            1,
            "resume reacquires exactly one reservation"
        );
        assert!(rt
            .work
            .project_slots
            .reserve(task.parent_directory.as_deref().unwrap(), Some(1))
            .is_none());
        rt.work.release_slot("bg_pause_slots");
        let next_worker = rt
            .work
            .project_slots
            .reserve(task.parent_directory.as_deref().unwrap(), Some(1))
            .expect("releasing the resumed worker frees exactly one slot");
        drop(next_worker);
    }

    #[tokio::test]
    async fn owner_pause_does_not_hold_an_unfrozen_sibling_ask_reminder() {
        let rt = runtime();
        seed(&rt, "bg_pause_mixed");
        stop(&rt, false, false);
        let now = now_ms();
        for (ask_id, task_id, question) in [
            ("ask-mixed-held", "bg_pause_mixed", "held worker question"),
            ("ask-mixed-live", "bg_live_sibling", "other worker question"),
        ] {
            if task_id == "bg_live_sibling" {
                rt.store
                    .record_task(
                        &RecordTaskInput {
                            background_task_id: task_id.into(),
                            parent_session_id: Some("head".into()),
                            status_snapshot: "running".into(),
                            task_state: Some("running".into()),
                            ..Default::default()
                        },
                        now - 1000,
                    )
                    .unwrap();
            }
            let ask: RecordAskInput = serde_json::from_value(json!({"requestID":ask_id,"recipientKind":"parent_session","askerSessionID":task_id,"taskID":task_id,"parentSessionID":"head","question":question,"blocking":true,"askedAt":now-3_600_000})).unwrap();
            AskStore::record(rt.store.as_ref(), &ask).unwrap();
        }
        let payload = json!({"ask_reminder":{"asks":[{"ask_id":"ask-mixed-held","revision":1,"full":true},{"ask_id":"ask-mixed-live","revision":1,"full":true}]},"parts":[{"type":"text","text":"original questions"}]});
        for id in ["mixed-unfrozen", "mixed-frozen"] {
            rt.store
                .record_intent(
                    &RecordIntentInput {
                        effect_id: id.into(),
                        task_id: None,
                        effect_type: "renudge_parent".into(),
                        target_session: Some("head".into()),
                        owner_provider: "head-provider".into(),
                        intent_epoch: 0,
                        transport: Some("live_server".into()),
                        payload_json: payload.to_string(),
                        reconcile_deadline: Some(now - 1),
                    },
                    now - 1000,
                )
                .unwrap();
        }
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE effect_intent SET host_effect_params_json='{}' WHERE effect_id='mixed-frozen'",
                [],
            )
            .unwrap();
        rt.work
            .pause_worker_op(rt.work_context(), params("bg_pause_mixed"))
            .await
            .unwrap();
        assert!(matches!(
            crate::ask_reminder::release_ask_reminder(
                rt.store.as_ref(),
                "mixed-frozen",
                &payload,
                now
            )
            .unwrap(),
            prefrontal_core_store::AskReminderRecheck::OwnerPaused
        ));
        let prefrontal_core_store::AskReminderRecheck::Pending(checked) =
            crate::ask_reminder::release_ask_reminder(
                rt.store.as_ref(),
                "mixed-unfrozen",
                &payload,
                now,
            )
            .unwrap()
        else {
            panic!("a live sibling must still be reminded");
        };
        assert_eq!(checked["ask_reminder"]["asks"].as_array().unwrap().len(), 1);
        let text = checked["parts"][0]["text"].as_str().unwrap();
        assert!(text.contains("other worker question"));
        assert!(!text.contains("held worker question"));
        assert_eq!(
            rt.store
                .ask_reminder_state("ask-mixed-held")
                .unwrap()
                .unwrap()
                .count,
            0
        );
        assert_eq!(
            rt.store
                .ask_reminder_state("ask-mixed-live")
                .unwrap()
                .unwrap()
                .count,
            1
        );
    }
}

#[cfg(test)]
mod session_dispatch_tests {
    use crate::effect_dispatch::EffectDispatchInput;
    use crate::runtime_tests::lifecycle::worker_pause::tests::{
        effect_count, params, runtime, seed, stop,
    };
    use serde_json::json;

    #[tokio::test]
    async fn owner_paused_session_only_notice_cannot_start_another_worker_turn() {
        let rt = runtime();
        seed(&rt, "bg_pause_session_notice");
        stop(&rt, false, false);
        rt.work
            .pause_worker_op(rt.work_context(), params("bg_pause_session_notice"))
            .await
            .unwrap();
        let result = rt
            .dispatch_effect(
                "substrate:broca",
                EffectDispatchInput {
                    effect_id: "automatic-session-notice".into(),
                    task_id: None,
                    effect_type: "prompt_session".into(),
                    target_session: Some("worker-session".into()),
                    owner_provider: "substrate:broca".into(),
                    transport: Some("in_process".into()),
                    payload: json!({"prompt":"automatic notice"}),
                    reconcile_deadline: None,
                },
            )
            .await;
        assert_eq!(result.unwrap_err().code, "task_paused");
        assert_eq!(effect_count(&rt, "bg_pause_session_notice"), 0);
    }
}

/// A Broca worker whose run ended while it waits on its own open ask has no run to
/// stop; the owner pause still holds it, and an answer waits for resume.
#[cfg(test)]
mod idle_pause_tests {
    use crate::clock::now_ms;
    use crate::manager_runtime::ManagerRuntime;
    use crate::runtime_tests::lifecycle::worker_pause::tests::{
        effect_count, params, runtime, seed, stop,
    };
    use crate::work_view_render;
    use prefrontal_core::ask::store::AskStore;
    use prefrontal_core::ask::types::{PersistAnswerResult, RecordAskInput};
    use prefrontal_core::effects::dispatch::DispatchOutcome;
    use prefrontal_core::effects::store::EffectStore;
    use prefrontal_core::manager::store::ManagerTaskStore;
    use serde_json::json;
    use std::sync::Arc;

    const ASKED_AGO_MS: i64 = 3_600_000;

    /// Seeds a running worker whose only run has completed without a declaration while
    /// its ask `ask_id` stays open: the shape of a worker parked on a long operator job.
    fn seed_parked_on_ask(rt: &Arc<ManagerRuntime>, id: &str, ask_id: &str) -> i64 {
        seed(rt, id);
        // A confirmed loaded plan, so an answer to this Mason is deliverable when unpaused.
        rt.store
            .set_task_substrate_run_json(
                id,
                Some(&json!({"active_run_id":"run-before-pause","latest_run_id":"run-before-pause",
                    "plan":{"identity":"fixture","composition_digest":"fixture","send_id":"initial","baseline":{}}}).to_string()),
                now_ms(),
            )
            .unwrap();
        let asked_at = now_ms() - ASKED_AGO_MS;
        let input: RecordAskInput = serde_json::from_value(json!({"requestID":ask_id,"recipientKind":"parent_session","askerSessionID":"worker-session","taskID":id,"parentSessionID":"head","question":"Wait for the two-hour operator job?","blocking":true,"askedAt":asked_at})).unwrap();
        AskStore::record(rt.store.as_ref(), &input).unwrap();
        *rt.work.llm_runner_status_override.lock().unwrap() = Some(
            crate::llm_runner_consumer::decode_run_status_reply_for_test(
                json!({"state":"completed","run_id":"run-before-pause","reason":"stop","undelivered_steers":[]}),
            ),
        );
        rt.work
            .unconditional_completion_sweep_transcripts
            .lock()
            .unwrap()
            .insert("worker-session".into(), vec![]);
        asked_at
    }

    /// The worker's parent head, "head", as a live Pi head that is idle, so
    /// inbox reminders and answers about its asks can actually reach it.
    fn reachable_parent(
        rt: &Arc<ManagerRuntime>,
    ) -> tokio::sync::mpsc::UnboundedReceiver<
        crate::runtime_tests::others::inbox_runner_head_queue::CapturedSend,
    > {
        let stream =
            crate::runtime_tests::lifecycle::task_lifecycle::subscribe_runner_head(rt, "head");
        crate::runtime_tests::lifecycle::task_lifecycle::set_pi_head_idle(rt, "head", true);
        stream
    }

    /// Runs the parent reminder sweep every six minutes for an hour, lets the
    /// inbox deliver to the parent and acknowledges every delivery, and counts
    /// the passes in which a reminder about `ask_id` landed with the parent.
    async fn reminders_over_an_hour(
        rt: &Arc<ManagerRuntime>,
        stream: &mut tokio::sync::mpsc::UnboundedReceiver<
            crate::runtime_tests::others::inbox_runner_head_queue::CapturedSend,
        >,
        ask_id: &str,
        asked_at: i64,
    ) -> usize {
        let mut reminders = 0;
        let mut last = AskStore::get(rt.store.as_ref(), ask_id)
            .unwrap()
            .unwrap()
            .last_renudged_at;
        for pass in 1..=10 {
            rt.work
                .run_parent_renudge(rt.work_context().ports, asked_at + pass * 6 * 60_000)
                .await;
            crate::runtime_tests::lifecycle::task_lifecycle::flush_inbox(rt).await;
            while let Ok(frame) = stream.try_recv() {
                crate::runtime_tests::lifecycle::task_lifecycle::acknowledge_inbox_notice(
                    rt, &frame,
                );
            }
            crate::runtime_tests::lifecycle::task_lifecycle::flush_inbox(rt).await;
            let now = AskStore::get(rt.store.as_ref(), ask_id)
                .unwrap()
                .unwrap()
                .last_renudged_at;
            if now != last {
                reminders += 1;
                last = now;
            }
        }
        reminders
    }

    #[tokio::test]
    async fn owner_pause_holds_a_worker_parked_on_its_own_ask_and_stops_parent_reminders() {
        // Control: the same parked worker without a pause keeps reminding its parent.
        let control = runtime();
        let mut control_stream = reachable_parent(&control);
        let control_asked_at = seed_parked_on_ask(&control, "bg_parked_control", "ask-parked");
        let unpaused = reminders_over_an_hour(
            &control,
            &mut control_stream,
            "ask-parked",
            control_asked_at,
        )
        .await;
        assert!(
            unpaused >= 1,
            "an unpaused parked worker's reminders reach its parent ({unpaused})"
        );

        let rt = runtime();
        let mut stream = reachable_parent(&rt);
        let asked_at = seed_parked_on_ask(&rt, "bg_parked", "ask-parked");
        stop(&rt, false, false);
        let paused = rt
            .work
            .pause_worker_op(rt.work_context(), params("bg_parked"))
            .await
            .unwrap();
        assert_eq!(paused["paused"], true, "{paused}");
        assert_eq!(paused["idle"], true, "{paused}");
        assert_eq!(paused["waitingOnAsk"], "ask-parked");
        assert_eq!(paused["stopOutcomeUnknown"], false);
        let rendered = paused["rendered_text"].as_str().unwrap();
        assert!(rendered.contains("waiting on ask ask-parked"), "{rendered}");
        assert!(!rendered.contains("reconciling"), "{rendered}");
        let pause = rt.store.get_task_pause("bg_parked").unwrap().unwrap();
        assert_eq!(pause.stop_run_id, None, "an idle worker has no run to stop");
        assert_eq!(pause.reason, "design discussion");
        let task = rt.store.get_task("bg_parked").unwrap().unwrap();
        assert_eq!(task.task_state.as_deref(), Some("running"));
        assert!(
            AskStore::get_active_for_task(rt.store.as_ref(), "bg_parked")
                .unwrap()
                .is_some(),
            "the ask stays open and answerable"
        );
        assert_eq!(
            reminders_over_an_hour(&rt, &mut stream, "ask-parked", asked_at).await,
            0
        );
        assert!(
            stream.try_recv().is_err(),
            "nothing about the paused ask reaches the parent"
        );
        assert_eq!(effect_count(&rt, "bg_parked"), 0);
    }

    #[tokio::test]
    async fn owner_pause_on_a_parked_worker_survives_its_ended_run_reports() {
        let rt = runtime();
        seed_parked_on_ask(&rt, "bg_parked_report", "ask-parked-report");
        stop(&rt, false, false);
        rt.work
            .pause_worker_op(rt.work_context(), params("bg_parked_report"))
            .await
            .unwrap();
        // Status polls keep reporting the run that ended before the pause. That report
        // is not news: it must not end the hold the way a stopped run's finish does.
        let task = rt.store.get_task("bg_parked_report").unwrap().unwrap();
        rt.work.working_set.remember(&task);
        rt.work
            .poll_one_session(rt.owned_work_ports(), "worker-session", "substrate:broca")
            .await;
        let session = task.session_id.as_deref().unwrap();
        let _ = rt
            .work
            .llm_runner_probe_missed_terminal(
                rt.work_context().ports,
                &task,
                session,
                now_ms(),
                true,
            )
            .await;
        assert!(rt.work.worker_is_paused("bg_parked_report"));
        assert_eq!(
            rt.store
                .task_pause_events("bg_parked_report")
                .unwrap()
                .iter()
                .map(|event| event["kind"].as_str().unwrap().to_string())
                .collect::<Vec<_>>(),
            ["paused"]
        );
        assert_eq!(effect_count(&rt, "bg_parked_report"), 0);
    }

    async fn paused_with_answer(rt: &Arc<ManagerRuntime>, id: &str, ask_id: &str) {
        seed_parked_on_ask(rt, id, ask_id);
        stop(rt, false, false);
        rt.work
            .pause_worker_op(rt.work_context(), params(id))
            .await
            .unwrap();
        AskStore::persist_answer(
            rt.store.as_ref(),
            ask_id,
            "the operator job finished green",
            now_ms(),
        )
        .unwrap();
        rt.work
            .deliver_answered_llm_runner_parent_asks(&rt.work_context(), now_ms())
            .await;
        rt.work
            .run_parent_renudge(rt.work_context().ports, now_ms())
            .await;
    }

    #[tokio::test]
    async fn owner_paused_parked_worker_answer_is_queued_until_resume() {
        // Control: without the pause the same answer goes out to the worker at once.
        let control = runtime();
        seed_parked_on_ask(&control, "bg_parked_answer", "ask-parked-answer");
        AskStore::persist_answer(
            control.store.as_ref(),
            "ask-parked-answer",
            "the operator job finished green",
            now_ms(),
        )
        .unwrap();
        control
            .work
            .deliver_answered_llm_runner_parent_asks(&control.work_context(), now_ms())
            .await;
        // The answer is armed in the inbox; a Broca claim and its delivered
        // receipt land it, and only that landing consumes the ask.
        let armed = crate::runtime_tests::lifecycle::task_lifecycle::group_b_notice(
            &control,
            "parent_answer_to_worker",
            "ask-parked-answer",
        );
        assert_eq!(
            armed.source["message_delivery_owned"], true,
            "an unpaused answer is armed"
        );
        assert_broca_scope(&control, "bg_parked_answer");
        crate::runtime_tests::lifecycle::task_lifecycle::land_group_b_notice(
            &control,
            "parent_answer_to_worker",
            "ask-parked-answer",
            now_ms(),
        );
        let landed = crate::runtime_tests::lifecycle::task_lifecycle::group_b_notice(
            &control,
            "parent_answer_to_worker",
            "ask-parked-answer",
        );
        assert_eq!(
            landed.state,
            cortexkit_role_agent_inbox::read::ItemState::Landed,
            "an unpaused answer is delivered"
        );
        assert!(AskStore::get(control.store.as_ref(), "ask-parked-answer")
            .unwrap()
            .unwrap()
            .consumed_at
            .is_some());

        let rt = runtime();
        paused_with_answer(&rt, "bg_parked_answer", "ask-parked-answer").await;
        let ask = AskStore::get(rt.store.as_ref(), "ask-parked-answer")
            .unwrap()
            .unwrap();
        assert!(ask.answered_at.is_some());
        assert!(
            ask.consumed_at.is_none(),
            "the answer is not handed to the worker"
        );
        assert!(rt
            .store
            .get_intent("ask-answer-ask-parked-answer")
            .unwrap()
            .is_none());
        assert_eq!(
            rt.store.paused_task_answer_ids("bg_parked_answer").unwrap(),
            ["ask-parked-answer"]
        );
        assert_eq!(
            effect_count(&rt, "bg_parked_answer"),
            0,
            "no worker turn while paused"
        );
        assert!(rt.work.worker_is_paused("bg_parked_answer"));
        // The answer waits in the inbox, unarmed and unclaimed, through passes.
        assert_broca_scope(&rt, "bg_parked_answer");
        for _ in 0..3 {
            rt.work
                .deliver_answered_llm_runner_parent_asks(&rt.work_context(), now_ms())
                .await;
            crate::runtime_tests::lifecycle::task_lifecycle::flush_inbox(&rt).await;
        }
        let held = crate::runtime_tests::lifecycle::task_lifecycle::group_b_notice(
            &rt,
            "parent_answer_to_worker",
            "ask-parked-answer",
        );
        assert_eq!(
            held.state,
            cortexkit_role_agent_inbox::read::ItemState::Pending
        );
        assert!(held.attempt_id.is_none(), "nothing is claimed while paused");
        // Resume delivers it exactly once, in the resume turn; the inbox item
        // is retired, never sent as a second copy.
        *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
            result_json: "{}".into(),
        });
        rt.work.resume_worker_op(rt.owned_work_context(), json!({"backgroundTaskId":"bg_parked_answer","callerSessionID":"head","prompt":"carry on"}))
            .await
            .unwrap();
        let turn = rt
            .store
            .get_task_pause("bg_parked_answer")
            .unwrap()
            .unwrap()
            .resume_prompt
            .unwrap();
        assert_eq!(
            turn.matches("the operator job finished green").count(),
            1,
            "{turn}"
        );
        for _ in 0..3 {
            rt.work
                .deliver_answered_llm_runner_parent_asks(&rt.work_context(), now_ms())
                .await;
            crate::runtime_tests::lifecycle::task_lifecycle::flush_inbox(&rt).await;
        }
        let after = crate::runtime_tests::lifecycle::task_lifecycle::group_b_notice(
            &rt,
            "parent_answer_to_worker",
            "ask-parked-answer",
        );
        assert_eq!(
            after.state,
            cortexkit_role_agent_inbox::read::ItemState::Retired,
            "{after:?}"
        );
        let sent: i64 = rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .query_row(
                "SELECT count(*) FROM inbox_attempt_member m JOIN inbox_item i ON i.item_id=m.item_id
                  WHERE i.family='parent_answer_to_worker' AND m.kept=1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(sent, 0, "the inbox never sent a second copy");
    }

    /// The worker's session is a Broca residence, so its inbox items are
    /// claimable as the live Broca adapter would claim them.
    fn assert_broca_scope(rt: &Arc<ManagerRuntime>, task: &str) {
        rt.store
            .register_inbox_test_worker_scope(task, &format!("scope-{task}"), "broca", 1)
            .unwrap();
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE session_scope SET harness='broca' WHERE kind='worker' AND task_id=?1",
                [task],
            )
            .unwrap();
    }

    #[tokio::test]
    async fn owner_resume_of_a_parked_worker_sends_answer_and_prompt_once() {
        let rt = runtime();
        paused_with_answer(&rt, "bg_parked_resume", "ask-parked-resume").await;
        *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
            result_json: "{}".into(),
        });
        let resumed = rt
            .work.resume_worker_op(rt.owned_work_context(), json!({"backgroundTaskId":"bg_parked_resume","callerSessionID":"head","prompt":"continue with the release notes"}))
            .await
            .unwrap();
        assert_eq!(resumed["sessionId"], "worker-session", "same session");
        assert!(!rt.work.worker_is_paused("bg_parked_resume"));
        let pause = rt
            .store
            .get_task_pause("bg_parked_resume")
            .unwrap()
            .unwrap();
        let turn = pause.resume_prompt.unwrap();
        assert_eq!(
            turn.matches("the operator job finished green").count(),
            1,
            "{turn}"
        );
        assert_eq!(
            turn.matches("continue with the release notes").count(),
            1,
            "{turn}"
        );
        assert_eq!(
            effect_count(&rt, "bg_parked_resume"),
            1,
            "one turn carries both"
        );
        assert!(AskStore::get(rt.store.as_ref(), "ask-parked-resume")
            .unwrap()
            .unwrap()
            .consumed_at
            .is_some());
        assert!(rt
            .store
            .paused_task_answer_ids("bg_parked_resume")
            .unwrap()
            .is_empty());
        // Later delivery passes find nothing left to send.
        rt.work
            .deliver_answered_llm_runner_parent_asks(&rt.work_context(), now_ms())
            .await;
        assert_eq!(effect_count(&rt, "bg_parked_resume"), 1);
        assert_eq!(
            rt.work
                .resume_worker_op(rt.owned_work_context(), params("bg_parked_resume"))
                .await
                .unwrap_err()
                .code,
            "task_not_paused"
        );
    }

    #[tokio::test]
    async fn owner_pause_on_an_ended_or_settled_worker_names_its_state() {
        let conn_update = |rt: &ManagerRuntime, sql: &str, id: &str| {
            rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
                .unwrap()
                .execute(sql, [id])
                .unwrap();
        };
        for (state, expected_code, expected_text) in [
            (
                "cancelled",
                "pause_task_not_live",
                "was cancelled (state cancelled)",
            ),
            ("error", "pause_task_not_live", "has ended (state error)"),
            (
                "pending",
                "pause_task_not_live",
                "has not started yet (state pending)",
            ),
            (
                "settled",
                "finalized",
                "is already settled (state completed)",
            ),
        ] {
            let rt = runtime();
            let id = format!("bg_pause_ended_{state}");
            seed(&rt, &id);
            stop(&rt, false, false);
            if state == "settled" {
                conn_update(&rt, "UPDATE manager_task SET task_state='completed',status_snapshot='completed',finalized_at=1 WHERE background_task_id=?1", &id);
            } else {
                conn_update(&rt, &format!("UPDATE manager_task SET task_state='{state}',status_snapshot='{state}' WHERE background_task_id=?1"), &id);
            }
            let error = rt
                .work
                .pause_worker_op(rt.work_context(), params(&id))
                .await
                .unwrap_err();
            assert_eq!(error.code, expected_code, "{state}: {}", error.message);
            assert!(
                error.message.contains(expected_text),
                "{state}: {}",
                error.message
            );
            assert!(error.message.contains(&id), "{state}: {}", error.message);
            assert!(
                !error.message.contains("reconciling"),
                "{state}: {}",
                error.message
            );
            assert!(!rt.work.worker_is_paused(&id), "{state}");
        }
    }

    /// The parent's resume prompt is the answer to the paused worker's open question: it is
    /// stored on the ask, the worker reads it once in the resume turn, and the parent is
    /// not reminded about the question afterwards.
    #[tokio::test]
    async fn owner_resume_prompt_answers_the_workers_open_ask_and_ends_its_reminders() {
        let rt = runtime();
        let mut stream = reachable_parent(&rt);
        let asked_at = seed_parked_on_ask(&rt, "bg_resume_answers", "ask-resume-answers");
        stop(&rt, false, false);
        rt.work
            .pause_worker_op(rt.work_context(), params("bg_resume_answers"))
            .await
            .unwrap();
        let resume = json!({"backgroundTaskId":"bg_resume_answers","callerSessionID":"head",
            "prompt":"Logs written; check the file at .cortexkit/logs/run.txt"});
        // A first attempt the runner never received leaves the worker paused; the
        // retry with the same prompt still goes through.
        *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::NotSent);
        assert_eq!(
            rt.work
                .resume_worker_op(rt.owned_work_context(), resume.clone())
                .await
                .unwrap_err()
                .code,
            "resume_not_accepted"
        );
        assert!(rt.work.worker_is_paused("bg_resume_answers"));
        *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
            result_json: "{}".into(),
        });
        let resumed = rt
            .work
            .resume_worker_op(rt.owned_work_context(), resume)
            .await
            .unwrap();
        assert_eq!(resumed["answeredAsk"], "ask-resume-answers", "{resumed}");
        assert!(!rt.work.worker_is_paused("bg_resume_answers"));
        let ask = AskStore::get(rt.store.as_ref(), "ask-resume-answers")
            .unwrap()
            .unwrap();
        assert!(ask.answered_at.is_some(), "the ask is answered");
        assert_eq!(
            ask.answer.as_deref(),
            Some("Logs written; check the file at .cortexkit/logs/run.txt")
        );
        assert_eq!(ask.answered_by.as_deref(), Some("head"));
        assert!(
            ask.consumed_at.is_some(),
            "the resume turn delivered the answer"
        );
        let turn = rt
            .store
            .get_task_pause("bg_resume_answers")
            .unwrap()
            .unwrap()
            .resume_prompt
            .unwrap();
        assert_eq!(
            turn.matches("Logs written; check the file").count(),
            1,
            "{turn}"
        );
        assert!(
            turn.contains("Answer to your earlier question ask-resume-answers"),
            "{turn}"
        );
        assert!(!turn.contains("Owner resume steer"), "{turn}");
        assert_eq!(
            reminders_over_an_hour(&rt, &mut stream, "ask-resume-answers", asked_at).await,
            0,
            "no reminder about the answered ask"
        );
        assert_eq!(effect_count(&rt, "bg_resume_answers"), 1);
    }

    /// An answer the parent gave while the worker was paused goes out with the resume,
    /// once, even when the parent repeats the same text as the resume prompt.
    #[tokio::test]
    async fn owner_resume_delivers_an_answer_given_during_the_pause_once() {
        let rt = runtime();
        let mut stream = reachable_parent(&rt);
        let asked_at = seed_parked_on_ask(&rt, "bg_resume_paused_answer", "ask-paused-answer");
        stop(&rt, false, false);
        rt.work
            .pause_worker_op(rt.work_context(), params("bg_resume_paused_answer"))
            .await
            .unwrap();
        // The work(action="prompt") answer path records who answered: the answering
        // session ("head") is stored as answered_by.
        assert!(matches!(
            rt.store
                .persist_answer_by(
                    "ask-paused-answer",
                    "use the staging data",
                    now_ms(),
                    Some("head")
                )
                .unwrap(),
            PersistAnswerResult::Ok { .. }
        ));
        rt.work
            .deliver_answered_llm_runner_parent_asks(&rt.work_context(), now_ms())
            .await;
        assert_eq!(effect_count(&rt, "bg_resume_paused_answer"), 0);
        *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
            result_json: "{}".into(),
        });
        let resumed = rt
            .work.resume_worker_op(rt.owned_work_context(), json!({"backgroundTaskId":"bg_resume_paused_answer","callerSessionID":"head","prompt":"use the staging data"}))
            .await
            .unwrap();
        assert!(
            resumed.get("answeredAsk").is_none(),
            "the resume did not answer it again: {resumed}"
        );
        let turn = rt
            .store
            .get_task_pause("bg_resume_paused_answer")
            .unwrap()
            .unwrap()
            .resume_prompt
            .unwrap();
        assert_eq!(turn.matches("use the staging data").count(), 1, "{turn}");
        assert!(
            turn.contains("Answer to your earlier question ask-paused-answer"),
            "{turn}"
        );
        assert!(AskStore::get(rt.store.as_ref(), "ask-paused-answer")
            .unwrap()
            .unwrap()
            .consumed_at
            .is_some());
        for _ in 0..3 {
            rt.work
                .deliver_answered_llm_runner_parent_asks(&rt.work_context(), now_ms())
                .await;
            crate::runtime_tests::lifecycle::task_lifecycle::flush_inbox(&rt).await;
        }
        assert_eq!(
            effect_count(&rt, "bg_resume_paused_answer"),
            1,
            "one turn, no second delivery"
        );
        assert_eq!(
            reminders_over_an_hour(&rt, &mut stream, "ask-paused-answer", asked_at).await,
            0
        );
    }

    #[tokio::test]
    async fn owner_paused_parked_worker_show_names_the_hold_and_the_ask() {
        let rt = runtime();
        seed_parked_on_ask(&rt, "bg_parked_show", "ask-parked-show");
        stop(&rt, false, false);
        rt.work
            .pause_worker_op(rt.work_context(), params("bg_parked_show"))
            .await
            .unwrap();
        let execution = json!({"backgroundTaskId":"bg_parked_show","state":"running",
            "pendingAsk":{"id":"ask-parked-show","question":"Wait for the two-hour operator job?"}});
        let mut shown = json!({"item":{"id":"wi_parked","title":"held work","status":"open"},"executions":[execution]});
        rt.work
            .decorate_project_cap_waits(rt.work_context().ports, &mut shown);
        let rendered = work_view_render::dispatch(
            "work.render_show",
            &json!({"value":shown,"now_ms":now_ms()}),
        )
        .unwrap();
        let text = rendered["rendered_text"].as_str().unwrap();
        assert!(
            text.contains("now: paused (design discussion) · waiting on ask ask-parked-show"),
            "{text}"
        );
    }
}
