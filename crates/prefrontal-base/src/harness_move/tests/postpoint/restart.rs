use super::*;

#[tokio::test(start_paused = true)]
async fn restart_after_move_failed_try_again_replays_check_before_run() {
    let mut f = Fixture::new();
    let (task, request) = f.enter_move_memory("claude-code").await;
    assert!(f.move_run(&request).await.send(Ok(move_refusal())).is_ok());
    assert!(f.person(1).await.send(Ok(())).is_ok());
    done(task).await;
    let stopped = f.app().stopped.unwrap();
    assert_eq!(stopped.code, SwitchStopCode::MoveFailed);
    assert_eq!(
        stopped.detail,
        Some(
            json!({"module":"magic-context", "call":"move_run", "code":"session_moved",
                    "message":"the session was already moved"})
        )
    );
    f.registry.start_existing().unwrap();
    tokio::task::yield_now().await;
    f.no_call();

    assert_eq!(
        f.start_row("try-again", "claude-code"),
        StartSwitch::AlreadyHeld(ID.into())
    );
    assert!(f.app().recheck);
    let deadline = f.app().retry_deadline_ms;
    f.registry.start_existing().unwrap();
    let Call::Check(recheck, reply) = f.call().await else {
        panic!("the persisted recheck must precede run")
    };
    assert_eq!(recheck, request);
    assert_eq!(f.cancel(), AppSwitchCancel::NotCancellable);
    assert!(reply
        .send(Ok(MoveCheck::OwnerRefused(Refused {
            code: "chat_held".into(),
            message: "the chat is held".into(),
        })))
        .is_ok());
    tokio::task::yield_now().await;
    advance(4_999).await;
    f.no_call();
    assert!(f.app().recheck);
    assert_eq!(f.app().call_replies[&SwitchCall::Check], json!("Ok"));
    assert_eq!(
        f.app().retry_refusals,
        vec![
            json!({"module":"magic-context", "call":"check", "code":"chat_held",
                   "message":"the chat is held"})
        ]
    );
    advance(1).await;
    let Call::Check(again, reply) = f.call().await else {
        panic!("failed rechecks keep retrying check")
    };
    assert_eq!(again, request);
    assert!(reply.send(Ok(MoveCheck::Ok)).is_ok());
    let run = f.move_run(&request).await;
    assert!(!f.app().recheck);
    assert!(run.send(Ok(moved(false))).is_ok());
    assert!(f
        .view(&request)
        .await
        .send(Ok(Answer::Accepted(())))
        .is_ok());
    let commit = f.commit().await;
    f.apply_thalamus_commit();
    assert!(commit.send(Ok(())).is_ok());
    assert!(f.alfonso().await.send(Ok(())).is_ok());
    tokio::task::yield_now().await;
    f.assert_finished("thalamus-harness");
    assert_eq!(
        f.app().retry_deadline_ms,
        deadline.map(|deadline| deadline + 5_000),
        "the hour starts again once the memory has moved"
    );
}

/// The memory takes 55 minutes to move. The steps after it still have a whole
/// hour, also when the driver restarts in between.
#[tokio::test(start_paused = true)]
async fn the_last_steps_have_an_hour_from_when_the_memory_moved() {
    const MINUTE: u64 = 60_000;
    let mut f = Fixture::new();
    let (task, request) = f.enter_move_memory("claude-code").await;
    assert!(f
        .move_run(&request)
        .await
        .send(Ok(MoveRun::Running {
            retry_after_ms: 55 * MINUTE
        }))
        .is_ok());
    tokio::task::yield_now().await;
    advance(55 * MINUTE).await;
    assert!(f.move_run(&request).await.send(Ok(moved(false))).is_ok());
    let moved_at = f.now();
    let lost = f.view(&request).await;
    let deadline = moved_at + 60 * MINUTE as i64;
    assert_eq!(f.app().retry_deadline_ms, Some(deadline));

    advance(10 * MINUTE).await;
    let task = restart(&f, task).await;
    assert!(lost.is_closed());
    let replay = f.view(&request).await;
    assert_eq!(f.app().retry_deadline_ms, Some(deadline));
    advance(49 * MINUTE).await;
    assert_eq!(f.row().state, SwitchState::Running);
    assert!(replay.send(Ok(Answer::Accepted(()))).is_ok());
    let commit = f.commit().await;
    f.apply_thalamus_commit();
    assert!(commit.send(Ok(())).is_ok());
    assert!(f.alfonso().await.send(Ok(())).is_ok());
    done(task).await;
    f.assert_finished("thalamus-harness");
}

#[tokio::test(start_paused = true)]
async fn refused_install_view_keeps_owner_detail_and_warns_once() {
    for (target, module) in [("claude-code", "thalamus-harness"), ("broca", "broca")] {
        let log = crate::log_capture::LogCapture::default();
        let _guard = tracing::subscriber::set_default(log.clone());
        let mut f = Fixture::new();
        let (task, request) = f.enter_move_memory(target).await;
        assert!(f.move_run(&request).await.send(Ok(moved(false))).is_ok());
        assert!(f
            .view(&request)
            .await
            .send(Ok(Answer::Refused(Refused {
                code: "tag_checkpoint_mismatch".into(),
                message: "expected checkpoint 43, got 42".into(),
            })))
            .is_ok());
        assert!(f.person(1).await.send(Ok(())).is_ok());
        done(task).await;
        assert_eq!(f.row().state, SwitchState::Stuck);
        let stopped = f.app().stopped.unwrap();
        assert_eq!(stopped.code, SwitchStopCode::ViewRejected);
        assert_eq!(
            stopped.detail,
            Some(json!({"module": module, "call": "install_view",
                        "code": "tag_checkpoint_mismatch", "message": "expected checkpoint 43, got 42"}))
        );
        let warnings: Vec<_> = log
            .entries()
            .into_iter()
            .filter(|(level, fields)| {
                *level == tracing::Level::WARN && fields.contains("call=\"install_view\"")
            })
            .map(|(_, fields)| fields)
            .collect();
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        for field in [
            "switch_id=\"switch\"",
            "step=\"first_view\"",
            &format!("module=\"{module}\""),
            "refusal_code=\"tag_checkpoint_mismatch\"",
            "refusal_message=\"expected checkpoint 43, got 42\"",
        ] {
            assert!(warnings[0].contains(field), "{field}: {warnings:?}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn source_advanced_resumes_start_with_view_failed() {
    let mut f = Fixture::new();
    let (task, request) = f.enter_move_memory("claude-code").await;
    let run = f.move_run(&request).await;
    f.in_flight_send();
    f.land_send();
    assert!(f.row().source_received);
    assert!(run.send(Ok(moved(true))).is_ok());
    assert!(f.person(1).await.send(Ok(())).is_ok());
    done(task).await;
    assert_eq!(
        f.app().stopped.unwrap().code,
        SwitchStopCode::SourceAdvanced
    );
    assert_eq!(
        f.app().steps[&SwitchStep::FirstView],
        SwitchStepState::Failed
    );
    assert!(f.held() && f.row().scope_staged);
    f.try_again("claude-code");
    let commit = f.commit().await;
    f.apply_thalamus_commit();
    assert!(commit.send(Ok(())).is_ok());
    assert!(f.alfonso().await.send(Ok(())).is_ok());
    tokio::task::yield_now().await;
    f.assert_finished("thalamus-harness");
    assert_eq!(
        f.app().steps[&SwitchStep::FirstView],
        SwitchStepState::Failed
    );
}

#[tokio::test(start_paused = true)]
async fn thalamus_restarts_replay_run_view_and_commit_without_rewinding_partial_adoption() {
    let mut f = Fixture::new();
    let (task, request) = f.enter_move_memory("claude-code").await;
    let lost = f.move_run(&request).await;
    let deadline = f.app().retry_deadline_ms;
    let task = restart(&f, task).await;
    assert!(lost.is_closed());
    let replay = f.move_run(&request).await;
    crash(task).await;
    assert!(replay.is_closed());
    // Recreate a crash after the reply write but before the step advance.
    assert!(f
        .store
        .record_app_runner_head_switch_call_reply(
            ID,
            SwitchCall::MoveRun,
            &serde_json::to_value(moved(false)).unwrap(),
            f.now(),
        )
        .unwrap());
    assert_eq!(f.app().step, SwitchStep::MoveMemory);
    let task = f.registry.spawn_or_signal(ID).unwrap();

    let lost = f.view(&request).await;
    let task = restart(&f, task).await;
    assert!(lost.is_closed());
    let replay = f.view(&request).await;
    crash(task).await;
    assert!(replay.is_closed());
    assert!(f
        .store
        .record_app_runner_head_switch_call_reply(
            ID,
            SwitchCall::InstallView,
            &json!(true),
            f.now()
        )
        .unwrap());
    assert_eq!(f.app().step, SwitchStep::FirstView);
    let task = f.registry.spawn_or_signal(ID).unwrap();

    let lost = f.commit().await;
    let mut destination = f.row().destination.unwrap();
    destination.plan_identity = "destination-plan".into();
    destination.plan = json!({"items": []});
    assert!(f
        .store
        .pin_runner_head_switch_plan(ID, &destination)
        .unwrap());
    assert!(f.store.authorize_runner_head_switch_start(ID).unwrap());
    assert!(f
        .store
        .record_runner_head_switch_host_start(ID, &json!({"started": true}), f.now())
        .unwrap());
    assert!(f
        .store
        .confirm_runner_head_switch_adopted(ID, f.now())
        .unwrap());
    f.assert_before_finish();
    let task = restart(&f, task).await;
    assert!(lost.is_closed());
    let commit = f.commit().await;
    f.apply_thalamus_commit();
    assert!(commit.send(Ok(())).is_ok());
    assert!(f.alfonso().await.send(Ok(())).is_ok());
    done(task).await;
    f.assert_finished("thalamus-harness");
    assert_eq!(f.app().retry_deadline_ms, deadline);
}

async fn restart(f: &Fixture, task: JoinHandle<()>) -> JoinHandle<()> {
    crash(task).await;
    f.registry.spawn_or_signal(ID).unwrap()
}

fn assert_same_binding(before: &RunnerHeadBinding, after: &RunnerHeadBinding) {
    assert_eq!(
        serde_json::to_value(before).unwrap(),
        serde_json::to_value(after).unwrap()
    );
}

#[tokio::test(start_paused = true)]
async fn broca_replays_lost_first_send_and_each_cutover_call_with_one_effect() {
    for applied_before_reply_was_lost in [false, true] {
        let mut f = Fixture::new();
        let (task, request) = f.enter_move_memory("broca").await;
        assert!(f.move_run(&request).await.send(Ok(moved(false))).is_ok());
        assert!(f
            .view(&request)
            .await
            .send(Ok(Answer::Accepted(())))
            .is_ok());
        let Call::Compose(staged, lost) = f.call().await else {
            panic!("expected compose")
        };
        assert_eq!(
            (staged.runner_module.as_str(), &staged.model),
            ("broca", &model())
        );
        assert!(staged.plan_identity.is_empty());
        let deadline = f.app().retry_deadline_ms;
        let task = restart(&f, task).await;
        assert!(lost.is_closed());
        let Call::Compose(replay, reply) = f.call().await else {
            panic!("expected compose replay")
        };
        assert_same_binding(&staged, &replay);
        assert!(reply
            .send(Ok(ComposedPlan {
                route_projection: None,
                plan: json!({"pinned": true}),
                identity: "broca-plan".into()
            }))
            .is_ok());

        let Call::FirstSend(pinned, first, lost) = f.call().await else {
            panic!("expected first send")
        };
        assert_eq!(
            (first.send_id.as_str(), first.prompt),
            ("switch:first", "The person moved you to another harness. Your conversation came with you, so carry on where you left off.")
        );
        assert_eq!(pinned.plan_identity, "broca-plan");
        assert_eq!(pinned.model, model());
        assert_eq!(pinned.plan, json!({"pinned":true}));
        assert!(f.app().attempted_calls.contains(&SwitchCall::FirstSend));
        let mut turns = Vec::new();
        if applied_before_reply_was_lost {
            turns.push(first.send_id.clone());
        }
        assert_eq!(f.cancel(), AppSwitchCancel::NotCancellable);
        assert!(f.app().first_send_reply.is_none());
        let task = restart(&f, task).await;
        assert!(lost.is_closed());
        let Call::FirstSend(replay_binding, replay, reply) = f.call().await else {
            panic!("expected first send replay, not cleanup")
        };
        assert_eq!(replay, first);
        assert_same_binding(&replay_binding, &pinned);
        let reply = if applied_before_reply_was_lost {
            reply
        } else {
            assert!(reply
                .send(Ok(Answer::Refused(Refused {
                    code: "move_model_mismatch".into(),
                    message: "the model differs from the move plan".into(),
                })))
                .is_ok());
            let Call::FirstSend(retry_binding, retry, reply) = f.call().await else {
                panic!("a refused first send must be retried before adoption")
            };
            assert_eq!(retry, first);
            assert_same_binding(&retry_binding, &pinned);
            assert!(f.app().first_send_reply.is_none());
            assert_eq!(
                f.app().retry_refusals,
                vec![
                    json!({"module":"broca", "call":"first_send", "code":"move_model_mismatch",
                           "message":"the model differs from the move plan"})
                ]
            );
            reply
        };
        if !turns.contains(&replay.send_id) {
            turns.push(replay.send_id);
        }
        let accepted = json!({"turn": 1});
        let task = if applied_before_reply_was_lost {
            crash(task).await;
            assert!(reply.is_closed());
            assert!(f
                .store
                .record_app_runner_head_switch_accepted_first_send(ID, &accepted, f.now())
                .unwrap());
            assert!(f.row().destination.unwrap().adopted_at_ms.is_none());
            f.registry.spawn_or_signal(ID).unwrap()
        } else {
            assert!(reply.send(Ok(Answer::Accepted(accepted))).is_ok());
            task
        };

        let Call::Register(adopted, lost) = f.call().await else {
            panic!("expected register")
        };
        assert!(adopted.adopted_at_ms.is_some());
        assert_eq!(f.app().first_send_reply, Some(json!({"turn": 1})));
        assert!(f.app().done_notice_sent);
        f.assert_before_finish();
        let task = restart(&f, task).await;
        assert!(lost.is_closed());
        let Call::Register(replay, reply) = f.call().await else {
            panic!("expected register replay")
        };
        assert_same_binding(&adopted, &replay);
        assert!(reply.send(Ok(())).is_ok());

        let Call::EndBinding(source, lost) = f.call().await else {
            panic!("expected end binding")
        };
        assert_same_binding(&source, &f.source);
        let task = restart(&f, task).await;
        assert!(lost.is_closed());
        let Call::EndBinding(replay, reply) = f.call().await else {
            panic!("expected end replay")
        };
        assert_same_binding(&source, &replay);
        assert!(reply.send(Ok(())).is_ok());

        let Call::ReleaseSource(lost) = f.call().await else {
            panic!("expected source release")
        };
        f.assert_before_finish();
        let task = restart(&f, task).await;
        assert!(lost.is_closed());
        let Call::ReleaseSource(reply) = f.call().await else {
            panic!("expected source release replay")
        };
        let task = if applied_before_reply_was_lost {
            crash(task).await;
            assert!(reply.is_closed());
            assert!(f
                .store
                .record_app_runner_head_switch_call_reply(
                    ID,
                    SwitchCall::ReleaseSource,
                    &serde_json::to_value(Release::Absent).unwrap(),
                    f.now(),
                )
                .unwrap());
            f.assert_before_finish();
            f.registry.spawn_or_signal(ID).unwrap()
        } else {
            assert!(reply.send(Ok(Answer::Accepted(Release::Absent))).is_ok());
            task
        };
        done(task).await;
        assert_eq!(turns, vec!["switch:first"]);
        f.assert_finished("broca");
        assert_eq!(f.app().retry_deadline_ms, deadline);
        f.registry.start_existing().unwrap();
        tokio::task::yield_now().await;
        f.no_call();
    }
}
