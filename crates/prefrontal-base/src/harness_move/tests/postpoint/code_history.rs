use super::*;

pub(super) fn copied(already_done: bool) -> CodeHistoryCopy {
    CodeHistoryCopy::Done {
        undo_files: 1,
        undo_entries: 2,
        checkpoints: 3,
        dropped: [("machine_local_path".into(), 1)].into(),
        already_done,
    }
}

#[tokio::test(start_paused = true)]
async fn code_history_backs_off_and_replays_the_same_copy_after_restart() {
    let mut f = Fixture::new();
    let (task, memory) = f.enter_code_history("broca").await;
    let Call::CopySession(request, reply) = f.call().await else {
        panic!("expected copy after import and check")
    };
    assert_eq!(f.app().step, SwitchStep::CodeHistory);
    assert!(f.app().attempted_calls.contains(&SwitchCall::CopySession));
    assert_eq!(request.request_key, format!("{ID}:code_history"));
    assert!(reply.send(Ok(CodeHistoryCopy::Busy)).is_ok());
    tokio::task::yield_now().await;
    advance(4_999).await;
    f.no_call();
    advance(1).await;

    let Call::CopySession(replay, reply) = f.call().await else {
        panic!("expected copy after busy")
    };
    assert_eq!(replay, request);
    assert!(reply.send(Err(transport_lost())).is_ok());
    tokio::task::yield_now().await;
    advance(9_999).await;
    f.no_call();
    advance(1).await;

    let Call::CopySession(replay, unanswered) = f.call().await else {
        panic!("expected copy after the lost reply")
    };
    assert_eq!(replay, request);
    crash(task).await;
    drop(unanswered);
    assert!(!f.app().call_replies.contains_key(&SwitchCall::CopySession));
    let task = f.registry.spawn_or_signal(ID).unwrap();
    let Call::CopySession(replay, reply) = f.call().await else {
        panic!("expected the restarted driver to repeat the copy")
    };
    assert_eq!(replay, request);
    assert!(reply.send(Ok(copied(true))).is_ok());
    let run = f.move_run(&memory).await;
    assert_eq!(
        f.app().call_replies[&SwitchCall::CopySession],
        json!(copied(true))
    );
    assert_eq!(
        f.app().steps[&SwitchStep::CodeHistory],
        SwitchStepState::Done
    );
    crash(task).await;
    drop(run);
}

#[tokio::test(start_paused = true)]
async fn code_history_owner_refusals_stop_before_memory_and_view() {
    for code in [
        "request_key_conflict",
        "target_not_empty",
        "not_allowed",
        "invalid_params",
    ] {
        let mut f = Fixture::new();
        let (task, _) = f.enter_code_history("claude-code").await;
        let Call::CopySession(_, reply) = f.call().await else {
            panic!("expected copy after translation and check")
        };
        let message = "AFT refused the copy";
        assert!(reply
            .send(Err(CallFailure::OwnerRefused {
                code: code.into(),
                message: message.into()
            }))
            .is_ok());
        assert!(f.person(1).await.send(Ok(())).is_ok());
        done(task).await;

        let app = f.app();
        assert_eq!(f.row().state, SwitchState::Stuck);
        assert!(f.held());
        assert_eq!(app.steps[&SwitchStep::CodeHistory], SwitchStepState::Failed);
        assert_eq!(app.steps[&SwitchStep::MoveMemory], SwitchStepState::Pending);
        assert!(!app.attempted_calls.contains(&SwitchCall::InstallView));
        let stopped = app.stopped.unwrap();
        assert_eq!(stopped.code, SwitchStopCode::OwnerRefused);
        assert_eq!(
            stopped.detail.unwrap(),
            json!({"module":"aft", "call":"copy_session", "code":code, "message":message})
        );
        f.no_call();
    }
}
