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

/// Undo is worth less than a Fonso that waits, so five tries within a minute
/// are all it gets. A refusal that would come again ends it at the first try.
#[tokio::test(start_paused = true)]
async fn an_undo_history_that_cannot_be_copied_never_stops_the_switch() {
    let refused = |code: &str| {
        Err(CallFailure::OwnerRefused {
            code: code.into(),
            message: "AFT refused the copy".into(),
        })
    };
    let passing = [
        Ok(CodeHistoryCopy::Busy),
        Err(transport_lost()),
        Err(CallFailure::UnreadableReply),
        refused("unavailable"),
    ]
    .map(|answer| (answer, vec![5_000, 10_000, 15_000, 20_000, 0]));
    let last = [
        "invalid_params",
        "not_allowed",
        "request_key_conflict",
        "target_not_empty",
    ]
    .map(|code| (refused(code), vec![0]));
    for (answer, pauses) in passing.into_iter().chain(last) {
        let mut f = Fixture::new();
        let (task, memory) = f.enter_code_history("claude-code").await;
        let started = f.now();
        for pause in pauses {
            let Call::CopySession(_, reply) = f.call().await else {
                panic!("expected another try of the copy after {answer:?}")
            };
            assert!(reply.send(answer.clone()).is_ok());
            tokio::task::yield_now().await;
            if pause > 0 {
                advance(pause - 1).await;
                f.no_call();
                advance(1).await;
            }
        }
        let run = f.move_run(&memory).await;
        assert!(f.now() - started < 60_000, "{answer:?}");
        let app = f.app();
        assert_eq!(f.row().state, SwitchState::Running);
        assert_eq!(app.steps[&SwitchStep::CodeHistory], SwitchStepState::Done);
        let saved = &app.call_replies[&SwitchCall::CopySession];
        assert!(saved["left_behind"].is_string(), "{saved}");
        crash(task).await;
        drop(run);
    }
}

#[tokio::test(start_paused = true)]
async fn an_owner_that_never_answers_holds_the_switch_for_a_minute_at_most() {
    let mut f = Fixture::new();
    let (task, memory) = f.enter_code_history("claude-code").await;
    let Call::CopySession(_, unanswered) = f.call().await else {
        panic!("expected the copy")
    };
    advance(59_999).await;
    f.no_call();
    advance(1).await;
    let run = f.move_run(&memory).await;
    assert!(unanswered.is_closed());
    crash(task).await;
    drop(run);
}
