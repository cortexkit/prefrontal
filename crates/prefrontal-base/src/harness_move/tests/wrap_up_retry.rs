use super::*;

#[tokio::test(start_paused = true)]
async fn wrap_up_retry_deadline_survives_restart_and_aborts_before_move() {
    let mut f = Fixture::new();
    let task = f.start("claude-code");
    f.freeze(Ok(Freeze::Frozen)).await;
    let Call::Wrap(reply) = f.call().await else {
        panic!("expected wrap-up start");
    };
    let started = f.now();
    reply
        .send(Ok(Answer::Refused(WrapUpRefusal::Recorded(
            WrapUpRefusalKind::NotReady,
        ))))
        .unwrap();
    tokio::task::yield_now().await;
    let deadline = started + 15 * 60 * 1000;
    assert_eq!(f.app().retry_deadline_ms, Some(deadline));
    assert_eq!(f.app().until_ms, Some(started + 5000));
    advance(4999).await;
    f.no_call();
    advance(1).await;
    let Call::Wrap(reply) = f.call().await else {
        panic!("expected same wrap-up start again after backoff");
    };
    reply
        .send(Ok(Answer::Refused(WrapUpRefusal::Recorded(
            WrapUpRefusalKind::ChatHeld,
        ))))
        .unwrap();
    tokio::task::yield_now().await;
    assert_eq!(f.app().retry_deadline_ms, Some(deadline));
    crash(task).await;

    advance((deadline - f.now() - 1000) as u64).await;
    let task = f.registry.spawn_or_signal(ID).unwrap();
    tokio::task::yield_now().await;
    assert_eq!(f.app().until_ms, Some(deadline));
    advance(999).await;
    f.no_call();
    advance(1).await;
    f.confirm_abort().await;
    f.given_up_notices().await;
    done(task).await;

    assert_eq!(f.row().state, SwitchState::Aborted);
    assert!(!f.held());
    assert!(f.app().point_of_no_return_at_ms.is_none());
    let stopped = f.app().stopped.unwrap();
    assert_eq!(stopped.code, SwitchStopCode::MemoryNotReady);
    assert!(stopped.message.starts_with("Magic Context wasn't ready"));
    assert_eq!(stopped.detail, Some(json!({"reason":"chat_held"})));
    assert_eq!(
        f.store.runner_head_binding(HEAD).unwrap().unwrap(),
        f.source
    );
    f.no_call();
}
