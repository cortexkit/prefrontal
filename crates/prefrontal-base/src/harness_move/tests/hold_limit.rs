use super::*;

const LIMIT: i64 = 900_000;

/// A copy switch asks a busy chat ever more slowly, and gives up after fifteen
/// minutes, also when its driver was started again meanwhile.
#[tokio::test(start_paused = true)]
async fn a_copy_gives_up_a_turn_that_runs_longer_than_fifteen_minutes() {
    let mut f = Fixture::new();
    let mut task = f.start("claude-code");
    let started = f.now();
    let mut asked_at = Vec::new();
    loop {
        // The looks get as far apart as `Fixture::call` waits for one.
        let next = tokio::time::timeout(Duration::from_secs(60), f.calls.recv());
        let Ok(Some(Call::Freeze(reply))) = next.await else {
            panic!("expected another look at the busy chat")
        };
        asked_at.push(f.now() - started);
        assert!(reply
            .send(Ok(Freeze::Busy(Some(tool_call_blocker()))))
            .is_ok());
        tokio::task::yield_now().await;
        if f.app().abort.is_some() {
            break;
        }
        if asked_at.len() == 40 {
            crash(task).await;
            task = f.registry.spawn_or_signal(ID).unwrap();
        }
    }
    assert_eq!(asked_at[..5], [0, 2_000, 6_000, 14_000, 24_000]);
    assert_eq!(asked_at.last(), Some(&LIMIT));

    // The cleanup asks once more, because a busy answer isn't kept, and then
    // thaws the chat. The turn itself is never touched.
    f.freeze(Ok(Freeze::Busy(None))).await;
    f.confirm_abort().await;
    for (key, who) in [("person", 0), ("alfonso", 1)] {
        let (sent, ack) = match (f.call().await, who) {
            (Call::PersonNotice(sent, _, ack), 0) | (Call::AlfonsoNotice(sent, ack), 1) => {
                (sent, ack)
            }
            _ => panic!("expected the notice for the {key}"),
        };
        assert_eq!(sent, format!("switch:turn_too_long:{key}"));
        assert!(ack.send(Ok(())).is_ok());
    }
    done(task).await;
    assert_eq!(f.row().state, SwitchState::Aborted);
    assert!(!f.held());
    let stopped = f.app().stopped.unwrap();
    assert_eq!(stopped.code, SwitchStopCode::FreezeRefused);
    assert_eq!(
        stopped.detail.unwrap(),
        json!({"reason": "turn_too_long", "runner_reason": "tool_call_in_flight"})
    );
}

#[tokio::test(start_paused = true)]
async fn the_time_for_the_turn_ends_with_the_hold() {
    let mut f = Fixture::new();
    let task = f.start("claude-code");
    f.freeze(Ok(Freeze::Busy(None))).await;
    assert_eq!(f.app().retry_deadline_ms, Some(f.now() + LIMIT));
    f.freeze(Ok(Freeze::Frozen)).await;
    tokio::task::yield_now().await;
    assert_eq!(f.app().step, SwitchStep::WrapUp);
    assert_eq!(f.app().retry_deadline_ms, None);
    crash(task).await;
}
