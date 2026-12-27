use super::*;

const HOUR: u64 = 3_600_000;
const TARGET: &str = "claude-code";

impl Fixture {
    async fn start_check(&mut self) -> JoinHandle<()> {
        let task = self.start(TARGET);
        self.freeze(Ok(Freeze::Frozen)).await;
        self.anchor().await;
        self.translate(TARGET).await;
        task
    }
}

#[tokio::test(start_paused = true)]
async fn check_stops_at_one_hour_even_after_driver_restart_and_releases_hold() {
    let mut f = Fixture::new();
    let task = f.start_check().await;
    let first = f.check(TARGET).await;
    let started = f.now();
    assert!(first
        .send(Ok(MoveCheck::Running {
            retry_after_ms: 5000
        }))
        .is_ok());
    tokio::task::yield_now().await;
    advance(5000).await;
    assert!(f.check(TARGET).await.send(Ok(MoveCheck::Busy)).is_ok());
    crash(task).await;

    advance(HOUR - 5001).await;
    let task = f.registry.spawn_or_signal(ID).unwrap();
    let pending = f.check(TARGET).await;
    assert!(f.held());
    advance(1).await;
    f.confirm_abort().await;
    assert!(pending.is_closed());
    assert_eq!(f.now(), started + HOUR as i64);

    let Call::PersonNotice(key, content, ack) = f.call().await else {
        panic!("expected a stalled-check person notice");
    };
    assert_eq!(key, "switch:check_stalled:person");
    assert_eq!(f.row().state, SwitchState::Aborted);
    assert!(!f.held());
    assert!(!f.row().scope_staged);
    let app = f.app();
    assert_eq!(app.steps[&SwitchStep::Check], SwitchStepState::Failed);
    assert!(app.point_of_no_return_at_ms.is_none());
    let stop = app.stopped.unwrap();
    assert_eq!(stop.code, SwitchStopCode::CheckFailed);
    assert_eq!(stop.detail, Some(json!({"reason": "no_progress"})));
    assert_eq!(
        f.store.app_runner_head_switches_needing_driver().unwrap(),
        vec![ID.to_owned()]
    );
    f.store
        .send_app_runner_head_switch_stalled_notice(ID, AppSwitchStall::Check, content, || f.now())
        .unwrap();
    let notice = f
        .store
        .get_user_notice_by_key("system", "system", &key)
        .unwrap()
        .unwrap();
    assert_eq!(
        notice.person_words().unwrap()["body"]["code"],
        "change_stalled"
    );
    assert!(ack.send(Ok(())).is_ok());
    let Call::AlfonsoNotice(key, ack) = f.call().await else {
        panic!("expected a stalled-check Alfonso notice");
    };
    assert_eq!(key, "switch:check_stalled:alfonso");
    assert!(ack.send(Ok(())).is_ok());
    done(task).await;
    assert!(f
        .store
        .app_runner_head_switches_needing_driver()
        .unwrap()
        .is_empty());
}

#[tokio::test(start_paused = true)]
async fn check_ready_just_before_the_deadline_proceeds() {
    let mut f = Fixture::new();
    let task = f.start_check().await;
    let pending = f.check(TARGET).await;
    advance(HOUR - 1).await;
    assert!(pending.send(Ok(MoveCheck::Ok)).is_ok());
    f.stop_at_move_memory(task).await;
    assert!(f.app().point_of_no_return_at_ms.is_some());
    assert_eq!(f.app().steps[&SwitchStep::Check], SwitchStepState::Done);
}

#[tokio::test(start_paused = true)]
async fn check_clamps_retry_hints_to_wrap_up_bounds() {
    let mut f = Fixture::new();
    let task = f.start_check().await;
    let mut pending = f.check(TARGET).await;
    for (hint, delay) in [(0, 5_000), (u64::MAX, 300_000)] {
        let started = f.now();
        assert!(pending
            .send(Ok(MoveCheck::Running {
                retry_after_ms: hint
            }))
            .is_ok());
        tokio::task::yield_now().await;
        advance(delay - 1).await;
        f.no_call();
        advance(1).await;
        pending = f.check(TARGET).await;
        assert_eq!(f.now(), started + delay as i64);
    }
    crash(task).await;
}
