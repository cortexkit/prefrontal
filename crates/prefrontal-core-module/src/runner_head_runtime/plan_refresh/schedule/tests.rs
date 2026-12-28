use super::*;

#[tokio::test(start_paused = true)]
async fn backstop_spreads_32_heads_evenly_over_one_hour() {
    let mut schedule = Schedule::default();
    let start = Instant::now();
    schedule.roster((0..32).map(|n| format!("head-{n:02}")), start);
    for slot in 0..32 {
        let (head, due) = schedule.next().unwrap();
        assert_eq!(head, format!("head-{slot:02}"));
        assert_eq!(due, start + BACKSTOP / 32 * slot);
        let head = head.to_owned();
        tokio::time::sleep_until(due).await;
        schedule.postpone(&head, Instant::now());
    }
    assert_eq!(schedule.next(), Some(("head-00", start + BACKSTOP)));
    assert_eq!(RECONCILE, Duration::from_secs(600));
}

#[test]
fn postponing_reactive_heads_preserves_stagger_and_does_not_move_peers() {
    let mut schedule = Schedule::default();
    let now = Instant::now();
    schedule.roster(["a".into(), "b".into(), "c".into()], now);
    assert_eq!(schedule.next(), Some(("a", now)));
    schedule.postpone("a", now);
    schedule.postpone("b", now);
    assert_eq!(schedule.next(), Some(("c", now + BACKSTOP / 3 * 2)));
    schedule.postpone("c", now);
    assert_eq!(schedule.next(), Some(("a", now + BACKSTOP)));
    assert_eq!(schedule.0["b"] - schedule.0["a"], BACKSTOP / 3);
}

#[test]
fn a_module_that_restarts_in_a_loop_counts_less_and_less_often() {
    let mut returns = Returns::default();
    let start = Instant::now();
    let mut counted = Vec::new();
    // It comes back every 10 seconds for 20 minutes.
    for second in (0..1200).step_by(10) {
        let now = start + Duration::from_secs(second);
        if !returns.due(["guard".to_owned()], now).is_empty() {
            counted.push(second);
        }
    }
    assert_eq!(counted, [0, 20, 50, 110, 230, 470, 770, 1070]);

    // Its last return still counts, and once.
    let later = |seconds: u64| start + Duration::from_secs(1190 + seconds);
    assert!(returns.due([], later(60)).is_empty());
    let guard = BTreeSet::from(["guard".to_owned()]);
    assert_eq!(returns.due([], later(200)), guard);
    assert!(returns.due([], later(600)).is_empty());
    // After it stayed for a while, its next return counts at once.
    assert_eq!(returns.due(["guard".to_owned()], later(601)), guard);
    assert_eq!(
        returns.due(["other".to_owned()], later(602)),
        BTreeSet::from(["other".to_owned()]),
        "each module has its own delay"
    );
}

#[test]
fn a_shorter_limit_caps_the_pause_and_keeps_it_there() {
    let mut retries = Retries::default();
    let mut now = Instant::now();
    let mut pauses = Vec::new();
    for _ in 0..4 {
        retries.failed_with_pause_up_to("elder", now, Duration::from_secs(30));
        let due = retries.next().unwrap();
        pauses.push((due - now).as_secs());
        now = due;
    }
    assert_eq!(pauses, [15, 30, 30, 30]);
}
