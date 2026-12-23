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
