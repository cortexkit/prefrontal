use super::*;

#[test]
fn a_pause_moves_our_own_retry_times_but_none_that_a_provider_gave() {
    let db = TestDb::new("resume-provider-times");
    let store = db.open();
    let id = "resumed";
    create(&store, id, 1);
    to_fanout(&store, id, 2);
    let wait = |reset: Option<i64>, pinned: Option<i64>| {
        json!({"code":"account_limit_exhausted", "routingWait":{
            "reason":"account_limit_exhausted", "retry_at":5_000, "deadline":9_000,
            "provider_resets_at_ms":reset,
            "pinned_route":pinned.map(|at| json!({"route":"mock/member", "resets_at_ms":at})),
        }})
        .to_string()
    };
    // Every one of them waits until 5,000 when a pause of 100 seconds begins.
    let cases = [
        ("reset", wait(Some(5_000), None), 5_000),
        // Our own check comes before the reset, which passes during the pause.
        ("early-check", wait(Some(6_000), None), 6_000),
        // The retry of a pinned model comes a little after its reset.
        ("pinned", wait(Some(4_000), Some(4_000)), 5_000),
        ("backoff", wait(None, None), 105_000),
        ("backoff-after-reset", wait(Some(500), None), 105_000),
    ];
    for (slot, (attempt_id, error, _)) in cases.iter().enumerate() {
        let subject = format!("slot{slot}:mock/member");
        let input = attempt(attempt_id, id, ConsultPhase::Fanout, 0, &subject, 1, 0);
        store.prepare_llm_attempt(&input, 10).unwrap();
        assert!(store
            .defer_routing_attempt(attempt_id, error, 5_000)
            .unwrap());
    }
    store
        .defer_consult_routing(id, Some(&wait(Some(5_000), None)), Some(5_000))
        .unwrap();
    assert!(store
        .record_consult_pause(id, "pause", "head", "Hold", 1_000)
        .unwrap());
    assert!(store
        .complete_consult_resume("pause", &[], 101_000)
        .unwrap());

    for (attempt_id, _, due) in cases {
        let resumed = store.get_llm_attempt(attempt_id).unwrap().unwrap();
        assert_eq!(resumed.next_action_at, due, "{attempt_id}");
        let error: Value = serde_json::from_str(&resumed.error_json.unwrap()).unwrap();
        assert_eq!(error["routingWait"]["retry_at"], due, "{attempt_id}");
        assert_eq!(error["routingWait"]["deadline"], 109_000, "{attempt_id}");
    }
    let (routing, retry_at): (String, i64) = store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT routing_wait_json,routing_retry_at FROM consult WHERE consult_id=?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
        })
        .unwrap();
    assert_eq!(retry_at, 5_000);
    let routing: Value = serde_json::from_str(&routing).unwrap();
    assert_eq!(routing["routingWait"]["retry_at"], 5_000);
}
