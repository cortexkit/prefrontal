use super::*;

#[test]
fn overdue_canceling_attempts_use_separate_orphan_and_sent_deadlines() {
    let db = TestDb::new("cancel-grace-deadlines");
    let store = db.open();
    let now = 400_000;
    let orphan_cutoff = now - 300_000;
    for (id, requested_at, sent_grace) in [
        ("orphan-due", orphan_cutoff, None),
        ("orphan-not-due", orphan_cutoff + 1, None),
        ("sent-due", now - 60_000, Some(now)),
        ("sent-not-due", now - 59_999, Some(now + 1)),
        ("paused", orphan_cutoff - 1, None),
    ] {
        create(&store, id, 1);
        let input = attempt(id, id, ConsultPhase::Classify, -1, "", 1, 0);
        store.prepare_llm_attempt(&input, 2).unwrap();
        if sent_grace.is_some() {
            send(&store, id, 3);
        }
        let row = store.get_llm_attempt(id).unwrap().unwrap();
        store.begin_canceling(&row, requested_at).unwrap();
        if let Some(grace) = sent_grace {
            assert!(store.mark_cancel_attempted(id, grace, grace, now).unwrap());
        }
    }
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO consult_pause(pause_id,consult_id,paused_by,paused_at,reason)
                      VALUES('pause','paused','operator',?1,'fixture')",
                [now],
            )
        })
        .unwrap();

    let due = store
        .list_overdue_canceling_attempts(now, orphan_cutoff)
        .unwrap();
    assert_eq!(
        due.iter()
            .map(|a| a.attempt_id.as_str())
            .collect::<Vec<_>>(),
        ["orphan-due", "sent-due"],
    );
    assert!(due.iter().all(|a| !a.send_payload_json.is_empty()));
}
