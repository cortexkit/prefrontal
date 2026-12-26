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

#[test]
fn a_consult_that_ends_owes_a_stop_to_every_send_that_may_have_arrived() {
    let db = TestDb::new("parent-end-owes-stops");
    let store = db.open();
    create(&store, "ended", 1);
    to_fanout(&store, "ended", 2);
    let row = |id: &str| store.get_llm_attempt(id).unwrap().unwrap();
    let ids = ["never-sent", "written", "answered", "uncertain", "expired"];
    for (slot, id) in ids.into_iter().enumerate() {
        let subject = format!("slot{slot}:model");
        let input = attempt(id, "ended", ConsultPhase::Fanout, 0, &subject, 1, 0);
        store.prepare_llm_attempt(&input, 10).unwrap();
        if id != "never-sent" {
            let sent = row(id);
            assert!(store
                .record_attempt_pending_broca_request(&sent.session_id, &sent.send_id, "{}")
                .unwrap());
        }
    }
    let receipt = |id: &str, receipt: serde_json::Value| {
        let send_id = row(id).send_id;
        assert!(store
            .record_attempt_broca_receipt(id, &send_id, &receipt.to_string(), None)
            .unwrap());
    };
    // The runner's answer is saved before the attempt moves on to `sent`.
    receipt(
        "answered",
        json!({"state":"active","run_id":"run-answered"}),
    );
    receipt("uncertain", json!({"state":"unknown"}));
    store.record_attempt_unknown_send("uncertain").unwrap();
    send(&store, "uncertain", 11);
    // A cancellation that ran out of time without the runner's confirmation, on a row
    // whose earlier error isn't JSON.
    send(&store, "expired", 11);
    store.begin_canceling(&row("expired"), 12).unwrap();
    assert!(store.mark_cancel_attempted("expired", 13, 13, 12).unwrap());
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE llm_attempt SET error_json='lost \"contact\"' WHERE attempt_id='expired'",
                [],
            )
        })
        .unwrap();

    let epoch = store.get_consult("ended").unwrap().unwrap().phase_epoch;
    assert!(matches!(
        store.fail_consult("ended", ConsultPhase::Fanout, epoch, "canceled", 20),
        Ok(ConsultCasOutcome::Applied { .. })
    ));

    let mut owed: Vec<_> = store
        .list_parent_terminal_runs_to_cancel(20, 16)
        .unwrap()
        .into_iter()
        .map(|attempt| attempt.attempt_id)
        .collect();
    owed.sort();
    assert_eq!(owed, ["answered", "expired", "uncertain", "written"]);
    let error = |id: &str| -> serde_json::Value {
        serde_json::from_str(row(id).error_json.as_deref().unwrap()).unwrap()
    };
    // Attempts under way are superseded by the consult's end, and one that was already
    // being canceled is settled.
    assert_eq!(error("never-sent"), json!({"phase_advanced":1}));
    let uncertain = error("uncertain");
    assert_eq!(uncertain["phase_advanced"], 1);
    assert_eq!(uncertain["send_outcome"], "unknown");
    assert_eq!(
        error("expired"),
        json!({"code":"parent_terminal","cause":"lost \"contact\""})
    );
}
