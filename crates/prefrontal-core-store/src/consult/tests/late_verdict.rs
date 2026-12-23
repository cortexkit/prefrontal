use super::*;

#[test]
fn late_verdict_recovery_candidates_are_durable_and_bounded() {
    let db = TestDb::new("late-verdict-recovery");
    let store = db.open();
    create(&store, "ct-late-recovery", 1);
    let fanout = to_fanout(&store, "ct-late-recovery", 2);
    store
        .prepare_llm_attempt(
            &attempt(
                "late-recovery-a1",
                "ct-late-recovery",
                ConsultPhase::Fanout,
                0,
                "slot0:model",
                1,
                fanout.round,
            ),
            3,
        )
        .unwrap();
    send(&store, "late-recovery-a1", 4);
    // Grace-settle the member to dead WHILE THE CONSULT IS STILL LIVE (the shape
    // late-verdict recovery owns after the terminalization fence: canceling attempts
    // on a terminal consult settle to canceled instead and never reach this lane).
    store
        .begin_canceling(
            &store.get_llm_attempt("late-recovery-a1").unwrap().unwrap(),
            5,
        )
        .unwrap();
    store
        .mark_cancel_attempted("late-recovery-a1", 6, 6, 6)
        .unwrap();
    let row = store
        .settle_canceling("late-recovery-a1", ProbeDisposition::Active, 7)
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(row.error_json.as_deref().unwrap()).unwrap()["code"],
        "member_outcome_unknown"
    );
    let terminal = store.get_consult("ct-late-recovery").unwrap().unwrap();
    store
        .terminalize_consult_with_intents(
            "ct-late-recovery",
            ConsultPhase::Fanout,
            terminal.phase_epoch,
            ConsultPhase::Failed,
            "deadline",
            &TerminalNotifyIntent {
                effect_id: "notify-late-recovery".into(),
                target_session: Some("parent".into()),
                owner_provider: "p".into(),
                intent_epoch: 1,
                transport: None,
                payload_json: "{}".into(),
                next_reconcile_at: 8,
                reconcile_deadline: 40,
            },
            8,
        )
        .unwrap();

    let candidates = store.list_late_verdict_recovery_candidates(9, 4).unwrap();
    assert_eq!(candidates.len(), 1);
    assert!(store
        .claim_late_verdict_recovery("late-recovery-a1", 9)
        .unwrap());
    assert!(store
        .list_late_verdict_recovery_candidates(9, 4)
        .unwrap()
        .is_empty());
    assert!(store
        .finish_late_verdict_recovery("late-recovery-a1", "recovered", 10)
        .unwrap());
    assert_eq!(
        store
            .get_llm_attempt("late-recovery-a1")
            .unwrap()
            .unwrap()
            .late_recovery_status
            .as_deref(),
        Some("recovered")
    );
    assert!(!store
        .claim_late_verdict_recovery("late-recovery-a1", 11)
        .unwrap());
}

/// Creates a dead member with an unknown outcome on a consult that has just failed,
/// which is the kind of attempt late-verdict recovery lists as a candidate.
fn late_verdict_candidate(store: &AlfonsoCoreStore, consult_id: &str, attempt_id: &str) {
    create(store, consult_id, 1);
    let fanout = to_fanout(store, consult_id, 2);
    store
        .prepare_llm_attempt(
            &attempt(
                attempt_id,
                consult_id,
                ConsultPhase::Fanout,
                0,
                "slot0:model",
                1,
                fanout.round,
            ),
            3,
        )
        .unwrap();
    send(store, attempt_id, 4);
    store
        .begin_canceling(&store.get_llm_attempt(attempt_id).unwrap().unwrap(), 5)
        .unwrap();
    store.mark_cancel_attempted(attempt_id, 6, 6, 6).unwrap();
    store
        .settle_canceling(attempt_id, ProbeDisposition::Active, 7)
        .unwrap();
    let terminal = store.get_consult(consult_id).unwrap().unwrap();
    store
        .terminalize_consult_with_intents(
            consult_id,
            ConsultPhase::Fanout,
            terminal.phase_epoch,
            ConsultPhase::Failed,
            "deadline",
            &TerminalNotifyIntent {
                effect_id: format!("notify-{consult_id}"),
                target_session: Some("parent".into()),
                owner_provider: "p".into(),
                intent_epoch: 1,
                transport: None,
                payload_json: "{}".into(),
                next_reconcile_at: 8,
                reconcile_deadline: 40,
            },
            8,
        )
        .unwrap();
}

#[test]
fn late_verdict_readers_select_ordered_due_work_and_future_leases_among_dead_history() {
    let db = TestDb::new("late-verdict-index-readers");
    let store = db.open();
    let cutoff = 8;
    let now = cutoff + AlfonsoCoreStore::LATE_VERDICT_RECOVERY_WINDOW_MS;
    late_verdict_candidate(&store, "old", "outside-window");
    late_verdict_candidate(&store, "boundary", "expired-lease");
    late_verdict_candidate(&store, "recent", "future-lease");
    store.with_conn(|conn| {
        conn.execute("UPDATE consult SET updated_at=?1 WHERE consult_id='old'", [cutoff - 1])?;
        conn.execute("UPDATE consult SET updated_at=?1 WHERE consult_id='recent'", [now])?;
        conn.execute("UPDATE llm_attempt SET late_recovery_status='probing', late_recovery_retry_at=?1 WHERE attempt_id='expired-lease'", [now])?;
        conn.execute("UPDATE llm_attempt SET late_recovery_status='probing', late_recovery_retry_at=?1 WHERE attempt_id='future-lease'", [now + 10])?;
        conn.execute("UPDATE llm_attempt SET late_recovery_status='probing', late_recovery_retry_at=?1 WHERE attempt_id='outside-window'", [now + 1])?;
        conn.execute_batch("WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<200)
            INSERT INTO llm_attempt(attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,
                phase_epoch,payload_digest,session_id,send_id,state,next_action_at,error_json,created_at)
            SELECT 'history-'||n,'old','verdict','fanout',0,'slot'||n||':member',1,0,
                'digest','session','history-send-'||n,'dead',0,'other_failure',1 FROM seq;")
    }).unwrap();

    let page = |at, limit| {
        store
            .list_late_verdict_recovery_candidates(at, limit)
            .unwrap()
            .into_iter()
            .map(|attempt| attempt.attempt_id)
            .collect::<Vec<_>>()
    };
    assert_eq!(page(now, 4), ["expired-lease"]);
    assert_eq!(store.consult_next_action_at(now).unwrap(), Some(now + 10));

    store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO llm_attempt(
        attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
        payload_digest,session_id,send_id,state,next_action_at,error_json,created_at)
        VALUES ('new-due','recent','verdict','fanout',0,'slot1:member',1,0,
                'digest','session','new-due-send','dead',0,'member_outcome_unknown',2);",
            )
        })
        .unwrap();
    assert_eq!(page(now, 1), ["new-due"]);
    assert_eq!(page(now, 4), ["new-due", "expired-lease"]);
    assert_eq!(
        page(now + 1, 4),
        ["new-due"],
        "the boundary consult ages out after one millisecond"
    );
    assert_eq!(page(now + 10, 4), ["new-due", "future-lease"]);
    assert_eq!(store.consult_next_action_at(now + 10).unwrap(), None);
}

#[test]
fn late_verdict_probe_can_only_be_reclaimed_after_its_lease_expires() {
    let db = TestDb::new("late-verdict-probe-lease");
    let store = db.open();
    let attempt_id = "late-lease-a1";
    late_verdict_candidate(&store, "ct-late-lease", attempt_id);
    let now = 100;
    let expiry = now + 120_000;
    assert!(store.claim_late_verdict_recovery(attempt_id, now).unwrap());

    assert_eq!(store.consult_next_action_at(now).unwrap(), Some(expiry));
    assert!(store
        .list_late_verdict_recovery_candidates(expiry - 1, 4)
        .unwrap()
        .is_empty());
    assert!(!store
        .claim_late_verdict_recovery(attempt_id, expiry - 1)
        .unwrap());

    assert_eq!(
        store
            .list_late_verdict_recovery_candidates(expiry, 4)
            .unwrap()[0]
            .attempt_id,
        attempt_id
    );
    assert!(store
        .claim_late_verdict_recovery(attempt_id, expiry)
        .unwrap());
    assert!(!store
        .claim_late_verdict_recovery(attempt_id, expiry)
        .unwrap());
    assert_eq!(
        store.consult_next_action_at(expiry).unwrap(),
        Some(expiry + 120_000)
    );
}

#[test]
fn released_late_verdict_probe_waits_then_retries_until_the_cap() {
    let db = TestDb::new("late-verdict-released");
    let store = db.open();
    late_verdict_candidate(&store, "ct-late-released", "late-released-a1");
    let status = |store: &AlfonsoCoreStore| {
        store
            .get_llm_attempt("late-released-a1")
            .unwrap()
            .unwrap()
            .late_recovery_status
    };
    let listed = |store: &AlfonsoCoreStore, now: i64| {
        store
            .list_late_verdict_recovery_candidates(now, 4)
            .unwrap()
            .len()
    };
    // Release at time 100 with a 10ms step: the n-th release waits 10*n.
    let mut now = 100;
    for retries in 1..3 {
        assert!(store
            .claim_late_verdict_recovery("late-released-a1", now)
            .unwrap());
        assert_eq!(
            store
                .release_late_verdict_probe(
                    "late-released-a1",
                    3,
                    "verdict_never_finished",
                    10,
                    now
                )
                .unwrap(),
            Some(retries)
        );
        // Released below the cap: unclaimed, hidden until its retry time, then listed.
        assert_eq!(status(&store), None);
        assert_eq!(listed(&store, now + 10 * retries - 1), 0);
        now += 10 * retries;
        assert_eq!(listed(&store, now), 1);
    }
    assert!(store
        .claim_late_verdict_recovery("late-released-a1", now)
        .unwrap());
    assert_eq!(
        store
            .release_late_verdict_probe("late-released-a1", 3, "verdict_never_finished", 10, now)
            .unwrap(),
        Some(3)
    );
    assert_eq!(status(&store).as_deref(), Some("verdict_never_finished"));
    assert_eq!(listed(&store, now + 1_000), 0);
    // Only a claimed probe can be released, and only to a known retry outcome.
    assert_eq!(
        store
            .release_late_verdict_probe("late-released-a1", 3, "verdict_unreadable", 10, now)
            .unwrap(),
        None
    );
    assert!(store
        .release_late_verdict_probe("late-released-a1", 3, "recovered", 10, now)
        .is_err());
}
#[test]
fn late_verdict_recovery_can_record_a_missing_consult() {
    let db = TestDb::new("late-verdict-consult-missing");
    let store = db.open();
    late_verdict_candidate(&store, "ct-late-missing", "late-missing-a1");
    assert!(store
        .claim_late_verdict_recovery("late-missing-a1", 9)
        .unwrap());
    assert!(store
        .finish_late_verdict_recovery("late-missing-a1", "consult_missing", 10)
        .unwrap());
    assert_eq!(
        store
            .get_llm_attempt("late-missing-a1")
            .unwrap()
            .unwrap()
            .late_recovery_status
            .as_deref(),
        Some("consult_missing")
    );
}

#[test]
fn late_verdict_recovery_can_record_a_permanently_unreadable_result() {
    let db = TestDb::new("late-verdict-permanent");
    let store = db.open();
    late_verdict_candidate(&store, "ct-late-permanent", "late-permanent-a1");
    assert!(store
        .claim_late_verdict_recovery("late-permanent-a1", 9)
        .unwrap());
    assert!(store
        .finish_late_verdict_recovery("late-permanent-a1", "verdict_unreadable_permanent", 10)
        .unwrap());
    assert_eq!(
        store
            .get_llm_attempt("late-permanent-a1")
            .unwrap()
            .unwrap()
            .late_recovery_status
            .as_deref(),
        Some("verdict_unreadable_permanent")
    );
}
