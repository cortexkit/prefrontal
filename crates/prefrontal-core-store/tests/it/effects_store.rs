//! effects-domain store test-vectors: the provider registry + the effect-intent
//! log. This is the module-side half of the manager-cutover effect contract (the
//! plugin-side run-at-most-once dedup is tested in the Alfonso TS host-bridge). The
//! concurrency-critical properties pinned here include the settle compare-and-set
//! (a superseded-epoch outcome loses, never overwrites a
//! terminal), reconnect resweep selection, and prune never dropping an unsettled row.

use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::types::{AskRecipientKind, RecordAskInput};
use prefrontal_core::effects::store::{EffectStore, RecordOutcome, SettleOutcome};
use prefrontal_core::effects::types::{EffectStatus, IntentOutcome, RecordIntentInput};
use prefrontal_core::manager::store::{ManagerTaskStore, TaskStateUpdate};
use prefrontal_core::manager::RecordTaskInput;
use prefrontal_core_store::ScratchDir;
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};

fn fresh_store() -> (ScratchDir, AlfonsoCoreStore) {
    let dir = ScratchDir::new("eff");
    let db = dir.join("eff.db");
    let desc = dev_descriptor("prefrontal-core-eff-test", db.to_string_lossy().to_string());
    let store =
        prefrontal_core_store::open_migrated_for_tests(&desc).expect("open prefrontal-core store");
    (dir, store)
}

fn intent(effect_id: &str, owner: &str, epoch: i64) -> RecordIntentInput {
    RecordIntentInput {
        effect_id: effect_id.to_string(),
        task_id: Some("bg_1".to_string()),
        effect_type: "prompt_session".to_string(),
        target_session: Some("ses_target".to_string()),
        owner_provider: owner.to_string(),
        intent_epoch: epoch,
        transport: Some("in_process".to_string()),
        payload_json: "{}".to_string(),
        reconcile_deadline: None,
    }
}

// ── effect-intent log ───────────────────────────────────────────────────

#[test]
fn record_intent_starts_sent_pending_and_roundtrips() {
    let (_d, store) = fresh_store();
    let RecordOutcome::Armed(rec) = store.record_intent(&intent("e1", "p1", 7), 1_000).unwrap()
    else {
        panic!("a fresh intent must Arm");
    };
    assert_eq!(rec.status, EffectStatus::SentPending);
    assert_eq!(rec.intent_epoch, 7);
    assert_eq!(rec.reconcile_attempts, 0);
    assert!(rec.settled_at.is_none());
    assert!(
        rec.next_reconcile_at.is_some(),
        "born reconciler-due so a crash-before-settle recovers"
    );
    let got = store.get_intent("e1").unwrap().unwrap();
    assert_eq!(got, rec);
}

#[test]
fn record_intent_is_at_most_once_armed_settled_inflight() {
    // The at-most-once gate: re-recording the SAME effect_id returns the
    // right disposition so the caller runs host I/O exactly once.
    let (_d, store) = fresh_store();
    // Fresh → Armed (execute).
    assert!(matches!(
        store.record_intent(&intent("e1", "p1", 7), 1_000).unwrap(),
        RecordOutcome::Armed(_)
    ));
    // Still sent_pending (in flight) → InFlight (single-flight, do not re-run).
    assert!(matches!(
        store.record_intent(&intent("e1", "p1", 7), 1_100).unwrap(),
        RecordOutcome::InFlight(_)
    ));
    // After it settles Completed → AlreadySettled (serve stored, do not re-run).
    store
        .settle_intent(
            "e1",
            7,
            &IntentOutcome::Completed {
                result_json: "{\"ok\":1}".into(),
            },
            1_200,
        )
        .unwrap();
    let again = store.record_intent(&intent("e1", "p1", 9), 1_300).unwrap();
    let RecordOutcome::AlreadySettled(row) = again else {
        panic!("a completed effect must report AlreadySettled")
    };
    assert_eq!(row.status, EffectStatus::Completed);
    assert_eq!(
        row.result_json.as_deref(),
        Some("{\"ok\":1}"),
        "stored result preserved, not re-armed"
    );
    // A RETIRED (superseded) row → re-Armed (a clean re-dispatch, e.g. NotSent rollback).
    // supersede only retires a sent_pending row, so arm a fresh effect, supersede it, re-arm.
    assert!(matches!(
        store.record_intent(&intent("e2", "p1", 4), 1_400).unwrap(),
        RecordOutcome::Armed(_)
    ));
    store.supersede_intent("e2", 1_450).unwrap();
    assert_eq!(
        store.get_intent("e2").unwrap().unwrap().status,
        EffectStatus::Superseded
    );
    let rearmed = store.record_intent(&intent("e2", "p1", 11), 1_500).unwrap();
    let RecordOutcome::Armed(row) = rearmed else {
        panic!("a superseded row must re-Arm")
    };
    assert_eq!(row.status, EffectStatus::SentPending);
    assert_eq!(row.intent_epoch, 11, "re-armed at the new epoch");
}

#[test]
fn settle_completed_applies_then_a_redundant_settle_is_lost() {
    let (_d, store) = fresh_store();
    store.record_intent(&intent("e1", "p1", 7), 1_000).unwrap();
    let outcome = IntentOutcome::Completed {
        result_json: "{\"sessionId\":\"ses_x\"}".to_string(),
    };
    assert_eq!(
        store.settle_intent("e1", 7, &outcome, 2_000).unwrap(),
        SettleOutcome::Applied
    );
    let got = store.get_intent("e1").unwrap().unwrap();
    assert_eq!(got.status, EffectStatus::Completed);
    assert_eq!(
        got.result_json.as_deref(),
        Some("{\"sessionId\":\"ses_x\"}")
    );
    assert_eq!(got.settled_at, Some(2_000));
    // A second settle (e.g. a duplicate reply) is LOST; never re-settles.
    let lost = store
        .settle_intent(
            "e1",
            7,
            &IntentOutcome::Terminal {
                error_code: Some("x".into()),
                error_json: None,
            },
            3_000,
        )
        .unwrap();
    assert_eq!(lost, SettleOutcome::Lost);
    assert_eq!(
        store.get_intent("e1").unwrap().unwrap().status,
        EffectStatus::Completed
    );
}

#[test]
fn dispatch_error_annotation_changes_only_diagnostics_and_survives_unknown_settle() {
    let (_d, store) = fresh_store();
    store.record_intent(&intent("e1", "p1", 3), 1_000).unwrap();
    let mut expected = store.get_intent("e1").unwrap().unwrap();
    let diagnostic = r#"{"error":"host handler failed"}"#;
    assert!(store.record_dispatch_error("e1", 3, diagnostic).unwrap());
    expected.error_json = Some(diagnostic.into());
    assert_eq!(store.get_intent("e1").unwrap().unwrap(), expected);

    store
        .settle_intent("e1", 3, &IntentOutcome::OutcomeUnknown, 2_000)
        .unwrap();
    let unknown = store.get_intent("e1").unwrap().unwrap();
    assert_eq!(unknown.error_json.as_deref(), Some(diagnostic));
    assert_eq!(unknown.next_reconcile_at, Some(2_000));
    assert_eq!(unknown.settled_at, None);

    let later = r#"{"error":"later probe failed"}"#;
    assert!(store.record_dispatch_error("e1", 3, later).unwrap());
    let mut expected = unknown;
    expected.error_json = Some(later.into());
    assert_eq!(store.get_intent("e1").unwrap().unwrap(), expected);
}

#[test]
fn dispatch_error_annotation_rejects_stale_epochs_and_terminal_receipts() {
    let (_d, store) = fresh_store();
    store.record_intent(&intent("e1", "p1", 3), 1_000).unwrap();
    let before = store.get_intent("e1").unwrap().unwrap();
    assert!(!store.record_dispatch_error("e1", 2, "{}").unwrap());
    assert_eq!(store.get_intent("e1").unwrap().unwrap(), before);

    store
        .record_dispatch_error("e1", 3, r#"{"error":"retryable"}"#)
        .unwrap();
    store
        .settle_intent(
            "e1",
            3,
            &IntentOutcome::Completed {
                result_json: "{}".into(),
            },
            2_000,
        )
        .unwrap();
    let completed = store.get_intent("e1").unwrap().unwrap();
    assert_eq!(completed.error_json, None);
    assert!(!store.record_dispatch_error("e1", 3, "{}").unwrap());
    assert_eq!(store.get_intent("e1").unwrap().unwrap(), completed);
    assert!(!store.record_dispatch_error("absent", 3, "{}").unwrap());
}

#[test]
fn settling_outcome_unknown_schedules_an_immediate_reconcile_and_leaves_it_unsettled() {
    // An outcome_unknown settle must NOT mark the intent terminal (settled_at NULL)
    // and MUST schedule it due now, or the bounded-reconcile loop would never pick
    // it up and the intent would strand.
    let (_d, store) = fresh_store();
    store.record_intent(&intent("e1", "p1", 3), 1_000).unwrap();
    assert_eq!(
        store
            .settle_intent("e1", 3, &IntentOutcome::OutcomeUnknown, 2_000)
            .unwrap(),
        SettleOutcome::Applied
    );
    let got = store.get_intent("e1").unwrap().unwrap();
    assert_eq!(got.status, EffectStatus::OutcomeUnknown);
    assert_eq!(got.settled_at, None, "outcome_unknown is not terminal");
    assert_eq!(got.next_reconcile_at, Some(2_000), "scheduled due now");
    // It is immediately visible to the reconcile loop.
    let due = store.list_intents_due_for_reconcile(2_000, 10).unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].effect_id, "e1");
}

#[test]
fn resolve_reconciled_moves_outcome_unknown_to_terminal_and_a_second_resolve_is_lost() {
    let (_d, store) = fresh_store();
    store.record_intent(&intent("e1", "p1", 1), 1_000).unwrap();
    // sent_pending -> outcome_unknown (the parked state the reconcile loop owns).
    store
        .settle_intent("e1", 1, &IntentOutcome::OutcomeUnknown, 2_000)
        .unwrap();
    // resolve_reconciled (NOT settle_intent, which only fires from sent_pending) moves it.
    let res = store
        .resolve_reconciled_intent(
            "e1",
            &IntentOutcome::Completed {
                result_json: "{\"ok\":1}".into(),
            },
            3_000,
        )
        .unwrap();
    assert_eq!(res, SettleOutcome::Applied);
    let got = store.get_intent("e1").unwrap().unwrap();
    assert_eq!(got.status, EffectStatus::Completed);
    assert_eq!(got.settled_at, Some(3_000));
    assert_eq!(got.next_reconcile_at, None);
    // A second resolve loses (already terminal: no double-resolve across passes).
    let lost = store
        .resolve_reconciled_intent(
            "e1",
            &IntentOutcome::Terminal {
                error_code: Some("x".into()),
                error_json: None,
            },
            4_000,
        )
        .unwrap();
    assert_eq!(lost, SettleOutcome::Lost);
    assert_eq!(
        store.get_intent("e1").unwrap().unwrap().status,
        EffectStatus::Completed
    );
}

#[test]
fn resolve_reconciled_does_not_touch_a_sent_pending_intent() {
    let (_d, store) = fresh_store();
    store.record_intent(&intent("e1", "p1", 1), 1_000).unwrap();
    // Still sent_pending → resolve_reconciled (CAS on outcome_unknown) must miss.
    let res = store
        .resolve_reconciled_intent(
            "e1",
            &IntentOutcome::Completed {
                result_json: "{}".into(),
            },
            3_000,
        )
        .unwrap();
    assert_eq!(res, SettleOutcome::Lost);
    assert_eq!(
        store.get_intent("e1").unwrap().unwrap().status,
        EffectStatus::SentPending
    );
}

#[test]
fn terminalize_reconciled_records_the_giveup_reason_from_outcome_unknown() {
    let (_d, store) = fresh_store();
    store.record_intent(&intent("e1", "p1", 1), 1_000).unwrap();
    store
        .settle_intent("e1", 1, &IntentOutcome::OutcomeUnknown, 2_000)
        .unwrap();
    let res = store
        .terminalize_reconciled_intent("e1", "create_indeterminate", 3_000)
        .unwrap();
    assert_eq!(res, SettleOutcome::Applied);
    let got = store.get_intent("e1").unwrap().unwrap();
    assert_eq!(got.status, EffectStatus::Terminal);
    assert_eq!(got.terminal_reason.as_deref(), Some("create_indeterminate"));
    assert_eq!(got.next_reconcile_at, None);
}

#[test]
fn settle_with_a_superseded_epoch_loses_and_never_overwrites() {
    let (_d, store) = fresh_store();
    // Intent dispatched at epoch 7.
    store.record_intent(&intent("e1", "p1", 7), 1_000).unwrap();
    // A late outcome arrives stamped for epoch 6 (a superseded connection) → LOST.
    let lost = store
        .settle_intent(
            "e1",
            6,
            &IntentOutcome::Completed {
                result_json: "{}".into(),
            },
            2_000,
        )
        .unwrap();
    assert_eq!(lost, SettleOutcome::Lost);
    // The intent is untouched, still sent_pending → the reconnect sweep handles it.
    assert_eq!(
        store.get_intent("e1").unwrap().unwrap().status,
        EffectStatus::SentPending
    );
}

#[test]
fn resweep_lists_only_sent_pending_intents_below_the_current_epoch_for_that_provider() {
    let (_d, store) = fresh_store();
    store
        .record_intent(&intent("below", "p1", 5), 1_000)
        .unwrap();
    store.record_intent(&intent("at", "p1", 8), 1_000).unwrap();
    store
        .record_intent(&intent("other-provider", "p2", 5), 1_000)
        .unwrap();
    // A settled one below the epoch must NOT be re-swept.
    store
        .record_intent(&intent("settled-below", "p1", 4), 1_000)
        .unwrap();
    store
        .settle_intent(
            "settled-below",
            4,
            &IntentOutcome::Completed {
                result_json: "{}".into(),
            },
            1_500,
        )
        .unwrap();

    // Provider p1 reconnected; current epoch is now 8. Sweep intents dispatched over
    // a superseded connection (intent_epoch < 8).
    let sweep = store.list_intents_to_resweep("p1", 8).unwrap();
    let ids: Vec<&str> = sweep.iter().map(|i| i.effect_id.as_str()).collect();
    assert_eq!(
        ids,
        vec!["below"],
        "only the unsettled below-epoch p1 intent"
    );
}

#[test]
fn supersede_only_affects_a_sent_pending_intent() {
    let (_d, store) = fresh_store();
    store.record_intent(&intent("e1", "p1", 7), 1_000).unwrap();
    store.supersede_intent("e1", 2_000).unwrap();
    assert_eq!(
        store.get_intent("e1").unwrap().unwrap().status,
        EffectStatus::Superseded
    );
    // Superseding again (or a completed one) is a no-op, never reverts.
    store.record_intent(&intent("e2", "p1", 7), 1_000).unwrap();
    store
        .settle_intent(
            "e2",
            7,
            &IntentOutcome::Completed {
                result_json: "{}".into(),
            },
            1_500,
        )
        .unwrap();
    store.supersede_intent("e2", 2_000).unwrap();
    assert_eq!(
        store.get_intent("e2").unwrap().unwrap().status,
        EffectStatus::Completed
    );
}

#[test]
fn reconcile_scheduling_lists_due_intents_and_bump_advances_the_next_attempt() {
    let (_d, store) = fresh_store();
    let mut due = intent("e1", "p1", 7);
    due.reconcile_deadline = Some(10_000);
    store.record_intent(&due, 1_000).unwrap();
    // Not scheduled yet (next_reconcile_at NULL) → not due.
    assert!(store
        .list_intents_due_for_reconcile(5_000, 10)
        .unwrap()
        .is_empty());
    store.bump_reconcile("e1", 4_000).unwrap();
    // Now scheduled at 4_000 → due at now>=4_000.
    let due_now = store.list_intents_due_for_reconcile(5_000, 10).unwrap();
    assert_eq!(due_now.len(), 1);
    assert_eq!(due_now[0].reconcile_attempts, 1);
}

fn pi_intent(effect_id: &str, owner: &str) -> RecordIntentInput {
    RecordIntentInput {
        task_id: None,
        target_session: Some("pi-head-session".to_string()),
        transport: Some("pi_plugin".to_string()),
        ..intent(effect_id, owner, 0)
    }
}

#[test]
fn rehoming_never_moves_a_pi_routed_intent_to_a_host_owner() {
    let (_d, store) = fresh_store();
    store
        .record_intent(&pi_intent("pi-owned", "pi-plugin:pi-head-session"), 1_000)
        .unwrap();
    store
        .record_intent(&pi_intent("pi-misowned", "dead-host"), 1_000)
        .unwrap();
    store
        .record_intent(&intent("host-owned", "dead-host", 1), 1_000)
        .unwrap();

    assert!(
        !store
            .rehome_intent_owner("pi-owned", "pi-plugin:pi-head-session", "live-host", 2_000)
            .unwrap(),
        "a Pi-owned intent must not move to an OpenCode host"
    );
    assert_eq!(
        store
            .rehome_intent_owners("dead-host", "live-host", 2_000)
            .unwrap(),
        1,
        "the bulk re-home moves the host intent and leaves the Pi-transport one"
    );
    let owner = |id: &str| store.get_intent(id).unwrap().unwrap().owner_provider;
    assert_eq!(owner("pi-owned"), "pi-plugin:pi-head-session");
    assert_eq!(owner("pi-misowned"), "dead-host");
    assert_eq!(owner("host-owned"), "live-host");

    // Handing a mis-owned Pi-transport row back to its Pi session owner is allowed.
    assert!(store
        .rehome_intent_owner(
            "pi-misowned",
            "dead-host",
            "pi-plugin:pi-head-session",
            3_000
        )
        .unwrap());
    assert_eq!(owner("pi-misowned"), "pi-plugin:pi-head-session");
}

#[test]
fn prune_drops_settled_intents_but_never_a_sent_pending_or_outcome_unknown_one() {
    let (_d, store) = fresh_store();
    store
        .record_intent(&intent("done", "p1", 7), 1_000)
        .unwrap();
    store
        .settle_intent(
            "done",
            7,
            &IntentOutcome::Completed {
                result_json: "{}".into(),
            },
            1_500,
        )
        .unwrap();
    store
        .record_intent(&intent("unknown", "p1", 7), 1_000)
        .unwrap();
    store
        .settle_intent("unknown", 7, &IntentOutcome::OutcomeUnknown, 1_500)
        .unwrap();
    store
        .record_intent(&intent("pending", "p1", 7), 1_000)
        .unwrap();

    let pruned = store.prune_settled_intents(2_000).unwrap();
    assert_eq!(pruned, 1, "only the completed one is prunable");
    assert!(store.get_intent("done").unwrap().is_none());
    // outcome_unknown still needs reconcile → kept.
    assert_eq!(
        store.get_intent("unknown").unwrap().unwrap().status,
        EffectStatus::OutcomeUnknown
    );
    // sent_pending still in flight → kept.
    assert_eq!(
        store.get_intent("pending").unwrap().unwrap().status,
        EffectStatus::SentPending
    );
}

#[test]
fn prune_keeps_undelivered_wakes_and_refused_stops_but_deletes_other_old_settled_intents() {
    let (dir, store) = fresh_store();
    let conn = rusqlite::Connection::open(dir.join("eff.db")).unwrap();
    conn.execute_batch(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1000)
         INSERT INTO effect_intent (effect_id, effect_type, status, settled_at, owner_provider, intent_epoch, payload_json, created_at)
         SELECT 'missed-' || i, CASE i % 3 WHEN 0 THEN 'prompt_session' WHEN 1 THEN 'notify_parent' ELSE 'renudge_parent' END,
                'terminal', 1500, 'p1', 1, '{}', 1000 FROM n;
         INSERT INTO effect_intent (effect_id, effect_type, status, settled_at, owner_provider, intent_epoch, payload_json, created_at)
         VALUES ('refused-stop', 'kill_worker_scope', 'terminal', 1500, 'p1', 1, '{}', 1000),
                ('delivered', 'prompt_session', 'completed', 1500, 'p1', 1, '{}', 1000),
                ('aborted', 'abort_session', 'terminal', 1500, 'p1', 1, '{}', 1000),
                ('not-sent', 'notify_parent', 'not_sent', 1500, 'p1', 1, '{}', 1000),
                ('superseded', 'renudge_parent', 'superseded', 1500, 'p1', 1, '{}', 1000),
                ('at-cutoff', 'prompt_session', 'completed', 2000, 'p1', 1, '{}', 1000);",
    )
    .unwrap();

    assert_eq!(store.prune_settled_intents(2_000).unwrap(), 4);
    let pruned_ids: Vec<String> = conn
        .prepare("SELECT effect_id FROM effect_intent_tombstone ORDER BY effect_id")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        pruned_ids,
        ["aborted", "delivered", "not-sent", "superseded"]
    );
    assert_eq!(store.count_intents().unwrap(), 1002);
    assert!(store.get_intent("refused-stop").unwrap().is_some());
    assert!(store.get_intent("at-cutoff").unwrap().is_some());
}

#[test]
fn terminal_intents_without_settled_at_are_stamped_by_the_sweep() {
    let (dir, store) = fresh_store();
    store
        .record_intent(&intent("abort-zombie", "p1", 1), 1_000)
        .unwrap();
    store
        .record_intent(&intent("abort-healthy", "p1", 1), 1_000)
        .unwrap();
    // A healthy terminal row: the settle path stamps settled_at.
    assert!(matches!(
        store.settle_intent(
            "abort-healthy",
            1,
            &IntentOutcome::Terminal {
                error_code: Some("target_session_missing".to_string()),
                error_json: None,
            },
            2_000
        ),
        Ok(SettleOutcome::Applied)
    ));
    // Reproduce the contradiction older rows can carry: terminal status with NULL
    // settled_at, still carrying a due reconcile time.
    let conn = rusqlite::Connection::open(dir.join("eff.db")).unwrap();
    conn.execute(
        "UPDATE effect_intent SET status='terminal', settled_at=NULL, next_reconcile_at=1500
         WHERE effect_id='abort-zombie'",
        [],
    )
    .unwrap();
    drop(conn);

    // One sweep pass closes the contradiction and reports exactly the affected id.
    let stamped = store.settle_orphaned_terminal_intents(5_000).unwrap();
    assert_eq!(stamped, vec!["abort-zombie".to_string()]);
    let zombie = store.get_intent("abort-zombie").unwrap().unwrap();
    assert_eq!(zombie.status, EffectStatus::Terminal);
    assert_eq!(zombie.settled_at, Some(5_000));
    assert_eq!(zombie.next_reconcile_at, None);
    // The healthy terminal row keeps its original settle time.
    let healthy = store.get_intent("abort-healthy").unwrap().unwrap();
    assert_eq!(healthy.settled_at, Some(2_000));
    // Idempotent: nothing left to stamp.
    assert!(store
        .settle_orphaned_terminal_intents(6_000)
        .unwrap()
        .is_empty());
}

#[test]
fn completed_status_is_stamped_in_the_same_store_transaction() {
    let (dir, store) = fresh_store();
    store
        .record_intent(&intent("completed-without-stamp", "p1", 1), 1_000)
        .unwrap();

    let conn = rusqlite::Connection::open(dir.join("eff.db")).unwrap();
    conn.execute(
        "UPDATE effect_intent SET status='completed', settled_at=NULL
         WHERE effect_id='completed-without-stamp'",
        [],
    )
    .unwrap();
    drop(conn);

    let completed = store
        .get_intent("completed-without-stamp")
        .unwrap()
        .unwrap();
    assert_eq!(completed.status, EffectStatus::Completed);
    assert!(
        completed.settled_at.is_some(),
        "the completed row must never become visible without its settlement stamp"
    );
}

#[test]
fn superseded_ask_wake_retains_its_cause_in_the_pruned_tombstone() {
    let (dir, store) = fresh_store();
    let mut wake = intent("ask-wake-not-sent", "p1", 1);
    wake.effect_type = "renudge_parent".into();
    store.record_intent(&wake, 1_000).unwrap();
    assert!(store
        .supersede_intent_with_reason(&wake.effect_id, "effect_not_sent", 1_000)
        .unwrap());
    assert_eq!(
        store
            .get_intent(&wake.effect_id)
            .unwrap()
            .unwrap()
            .terminal_reason
            .as_deref(),
        Some("effect_not_sent")
    );
    assert!(
        !store
            .supersede_intent_with_reason(&wake.effect_id, "late_reason", 1_001)
            .unwrap(),
        "a late retire cannot rewrite the cause"
    );
    assert_eq!(store.prune_settled_intents(2_000).unwrap(), 1);
    let conn = rusqlite::Connection::open(dir.join("eff.db")).unwrap();
    let row: (String, String, i64) = conn.query_row(
        "SELECT status, terminal_reason, settled_at FROM effect_intent_tombstone WHERE effect_id=?1",
        [&wake.effect_id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).unwrap();
    assert_eq!(row, ("superseded".into(), "effect_not_sent".into(), 1_000));
}

/// Pruning a settled row leaves a tombstone so readers can say "no longer retained"; the
/// tombstone itself is dropped after its own retention so the table stays bounded.
#[test]
fn pruned_settled_row_leaves_a_bounded_tombstone() {
    let (dir, store) = fresh_store();
    let mut delivered = intent("prompt-delivered", "p1", 1);
    delivered.task_id = Some("bg_tomb".to_string());
    store.record_intent(&delivered, 1_000).unwrap();
    store
        .settle_intent(
            "prompt-delivered",
            1,
            &IntentOutcome::Completed {
                result_json: "{}".into(),
            },
            2_000,
        )
        .unwrap();
    store
        .record_intent(&intent("prompt-open", "p1", 1), 1_000)
        .unwrap();

    assert_eq!(store.prune_settled_intents(3_000).unwrap(), 1);
    let conn = rusqlite::Connection::open(dir.join("eff.db")).unwrap();
    let tombstones =
        |conn: &rusqlite::Connection| -> Vec<(String, Option<String>, String, String, i64)> {
            conn.prepare(
            "SELECT effect_id, task_id, effect_type, status, settled_at FROM effect_intent_tombstone",
        )
        .unwrap()
        .query_map([], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
        };
    assert_eq!(
        tombstones(&conn),
        vec![(
            "prompt-delivered".to_string(),
            Some("bg_tomb".to_string()),
            "prompt_session".to_string(),
            "completed".to_string(),
            2_000
        )],
        "only the settled, pruned row leaves a tombstone"
    );

    store
        .prune_settled_intents(
            2_000 + prefrontal_core_store::EFFECT_INTENT_TOMBSTONE_RETENTION_MS + 1,
        )
        .unwrap();
    assert!(
        tombstones(&conn).is_empty(),
        "tombstones older than their retention are dropped"
    );
}

#[test]
fn exhausted_not_sent_residue_terminalizes_honestly() {
    let (dir, store) = fresh_store();
    for effect_id in ["not-sent-exhausted", "not-sent-retryable"] {
        store
            .record_intent(&intent(effect_id, "p1", 1), 1_000)
            .unwrap();
    }

    let conn = rusqlite::Connection::open(dir.join("eff.db")).unwrap();
    conn.execute(
        "UPDATE effect_intent
         SET status='not_sent', settled_at=NULL, reconcile_attempts=8,
             next_reconcile_at=2_000
         WHERE effect_id='not-sent-exhausted'",
        [],
    )
    .unwrap();
    conn.execute(
        "UPDATE effect_intent
         SET status='not_sent', settled_at=NULL, reconcile_attempts=7,
             next_reconcile_at=2_000
         WHERE effect_id='not-sent-retryable'",
        [],
    )
    .unwrap();
    drop(conn);

    assert_eq!(
        store
            .terminalize_exhausted_not_sent_intents(8, 5_000)
            .unwrap(),
        vec!["not-sent-exhausted".to_string()]
    );
    let exhausted = store.get_intent("not-sent-exhausted").unwrap().unwrap();
    assert_eq!(exhausted.status, EffectStatus::Terminal);
    // The fixture intent is a prompt_session wake, so its give-up reason names the
    // consequence: it was never delivered.
    assert_eq!(
        exhausted.terminal_reason.as_deref(),
        Some("undelivered_reconcile_exhausted")
    );
    assert_eq!(exhausted.settled_at, Some(5_000));
    assert_eq!(exhausted.next_reconcile_at, None);

    let retryable = store.get_intent("not-sent-retryable").unwrap().unwrap();
    assert_eq!(retryable.status, EffectStatus::NotSent);
    assert_eq!(retryable.settled_at, None);
}

#[test]
fn exhausted_pi_delivery_keeps_its_original_error_beside_the_terminal_reason() {
    let (dir, store) = fresh_store();
    store
        .record_intent(&intent("pi-unknown", "pi-plugin:ses_parent", 0), 1_000)
        .unwrap();
    let conn = rusqlite::Connection::open(dir.join("eff.db")).unwrap();
    conn.execute(
        "UPDATE effect_intent SET status='not_sent', settled_at=NULL, reconcile_attempts=8, \
         next_reconcile_at=2_000, error_code='pi_delivery_outcome_unknown', \
         error_json='{\"terminal_outcome\":\"outcome_unknown\"}' WHERE effect_id='pi-unknown'",
        [],
    )
    .unwrap();
    assert_eq!(
        store
            .terminalize_exhausted_not_sent_intents(8, 5_000)
            .unwrap(),
        vec!["pi-unknown"]
    );
    let exhausted = store.get_intent("pi-unknown").unwrap().unwrap();
    assert_eq!(exhausted.status, EffectStatus::Terminal);
    assert_eq!(
        exhausted.error_code.as_deref(),
        Some("pi_delivery_outcome_unknown")
    );
    assert_eq!(
        exhausted.terminal_reason.as_deref(),
        Some("undelivered_reconcile_exhausted")
    );
    assert_eq!(
        exhausted.error_json.as_deref(),
        Some("{\"terminal_outcome\":\"outcome_unknown\"}")
    );
}

fn notify(effect_id: &str, task: &str, text: &str) -> RecordIntentInput {
    RecordIntentInput {
        effect_id: effect_id.to_string(),
        task_id: Some(task.to_string()),
        effect_type: "notify_parent".to_string(),
        target_session: Some("ses_parent".to_string()),
        owner_provider: "pi-plugin:ses_parent".to_string(),
        intent_epoch: 0,
        transport: Some("live_server".to_string()),
        payload_json: serde_json::json!({"parts":[{"type":"text","text":text}]}).to_string(),
        reconcile_deadline: None,
    }
}

fn exhaust_not_sent(dir: &ScratchDir, effect_id: &str) {
    let conn = rusqlite::Connection::open(dir.join("eff.db")).unwrap();
    conn.execute(
        "UPDATE effect_intent SET status='not_sent', settled_at=NULL, reconcile_attempts=8, \
         next_reconcile_at=4_000 WHERE effect_id=?1",
        [effect_id],
    )
    .unwrap();
}

/// A task revived and crashed the same way twice mints two run-scoped notifications with
/// the same text. When the first lands after the second was minted, the parent has seen
/// the message, so the second giving up is not an undelivered wake.
#[test]
fn exhausted_notify_whose_text_another_attempt_landed_is_retired_not_undelivered() {
    let (dir, store) = fresh_store();
    let crashed = "Background task bg_1 failed (crashed).";
    store
        .record_intent(&notify("notify-bg_1-r1", "bg_1", crashed), 1_000)
        .unwrap();
    store
        .record_intent(&notify("notify-bg_1-r2", "bg_1", crashed), 2_000)
        .unwrap();
    // Same task, different text: its own news, still undelivered when it gives up.
    store
        .record_intent(
            &notify("notify-bg_1-r3", "bg_1", "Background task bg_1 finished."),
            2_000,
        )
        .unwrap();
    // The same text, but the earlier copy landed before this attempt existed: that landing
    // told the parent about an earlier run, not this one.
    store
        .record_intent(&notify("notify-bg_2-r1", "bg_2", crashed), 1_000)
        .unwrap();
    store
        .record_intent(&notify("notify-bg_2-r2", "bg_2", crashed), 2_000)
        .unwrap();
    let landed = IntentOutcome::Completed {
        result_json: "{}".into(),
    };
    assert_eq!(
        store
            .settle_intent("notify-bg_1-r1", 0, &landed, 3_000)
            .unwrap(),
        SettleOutcome::Applied
    );
    assert_eq!(
        store
            .settle_intent("notify-bg_2-r1", 0, &landed, 1_500)
            .unwrap(),
        SettleOutcome::Applied
    );
    for id in ["notify-bg_1-r2", "notify-bg_1-r3", "notify-bg_2-r2"] {
        exhaust_not_sent(&dir, id);
    }

    assert_eq!(
        store
            .terminalize_exhausted_not_sent_intents(8, 5_000)
            .unwrap(),
        vec!["notify-bg_1-r3".to_string(), "notify-bg_2-r2".to_string()],
        "only attempts whose text never reached the parent are terminalized"
    );
    let retired = store.get_intent("notify-bg_1-r2").unwrap().unwrap();
    assert_eq!(retired.status, EffectStatus::Superseded);
    assert_eq!(
        retired.terminal_reason.as_deref(),
        Some("delivered_as:notify-bg_1-r1")
    );
    assert_eq!(retired.settled_at, Some(5_000));
    for id in ["notify-bg_1-r3", "notify-bg_2-r2"] {
        let exhausted = store.get_intent(id).unwrap().unwrap();
        assert_eq!(exhausted.status, EffectStatus::Terminal, "{id}");
        assert_eq!(
            exhausted.terminal_reason.as_deref(),
            Some("undelivered_reconcile_exhausted"),
            "{id}"
        );
    }
}

/// An attempt that gives up while another attempt at the same text is still being
/// delivered is carried by that one. Two attempts giving up together never retire each
/// other: that would drop the delivery with nothing reported.
#[test]
fn exhausted_notify_is_carried_by_an_attempt_still_in_flight_but_never_by_another_giving_up() {
    let (dir, store) = fresh_store();
    let text = "Background task bg_1 failed (crashed).";
    store
        .record_intent(&notify("notify-bg_1-r1", "bg_1", text), 1_000)
        .unwrap();
    store
        .record_intent(&notify("notify-bg_1-r2", "bg_1", text), 2_000)
        .unwrap();
    exhaust_not_sent(&dir, "notify-bg_1-r1");
    assert!(store
        .terminalize_exhausted_not_sent_intents(8, 5_000)
        .unwrap()
        .is_empty());
    let carried = store.get_intent("notify-bg_1-r1").unwrap().unwrap();
    assert_eq!(carried.status, EffectStatus::Superseded);
    assert_eq!(
        carried.terminal_reason.as_deref(),
        Some("carried_by:notify-bg_1-r2")
    );

    store
        .record_intent(&notify("notify-bg_3-r1", "bg_3", text), 1_000)
        .unwrap();
    store
        .record_intent(&notify("notify-bg_3-r2", "bg_3", text), 2_000)
        .unwrap();
    exhaust_not_sent(&dir, "notify-bg_3-r1");
    exhaust_not_sent(&dir, "notify-bg_3-r2");
    assert_eq!(
        store
            .terminalize_exhausted_not_sent_intents(8, 5_000)
            .unwrap(),
        vec!["notify-bg_3-r1".to_string(), "notify-bg_3-r2".to_string()]
    );
}

// The due pass selects its ordinary and quiet-held arms as separate statements
// (one OR served no index and scanned the backlog every pass); the
// quiet arm keeps its meaning: held past its recheck clock is due, held with
// the clock ahead is not, and a policy revision behind the current one is due
// regardless of the clock.
#[test]
fn quiet_held_intents_stay_due_on_their_own_terms_after_the_arm_split() {
    let (_d, store) = fresh_store();
    let revision = store.policy_revision().unwrap();
    store
        .record_intent(&intent("held-late", "p1", 1), 1_000)
        .unwrap();
    store
        .record_intent(&intent("held-early", "p1", 1), 1_000)
        .unwrap();
    store
        .record_intent(&intent("held-stale-policy", "p1", 1), 1_000)
        .unwrap();
    // Recheck clocks: one passed, one ahead, one ahead but pinned to an older revision.
    store
        .hold_room_prompt_for_quiet("held-late", revision, 1_500, 1_000)
        .unwrap();
    store
        .hold_room_prompt_for_quiet("held-early", revision, 9_000, 1_000)
        .unwrap();
    store
        .hold_room_prompt_for_quiet("held-stale-policy", revision - 1, 9_000, 1_000)
        .unwrap();

    let due: Vec<String> = store
        .list_intents_due_for_reconcile(2_000, 10)
        .unwrap()
        .into_iter()
        .map(|intent| intent.effect_id)
        .collect();
    assert!(
        due.contains(&"held-late".to_string()),
        "recheck clock passed: {due:?}"
    );
    assert!(
        due.contains(&"held-stale-policy".to_string()),
        "policy moved: {due:?}"
    );
    assert!(
        !due.contains(&"held-early".to_string()),
        "clock ahead, policy current: {due:?}"
    );
}

// ── ask reminders ───────────────────────────────────────────────────────

/// Answering an ask retires, in the same write, every reminder about it that is still
/// waiting in core and names no other pending ask. Otherwise a reminder created before the
/// head answered would reach the head after its answer.
#[test]
fn answering_an_ask_retires_waiting_reminders_that_name_only_resolved_asks() {
    let (_d, store) = fresh_store();
    let ask = |id: &str| RecordAskInput {
        request_id: Some(id.into()),
        recipient_kind: AskRecipientKind::ParentSession,
        asker_session_id: "ses_child".into(),
        task_id: None,
        parent_session_id: Some("ses_head".into()),
        owner_instance_id: None,
        question: format!("{id}?"),
        context: None,
        why_it_matters: None,
        reversibility: None,
        scope: None,
        material_damage: None,
        refs: None,
        default_decision: None,
        silence_policy: None,
        options: None,
        answer_kind: None,
        urgency: None,
        blocking: Some(true),
        asked_at: Some(1_000),
    };
    for id in ["ask_one", "ask_two", "ask_other"] {
        store.record(&ask(id)).unwrap();
    }
    let reminder = |effect_id: &str, asks: &[&str]| RecordIntentInput {
        effect_id: effect_id.to_string(),
        task_id: None,
        effect_type: "renudge_parent".to_string(),
        target_session: Some("ses_head".to_string()),
        owner_provider: "pi-plugin:ses_head".to_string(),
        intent_epoch: 0,
        transport: Some("live_server".to_string()),
        payload_json: serde_json::json!({
            "parts": [{ "type": "text", "text": "reminder" }],
            "ask_reminder": {
                "asks": asks
                    .iter()
                    .map(|id| serde_json::json!({ "ask_id": id, "question": format!("{id}?") }))
                    .collect::<Vec<_>>(),
            },
        })
        .to_string(),
        reconcile_deadline: None,
    };
    store
        .record_intent(&reminder("renudge-only-one", &["ask_one"]), 1_100)
        .unwrap();
    store
        .record_intent(
            &reminder("renudge-one-and-two", &["ask_one", "ask_two"]),
            1_100,
        )
        .unwrap();
    store
        .record_intent(&reminder("renudge-other", &["ask_other"]), 1_100)
        .unwrap();

    store.persist_answer("ask_one", "yes", 2_000).unwrap();

    let only_one = store.get_intent("renudge-only-one").unwrap().unwrap();
    assert_eq!(only_one.status, EffectStatus::Superseded);
    assert_eq!(
        only_one.terminal_reason.as_deref(),
        Some(prefrontal_core_store::ASK_REMINDER_RESOLVED_REASON)
    );
    assert_eq!(only_one.settled_at, Some(2_000));
    assert_eq!(
        store
            .get_intent("renudge-one-and-two")
            .unwrap()
            .unwrap()
            .status,
        EffectStatus::SentPending,
        "a reminder still naming a pending ask stays; its hand-off narrows it"
    );
    assert_eq!(
        store.get_intent("renudge-other").unwrap().unwrap().status,
        EffectStatus::SentPending,
        "a reminder about another ask is untouched"
    );

    store.persist_answer("ask_two", "no", 3_000).unwrap();
    assert_eq!(
        store
            .get_intent("renudge-one-and-two")
            .unwrap()
            .unwrap()
            .status,
        EffectStatus::Superseded,
        "once its last pending ask is answered the reminder is retired"
    );
}

fn permission_steer_fixture() -> (ScratchDir, AlfonsoCoreStore, RecordIntentInput) {
    let (dir, store) = fresh_store();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_permission_steer".into(),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    let ask: RecordAskInput = serde_json::from_value(serde_json::json!({
        "requestID":"acc_steer","recipientKind":"parent_session",
        "askerSessionID":"ses_permission_steer","taskID":"bg_permission_steer",
        "parentSessionID":"ses_head","question":"glob requires permission","blocking":true,"askedAt":2
    })).unwrap();
    store
        .set_task_substrate_run_json(
            "bg_permission_steer",
            Some(r#"{"active_run_id":"permission-origin-run"}"#),
            2,
        )
        .unwrap();
    store
        .record_tool_permission_notice(
            "acc_steer",
            "head_ask",
            "{}",
            Some(&ask),
            Some("permission-origin-run"),
            &[],
            2,
        )
        .unwrap();
    let mut input = intent("permission-steer", "substrate:broca", 7);
    input.task_id = Some("bg_permission_steer".into());
    input.target_session = Some("ses_permission_steer".into());
    input.payload_json = serde_json::json!({
        "tool_permission_steer_id":"acc_steer",
        "parts":[{"type":"text","text":"Continue without the refused glob"}]
    })
    .to_string();
    (dir, store, input)
}

fn permission_steer_ack() -> IntentOutcome {
    IntentOutcome::Completed {
        result_json: r#"{"tool_permission_steer_admitted":true,"run_id":"new-run"}"#.into(),
    }
}

#[test]
fn permission_steer_ack_releases_wait_without_settling_consent_and_allows_completion() {
    use prefrontal_core::manager::store::TaskCasOutcome;
    let (_dir, store, input) = permission_steer_fixture();
    store.record_intent(&input, 3).unwrap();
    let before = AskStore::get(&store, "acc_steer").unwrap().unwrap();
    let task = store.get_task("bg_permission_steer").unwrap().unwrap();
    let completing = TaskStateUpdate {
        task_state: Some("completing".into()),
        ..Default::default()
    };
    assert_eq!(
        store
            .claim_completing("bg_permission_steer", &completing, task.row_version, 10, 11)
            .unwrap(),
        TaskCasOutcome::Lost
    );
    assert_eq!(
        store
            .settle_intent(&input.effect_id, 7, &permission_steer_ack(), 4)
            .unwrap(),
        SettleOutcome::Applied
    );
    let mut expected = before;
    expected.blocking = false;
    assert_eq!(
        AskStore::get(&store, "acc_steer").unwrap().unwrap(),
        expected
    );
    assert!(AskStore::get_active_for_task(&store, "bg_permission_steer")
        .unwrap()
        .is_none());
    assert_eq!(
        store
            .resumed_tool_permission_steer("bg_permission_steer")
            .unwrap(),
        Some((
            "acc_steer".into(),
            "Continue without the refused glob".into()
        ))
    );
    assert!(matches!(
        store
            .claim_completing("bg_permission_steer", &completing, task.row_version, 10, 11)
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    assert!(store
        .tool_permission_notice("acc_steer", "head_ask")
        .unwrap()
        .is_some());
    assert!(store
        .tool_permission_notice("acc_steer", "withdrawn")
        .unwrap()
        .is_none());
}

#[test]
fn permission_steer_unacknowledged_or_joined_delivery_keeps_wait() {
    for outcome in [
        IntentOutcome::NotSent,
        IntentOutcome::OutcomeUnknown,
        IntentOutcome::WaitingOnRun {
            run_id: "old-run".into(),
        },
        IntentOutcome::Completed {
            result_json: r#"{"answer_delivery":"delivered","confirmation":"run_status"}"#.into(),
        },
        IntentOutcome::Completed {
            result_json: "{}".into(),
        },
    ] {
        let (_dir, store, input) = permission_steer_fixture();
        store.record_intent(&input, 3).unwrap();
        assert!(store
            .resumed_tool_permission_steer("bg_permission_steer")
            .unwrap()
            .is_none());
        store
            .settle_intent(&input.effect_id, 7, &outcome, 4)
            .unwrap();
        assert!(
            AskStore::get(&store, "acc_steer")
                .unwrap()
                .unwrap()
                .blocking,
            "{outcome:?}"
        );
        assert!(store
            .resumed_tool_permission_steer("bg_permission_steer")
            .unwrap()
            .is_none());
    }
}

#[test]
fn permission_steer_reconciled_ack_and_lost_cas_preserve_other_waits() {
    let (_dir, store, mut input) = permission_steer_fixture();
    store.record_intent(&input, 3).unwrap();
    assert_eq!(
        store
            .settle_intent(&input.effect_id, 6, &permission_steer_ack(), 4)
            .unwrap(),
        SettleOutcome::Lost
    );
    assert!(
        AskStore::get(&store, "acc_steer")
            .unwrap()
            .unwrap()
            .blocking
    );
    store
        .settle_intent(&input.effect_id, 7, &IntentOutcome::OutcomeUnknown, 5)
        .unwrap();
    store
        .resolve_reconciled_intent(&input.effect_id, &permission_steer_ack(), 6)
        .unwrap();
    assert!(
        !AskStore::get(&store, "acc_steer")
            .unwrap()
            .unwrap()
            .blocking
    );
    let prose: RecordAskInput = serde_json::from_value(serde_json::json!({
        "requestID":"ask_prose","recipientKind":"parent_session","askerSessionID":"ses_permission_steer",
        "taskID":"bg_permission_steer","parentSessionID":"ses_head","question":"A different decision?","blocking":true
    })).unwrap();
    AskStore::record(&store, &prose).unwrap();
    input.effect_id = "wrong-permission-marker".into();
    input.payload_json = serde_json::json!({"tool_permission_steer_id":"ask_prose"}).to_string();
    store.record_intent(&input, 7).unwrap();
    store
        .settle_intent(&input.effect_id, 7, &permission_steer_ack(), 8)
        .unwrap();
    assert!(
        AskStore::get(&store, "ask_prose")
            .unwrap()
            .unwrap()
            .blocking
    );
    assert_eq!(
        AskStore::get_active_for_task(&store, "bg_permission_steer")
            .unwrap()
            .unwrap()
            .request_id,
        "ask_prose"
    );
}

#[test]
fn permission_wait_new_run_releases_only_permission_and_keeps_old_run_parked() {
    let (_dir, store, _input) = permission_steer_fixture();
    assert!(!store
        .release_tool_permission_waits_for_new_run("bg_permission_steer", "permission-origin-run")
        .unwrap());
    assert!(
        AskStore::get(&store, "acc_steer")
            .unwrap()
            .unwrap()
            .blocking
    );
    let prose: RecordAskInput = serde_json::from_value(serde_json::json!({
        "requestID":"ask_prose_stays","recipientKind":"parent_session","askerSessionID":"ses_permission_steer",
        "taskID":"bg_permission_steer","parentSessionID":"ses_head","question":"A mandatory decision?","blocking":true
    })).unwrap();
    AskStore::record(&store, &prose).unwrap();
    assert!(store
        .release_tool_permission_waits_for_new_run("bg_permission_steer", "later-run")
        .unwrap());
    let permission = AskStore::get(&store, "acc_steer").unwrap().unwrap();
    assert!(
        !permission.blocking
            && permission.answered_at.is_none()
            && permission.canceled_at.is_none()
    );
    assert!(
        AskStore::get(&store, "ask_prose_stays")
            .unwrap()
            .unwrap()
            .blocking
    );
}
