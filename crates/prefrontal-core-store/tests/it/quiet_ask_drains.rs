//! Quiet ask drains must not enter the shared writer when idle.
//!
//! Every enabled 30 s ask-drains tick runs the gate read, the provider-consent
//! discovery read and the owner-lease prune. On a quiet tick none of them has
//! work to do, so all three must stay on readers: the two pure SELECTs run via
//! `with_read`, and the prune probes with `SELECT EXISTS` on a reader first and
//! only takes the writer when a candidate exists (re-checking the same DELETE
//! predicate inside the write, so a lease renewed between probe and write
//! survives; an expiry after an empty probe waits for the next tick).

use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::types::{AskPurpose, AskRecipientKind, RecordAskInput};
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use rusqlite::Connection;

fn consent_input(request_id: &str, asked_at: i64) -> RecordAskInput {
    RecordAskInput {
        request_id: Some(request_id.into()),
        recipient_kind: AskRecipientKind::User,
        asker_session_id: "ses_head".into(),
        task_id: None,
        parent_session_id: None,
        owner_instance_id: None,
        question: "Allow the browser on example.com?".into(),
        context: Some("Sites: example.com".into()),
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
        blocking: Some(false),
        asked_at: Some(asked_at),
    }
}

#[test]
fn quiet_ask_drains_take_no_writer_entries() {
    let scratch = ScratchDir::new("r69-quiet-ask-drains");
    let db = scratch.path().join("core.db");
    let store = open_migrated_for_tests(&dev_descriptor("r69-quiet-asks", db.to_string_lossy()))
        .unwrap()
        .with_test_scratch(scratch);
    store.set_cadence_silence_loops_enabled(1).unwrap();
    let observer = Connection::open(db).unwrap();
    let data_version = || -> i64 {
        observer
            .query_row("PRAGMA data_version", [], |row| row.get(0))
            .unwrap()
    };

    let before_version = data_version();
    let before = store.writer_access_call_count();
    assert!(store.cadence_silence_loops_enabled().unwrap());
    let after_gate = store.writer_access_call_count();
    let consent = store
        .list_unnotified_provider_consent(90_000, 0, 64)
        .unwrap();
    let after_consent = store.writer_access_call_count();
    let deleted = store.prune_expired_owner_leases(110_000).unwrap();
    let after_prune = store.writer_access_call_count();

    assert!(consent.is_empty());
    assert_eq!(deleted, 0);
    assert_eq!(before_version, data_version(), "no committed data change");
    assert_eq!(
        after_gate - before,
        0,
        "gate read must not enter the writer"
    );
    assert_eq!(
        after_consent - after_gate,
        0,
        "empty consent discovery must not enter the writer"
    );
    assert_eq!(
        after_prune - after_consent,
        0,
        "empty lease prune must not enter the writer"
    );
}

#[test]
fn consent_discovery_lists_settled_once_and_spares_recent_or_notified() {
    let scratch = ScratchDir::new("r69-consent-discovery");
    let db = scratch.path().join("core.db");
    let store = open_migrated_for_tests(&dev_descriptor(
        "r69-consent-discovery",
        db.to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(scratch);
    let observer = Connection::open(db).unwrap();

    // now = 100_000_000: asked_after = 13_600_000 (24 h max age),
    // answered_before = 99_970_000 (30 s answer grace).
    let now = 100_000_000_i64;
    let answered_before = now - 30_000;
    let asked_after = now - 24 * 60 * 60_000;

    for (id, asked_at, purpose) in [
        ("consent-canceled", 50_000_000, AskPurpose::ProviderConsent),
        ("consent-auto", 51_000_000, AskPurpose::ProviderConsent),
        ("consent-consumed", 52_000_000, AskPurpose::ProviderConsent),
        ("consent-fallback", 53_000_000, AskPurpose::ProviderConsent),
        ("consent-recent", 54_000_000, AskPurpose::ProviderConsent),
        ("consent-stale", 1_000_000, AskPurpose::ProviderConsent),
        ("consent-notified", 55_000_000, AskPurpose::ProviderConsent),
        ("general-canceled", 50_500_000, AskPurpose::General),
    ] {
        store
            .record_with_purpose_attachments_and_artifacts(
                purpose,
                &consent_input(id, asked_at),
                &[],
                &[],
                0,
            )
            .unwrap();
    }
    // Canceled and auto-proceeded asks are settled at once; an answered ask is
    // settled once its carrier takes the answer, or once the answer grace
    // elapses for a carrier that never will.
    observer
        .execute(
            "UPDATE ask_requests SET canceled_at = 51_000_000 WHERE request_id = 'consent-canceled'",
            [],
        )
        .unwrap();
    observer
        .execute(
            "UPDATE ask_requests SET auto_proceeded_at = 52_000_000 WHERE request_id = 'consent-auto'",
            [],
        )
        .unwrap();
    observer
        .execute(
            "UPDATE ask_requests SET answered_at = 53_000_000, consumed_at = 54_000_000 WHERE request_id = 'consent-consumed'",
            [],
        )
        .unwrap();
    observer
        .execute(
            "UPDATE ask_requests SET answered_at = 90_000_000 WHERE request_id = 'consent-fallback'",
            [],
        )
        .unwrap();
    observer
        .execute(
            "UPDATE ask_requests SET answered_at = 99_980_000 WHERE request_id = 'consent-recent'",
            [],
        )
        .unwrap();
    observer
        .execute(
            "UPDATE ask_requests SET canceled_at = 2_000_000 WHERE request_id = 'consent-stale'",
            [],
        )
        .unwrap();
    observer
        .execute(
            "UPDATE ask_requests SET canceled_at = 56_000_000 WHERE request_id = 'consent-notified'",
            [],
        )
        .unwrap();
    observer
        .execute(
            "UPDATE ask_requests SET canceled_at = 51_500_000 WHERE request_id = 'general-canceled'",
            [],
        )
        .unwrap();
    store
        .mark_provider_consent_notified("consent-notified", now)
        .unwrap();

    let before = store.writer_access_call_count();
    let found = store
        .list_unnotified_provider_consent(answered_before, asked_after, 64)
        .unwrap();
    let after = store.writer_access_call_count();

    assert_eq!(
        after - before,
        0,
        "consent discovery must not enter the writer"
    );
    let ids: Vec<String> = found.iter().map(|ask| ask.request_id.clone()).collect();
    assert_eq!(
        ids,
        vec![
            "consent-canceled",
            "consent-auto",
            "consent-consumed",
            "consent-fallback",
        ],
        "settled consent appears once; recent, stale, notified and non-consent asks stay out"
    );
    let mut deduped = ids.clone();
    deduped.sort();
    deduped.dedup();
    assert_eq!(deduped.len(), ids.len(), "no duplicate notices");
}

#[test]
fn lease_prune_deletes_expired_but_spares_graced_and_renewed() {
    let scratch = ScratchDir::new("r69-lease-prune");
    let db = scratch.path().join("core.db");
    let store = open_migrated_for_tests(&dev_descriptor("r69-lease-prune", db.to_string_lossy()))
        .unwrap()
        .with_test_scratch(scratch);
    let observer = Connection::open(db).unwrap();
    let now = 200_000_i64;
    let live = |id: &str| -> bool {
        observer
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM ask_owner_lease WHERE owner_instance_id = ?1)",
                [id],
                |row| row.get(0),
            )
            .unwrap()
    };

    observer
        .execute(
            "INSERT INTO ask_owner_lease (owner_instance_id, expires_at, updated_at) VALUES ('lease-gone', 199_000, 199_000)",
            [],
        )
        .unwrap();
    observer
        .execute(
            "INSERT INTO ask_owner_lease (owner_instance_id, expires_at, updated_at, boot_grace_until) VALUES ('lease-graced', 199_000, 199_000, 260_000)",
            [],
        )
        .unwrap();

    let before = store.writer_access_call_count();
    let deleted = store.prune_expired_owner_leases(now).unwrap();
    let after = store.writer_access_call_count();

    assert_eq!(deleted, 1, "the expired lease is deleted");
    assert_eq!(after - before, 1, "a prune with work takes the writer once");
    assert!(!live("lease-gone"));
    assert!(live("lease-graced"), "boot grace protects the lease");

    // Nothing prunable left: the probe stays on the reader.
    let before = store.writer_access_call_count();
    let deleted = store.prune_expired_owner_leases(now).unwrap();
    let after = store.writer_access_call_count();
    assert_eq!(deleted, 0);
    assert_eq!(after - before, 0, "empty prune must not enter the writer");

    // A lease renewed before the prune is spared by the same predicate the
    // write re-evaluates, so a renewal landing between the reader probe and
    // the writer DELETE survives the same way.
    observer
        .execute(
            "INSERT INTO ask_owner_lease (owner_instance_id, expires_at, updated_at) VALUES ('lease-renewed', 199_500, 199_500)",
            [],
        )
        .unwrap();
    observer
        .execute(
            "UPDATE ask_owner_lease SET expires_at = 260_000 WHERE owner_instance_id = 'lease-renewed'",
            [],
        )
        .unwrap();
    let before = store.writer_access_call_count();
    let deleted = store.prune_expired_owner_leases(now).unwrap();
    let after = store.writer_access_call_count();
    assert_eq!(deleted, 0);
    assert_eq!(after - before, 0, "renewed lease needs no writer");
    assert!(live("lease-renewed"), "renewed lease survives");
}
