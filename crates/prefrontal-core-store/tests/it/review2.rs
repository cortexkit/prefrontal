use prefrontal_core::ask::{store::AskStore, types::RecordAskInput};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};

#[test]
fn interrupted_delivery_claim_must_be_recoverable_after_reopen() {
    // cargo runs integration tests with the crate directory as cwd, so a relative
    // target/ path lands inside the source tree (the root .gitignore covers only
    // /target/) and shows up as an untracked directory that blocks worker
    // launches on parent cleanliness.
    let dir =
        prefrontal_core_store::scratch_root().join(format!("review2-crash-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let desc = dev_descriptor("review2", dir.join("ask.db").to_string_lossy().to_string());
    let store = open_migrated_for_tests(&desc).unwrap();
    let input: RecordAskInput = serde_json::from_value(serde_json::json!({
        "requestID": "pq_crash", "recipientKind": "parent_session",
        "askerSessionID": "ses_child", "parentSessionID": "ses_parent",
        "taskID": "bg_crash", "ownerInstanceID": "inst_dead",
        "question": "Continue?", "blocking": true, "askedAt": 1
    }))
    .unwrap();
    store.record(&input).unwrap();
    store.persist_answer("pq_crash", "yes", 2).unwrap();
    assert!(store
        .mark_consumed_by("pq_crash", 3, Some("lost-process-claim"))
        .unwrap());
    drop(store);
    let store = open_migrated_for_tests(&desc).unwrap();
    store.prune_expired_owner_leases(i64::MAX).unwrap();
    let request = store.get("pq_crash").unwrap().unwrap();
    let wire = store.ask_wire_projection(&request).unwrap();
    assert!(wire.get("resolution").is_none());
    assert_eq!(request.answer.as_deref(), Some("yes"));
    assert!(
        store
            .list_answered_parent_revival_candidates(20)
            .unwrap()
            .iter()
            .any(|ask| ask.request_id == "pq_crash"),
        "answer claimed before any delivery is permanently excluded after restart"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
