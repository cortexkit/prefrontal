use super::*;
use prefrontal_core::effects::{
    store::EffectStore,
    types::{EffectIntent, EffectStatus, RecordIntentInput},
};

const NATIVE: &str = include_str!("fixtures/landed_native.json");
const NATIVE_METADATA: &str = include_str!("fixtures/landed_native_with_host_metadata.json");
const EMULATED: &str = include_str!("fixtures/landed_emulated.json");
const NOT_SENT: &str = include_str!("fixtures/not_sent.json");
const UNKNOWN: &str = include_str!("fixtures/outcome_unknown.json");
const RESOLUTION: &str = include_str!("fixtures/resolution.json");
const ROUTE_WITHDRAWN: &str =
    include_str!("../../../../test-vectors/delivery-requests-v1/request.receipt-withdrawn.json");
const ROUTE_OUTCOME_UNKNOWN: &str = include_str!(
    "../../../../test-vectors/delivery-requests-v1/request.receipt-outcome-unknown.json"
);
const ROUTE_HOST_EXIT_RESOLUTION: &str = include_str!(
    "../../../../test-vectors/delivery-requests-v1/request.receipt-host-exited-resolution.json"
);
fn callback(raw: &str) -> Callback {
    let value: serde_json::Value = serde_json::from_str(raw).unwrap();
    let params = value
        .get("method")
        .and_then(serde_json::Value::as_str)
        .map(|_| value["params"].clone())
        .unwrap_or(value);
    serde_json::from_value(params).unwrap()
}
fn fixture() -> (crate::ScratchDir, AlfonsoCoreStore) {
    fixture_for(NATIVE)
}
fn fixture_for(raw: &str) -> (crate::ScratchDir, AlfonsoCoreStore) {
    let dir = crate::ScratchDir::new("harness-callback");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "harness-callback-test",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let request = callback(raw).receipt.request;
    store
        .record_intent(
            &RecordIntentInput {
                effect_id: request.delivery_id,
                task_id: None,
                effect_type: "notify_parent".into(),
                target_session: Some(request.session),
                owner_provider: "provider-fixture".into(),
                intent_epoch: 1,
                transport: Some("live_server".into()),
                payload_json: serde_json::json!({"parts":[{"type":"text","text":request.text}]})
                    .to_string(),
                reconcile_deadline: None,
            },
            100,
        )
        .unwrap();
    (dir, store)
}
fn snapshot(store: &AlfonsoCoreStore) -> (EffectIntent, Option<String>, i64) {
    snapshot_for(store, "delivery-fixture")
}
fn snapshot_for(store: &AlfonsoCoreStore, effect_id: &str) -> (EffectIntent, Option<String>, i64) {
    let intent = store.get_intent(effect_id).unwrap().unwrap();
    let (marker, writes) = store
        .with_conn(|c| {
            c.query_row(
                "SELECT harness_callback_checkpoint FROM effect_intent WHERE effect_id=?1",
                [effect_id],
                |r| Ok((r.get(0)?, c.total_changes() as i64)),
            )
        })
        .unwrap();
    (intent, marker, writes)
}

#[test]
fn callback_fixtures_round_trip_the_harness_serde_shapes() {
    for raw in [
        NATIVE,
        NATIVE_METADATA,
        EMULATED,
        NOT_SENT,
        UNKNOWN,
        RESOLUTION,
    ] {
        assert_eq!(serde_json::to_string(&callback(raw)).unwrap(), raw.trim());
        let mut additive: Value = serde_json::from_str(raw).unwrap();
        additive["future_field"] = serde_json::json!(true);
        additive["receipt"]["future_field"] = serde_json::json!(true);
        assert_eq!(
            serde_json::to_string(&serde_json::from_value::<Callback>(additive).unwrap()).unwrap(),
            raw.trim()
        );
    }
}

#[test]
fn landed_callback_settles_native_and_emulated_intents() {
    for raw in [NATIVE, EMULATED] {
        let (_dir, store) = fixture();
        store.settle_harness_delivery(callback(raw), 300).unwrap();
        let (intent, _, _) = snapshot(&store);
        assert_eq!(intent.status, EffectStatus::Completed);
        assert_eq!(intent.settled_at, Some(300));
        assert!(intent.next_reconcile_at.is_none());
        assert_eq!(
            serde_json::from_str::<Value>(intent.result_json.as_deref().unwrap()).unwrap(),
            serde_json::to_value(callback(raw).receipt.state).unwrap()
        );
    }
}

#[test]
fn landed_host_metadata_preserves_evidence_without_changing_settlement_or_request_identity() {
    let (_plain_dir, plain_store) = fixture_for(NATIVE_METADATA);
    let (_metadata_dir, metadata_store) = fixture_for(NATIVE_METADATA);
    let with_metadata = callback(NATIVE_METADATA);
    assert!(matches!(
        &with_metadata.receipt.request.class,
        DeliveryClass::Steer
    ));
    let mut without_metadata = with_metadata.clone();
    without_metadata.receipt.host_metadata = None;
    plain_store
        .settle_harness_delivery(without_metadata, 300)
        .unwrap();
    metadata_store
        .settle_harness_delivery(with_metadata, 300)
        .unwrap();
    let (plain, plain_checkpoint, _) = snapshot_for(&plain_store, "eff_0001");
    let (mut metadata, metadata_checkpoint, _) = snapshot_for(&metadata_store, "eff_0001");
    let mut result: Value = serde_json::from_str(metadata.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        result["host_metadata"],
        serde_json::json!({
            "encoding":"opencode-v1-ascending-monotonic-1", "message_id":"msg_Example0000000000000001", "part_id":"prt_Example0000000000000002",
        })
    );
    result.as_object_mut().unwrap().remove("host_metadata");
    assert_eq!(
        result,
        serde_json::from_str::<Value>(plain.result_json.as_deref().unwrap()).unwrap()
    );
    metadata.result_json = plain.result_json.clone();
    assert_eq!(metadata, plain);
    let plain_checkpoint: Value = serde_json::from_str(&plain_checkpoint.unwrap()).unwrap();
    let metadata_checkpoint: Value = serde_json::from_str(&metadata_checkpoint.unwrap()).unwrap();
    assert_eq!(
        plain_checkpoint["request_digest"],
        metadata_checkpoint["request_digest"]
    );
    assert_ne!(
        plain_checkpoint["first"]["digest"],
        metadata_checkpoint["first"]["digest"]
    );
}

#[test]
fn host_metadata_is_callback_content_for_duplicates_and_conflicts() {
    for initially_present in [false, true] {
        let (_dir, store) = fixture_for(NATIVE_METADATA);
        let with_metadata = callback(NATIVE_METADATA);
        let mut without_metadata = with_metadata.clone();
        without_metadata.receipt.host_metadata = None;
        let (first, different) = if initially_present {
            (with_metadata, without_metadata)
        } else {
            (without_metadata, with_metadata)
        };
        store.settle_harness_delivery(first.clone(), 300).unwrap();
        let before = snapshot_for(&store, "eff_0001");
        store.settle_harness_delivery(first, 400).unwrap();
        assert_eq!(snapshot_for(&store, "eff_0001"), before);
        assert_eq!(
            store
                .settle_harness_delivery(different, 400)
                .unwrap_err()
                .code,
            "conflicting_receipt"
        );
        assert_eq!(snapshot_for(&store, "eff_0001"), before);
    }
}

#[test]
fn not_sent_recheck_unavailable_records_final_reason() {
    let (_dir, store) = fixture();
    store
        .settle_harness_delivery(callback(NOT_SENT), 300)
        .unwrap();
    let (intent, _, _) = snapshot(&store);
    assert_eq!(intent.status, EffectStatus::Terminal);
    assert_eq!(intent.error_code.as_deref(), Some("recheck_unavailable"));
    assert_eq!(
        intent.terminal_reason.as_deref(),
        Some("recheck_unavailable")
    );
    assert_eq!(intent.settled_at, Some(300));
}

fn assert_terminal_not_redriven(
    store: &AlfonsoCoreStore,
    effect_id: &str,
    reason: &str,
    settled_at: i64,
) {
    let intent = store.get_intent(effect_id).unwrap().unwrap();
    assert_eq!(intent.status, EffectStatus::Terminal);
    assert_eq!(intent.error_code.as_deref(), Some(reason));
    assert_eq!(intent.terminal_reason.as_deref(), Some(reason));
    assert_eq!(intent.settled_at, Some(settled_at));
    assert!(store
        .list_intents_due_for_reconcile(i64::MAX, 10)
        .unwrap()
        .iter()
        .all(|candidate| candidate.effect_id != effect_id));
}

#[test]
fn interrupted_and_host_exited_not_sent_receipts_are_terminal() {
    let (_dir, interrupted) = fixture_for(ROUTE_WITHDRAWN);
    interrupted
        .settle_harness_delivery(callback(ROUTE_WITHDRAWN), 300)
        .unwrap();
    assert_terminal_not_redriven(
        &interrupted,
        "effect-withdrawn",
        "withdrawn_by_interrupt",
        300,
    );

    let (_dir, exited) = fixture_for(ROUTE_HOST_EXIT_RESOLUTION);
    let mut initial = callback(ROUTE_HOST_EXIT_RESOLUTION);
    initial.sequence = 1;
    initial.resolution = false;
    exited.settle_harness_delivery(initial, 400).unwrap();
    assert_terminal_not_redriven(
        &exited,
        "effect-host-exited",
        "host_exited_before_landing",
        400,
    );
}

#[test]
fn outcome_unknown_can_resolve_to_host_exit_not_sent_only_once() {
    let (_dir, store) = fixture_for(ROUTE_OUTCOME_UNKNOWN);
    store
        .settle_harness_delivery(callback(ROUTE_OUTCOME_UNKNOWN), 300)
        .unwrap();
    assert_eq!(
        store
            .get_intent("effect-host-exited")
            .unwrap()
            .unwrap()
            .status,
        EffectStatus::OutcomeUnknown
    );

    let resolution = callback(ROUTE_HOST_EXIT_RESOLUTION);
    store
        .settle_harness_delivery(resolution.clone(), 400)
        .unwrap();
    assert_terminal_not_redriven(
        &store,
        "effect-host-exited",
        "host_exited_before_landing",
        400,
    );

    let before = snapshot_for(&store, "effect-host-exited");
    let mut repeated = resolution;
    repeated.sequence = 3;
    repeated.receipt.state = callback(NATIVE).receipt.state;
    assert_eq!(
        store
            .settle_harness_delivery(repeated, 500)
            .unwrap_err()
            .code,
        "conflicting_receipt"
    );
    assert_eq!(snapshot_for(&store, "effect-host-exited"), before);
}

#[test]
fn duplicate_callbacks_are_noops_even_after_resolution_and_reopen() {
    let (dir, store) = fixture();
    store
        .settle_harness_delivery(callback(UNKNOWN), 300)
        .unwrap();
    store
        .settle_harness_delivery(callback(RESOLUTION), 400)
        .unwrap();
    drop(store);
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "harness-callback-test",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let before = snapshot(&store);
    for raw in [UNKNOWN, RESOLUTION] {
        store.settle_harness_delivery(callback(raw), 500).unwrap();
    }
    let mut higher = callback(RESOLUTION);
    higher.sequence = 30;
    store.settle_harness_delivery(higher, 600).unwrap();
    assert_eq!(snapshot(&store), before);
}

#[test]
fn outcome_unknown_resolves_once_only_with_newer_host_history() {
    let (_dir, store) = fixture();
    store
        .settle_harness_delivery(callback(UNKNOWN), 300)
        .unwrap();
    assert_eq!(snapshot(&store).0.status, EffectStatus::OutcomeUnknown);
    assert_eq!(snapshot(&store).0.settled_at, None);
    assert!(store
        .list_intents_due_for_reconcile(1_000_000, 10)
        .unwrap()
        .is_empty());
    let before = snapshot(&store);
    let mut bad = callback(RESOLUTION);
    bad.sequence = 1;
    assert_eq!(
        store.settle_harness_delivery(bad, 400).unwrap_err().code,
        "conflicting_receipt"
    );
    let mut bad = callback(EMULATED);
    bad.sequence = 2;
    bad.resolution = true;
    assert_eq!(
        store.settle_harness_delivery(bad, 400).unwrap_err().code,
        "conflicting_receipt"
    );
    assert_eq!(snapshot(&store), before);
    store
        .settle_harness_delivery(callback(RESOLUTION), 400)
        .unwrap();
    let before = snapshot(&store);
    let mut second = callback(RESOLUTION);
    second.sequence = 3;
    second.receipt.state = callback(NATIVE).receipt.state;
    assert_eq!(
        store.settle_harness_delivery(second, 500).unwrap_err().code,
        "conflicting_receipt"
    );
    assert_eq!(snapshot(&store), before);
    assert_eq!(before.0.status, EffectStatus::Completed);
}

#[test]
fn backwards_transition_after_landed_is_refused_without_writes() {
    let (_dir, store) = fixture_for(ROUTE_WITHDRAWN);
    let withdrawn = callback(ROUTE_WITHDRAWN);
    let mut landed = callback(NATIVE);
    landed.recipient = CallbackRecipient::Core {
        effect_id: withdrawn.receipt.request.delivery_id.clone(),
    };
    landed.receipt.request = withdrawn.receipt.request.clone();
    store.settle_harness_delivery(landed, 300).unwrap();
    let before = snapshot_for(&store, "effect-withdrawn");
    let mut backwards = withdrawn;
    backwards.sequence = 2;
    assert_eq!(
        store
            .settle_harness_delivery(backwards, 400)
            .unwrap_err()
            .code,
        "backwards_transition"
    );
    assert_eq!(snapshot_for(&store, "effect-withdrawn"), before);
}

#[test]
fn terminal_not_sent_cannot_be_revised_to_landed() {
    let (_dir, store) = fixture_for(ROUTE_WITHDRAWN);
    let withdrawn = callback(ROUTE_WITHDRAWN);
    store
        .settle_harness_delivery(withdrawn.clone(), 300)
        .unwrap();
    let before = snapshot_for(&store, "effect-withdrawn");

    let mut landed = callback(NATIVE);
    landed.sequence = 2;
    landed.resolution = true;
    landed.recipient = CallbackRecipient::Core {
        effect_id: withdrawn.receipt.request.delivery_id.clone(),
    };
    landed.receipt.request = withdrawn.receipt.request;
    assert_eq!(
        store.settle_harness_delivery(landed, 400).unwrap_err().code,
        "conflicting_receipt"
    );
    assert_eq!(snapshot_for(&store, "effect-withdrawn"), before);
}

#[test]
fn retained_tombstone_keeps_callbacks_idempotent() {
    let (_dir, store) = fixture();
    store
        .settle_harness_delivery(callback(NATIVE), 300)
        .unwrap();
    store
        .with_conn(|c| {
            c.execute(
                "DELETE FROM effect_intent WHERE effect_id='delivery-fixture'",
                [],
            )
        })
        .unwrap();
    store
        .settle_harness_delivery(callback(NATIVE), 400)
        .unwrap();
    assert_eq!(
        store
            .delivery_still_current("delivery-fixture", "session-fixture", 400)
            .unwrap(),
        crate::DeliveryCurrentness::Withdrawn
    );
}

#[test]
fn conflicting_text_identity_and_terminal_callbacks_cannot_settle() {
    let (_dir, store) = fixture();
    let before = snapshot(&store);
    let mut wrong = callback(NATIVE);
    wrong.receipt.request.text.push('!');
    assert_eq!(
        store.settle_harness_delivery(wrong, 300).unwrap_err().code,
        "conflicting_receipt"
    );
    let mut wrong = callback(NATIVE);
    wrong.recipient = CallbackRecipient::Core {
        effect_id: "other-id".into(),
    };
    assert_eq!(
        store.settle_harness_delivery(wrong, 300).unwrap_err().code,
        "conflicting_receipt"
    );
    let mut wrong = callback(NATIVE);
    wrong.recipient = CallbackRecipient::Core {
        effect_id: "other-id".into(),
    };
    wrong.receipt.request.delivery_id = "other-id".into();
    assert_eq!(
        store.settle_harness_delivery(wrong, 300).unwrap_err().code,
        "unknown_effect"
    );
    assert_eq!(snapshot(&store), before);
    store
        .settle_harness_delivery(callback(NOT_SENT), 300)
        .unwrap();
    let before = snapshot(&store);
    let mut other = callback(UNKNOWN);
    other.sequence = 2;
    assert_eq!(
        store.settle_harness_delivery(other, 400).unwrap_err().code,
        "conflicting_receipt"
    );
    assert_eq!(snapshot(&store), before);
}
