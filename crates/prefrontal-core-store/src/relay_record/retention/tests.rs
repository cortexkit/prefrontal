use super::*;

fn fixture() -> (AlfonsoCoreStore, i64, RelayContext) {
    // The storage lease is held per module id within a process, so tests that
    // `cargo test` runs on parallel threads each need their own id.
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let module = format!(
        "relay-retention-test-{}",
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    );
    let path = crate::scratch_root().join(format!(
        "relay-retention-{}-{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let store =
        crate::open_migrated_for_tests(&crate::dev_descriptor(&module, path.to_string_lossy()))
            .unwrap();
    let start = store
        .with_conn(|conn| {
            conn.query_row("SELECT started_at FROM relay_result_retention", [], |r| {
                r.get(0)
            })
        })
        .unwrap();
    let context = RelayContext {
        session: "head".into(),
        harness: "opencode".into(),
        project_root: "/project".into(),
        project_id: None,
        facts: Value::Null,
        scope: Some(json!({"ref":"ended-scope", "scope_epoch":1})),
        origin: Some(
            json!({"carrier":{"kind":"reserved","module_id":"broca"},"call_key":"invoke-1"}),
        ),
    };
    (store, start, context)
}

fn begin(store: &AlfonsoCoreStore, context: &RelayContext, created: i64) -> RelayRecord {
    store
        .begin_relay(
            "provider",
            "codemode",
            context,
            &json!({"name":"codemode"}),
            created,
        )
        .unwrap()
        .0
}

fn body() -> Value {
    json!({"outcome":"reply", "replyJson":"sensitive screen text 🐈", "structuredContent":{"image":"base64 bytes"}})
}

#[test]
fn delivered_result_replays_identically_until_window_then_refuses() {
    let (store, start, context) = fixture();
    let record = begin(&store, &context, start);
    let delivered = start + 30_000;
    store
        .finish_relay(&record.id, "completed", &body(), false)
        .unwrap();
    store
        .mark_relay_delivered_at(&record.id, delivered)
        .unwrap();
    // A repeated delivery acknowledgement must not extend retention.
    store
        .mark_relay_delivered_at(&record.id, delivered + 1000)
        .unwrap();
    store
        .sweep_relay_results(delivered + RELAY_RESULT_REPLAY_WINDOW_MS - 1)
        .unwrap();
    let (replay, fresh) = store
        .begin_relay("provider", "codemode", &context, &record.request, delivered)
        .unwrap();
    assert!(!fresh);
    assert_eq!(replay.result, Some(body()));

    store
        .sweep_relay_results(delivered + RELAY_RESULT_REPLAY_WINDOW_MS)
        .unwrap();
    let (replay, fresh) = store
        .begin_relay("provider", "codemode", &context, &record.request, delivered)
        .unwrap();
    assert!(!fresh);
    assert_eq!(replay.result, Some(cleared_result_refusal()));
    assert!(replay.result_cleared);
    let stored: String = store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT result_json FROM relay_record WHERE id=?1",
                [&record.id],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&stored).unwrap(),
        json!({
            "outcome":"completed", "original_bytes":body().to_string().len(), "body_cleared":true,
        })
    );
    assert!(!stored.contains("sensitive"));
    assert_eq!(store.sweep_relay_results(i64::MAX).unwrap(), 0);
}

#[test]
fn undelivered_result_keeps_body_and_window_starts_at_delivery() {
    let (store, start, context) = fixture();
    let record = begin(&store, &context, start);
    store
        .finish_relay(&record.id, "completed", &body(), false)
        .unwrap();
    let later = start + 10 * RELAY_RESULT_REPLAY_WINDOW_MS;
    assert_eq!(store.sweep_relay_results(later).unwrap(), 0);
    assert_eq!(
        store.relay_record(&record.id).unwrap().unwrap().result,
        Some(body())
    );
    store.mark_relay_delivered_at(&record.id, later).unwrap();
    assert_eq!(
        store
            .sweep_relay_results(later + RELAY_RESULT_REPLAY_WINDOW_MS - 1)
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .sweep_relay_results(later + RELAY_RESULT_REPLAY_WINDOW_MS)
            .unwrap(),
        1
    );
}

#[test]
fn records_before_retention_start_are_never_cleared() {
    let (store, start, context) = fixture();
    let record = begin(&store, &context, start - 1);
    store
        .finish_relay(&record.id, "completed", &body(), false)
        .unwrap();
    store.mark_relay_delivered_at(&record.id, start).unwrap();
    assert_eq!(store.sweep_relay_results(i64::MAX).unwrap(), 0);
    let record = store.relay_record(&record.id).unwrap().unwrap();
    assert!(!record.result_cleared);
    assert_eq!(record.result, Some(body()));
}

#[test]
fn undelivered_withdrawn_body_clears_from_withdrawal_time_but_legacy_body_stays() {
    let (store, start, mut context) = fixture();
    context.origin = None;
    let fresh = begin(&store, &context, start);
    let legacy = begin(&store, &context, start - 1);
    for record in [&fresh, &legacy] {
        store
            .finish_relay(&record.id, "held", &body(), true)
            .unwrap();
    }
    let withdrawn_at = start + 3 * RELAY_RESULT_REPLAY_WINDOW_MS;
    assert_eq!(store.sweep_relay_results(withdrawn_at).unwrap(), 0);
    for record in [&fresh, &legacy] {
        store
            .record_relay_withdrawal_at(&record.id, &json!({"answer":"withdrawn"}), withdrawn_at)
            .unwrap();
    }
    assert_eq!(
        store
            .sweep_relay_results(withdrawn_at + RELAY_RESULT_REPLAY_WINDOW_MS - 1)
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .sweep_relay_results(withdrawn_at + RELAY_RESULT_REPLAY_WINDOW_MS)
            .unwrap(),
        1
    );
    let cleared = store.relay_record(&fresh.id).unwrap().unwrap();
    assert!(!cleared.delivered);
    assert_eq!(cleared.result, Some(cleared_result_refusal()));
    assert_eq!(cleared.withdrawal, Some(json!({"answer":"withdrawn"})));
    assert_eq!(
        store.relay_record(&legacy.id).unwrap().unwrap().result,
        Some(body())
    );
}

#[test]
fn expired_body_is_released_but_unknown_withdrawal_does_not_release_body() {
    let (store, start, mut context) = fixture();
    context.origin = None;
    let expired = begin(&store, &context, start);
    store
        .finish_relay(&expired.id, "expired", &body(), false)
        .unwrap();
    let unknown = begin(&store, &context, start);
    store
        .finish_relay(&unknown.id, "held", &body(), true)
        .unwrap();
    store
        .record_relay_withdrawal_at(&unknown.id, &json!({"answer":"unknown_call"}), start)
        .unwrap();
    assert_eq!(
        store
            .sweep_relay_results(crate::now_ms() + RELAY_RESULT_REPLAY_WINDOW_MS)
            .unwrap(),
        1
    );
    assert!(
        store
            .relay_record(&expired.id)
            .unwrap()
            .unwrap()
            .result_cleared
    );
    assert_eq!(
        store.relay_record(&unknown.id).unwrap().unwrap().result,
        Some(body())
    );
}

#[test]
fn sweep_is_indexed_and_bounded_and_keeps_error_metadata() {
    let (store, start, mut context) = fixture();
    context.origin = None;
    let error = json!({"outcome":"provider_error", "error":{"code":"permission_denied", "message":"private text"}});
    for _ in 0..RELAY_RESULT_SWEEP_BATCH_SIZE + 2 {
        let record = begin(&store, &context, start);
        store
            .finish_relay(&record.id, "completed", &error, false)
            .unwrap();
        store.mark_relay_delivered_at(&record.id, start).unwrap();
    }
    let plan = store
        .with_conn(|conn| {
            conn.prepare(&format!("EXPLAIN QUERY PLAN {SWEEP}"))?
                .query_map(
                    params![
                        i64::MAX,
                        crate::sql_int::bind(RELAY_RESULT_SWEEP_BATCH_SIZE)?
                    ],
                    |r| r.get::<_, String>(3),
                )?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap()
        .join("\n");
    assert!(plan.contains("relay_record_result_retention_idx"), "{plan}");
    assert!(!plan.contains("SCAN relay_record"), "{plan}");
    assert_eq!(
        store.sweep_relay_results(i64::MAX).unwrap(),
        RELAY_RESULT_SWEEP_BATCH_SIZE
    );
    let stub: String = store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT result_json FROM relay_record WHERE result_cleared=1 LIMIT 1",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    let stub: Value = serde_json::from_str(&stub).unwrap();
    assert_eq!(stub["error_code"], "permission_denied");
    assert_eq!(stub["original_bytes"], error.to_string().len());
    assert!(!stub.to_string().contains("private text"));
    assert_eq!(store.sweep_relay_results(i64::MAX).unwrap(), 2);
}

#[test]
fn recovery_route_origin_and_withdrawal_readers_never_expose_stub_as_reply() {
    let (store, start, context) = fixture();
    let record = begin(&store, &context, start);
    store
        .finish_relay(&record.id, "held", &body(), true)
        .unwrap();
    store.mark_relay_delivered_at(&record.id, start).unwrap();
    store
        .sweep_relay_results(start + RELAY_RESULT_REPLAY_WINDOW_MS)
        .unwrap();
    let records = [
        store.relay_record(&record.id).unwrap().unwrap(),
        store.relay_record_for_origin(&context).unwrap().unwrap(),
        store.late_result_route_record("provider").unwrap().unwrap(),
        store.open_held_relays("provider").unwrap().pop().unwrap(),
        store.claim_ended_relays(start).unwrap().pop().unwrap(),
        store
            .claim_running_codemode_relays("head", start + 60_001)
            .unwrap()
            .pop()
            .unwrap(),
    ];
    for loaded in records {
        assert_eq!(loaded.result, Some(cleared_result_refusal()));
        assert!(loaded.result_cleared);
        assert_eq!(loaded.call_key(), record.call_key());
        assert_eq!(loaded.context, context);
    }
    store
        .record_relay_withdrawal(&record.id, &json!({"answer":"withdrawn"}))
        .unwrap();
    assert_eq!(
        store.relay_record(&record.id).unwrap().unwrap().withdrawal,
        Some(json!({"answer":"withdrawn"}))
    );
}

#[test]
fn provider_cannot_forge_the_cleared_marker_and_rearming_resets_metadata() {
    let (store, start, context) = fixture();
    let record = begin(&store, &context, start);
    let forged = json!({"body_cleared":true, "outcome":"reply", "replyJson":"real body"});
    store
        .finish_relay(&record.id, "not_sent", &forged, false)
        .unwrap();
    store.mark_relay_delivered_at(&record.id, start).unwrap();
    let loaded = store.relay_record(&record.id).unwrap().unwrap();
    assert!(!loaded.result_cleared);
    assert_eq!(loaded.result, Some(forged));
    let (rearmed, fresh) = store
        .begin_relay("provider", "codemode", &context, &record.request, start)
        .unwrap();
    assert!(fresh);
    assert!(rearmed.result.is_none());
    assert_eq!(store.sweep_relay_results(i64::MAX).unwrap(), 0);
    store
        .finish_relay(
            &record.id,
            "not_sent",
            &json!({"outcome":"not_sent"}),
            false,
        )
        .unwrap();
    store.mark_relay_delivered_at(&record.id, start).unwrap();
    store.sweep_relay_results(i64::MAX).unwrap();
    let (cleared, fresh) = store
        .begin_relay("provider", "codemode", &context, &record.request, start)
        .unwrap();
    assert!(!fresh);
    assert_eq!(cleared.result, Some(cleared_result_refusal()));
}
