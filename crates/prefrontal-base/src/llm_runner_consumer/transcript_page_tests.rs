use super::*;

#[test]
fn read_versions_and_mids_survive_both_runner_decoders() {
    let wire = json!({"incarnation":"lineage", "history_version":7, "lineage_state":{},
        "messages":[{"ordinal":1,"mid":"stable-mid", "message":{"role":"assistant","content":[{"type":"text","text":"hello"}]}}]});
    for page in [
        read_page_from_wire_value(wire.clone()).unwrap(),
        contract_read_reply(wire).unwrap(),
    ] {
        assert_eq!(page.history_version, Some(7));
        assert_eq!(
            read_snapshot_from_page(page).messages[0]
                .message_id
                .as_deref(),
            Some("stable-mid")
        );
    }
}

#[tokio::test]
async fn read_paging_does_not_mix_history_versions_after_ordinal_shift() {
    let page = |ordinal, version, next| {
        read_page_from_wire_value(json!({
        "history_version":version, "incarnation":"same", "lineage_state":{}, "next_from_ordinal":next,
        "messages":[{"mid":"stable", "ordinal":ordinal,"message":{"role":"assistant","content":[]}}]
    })).unwrap()
    };
    let first = page(0, 0, Some(1));
    let shifted = page(1, 1, None);
    let result = finish_read_pages(first, 0, |_| std::future::ready(Ok(shifted.clone()))).await;
    assert!(matches!(
        result,
        Err(LlmRunnerConsumerError::HistoryChanged)
    ));
}

#[test]
fn finished_broca_messages_without_timestamps_are_canonically_closed() {
    for (state, closed) in [("completed", true), ("active", false)] {
        let snapshot = read_snapshot_from_wire_value(json!({
            "history_version":1,"incarnation":"record-test","messages":[{"mid":"m533","ordinal":533,"message":{"role":"assistant",
                "content":[{"type":"text","text":"done </alfonso_background_result>"}]}}],
            "lineage_state":{"state":state,"last_run_id":"run-final"}
        }))
        .unwrap();
        let message = &snapshot.messages[0];
        assert_eq!(message.completed_at.is_some(), closed, "{state}");
        if let Some(at) = message.completed_at {
            assert_eq!(at, 0);
        }
    }
    let snapshot = read_snapshot_from_wire_value(json!({
        "history_version":1,"incarnation":"record-test","messages":[{"mid":"m533","ordinal":533,"created_at_ms":100,
            "message":{"role":"assistant","content":[]}}],
        "lineage_state":{"state":"completed"}
    }))
    .unwrap();
    assert_eq!(snapshot.messages[0].completed_at, Some(100));
    let snapshot = read_snapshot_from_wire_value(json!({
        "history_version":1,"incarnation":"record-test","messages":[{"mid":"m533","ordinal":533,"created_at_ms":100,"completed_at_ms":200,
            "message":{"role":"assistant","content":[]}}],
        "lineage_state":{"state":"completed"}
    }))
    .unwrap();
    assert_eq!(snapshot.messages[0].completed_at, Some(200));
}

#[test]
fn read_page_preserves_cursor_parts_and_timestamps() {
    let envelope: LlmRunnerReadEnvelope = serde_json::from_value(json!({
        "head": {"wal_seq": 3, "sub_index": 1},
        "incarnation": "lineage-3", "history_version":1,
        "messages": [{
            "ordinal": 7,
            "mid": "m7",
            "createdAtMs": 1_700_000_000_007i64,
            "message": {
                "role": "assistant",
                "content": [
                    {"type": "text", "text": "answer"},
                    {"type": "tool_call", "name": "read"},
                    {"type": "tool_result", "content": "ok"}
                ]
            }
        }],
        "nextFromOrdinal": 8,
        "lineage_state": {"state": "active"}
    }))
    .expect("valid Broca read envelope");

    let page = read_envelope_to_page(envelope);
    assert_eq!(page.next_from_ordinal, Some(8));
    assert_eq!(page.incarnation.as_deref(), Some("lineage-3"));
    assert_eq!(
        page.head,
        Some(LlmRunnerReadHead {
            wal_seq: 3,
            sub_index: 1,
            incarnation: None,
            digest: None,
        })
    );
    assert_eq!(page.messages.len(), 1);
    let message = &page.messages[0];
    assert_eq!(message.ordinal, 7);
    assert_eq!(message.mid.as_deref(), Some("m7"));
    assert_eq!(message.role, "assistant");
    assert_eq!(message.created_at_ms, Some(1_700_000_000_007));
    assert!(matches!(
        message.parts.first(),
        Some(LlmRunnerReadPagePart::Canonical(CanonicalPart::Text { text }))
            if text == "answer"
    ));
    assert!(matches!(
        message.parts.get(1),
        Some(LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall {
            name,
            ..
        })) if name == "read"
    ));
}

#[test]
fn captured_legacy_pages_require_mode3_snapshot_identity() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../prefrontal-core-module/tests/fixtures/broca-session-read-lineage-id-live.json"
    ))
    .unwrap();
    for key in ["lineageIdPresent", "lineageIdAbsent", "errorPresence"] {
        assert!(
            read_page_from_wire_value(fixture[key].clone()).is_err(),
            "{key}"
        );
    }
    let error: LlmRunnerLineageError =
        serde_json::from_value(fixture["errorPresence"]["lineage_state"]["error"].clone()).unwrap();
    assert_eq!(error.retry_after_secs, Some(30.0));
    assert_eq!(error.provider_code.as_deref(), Some("boom_code"));
}

#[test]
fn lineage_error_decodes_open_class_and_all_shared_provider_fields() {
    let page = read_page_from_wire_value(json!({
        "messages": [], "history_version":1,"incarnation":"record-test",
        "lineage_state": {
            "state": "error",
            "error": {
                "class": "future_provider_class",
                "message": "provider explained the failure",
                "status": 429,
                "retry_after_secs": 17.5,
                "provider_code": "rate_limited"
            }
        }
    }))
    .expect("open error class remains decodable");
    let error = page
        .lineage_state
        .error
        .expect("lineage error rides the page");
    assert_eq!(error.class, "future_provider_class");
    assert_eq!(error.message, "provider explained the failure");
    assert_eq!(error.status, Some(429));
    assert_eq!(error.retry_after_secs, Some(17.5));
    assert_eq!(error.provider_code.as_deref(), Some("rate_limited"));
}

#[test]
fn lineage_error_without_class_keeps_terminal_page_decodable() {
    let page = read_page_from_wire_value(json!({
        "messages": [], "history_version":1,"incarnation":"record-test",
        "lineage_state": {
            "state": "error",
            "reason": "Error",
            "error": { "message": "engine crashed" }
        }
    }))
    .expect("a legacy terminal error must not poison the whole transcript page");
    let error = page
        .lineage_state
        .error
        .expect("legacy error rides the page");
    assert_eq!(error.class, "LlmRunnerError");
    assert_eq!(error.message, "engine crashed");
    assert_eq!(
        page.lineage_state.state,
        Some(LlmRunnerLineageRunState::Error)
    );
    assert!(page.messages.is_empty());
}

#[test]
fn read_head_cursor_checked_conversion_rejects_sub_index_overflow() {
    let error = LlmRunnerReadHead {
        wal_seq: 9,
        sub_index: u64::from(u32::MAX) + 1,
        incarnation: None,
        digest: None,
    }
    .into_stream_cursor()
    .expect_err("an outbound cursor cannot exceed Broca's u32 sub-index bound");
    assert!(error.to_string().contains("exceeds Broca's u32 bound"));
}

#[test]
fn captured_broca_tool_block_arms_mutation_proof_decode_producer_fields() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../prefrontal-core-module/tests/fixtures/broca-session-read-tool-blocks-live.json"
    ))
    .expect("captured Broca fixture is valid JSON");
    let envelope: LlmRunnerReadEnvelope = serde_json::from_value(fixture["response"].clone())
        .expect("captured response matches the Broca read envelope");

    let page = read_envelope_to_page(envelope);
    assert!(matches!(
        page.messages[0].parts.first(),
        Some(LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall {
            name,
            input,
            ..
        })) if name == "read" && input["filePath"] == "."
    ));
    assert!(matches!(
        page.messages[1].parts.first(),
        Some(LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolResult {
            content,
            is_error,
            ..
        })) if *is_error && content["message"] == "example reader unavailable"
    ));
}

#[test]
fn broca_tool_calls_carry_their_id_and_the_issuing_step_time_as_their_start() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../prefrontal-core-module/tests/fixtures/broca-session-read-tool-blocks-live.json"
    ))
    .expect("captured Broca fixture is valid JSON");
    // The live reply: the call's result has not landed yet (only the issuing step is
    // read), and the read carries no timestamps.
    let mut response = fixture["response"].clone();
    response["messages"].as_array_mut().unwrap().truncate(1);
    let untimed: LlmRunnerReadEnvelope = serde_json::from_value(response.clone()).unwrap();
    let tool = crate::worker_liveness::stall_watchdog::in_flight_tool(&read_envelope_to_canonical(
        untimed,
    ))
    .expect("a call without a result is in flight");
    assert_eq!(tool.key, "call_Example00000000000000011");
    assert_eq!(
        tool.started_at, None,
        "a read without timestamps leaves the start to the watchdog's first sighting"
    );
    // The same step stamped by Broca: the call started when the step ended.
    response["messages"][0]["created_at_ms"] = json!(1_700_000_000_000_i64);
    response["messages"][0]["completed_at_ms"] = json!(1_700_000_004_000_i64);
    let timed: LlmRunnerReadEnvelope = serde_json::from_value(response).unwrap();
    let tool =
        crate::worker_liveness::stall_watchdog::in_flight_tool(&read_envelope_to_canonical(timed))
            .unwrap();
    assert_eq!(tool.started_at, Some(1_700_000_004_000));
    assert_eq!(tool.name, "read");
}
