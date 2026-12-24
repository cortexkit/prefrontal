use super::*;

/// Decode a scripted `run.status` reply body through the production decoder, so tests outside
/// this module can drive the status path from Broca's wire JSON rather than a hand-built snapshot.
#[cfg(any(test, feature = "test-support"))]
pub fn decode_run_status_reply_for_test(result: Value) -> LlmRunnerStatusSnapshot {
    decode_run_status_with_held_calls_for_test(result, false)
}

#[cfg(any(test, feature = "test-support"))]
pub fn decode_run_status_with_held_calls_for_test(
    result: Value,
    advertised: bool,
) -> LlmRunnerStatusSnapshot {
    let bytes = serde_json::to_vec(&json!({ "result": result })).expect("encode reply");
    status_snapshot_from_advertised_envelope(
        parse_envelope(OP_RUN_STATUS, &bytes).expect("decode reply"),
        advertised,
    )
}

/// Decode a pinned Broca send-reply fixture through the production envelope parser.
#[cfg(any(test, feature = "test-support"))]
pub fn decode_send_reply_for_test(
    bytes: &[u8],
) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError> {
    parse_envelope(OP_SESSION_SEND, bytes)
}

#[cfg(any(test, feature = "test-support"))]
pub fn status_snapshot_from_envelope(wire: RunStatusEnvelope) -> LlmRunnerStatusSnapshot {
    status_snapshot_from_advertised_envelope(wire, false)
}

// A session.read page does not promise Broca's lineage_state extension or a
// particular message schema. Use the contract's role and write time when the
// runner's own message does not expose the familiar inline content fields.
#[cfg(any(test, feature = "test-support"))]
pub fn contract_read_page(page: cortexkit_role_llm_runner::read::ReadPage) -> LlmRunnerReadPage {
    let frames = page.messages.iter().map(verified_host_frames).collect();
    contract_read_page_with_host_facts(page, Vec::new(), frames)
}

#[cfg(any(test, feature = "test-support"))]
pub fn read_envelope_to_canonical(envelope: LlmRunnerReadEnvelope) -> Vec<CanonicalMessage> {
    let page = read_envelope_to_page(envelope);
    let lineage_state = page.lineage_state.clone();
    read_page_to_canonical(page, &lineage_state)
}

#[cfg(any(test, feature = "test-support"))]
pub fn wire_content_to_part(value: Value) -> Option<CanonicalPart> {
    wire_content_to_page_part(value).and_then(LlmRunnerReadPagePart::into_canonical)
}

#[cfg(any(test, feature = "test-support"))]
pub fn wire_content_to_page_part(value: Value) -> Option<LlmRunnerReadPagePart> {
    wire_content_to_page_part_at(value, 0)
}

/// Decode a `session.read` response the way [`LlmRunnerConsumer::read_snapshot`] does.
#[cfg(any(test, feature = "test-support"))]
pub fn read_snapshot_from_wire_value(
    value: Value,
) -> Result<LlmRunnerReadSnapshot, serde_json::Error> {
    read_page_from_wire_value(value).map(read_snapshot_from_page)
}

#[cfg(any(test, feature = "test-support"))]
pub fn read_page_from_wire_value(value: Value) -> Result<LlmRunnerReadPage, serde_json::Error> {
    decode_read_page(value)
}

/// Archived captures remain body fixtures, not valid Mode 3 response envelopes.
/// Projection tests deliberately bypass wire admission; reader tests use decode_read_page.
#[cfg(any(test, feature = "test-support"))]
pub fn page_from_inline_fixture(value: Value) -> Result<LlmRunnerReadPage, serde_json::Error> {
    let version = value.get("history_version").and_then(Value::as_u64);
    let incarnation = value
        .get("incarnation")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let mut page = read_envelope_to_page(serde_json::from_value(value)?);
    page.history_version = version;
    page.incarnation = incarnation;
    Ok(page)
}

#[cfg(any(test, feature = "test-support"))]
pub fn snapshot_from_inline_fixture(
    value: Value,
) -> Result<LlmRunnerReadSnapshot, serde_json::Error> {
    page_from_inline_fixture(value).map(read_snapshot_from_page)
}
