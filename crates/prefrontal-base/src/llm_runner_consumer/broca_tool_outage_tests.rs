//! broca's tool error for a restarting provider module adds five optional sibling
//! fields next to `kind` and `message`. These tests feed broca's own captures of
//! that error through every reader in this module that decodes a tool result.
//! Tool-result bodies stay raw JSON here, so the new fields must pass through
//! unchanged wherever a body is kept, and must not ride where a body is dropped.

use super::*;
use crate::broca_tool_outage_samples::{
    bytes, history_row_answer, outage_error, read_answer, CALL_ID, CALL_ORDINAL, NEW_FIELDS,
    RESULT_ORDINAL,
};

struct CapturedRead;

impl RawCallTransport for CapturedRead {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            Ok(match request["method"].as_str().unwrap() {
                "role.describe" => {
                    crate::broca_0_7_samples::bytes("role.describe.after.json").to_vec()
                }
                "session.read" => bytes("session_read.reply.json").to_vec(),
                other => panic!("unexpected request {other}"),
            })
        })
    }
}

fn consumer() -> LlmRunnerConsumer {
    crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(CapturedRead))
}

/// The decoded page keeps the whole error body, new fields included, flags it as an
/// error, and pairs it with the call by broca's `tool_call_id`.
fn assert_page_result(message: &LlmRunnerReadPageMessage) {
    assert_eq!(message.role, "tool");
    assert!(matches!(
        &message.parts[..],
        [LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolResult { content, is_error: true, .. })]
            if *content == outage_error()
    ));
    assert_eq!(
        message.tool_call_ids.get(&0).map(String::as_str),
        Some(CALL_ID)
    );
}

fn assert_canonical_result(message: &CanonicalMessage) {
    assert_eq!(message.role, "tool");
    let [CanonicalPart::ToolResult {
        content,
        is_error: true,
        ..
    }] = &message.parts[..]
    else {
        panic!("expected one failed tool result, got {:?}", message.parts);
    };
    assert_eq!(content, &outage_error());
    for field in NEW_FIELDS {
        assert_eq!(content[field], outage_error()[field], "{field}");
    }
    assert_eq!(content["message"], "tool plane unavailable");
}

#[test]
fn outage_session_read_reply_decodes_through_the_typed_read_envelope() {
    assert!(read_page_from_wire_value(read_answer()).is_err());
    let page = page_from_inline_fixture(read_answer()).unwrap();
    assert_eq!(page.messages.len(), 4);
    assert_eq!(page.incarnation, None);
    assert_eq!(page.head.as_ref().unwrap().wal_seq, 11);
    assert_eq!(
        page.lineage_state.state,
        Some(LlmRunnerLineageRunState::Completed)
    );
    assert_page_result(&page.messages[RESULT_ORDINAL as usize]);
    assert!(matches!(
        page.messages[CALL_ORDINAL as usize].parts.first(),
        Some(LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall { name, call_id: Some(id), .. }))
            if name == "work" && id == CALL_ID
    ));

    let lineage_state = page.lineage_state.clone();
    let canonical = read_page_to_canonical_at(page, &lineage_state, 1);
    assert_canonical_result(&canonical[RESULT_ORDINAL as usize]);
}

#[test]
fn outage_history_row_decodes_through_the_shared_read_row_decoder() {
    let page = page_from_inline_fixture(history_row_answer())
        .expect("the extended tool error leaves a history row decodable");
    assert_eq!(page.messages.len(), 1);
    assert_eq!(page.messages[0].ordinal, RESULT_ORDINAL);
    assert_page_result(&page.messages[0]);
    let snapshot = read_snapshot_from_page(page_from_inline_fixture(history_row_answer()).unwrap());
    assert_canonical_result(&snapshot.messages[0]);
}

#[tokio::test]
async fn outage_legacy_envelope_is_refused_through_every_consumer_read_route() {
    let core = consumer();
    let root = Path::new("/synthetic");
    assert!(core.read_page(root, "outage", None, 200).await.is_err());
    assert!(core.read_snapshot(root, "outage").await.is_err());
    assert!(core.read(root, "outage").await.is_err());
    let page = page_from_inline_fixture(read_answer()).unwrap();
    assert_page_result(&page.messages[RESULT_ORDINAL as usize]);
    let snapshot = read_snapshot_from_page(page);
    assert_canonical_result(&snapshot.messages[RESULT_ORDINAL as usize]);
}

#[test]
fn outage_live_frame_decodes_and_its_tool_result_unit_counts_as_activity() {
    let session = "broca-tool-outage-frame";
    let parsed = parse_subscription_event(session, bytes("tool_finished.frame.json"), false)
        .expect("the extended tool error leaves the live frame decodable");
    assert!(
        parsed.display.is_none(),
        "a tool result is not a text delta"
    );
    assert!(parsed.run_outcome.is_none());
    assert!(parsed.run_observation.is_none());
    assert_eq!(parsed.cursor.as_ref().unwrap().wal_seq, 6);
    // The live mapper only notes activity for a tool-result unit; it never reads the
    // error body, so the new fields cannot change what it emits.
    assert!(matches!(
        &parsed.events[..],
        [CanonicalEvent::SessionActivity { session_id }] if session_id == session
    ));
    assert!(
        first_skipped_display_event(session, "tool_finished"),
        "tool_finished is a known lifecycle event, not an unrecognized one"
    );
}

#[test]
fn outage_tool_finished_event_decodes_strictly_both_bare_and_in_its_frame() {
    use cortexkit_role_llm_runner::live::LiveEvent;
    let frame: Value = serde_json::from_slice(bytes("tool_finished.frame.json")).unwrap();
    let bare: Value = serde_json::from_slice(bytes("tool_finished.event.json")).unwrap();
    assert_eq!(frame["event"], bare, "the frame nests the same event");
    let LiveEvent::ToolFinished(finished) = LiveEvent::decode_strict(&bare).unwrap() else {
        panic!("expected tool_finished");
    };
    assert_eq!(finished.outcome, "error");
    assert_eq!(finished.finished_at, Some(1_793_072_655_539));
    assert!(
        NEW_FIELDS.iter().all(|field| bare.get(field).is_none()),
        "the lifecycle event carries no error body"
    );
}

/// The exact-message read shows a call together with its full result text, so the
/// new fields are visible there as part of the error body.
#[test]
fn outage_full_message_read_pairs_the_call_with_the_whole_error_body() {
    let page = page_from_inline_fixture(read_answer()).unwrap();
    let reply = full_message::message_page(&page.messages, CALL_ORDINAL).unwrap();
    assert!(reply.get("fullContentUnavailable").is_none());
    let tool = &reply["messages"][0]["parts"][0];
    assert_eq!(tool["tool"], "work");
    assert_eq!(tool["isError"], true);
    let body: Value = serde_json::from_str(tool["content"].as_str().unwrap())
        .expect("an object result is shown as its JSON text");
    assert_eq!(body, outage_error());

    let result = full_message::message_page(&page.messages, RESULT_ORDINAL).unwrap();
    let part = &result["messages"][0]["parts"][0];
    assert_eq!(part["isError"], true);
    assert_eq!(
        serde_json::from_str::<Value>(part["content"].as_str().unwrap()).unwrap(),
        outage_error()
    );
}

/// The stall watchdog (and worker visibility, which delegates to it) treats the
/// failed result as closing the call; the error body plays no part.
#[test]
fn outage_result_closes_the_call_for_the_stall_watchdog() {
    let snapshot = read_snapshot_from_page(page_from_inline_fixture(read_answer()).unwrap());
    let through_result = &snapshot.messages[..=RESULT_ORDINAL as usize];
    assert_eq!(
        crate::worker_liveness::stall_watchdog::in_flight_tool(through_result),
        None,
        "the outage result closes call-1"
    );
    let before_result = &snapshot.messages[..=CALL_ORDINAL as usize];
    let open = crate::worker_liveness::stall_watchdog::in_flight_tool(before_result)
        .expect("without its result the call is still in flight");
    assert_eq!(open.key, CALL_ID);
    assert_eq!(
        crate::worker_liveness::stall_watchdog::in_flight_tool(&snapshot.messages),
        None
    );
}

/// Sidekick source harvesting only credits successful reads, so the failed result
/// contributes no source text and no source read.
#[test]
fn outage_result_is_not_credited_as_a_sidekick_source_read() {
    let page = page_from_inline_fixture(read_answer()).unwrap();
    let error = outage_error();
    assert_eq!(
        crate::sidekick::lanes::reads::result_text(&error, true),
        None
    );
    let scratch = prefrontal_core_store::ScratchDir::new("broca-tool-outage-sidekick-reads");
    assert!(crate::sidekick::lanes::reads::from_transcript(scratch.path(), &page).is_empty());
}

/// A Mason declaration is harvested from assistant text, never from a tool result,
/// so the outage transcript yields no declaration and no decode failure.
#[test]
fn outage_transcript_yields_no_mason_declaration() {
    let snapshot = read_snapshot_from_page(page_from_inline_fixture(read_answer()).unwrap());
    assert!(
        crate::finalization_contract::latest_mason_result_since(&snapshot.messages, 0).is_none()
    );
}
