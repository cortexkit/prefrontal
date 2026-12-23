//! Reader check for a run Thalamus seals `interrupted` with the new
//! runner-specific reason `superseded_by_new_run` (thalamus-superseded-run-v1).
//! The samples record a run whose turn a newer send's turn cut short: the
//! runner has no evidence of how the earlier turn ended. Both the `run.status`
//! reply and the `run_finished` subscription event carry the new open `reason`
//! string beside `interrupted`. These tests pin that neither decoder refuses
//! the unknown reason, and pin exactly what each reports for the run.

use super::*;

const SUPERSEDED_RUN_STATUS: &[u8] =
    include_bytes!("../../../../test-vectors/thalamus-superseded-run-v1/run-status.json");
const SUPERSEDED_RUN_FINISHED: &[u8] =
    include_bytes!("../../../../test-vectors/thalamus-superseded-run-v1/run-finished.json");

struct SupersededRunReplies {
    status: &'static [u8],
}

impl RawCallTransport for SupersededRunReplies {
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
            match request["method"].as_str().unwrap() {
                "role.describe" => {
                    Ok(crate::broca_media_samples::bytes("on-describe.jsonl").to_vec())
                }
                "run.status" => Ok(self.status.to_vec()),
                method => panic!("unexpected captured-reply request {method}"),
            }
        })
    }
}

/// Thalamus fixtures contain the bare `run.status` result body; the runner wraps it in
/// `result` on the wire.
fn wrapped_status() -> &'static [u8] {
    let body: Value = serde_json::from_slice(SUPERSEDED_RUN_STATUS).unwrap();
    assert_eq!(body["state"], "interrupted");
    assert_eq!(body["reason"], "superseded_by_new_run");
    Box::leak(
        serde_json::to_vec(&json!({ "result": body }))
            .unwrap()
            .into_boxed_slice(),
    )
}

#[tokio::test]
async fn superseded_run_status_decodes_and_stays_terminal_interrupted() {
    let consumer = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
        SupersededRunReplies {
            status: wrapped_status(),
        },
    ));
    let snapshot = consumer
        .status_snapshot(
            Path::new("/synthetic"),
            "sample",
            Some("run_3e23cafd5945de8e60b80dbb"),
        )
        .await
        .unwrap_or_else(|error| panic!("superseded run.status refused: {error}"));
    // The unknown reason string rides along untouched; it never fails the read.
    assert_eq!(
        snapshot.state,
        Some(LlmRunnerLineageRunState::Interrupted),
        "superseded run.status state"
    );
    assert_eq!(
        snapshot.reason.as_deref(),
        Some("superseded_by_new_run"),
        "superseded run.status reason"
    );
    // Terminal either way: the run is over, never a completion candidate.
    assert!(
        run_state_has_ended(snapshot.state),
        "superseded run has ended"
    );
    assert_eq!(
        map_status_snapshot(&snapshot, false),
        CanonicalStatus::Terminal {
            kind: TerminalKind::Interrupted
        },
        "superseded run.status maps to terminal interrupted"
    );
    assert_eq!(
        map_status_snapshot(&snapshot, true),
        CanonicalStatus::Terminal {
            kind: TerminalKind::Interrupted
        },
        "superseded run.status maps to terminal interrupted while cancelling too"
    );
    // The reason table has no row for the new string: unlike a classic
    // `interrupted` (ambiguous tool dispatch), it classifies as unknown and
    // therefore never outranks the `interrupted` state above.
    assert_eq!(
        map_finish_reason("superseded_by_new_run", false),
        FinishReasonClass::Unknown,
        "superseded reason is not in the finish-reason table"
    );
}

#[test]
fn superseded_run_finished_event_decodes_and_reports_terminal_interrupted() {
    let frame: Value = serde_json::from_slice(SUPERSEDED_RUN_FINISHED).unwrap();
    assert_eq!(frame["event"]["type"], "run_finished");
    assert_eq!(frame["event"]["reason"], "superseded_by_new_run");
    // The typed live event keeps `reason` open, so the new string decodes.
    let ended = cortexkit_role_llm_runner::live::LiveEvent::decode_strict(&frame["event"])
        .unwrap_or_else(|error| panic!("superseded run_finished refused: {error}"));
    match ended {
        cortexkit_role_llm_runner::live::LiveEvent::RunFinished(ended) => {
            assert_eq!(ended.run_id, "run_3e23cafd5945de8e60b80dbb");
            assert_eq!(ended.reason, "superseded_by_new_run");
        }
        other => panic!("superseded run_finished decoded as {other:?}"),
    }
    let event = parse_subscription_event("sample", &serde_json::to_vec(&frame).unwrap(), false)
        .unwrap_or_else(|error| panic!("superseded run_finished frame refused: {error}"));
    assert_eq!(
        event.run_id.as_deref(),
        Some("run_3e23cafd5945de8e60b80dbb")
    );
    assert_eq!(event.cursor.map(|cursor| cursor.wal_seq), Some(7));
    assert!(event.display_flush);
    // No usage totals were reported, so none is measured.
    assert!(event.run_usage.is_none());
    // The run is over with no evidence of how its turn ended: the outcome and
    // observation keep the `unknown` lineage apart from a classic
    // tool-dispatch `interrupted`, while the canonical status is terminal
    // interrupted either way.
    assert_eq!(
        event.run_outcome.as_ref().map(|outcome| outcome.state),
        Some(LlmRunnerLineageRunState::Unknown),
        "superseded run_finished outcome lineage"
    );
    assert_eq!(
        event.run_observation,
        Some(HarnessRunObservation::Unknown),
        "superseded run_finished observation"
    );
    assert!(
        matches!(
            event.events.as_slice(),
            [CanonicalEvent::SessionStatus {
                status: CanonicalStatus::Terminal {
                    kind: TerminalKind::Interrupted
                },
                ..
            }]
        ),
        "superseded run_finished canonical events: {:?}",
        event.events
    );
    // A classic `interrupted` also ends the turn; the superseded run only
    // lands the terminal status, with no turn end attached.
    assert!(
        !event
            .events
            .iter()
            .any(|event| matches!(event, CanonicalEvent::TurnEnded { .. })),
        "superseded run_finished carries no turn end: {:?}",
        event.events
    );
}
