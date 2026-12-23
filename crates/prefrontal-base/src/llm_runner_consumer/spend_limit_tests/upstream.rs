#![cfg(test)]

use super::*;
use crate::bus::broca_run_events::{
    decode_notice, event_key, BrocaEvent, BrocaRunEvents, RunEventKind,
};
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_trait::{ContentDigest, Headers, Message};
use serde_json::value::RawValue;

const RUN: &str = "example-run";
const SESSION: &str = "broca:spend-limit-sample";

macro_rules! file {
    ($set:literal, $case:literal, $kind:literal) => {
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/",
            $set,
            "/",
            $case,
            ".",
            $kind,
            ".json"
        ))
    };
}

#[derive(Clone, Copy)]
enum State {
    WithCard,
    Refused,
    Admission,
    Completed,
}

impl State {
    fn lineage(self) -> LlmRunnerLineageRunState {
        match self {
            Self::WithCard | Self::Refused | Self::Admission => LlmRunnerLineageRunState::Paused,
            Self::Completed => LlmRunnerLineageRunState::Completed,
        }
    }

    fn paused(self) -> bool {
        self.lineage() == LlmRunnerLineageRunState::Paused
    }

    fn detail(self) -> Value {
        if !self.paused() {
            return Value::Null;
        }
        // The admission refusal fires before any sign-in is chosen, on the overall
        // limit, so its detail carries neither a card nor a limit id.
        if matches!(self, Self::Admission) {
            return json!({"limit": {
                "scope": "overall", "period": "day",
                "limit_nanos": 20, "spent_nanos": 21, "resets_at_ms": 1_900_000_300_000_i64
            }});
        }
        let mut detail = json!({"limit": {
            "id":"example-project", "scope":"project", "period":"day",
            "limit_nanos":200_000_000, "spent_nanos":199_000_000, "resets_at_ms":1_900_000_300_000_i64
        }});
        if matches!(self, Self::WithCard) {
            detail["card_id"] = json!("example-card");
        }
        detail
    }
}

struct CapturedReplies {
    status: &'static [u8],
    result: &'static [u8],
}

impl RawCallTransport for CapturedReplies {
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
            let payload = match request["method"].as_str().unwrap() {
                "role.describe" => {
                    return Ok(crate::test_support::runner::NO_DISPLAY_FACTS_DESCRIBE.to_vec())
                }
                OP_RUN_STATUS => self.status,
                OP_RUN_RESULT => self.result,
                method => panic!("unexpected call {method}"),
            };
            assert_eq!(request["params"]["run_id"], RUN);
            let mut reply = b"{\"result\":".to_vec();
            reply.extend_from_slice(payload);
            reply.push(b'}');
            Ok(reply)
        })
    }
}

impl CapturedReplies {
    fn consumer(self) -> LlmRunnerConsumer {
        crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(self))
    }
}

async fn assert_status(consumer: &LlmRunnerConsumer, state: State) {
    let status = consumer
        .status_snapshot(Path::new("/synthetic"), SESSION, Some(RUN))
        .await
        .unwrap();
    assert_eq!(status.run_id.as_deref(), Some(RUN));
    assert_eq!(status.state, Some(state.lineage()));
    assert_eq!(status.is_spend_limit_pause(), state.paused());
    // The admission case starts paused with no sign-in chosen. The run still
    // reads as a spend pause, never as a failed or stalled launch.
    if matches!(state, State::Admission) {
        assert_eq!(status.auth, None);
        assert_eq!(status.auth_selection, None);
    }
    assert_eq!(json!(status.spend_limit), state.detail());
    assert_eq!(status.runner_wait_at(1_900_000_900_001), state.paused());
    let expected = if state.paused() {
        CanonicalStatus::Waiting {
            on: WaitingOn::Paused,
        }
    } else {
        CanonicalStatus::Idle
    };
    assert_eq!(map_status_snapshot(&status, false), expected);
}

async fn assert_result(consumer: &LlmRunnerConsumer, state: State) {
    let result = consumer
        .run_result(Path::new("/synthetic"), SESSION, RUN)
        .await
        .unwrap();
    assert_eq!(result.run_id, RUN);
    assert_eq!(result.state, state.lineage());
    assert_eq!(
        result.reason.as_deref(),
        state.paused().then_some("spend_limit")
    );
    assert_eq!(json!(result.spend_limit), state.detail());
    assert_eq!(
        result
            .final_message
            .as_ref()
            .map(|message| message.text.as_str()),
        (!state.paused()).then_some("The run continued.")
    );
}

fn assert_controls(bytes: &[u8], state: State) {
    let frames: Vec<&RawValue> = serde_json::from_slice(bytes).unwrap();
    assert_eq!(frames.len(), if state.paused() { 1 } else { 2 });
    for (index, frame) in frames.iter().enumerate() {
        let expected = match (state, index) {
            (State::Completed, 0) => State::WithCard,
            _ => state,
        };
        let event = parse_subscription_event(SESSION, frame.get().as_bytes(), false).unwrap();
        assert_eq!(event.run_id.as_deref(), Some(RUN));
        assert_eq!(event.status_changed, expected.paused());
        let outcome = event.run_outcome.unwrap();
        assert_eq!(outcome.state, expected.lineage());
        assert_eq!(
            outcome.pause_reason,
            expected
                .paused()
                .then_some(LlmRunnerPauseReason::SpendLimit)
        );
        assert_eq!(json!(outcome.spend_limit), expected.detail());
    }
}

async fn assert_bus(bytes: &[u8], consumer: &LlmRunnerConsumer, state: State) {
    let bodies: Vec<&RawValue> = serde_json::from_slice(bytes).unwrap();
    assert_eq!(bodies.len(), if state.paused() { 1 } else { 2 });
    let account = AccountNames::derive("box_test").unwrap();
    let events = BrocaRunEvents::default();
    events.attached();
    for (index, body) in bodies.iter().enumerate() {
        let value: Value = serde_json::from_str(body.get()).unwrap();
        assert_eq!(value["v"], 1);
        let kind = if index == 0 {
            RunEventKind::Paused
        } else {
            RunEventKind::Ended
        };
        let subject = account.event_subject("broca", kind.name(), 1).unwrap();
        let run = value["run_id"].as_str().unwrap();
        let seq = value["seq"].as_u64().unwrap();
        let session_ref = value["session_ref"].as_str().unwrap();
        let epoch = "spend-limit-sample";
        let message = Message {
            id: event_key(epoch, run, seq, &subject, None),
            digest: ContentDigest::of_bytes(body.get().as_bytes()),
            headers: Headers::from([
                ("kind".into(), kind.name().into()),
                ("run_id".into(), run.into()),
                ("session_ref".into(), session_ref.into()),
                ("epoch".into(), epoch.into()),
                ("seq".into(), seq.to_string()),
            ]),
            subject,
        };
        let Some(BrocaEvent::Run(notice)) = decode_notice(&message, &account).unwrap() else {
            panic!("expected a run notice");
        };
        assert_eq!(notice.kind, kind);
        assert_eq!(notice.run_id, RUN);
        assert_eq!(notice.seq, seq);
        events.note_worker(&notice.session_ref, SESSION, "broca");
        assert!(events.apply(&notice));
        assert_eq!(
            events.take_worker_wakes(),
            (vec![(SESSION.into(), "broca".into())], vec![])
        );
        // The bus body isn't authoritative for Prefrontal. The notice wakes a
        // status read, which may already report completion after a historical pause.
        assert_status(consumer, state).await;
    }
}

macro_rules! check_files {
    ($module:ident, $set:literal, $prefix:literal, $state:expr) => {
        mod $module {
            use super::*;

            fn consumer() -> LlmRunnerConsumer {
                CapturedReplies {
                    status: file!($set, $prefix, "run_status"),
                    result: file!($set, $prefix, "run_result"),
                }
                .consumer()
            }

            #[tokio::test]
            async fn run_status() {
                assert_status(&consumer(), $state).await;
            }

            #[tokio::test]
            async fn run_result() {
                assert_result(&consumer(), $state).await;
            }

            #[test]
            fn control() {
                assert_controls(file!($set, $prefix, "control"), $state);
            }

            #[tokio::test]
            async fn bus() {
                assert_bus(file!($set, $prefix, "bus"), &consumer(), $state).await;
            }
        }
    };
}

check_files!(
    with_card,
    "broca-spend-limit-pause-v1",
    "with-card",
    State::WithCard
);
check_files!(
    refused,
    "broca-spend-limit-pause-v1",
    "refused",
    State::Refused
);
check_files!(
    completed,
    "broca-spend-limit-pause-v1",
    "completed",
    State::Completed
);
check_files!(
    writer_with_card,
    "broca-spend-limit-writer-v1",
    "with-card",
    State::WithCard
);
check_files!(
    writer_admission,
    "broca-spend-limit-writer-v1",
    "admission",
    State::Admission
);
check_files!(
    writer_resumed,
    "broca-spend-limit-writer-v1",
    "resumed",
    State::Completed
);
