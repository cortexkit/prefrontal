//! Byte-preserved Broca run endings shared by every core reader test.

use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Case {
    OutputLimit,
    ToolLoop,
    RecoveredCut,
}

pub struct Sample {
    pub name: &'static str,
    pub run_id: &'static str,
    pub case: Case,
    pub status: &'static [u8],
    pub subscribe: &'static [u8],
    pub send_status: &'static [u8],
}

macro_rules! body {
    ($name:literal, $surface:literal) => {
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/broca-runaway-loop-1126/",
            $name,
            ".",
            $surface,
            ".json"
        ))
    };
}

macro_rules! sample {
    ($name:literal, $run_id:literal, $case:ident) => {
        Sample {
            name: $name,
            run_id: $run_id,
            case: Case::$case,
            status: body!($name, "run_status"),
            subscribe: body!($name, "subscribe.run_finished"),
            send_status: body!($name, "send_status"),
        }
    };
}

pub const SAMPLES: &[Sample] = &[
    sample!(
        "output-limit",
        "run-sid-Example0000000000003e9",
        OutputLimit
    ),
    sample!("tool-loop", "run-sid-Example0000000000003ea", ToolLoop),
    sample!(
        "recovered-cut",
        "run-sid-Example0000000000003e8",
        RecoveredCut
    ),
];

impl Sample {
    pub fn provider_code(&self) -> Option<&'static str> {
        match self.case {
            Case::OutputLimit => Some("output_limit"),
            Case::ToolLoop => Some("tool_loop"),
            Case::RecoveredCut => None,
        }
    }

    pub fn status_answer(&self) -> Value {
        serde_json::from_slice::<Value>(self.status).unwrap()["result"].clone()
    }

    pub fn error(&self) -> Option<Value> {
        self.status_answer().get("error").cloned()
    }

    pub fn status(&self) -> crate::llm_runner_consumer::LlmRunnerStatusSnapshot {
        let mut status =
            crate::llm_runner_consumer::decode_run_status_reply_for_test(self.status_answer());
        // A per-run status call supplies its requested run id when the answer omits it.
        if status.run_id.is_none() {
            status.run_id = Some(self.run_id.to_owned());
        }
        status
    }

    pub fn subscription(&self) -> crate::llm_runner_consumer::LlmRunnerSubscriptionEvent {
        crate::llm_runner_consumer::parse_subscription_event("sample", self.subscribe, false)
            .unwrap()
    }

    pub fn send_reply(&self) -> crate::llm_runner_consumer::LlmRunnerSendReply {
        crate::llm_runner_consumer::parse_envelope("session.send_status", self.send_status).unwrap()
    }
}

// The terminal-state members shared by run.status and run.result can drive the
// same polling tests. Control events are tested separately with their own frames.
pub struct StatusSample {
    pub name: &'static str,
    pub run_id: &'static str,
    pub case: Case,
    pub bytes: &'static [u8],
    pub is_run_result: bool,
}

pub fn status_samples() -> impl Iterator<Item = StatusSample> {
    use crate::thalamus_output_limit_samples::{RUN_ID, RUN_RESULTS};

    SAMPLES
        .iter()
        .map(|sample| StatusSample {
            name: sample.name,
            run_id: sample.run_id,
            case: sample.case,
            bytes: sample.status,
            is_run_result: false,
        })
        .chain(RUN_RESULTS.into_iter().map(|(name, bytes)| StatusSample {
            name,
            run_id: RUN_ID,
            case: if name == "output_limit" {
                Case::OutputLimit
            } else {
                Case::ToolLoop
            },
            bytes,
            is_run_result: true,
        }))
}

impl StatusSample {
    pub fn status_answer(&self) -> Value {
        crate::thalamus_output_limit_samples::answer(self.bytes)
    }

    pub fn error(&self) -> Option<Value> {
        self.status_answer().get("error").cloned()
    }

    pub fn provider_code(&self) -> Option<&'static str> {
        match self.case {
            Case::OutputLimit => Some("output_limit"),
            Case::ToolLoop => Some("tool_loop"),
            Case::RecoveredCut => None,
        }
    }

    pub fn status(&self) -> crate::llm_runner_consumer::LlmRunnerStatusSnapshot {
        let mut status =
            crate::llm_runner_consumer::decode_run_status_reply_for_test(self.status_answer());
        if status.run_id.is_none() {
            status.run_id = Some(self.run_id.to_owned());
        }
        status
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm_runner_consumer::service_items::llm_oneshot_status_outcome;
    use crate::llm_runner_consumer::{
        map_status_snapshot, read_snapshot_from_wire_value, LlmRunnerLineageRunState,
        LlmRunnerSendResponse,
    };
    use prefrontal_core::manager::session_status::{CanonicalStatus, TerminalKind};
    use serde_json::json;
    use sha2::{Digest, Sha256};

    #[test]
    fn broca_runaway_loop_bytes_match_sha256sums() {
        let sums = include_str!("../../../test-vectors/broca-runaway-loop-1126/SHA256SUMS");
        let mut count = 0;
        for sample in SAMPLES {
            for (surface, bytes) in [
                ("run_status", sample.status),
                ("subscribe.run_finished", sample.subscribe),
                ("send_status", sample.send_status),
            ] {
                let name = format!("{}.{surface}.json", sample.name);
                let expected = format!("{:x}  {name}", Sha256::digest(bytes));
                assert!(sums.lines().any(|line| line == expected), "{name}");
                serde_json::from_slice::<Value>(bytes).unwrap();
                count += 1;
            }
        }
        assert_eq!(count, 9);
        assert_eq!(sums.lines().count(), count);
    }

    #[test]
    fn broca_runaway_loop_real_decoders_preserve_terminal_outcomes() {
        for sample in SAMPLES {
            let status = sample.status();
            let expected_state = if sample.case == Case::RecoveredCut {
                LlmRunnerLineageRunState::Completed
            } else {
                LlmRunnerLineageRunState::Error
            };
            assert_eq!(
                status.run_id.as_deref(),
                Some(sample.run_id),
                "{}",
                sample.name
            );
            assert_eq!(status.state, Some(expected_state), "{}", sample.name);
            assert_eq!(status.error, sample.error(), "{}", sample.name);
            assert_eq!(
                status.cut_at_output_limit(),
                sample.case == Case::OutputLimit,
                "{}",
                sample.name
            );
            assert!(!status.runner_wait_at(i64::MAX), "{}", sample.name);
            assert!(!status.account_limit_wait_at(i64::MAX), "{}", sample.name);
            assert_eq!(
                map_status_snapshot(&status, false),
                if sample.case == Case::RecoveredCut {
                    CanonicalStatus::Idle
                } else {
                    CanonicalStatus::Terminal {
                        kind: TerminalKind::Crashed,
                    }
                },
                "{}",
                sample.name
            );

            let subscription = sample.subscription();
            assert_eq!(
                subscription.run_id.as_deref(),
                Some(sample.run_id),
                "{}",
                sample.name
            );
            assert_eq!(
                subscription
                    .run_outcome
                    .as_ref()
                    .map(|outcome| outcome.state),
                Some(expected_state),
                "{}",
                sample.name
            );
            assert_eq!(
                subscription.run_observation.is_some(),
                true,
                "{}",
                sample.name
            );

            let reply = sample.send_reply();
            assert_eq!(
                reply.delivered,
                Some(crate::llm_runner_consumer::LlmRunnerDeliveredAs::Turn),
                "{}",
                sample.name
            );
            match reply.response {
                LlmRunnerSendResponse::Finished { run_id, reason } => {
                    assert_eq!(run_id, sample.run_id, "{}", sample.name);
                    assert_eq!(
                        reason,
                        if sample.case == Case::RecoveredCut {
                            "completed"
                        } else {
                            "error"
                        },
                        "{}",
                        sample.name
                    );
                }
                other => panic!("{}: unexpected send reply {other:?}", sample.name),
            }
        }
    }

    #[test]
    fn broca_runaway_loop_oneshot_status_never_waits_or_invents_success() {
        for sample in SAMPLES {
            let read = read_snapshot_from_wire_value(json!({
                "history_version": 1,
                "incarnation": "runaway-loop-reader",
                "messages": [{"ordinal":1,"mid":"answer","message":{
                    "role":"assistant","content":[{"type":"text","text":"recovered answer"}]
                }}],
                "lineage_state": {"state":sample.status_answer()["state"],"last_run_id":sample.run_id}
            }))
            .unwrap();
            let outcome = llm_oneshot_status_outcome("fake", &read, &sample.status());
            match sample.case {
                Case::OutputLimit | Case::ToolLoop => {
                    let error = outcome.unwrap().unwrap_err();
                    assert_eq!(
                        error.code,
                        sample.provider_code().unwrap(),
                        "{}",
                        sample.name
                    );
                    assert!(error
                        .message
                        .contains(sample.error().unwrap()["message"].as_str().unwrap()));
                }
                Case::RecoveredCut => {
                    assert_eq!(outcome.unwrap().unwrap(), "recovered answer");
                }
            }
        }
    }
}
