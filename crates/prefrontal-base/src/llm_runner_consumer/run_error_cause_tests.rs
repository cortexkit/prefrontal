use super::*;
#[cfg(test)]
use crate::broca_run_error_cause_samples::{errors, RESULT, STATUS, SUBSCRIBE_ERROR};

/// Decode the original Response body, without unwrapping and reserializing it.
pub fn status(bytes: &[u8]) -> LlmRunnerStatusSnapshot {
    status_snapshot_from_advertised_envelope(parse_envelope(OP_RUN_STATUS, bytes).unwrap(), false)
}

#[cfg(test)]
#[test]
fn signed_reasoning_cause_run_status_reader() {
    for &(name, bytes) in STATUS {
        let snapshot = status(bytes);
        assert_eq!(
            snapshot.state,
            Some(LlmRunnerLineageRunState::Error),
            "{name}"
        );
        assert_eq!(
            map_status_snapshot(&snapshot, false),
            CanonicalStatus::Terminal {
                kind: TerminalKind::Crashed
            },
            "{name}"
        );
        assert!(!snapshot.runner_wait_at(1_000), "{name}");
        assert!(!snapshot.is_account_limit_pause(), "{name}");
        let raw: Value = serde_json::from_slice(bytes).unwrap();
        assert_eq!(
            snapshot.error.as_ref(),
            Some(&raw["result"]["error"]),
            "{name}"
        );
    }
}

#[cfg(test)]
#[test]
fn signed_reasoning_cause_run_result_reader() {
    for &(name, bytes) in RESULT {
        // run_result_answer reads the role envelope as Value, then uses this Deserialize.
        let answer: Value = parse_envelope(OP_RUN_RESULT, bytes).unwrap();
        let result: LlmRunnerRunResult = serde_json::from_value(answer.clone()).unwrap();
        assert_eq!(result.run_id, "sample", "{name}");
        assert_eq!(result.state, LlmRunnerLineageRunState::Error, "{name}");
        assert!(result.final_message.is_none(), "{name}");
        assert_eq!(result.error.as_ref(), Some(&answer["error"]), "{name}");
        assert_eq!(
            map_status_snapshot(
                &LlmRunnerStatusSnapshot {
                    state: Some(result.state),
                    error: result.error,
                    ..Default::default()
                },
                false
            ),
            CanonicalStatus::Terminal {
                kind: TerminalKind::Crashed
            },
            "{name}"
        );
    }
}

#[cfg(test)]
#[test]
fn signed_reasoning_cause_pinned_role_readers() {
    use cortexkit_role_llm_runner::{
        run::{RunResult, RunStatus},
        subscribe::SubscribeEvent,
    };
    for &(name, bytes) in STATUS {
        let decoded: RunStatus = parse_envelope(OP_RUN_STATUS, bytes).unwrap();
        assert_eq!(decoded.state, "error", "{name}");
        let error = decoded.error.unwrap();
        assert_eq!(error.class, "permanent", "{name}");
        assert_eq!(error.provider_code, "request_invalid", "{name}");
        assert_eq!(error.status, Some(400), "{name}");
    }
    for &(name, bytes) in RESULT {
        let decoded: RunResult = parse_envelope(OP_RUN_RESULT, bytes).unwrap();
        assert_eq!(decoded.state, "error", "{name}");
        let error = decoded.error.unwrap();
        assert_eq!(error.class, "permanent", "{name}");
        assert_eq!(error.provider_code, "request_invalid", "{name}");
    }
    for &(name, bytes) in SUBSCRIBE_ERROR {
        let decoded: SubscribeEvent = serde_json::from_slice(bytes).unwrap();
        assert_eq!(decoded.kind, "control", "{name}");
        assert_eq!(
            decoded.body["unit"]["error"]["class"], "permanent",
            "{name}"
        );
        let original: Value = serde_json::from_slice(bytes).unwrap();
        assert_eq!(decoded.body["unit"], original["unit"], "{name}");
    }
}

#[cfg(test)]
#[test]
fn signed_reasoning_cause_lineage_error_reader() {
    let mut previous = None;
    for (name, error) in errors() {
        let typed: LlmRunnerLineageError = serde_json::from_value(error).unwrap();
        assert_eq!(typed.class, "permanent", "{name}");
        assert_eq!(
            typed.provider_code.as_deref(),
            Some("request_invalid"),
            "{name}"
        );
        assert!(typed.retry_after_secs.is_none(), "{name}");
        if let Some(previous) = &previous {
            assert_eq!(&typed, previous, "{name}");
        }
        previous = Some(typed);
    }
}

#[cfg(test)]
#[test]
fn signed_reasoning_cause_account_limit_reader() {
    for (name, error) in errors() {
        assert!(account_scoped_limit(&error).is_none(), "{name}");
        assert!(broca_quota_exhaustion(&error, 1_000).is_none(), "{name}");
        assert!(
            pool_key_wall(&error, Some("apikey:anthropic:synthetic"), 1_000, 60_000).is_none(),
            "{name}"
        );
        assert!(
            !crate::routing_wait::terminal_account_limit(&error),
            "{name}"
        );
    }
}

#[cfg(test)]
#[test]
fn signed_reasoning_cause_stream_control_reader() {
    let mut previous = None;
    for &(name, bytes) in SUBSCRIBE_ERROR {
        let parsed = parse_subscription_event("s1", bytes, false).unwrap();
        assert_eq!(parsed.events.len(), 1, "{name}");
        assert!(
            matches!(&parsed.events[0], CanonicalEvent::SessionError { session_id, name, .. }
            if session_id == "s1" && name == "request_invalid"),
            "{name}"
        );
        assert!(!parsed.status_changed, "not an account pause: {name}");
        assert!(!parsed.run_start, "{name}");
        if let Some(previous) = &previous {
            assert_eq!(&parsed.events, previous, "{name}");
        }
        previous = Some(parsed.events);
    }
}

#[cfg(test)]
#[test]
fn signed_reasoning_cause_stream_retry_reader() {
    for (name, error) in errors() {
        assert!(!broca_stream_cut(&error, false), "{name}");
        assert!(!broca_stream_cut(&error, true), "{name}");
        assert!(!is_response_deadline(&error), "{name}");
    }
}

#[cfg(test)]
#[test]
fn signed_reasoning_cause_routing_outcome_and_policy_readers() {
    let mut previous = None;
    for (name, error) in errors() {
        let outcome = crate::routing_cooldown::provider_error_outcome(&error).unwrap();
        assert_eq!(outcome.error_class.as_deref(), Some("permanent"), "{name}");
        assert_eq!(
            outcome.provider_code.as_deref(),
            Some("request_invalid"),
            "{name}"
        );
        assert_eq!(outcome.account_ref, "", "{name}");
        assert!(outcome.credential_id.is_none(), "{name}");
        let value = serde_json::to_value(outcome).unwrap();
        if let Some(previous) = &previous {
            assert_eq!(&value, previous, "{name}");
        }
        previous = Some(value);
        assert!(
            prefrontal_core::manager::provider_policy::ProviderPolicyRefusal::from_error(
                "anthropic",
                &error,
                1_000
            )
            .is_none(),
            "{name}"
        );
    }
}

#[cfg(test)]
#[test]
fn signed_reasoning_cause_error_notice_reader() {
    let mut previous = None;
    for (name, error) in errors() {
        let detail = describe_broca_run_error(&error).unwrap();
        assert!(detail.contains("class permanent"), "{name}: {detail}");
        assert!(
            detail.contains("provider code request_invalid"),
            "{name}: {detail}"
        );
        assert!(detail.contains("HTTP 400"), "{name}: {detail}");
        if let Some(previous) = &previous {
            assert_eq!(&detail, previous, "{name}");
        }
        previous = Some(detail);
    }
}
