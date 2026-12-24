use super::*;

pub const PROVIDER_MESSAGE: &str = "prompt is too long: 213456 tokens > 200000 maximum";
const BODY: &[u8] = include_bytes!(
    "../../../../test-vectors/runner-length-refusal-v1/03-context-overflow-run-status.json"
);

pub fn sample() -> Value {
    serde_json::from_slice(BODY).unwrap()
}

#[cfg(test)]
#[test]
fn runner_length_refusal_typed_decode_accepts_provider_detail_code() {
    use sha2::{Digest, Sha256};
    assert_eq!(
        format!("{:x}", Sha256::digest(BODY)),
        "59c850752d97d6a70d9dac77b7eadd37750d3c6061e6f9477fbe6b43a013e14f"
    );
    let body = sample();
    assert_eq!(
        body["error"]["provider_detail_code"],
        "provider.invalid-request"
    );
    let reply = serde_json::to_vec(&json!({"result": body})).unwrap();
    let status: cortexkit_role_llm_runner::run::RunStatus =
        parse_envelope(OP_RUN_STATUS, &reply).expect("length refusal must decode as run.status");
    assert_eq!(status.state, "error");
    let error = serde_json::to_value(status.error.unwrap()).unwrap();
    assert_eq!(error["class"], "permanent");
    assert_eq!(error["provider_code"], "context_overflow");
    assert_eq!(error["message"], PROVIDER_MESSAGE);
    let lineage: LlmRunnerLineageError = serde_json::from_value(sample()["error"].clone()).unwrap();
    assert_eq!(lineage.class, "permanent");
    assert_eq!(lineage.provider_code.as_deref(), Some("context_overflow"));
    assert_eq!(lineage.message, PROVIDER_MESSAGE);
}

#[cfg(test)]
#[tokio::test]
async fn runner_length_refusal_all_status_entrypoints_preserve_terminal_error() {
    let root = Path::new("/synthetic");
    let scope =
        subc_client_rs::ScopeSelector::new(subc_protocol::Principal::Direct, "sample", Some(2));
    let body = sample();
    let reply = serde_json::to_vec(&json!({"result": body})).unwrap();
    let consumer = broca_service_tier_tests::consumer(&reply);
    for status in [
        decode_run_status_reply_for_test(sample()),
        consumer
            .status_snapshot(root, "sample", Some("r1"))
            .await
            .unwrap(),
        consumer
            .status_snapshot_in(root, "sample", Some("r1"), Some(&scope))
            .await
            .unwrap(),
        consumer
            .prompt_status_snapshot(root, "sample")
            .await
            .unwrap(),
        consumer
            .run_or_session_status_snapshot(root, "sample", Some("r1"))
            .await
            .unwrap(),
    ] {
        assert_eq!(status.state, Some(LlmRunnerLineageRunState::Error));
        assert_eq!(status.error.as_ref(), Some(&body["error"]));
        assert_eq!(status.undelivered_steers, Some(vec![]));
        assert!(run_state_has_ended(status.state));
        assert!(status.resource_limit_end().is_none());
        assert!(!status.provider_refused());
        assert!(!status.cut_at_output_limit());
        assert!(!is_account_changed(&status));
        for now in [0, 1_900_000_000_000, i64::MAX] {
            assert!(!status.runner_wait_at(now));
            assert!(!status.account_limit_wait_at(now));
        }
        for initiated in [false, true] {
            assert_eq!(
                map_status_snapshot(&status, initiated),
                CanonicalStatus::Terminal {
                    kind: TerminalKind::Crashed,
                }
            );
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn runner_length_refusal_full_terminal_error_readers_keep_provider_message() {
    // The capture is run.status, not run.result. Supply only the run identity
    // required by run.result; keep the captured state, error and usage unchanged.
    let mut result = sample();
    result["run_id"] = json!("r1");
    let reply = serde_json::to_vec(&json!({"result": result})).unwrap();
    let consumer = broca_service_tier_tests::consumer(&reply);
    let root = Path::new("/synthetic");
    let scope =
        subc_client_rs::ScopeSelector::new(subc_protocol::Principal::Direct, "sample", Some(2));
    for result in [
        consumer.run_result(root, "sample", "r1").await.unwrap(),
        consumer
            .run_result_in(root, "sample", "r1", Some(&scope))
            .await
            .unwrap(),
    ] {
        assert_eq!(result.state, LlmRunnerLineageRunState::Error);
        assert_eq!(result.error.as_ref(), Some(&sample()["error"]));
    }
    let error = sample()["error"].clone();
    assert!(!broca_stream_cut(&error, false));
    assert!(!broca_stream_cut(&error, true));
    assert!(!is_response_deadline(&error));
    assert!(broca_quota_exhaustion(&error, 1_000).is_none());
    assert!(account_scoped_limit(&error).is_none());
    assert!(!cortexkit_role_llm_runner::errors::is_account_wait(
        "context_overflow"
    ));
    assert!(!cortexkit_role_llm_runner::errors::is_retryable(
        "context_overflow"
    ));
    let detail = describe_broca_run_error(&error).unwrap();
    assert!(detail.contains("class permanent"), "{detail}");
    assert!(
        detail.contains("provider code context_overflow"),
        "{detail}"
    );
    assert!(detail.contains(PROVIDER_MESSAGE), "{detail}");

    // These control units are synthetic projections of the captured terminal error.
    let events = map_control_unit_to_canonical_events(
        "sample",
        &json!({"type":"error", "error":error}),
        false,
    );
    assert_eq!(
        events,
        vec![CanonicalEvent::SessionError {
            session_id: "sample".into(),
            name: "context_overflow".into(),
            message: PROVIDER_MESSAGE.into(),
        }]
    );
    let events = map_control_unit_to_canonical_events(
        "sample",
        &json!({"type":"run_finished", "reason":"error"}),
        false,
    );
    assert_eq!(
        events,
        vec![CanonicalEvent::SessionError {
            session_id: "sample".into(),
            name: "LlmRunnerError".into(),
            message: format!("{BROCA_RUN_FINISHED_WITH_REASON}error"),
        }]
    );
}
