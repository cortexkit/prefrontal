use super::*;
use crate::broca_account_continue_samples as samples;

#[test]
fn account_continue_role_crate_typed_status_result_and_error_accept_samples() {
    for sample in samples::SAMPLES {
        let status: cortexkit_role_llm_runner::run::RunStatus =
            cortexkit_role_llm_runner::wire::read_reply(&samples::response(sample.status)).unwrap();
        let result: cortexkit_role_llm_runner::run::RunResult =
            cortexkit_role_llm_runner::wire::read_reply(&samples::response(sample.result)).unwrap();
        assert_eq!(serde_json::to_value(status.state).unwrap(), "error");
        assert_eq!(serde_json::to_value(result.state).unwrap(), "error");
        for error in [status.error, result.error] {
            let error =
                serde_json::to_value(error.expect("typed error survives the additive member"))
                    .unwrap();
            assert_eq!(error["class"], "transient");
            assert_eq!(error["provider_code"], "account_limit_exhausted");
            assert_eq!(error["message"], "the account's usage window is spent");
            assert_eq!(error["status"], 429);
            assert_eq!(error["resets_at_ms"], 1_900_000_000_000_i64);
            // The role crate's typed error ignores fields outside its current schema.
            assert!(error.get("account_continue").is_none());
        }
    }
}

#[tokio::test]
async fn account_continue_samples_pass_scoped_unscoped_and_prompt_readers() {
    let root = Path::new("/synthetic");
    let scope =
        subc_client_rs::ScopeSelector::new(subc_protocol::Principal::Direct, "sample", Some(2));
    for sample in samples::SAMPLES {
        let status_consumer = broca_service_tier_tests::consumer(&samples::response(sample.status));
        for status in [
            status_consumer
                .status_snapshot(root, "sample", Some("r1"))
                .await
                .unwrap(),
            status_consumer
                .status_snapshot_in(root, "sample", Some("r1"), Some(&scope))
                .await
                .unwrap(),
            status_consumer
                .prompt_status_snapshot(root, "sample")
                .await
                .unwrap(),
            status_consumer
                .run_or_session_status_snapshot(root, "sample", Some("r1"))
                .await
                .unwrap(),
        ] {
            sample.assert_status(&status);
            if sample.name == "after-hold-with-until" {
                assert_eq!(
                    status.error.as_ref().unwrap()["retry_after_secs"].as_f64(),
                    Some(3600.0)
                );
            }
        }
        let result_consumer = broca_service_tier_tests::consumer(&samples::response(sample.result));
        for result in [
            result_consumer
                .run_result(root, "sample", "r1")
                .await
                .unwrap(),
            result_consumer
                .run_result_in(root, "sample", "r1", Some(&scope))
                .await
                .unwrap(),
        ] {
            sample.assert_result(&result);
        }
    }
}

#[test]
fn account_continue_samples_keep_quota_classification_and_lineage_error() {
    for sample in samples::SAMPLES {
        for bytes in [sample.status, sample.result] {
            let error = samples::body(bytes)["error"].clone();
            let quota =
                broca_quota_exhaustion(&error, 1_000).expect("account limit remains visible");
            assert_eq!(quota.class.as_deref(), Some("transient"));
            assert_eq!(
                quota.provider_code.as_deref(),
                Some("account_limit_exhausted")
            );
            assert_eq!(quota.status, Some(429));
            assert_eq!(
                quota.message.as_deref(),
                Some("the account's usage window is spent")
            );
            assert!(quota.account_scoped);
            assert!(!quota.is_billing_wall());
            assert_eq!(quota.resets_at_ms, Some(1_900_000_000_000));
            assert_eq!(quota.account_ref, None);
            assert_eq!(quota.credential_id, None);
            let lineage: LlmRunnerLineageError = serde_json::from_value(error).unwrap();
            assert_eq!(lineage.message, "the account's usage window is spent");
            assert_eq!(
                lineage.provider_code.as_deref(),
                Some("account_limit_exhausted")
            );
            let harvested = serde_json::to_value(lineage).unwrap();
            // Lineage pages retain known error fields, not new optional routing metadata.
            assert!(harvested.get("account_continue").is_none());
            assert_eq!(broca_quota_exhaustion(&harvested, 1_000), Some(quota));
        }
    }
}
